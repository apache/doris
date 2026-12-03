// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exec/sink/tablet_sink_hash_partitioner.h"

#include <gen_cpp/DataSinks_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/FrontendService.h>
#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/Partitions_types.h>
#include <gen_cpp/Status_types.h>
#include <gtest/gtest.h>
#include <thrift/transport/TServerSocket.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "common/check.h"
#include "common/config.h"
#include "core/assert_cast.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/value/uuid_value.h"
#include "exec/operator/exchange_sink_operator.h"
#include "exec/operator/operator_helper.h"
#include "exec/sink/sink_test_utils.h"
#include "exec/sink/vtablet_finder.h"
#include "exprs/vexpr.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/heartbeat_flags.h"
#include "runtime/runtime_profile.h"
#include "storage/tablet_info.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_descriptors.h"
#include "util/client_cache.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/dns_cache.h"
#include "util/hash_util.hpp"
#include "util/thrift_rpc_helper.h"
#include "util/thrift_server.h"

namespace doris {

namespace {

using doris::ExchangeSinkLocalState;
using doris::ExchangeSinkOperatorX;
using doris::OperatorContext;

TExprNode _make_timestamp_ns_literal(std::string value) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::DATE_LITERAL);
    node.__set_num_children(0);

    TDateLiteral literal;
    literal.__set_value(std::move(value));
    node.__set_date_literal(literal);

    TTypeDesc type_desc = create_type_desc(PrimitiveType::TYPE_TIMESTAMP_NS);
    type_desc.__set_is_nullable(false);
    node.__set_type(type_desc);
    node.__set_is_nullable(false);
    return node;
}

void _build_timestamp_ns_schema(OperatorContext& ctx, TOlapTableSchemaParam& tschema,
                                int64_t& schema_index_id) {
    TTypeDesc type_desc = create_type_desc(PrimitiveType::TYPE_TIMESTAMP_NS);

    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .set_slotType(type_desc)
                                   .nullable(true)
                                   .column_name("dt")
                                   .column_pos(0)
                                   .build());
    tuple_builder.build(&dtb);

    auto thrift_desc_tbl = dtb.desc_tbl();
    DescriptorTbl* desc_tbl = nullptr;
    auto st = DescriptorTbl::create(ctx.state.obj_pool(), thrift_desc_tbl, &desc_tbl);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ctx.state.set_desc_tbl(desc_tbl);

    tschema.db_id = 1;
    tschema.table_id = 2;
    tschema.version = 0;
    tschema.slot_descs = thrift_desc_tbl.slotDescriptors;
    tschema.tuple_desc = thrift_desc_tbl.tupleDescriptors.front();

    TOlapTableIndexSchema index_schema;
    index_schema.id = 10;
    index_schema.columns = {"dt"};
    index_schema.schema_hash = 123;
    tschema.indexes = {index_schema};
    schema_index_id = index_schema.id;
}

TOlapTablePartition _make_timestamp_ns_partition(int64_t id, int64_t schema_index_id) {
    TOlapTablePartition partition;
    partition.id = id;
    partition.num_buckets = 1;
    partition.__set_is_mutable(true);

    TOlapTableIndexTablets index_tablets;
    index_tablets.index_id = schema_index_id;
    index_tablets.tablets = {id * 100};
    partition.indexes = {index_tablets};
    return partition;
}

std::shared_ptr<ExchangeSinkOperatorX> _create_parent_operator(
        OperatorContext& ctx, const std::shared_ptr<doris::MockRowDescriptor>& row_desc_holder) {
    TDataStreamSink sink;
    sink.dest_node_id = 0;
    sink.output_partition.type = TPartitionType::UNPARTITIONED;

    return std::make_shared<ExchangeSinkOperatorX>(&ctx.state, *row_desc_holder, 0, sink,
                                                   std::vector<TPlanFragmentDestination> {},
                                                   std::vector<TUniqueId> {});
}

std::unique_ptr<TabletSinkHashPartitioner> _create_partitioner(
        OperatorContext& ctx, ExchangeSinkLocalState* local_state, size_t partition_count,
        int64_t txn_id, const TOlapTableSchemaParam& schema,
        const TOlapTablePartitionParam& partition, const TOlapTableLocationParam& location,
        TTupleId tablet_sink_tuple_id) {
    auto partitioner = std::make_unique<TabletSinkHashPartitioner>(
            partition_count, txn_id, schema, partition, location, tablet_sink_tuple_id,
            local_state);
    auto st = partitioner->open(&ctx.state);
    EXPECT_TRUE(st.ok()) << st.to_string();
    return partitioner;
}

TExprNode _make_uuid_literal(const std::string& value) {
    UUIDValueType parsed;
    DORIS_CHECK(UUIDValue::from_string(parsed, value)) << value;
    TExprNode node;
    node.__set_num_children(0);
    node.__set_output_scale(0);
    EXPECT_TRUE(create_texpr_literal_node<TYPE_UUID>(&parsed, &node).ok());
    node.type.__set_is_nullable(false);
    node.__set_is_nullable(false);
    return node;
}

TEST(TabletSinkHashPartitionerTest, PartitionCallbackPolicySurvivesClone) {
    for (bool remote : {false, true}) {
        OperatorContext ctx;
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        sink_test_utils::build_desc_tbl_and_schema(ctx, schema, tuple_id, index_id, false);
        auto row_desc = std::make_shared<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>()}, &ctx.pool);
        auto parent = _create_parent_operator(ctx, row_desc);
        ExchangeSinkLocalState local_state(parent.get(), &ctx.state);
        auto partition = sink_test_utils::build_partition_param(index_id);
        if (remote) {
            // An explicit master marks a remote target even when its address is also local.
            TNetworkAddress master;
            master.__set_hostname("127.0.0.1");
            master.__set_port(9020);
            partition.__set_master_address(master);
        }
        auto partitioner = _create_partitioner(ctx, &local_state, 2, 1, schema, partition,
                                               sink_test_utils::build_location_param(), tuple_id);
        EXPECT_EQ(partitioner->_row_distribution._remote_endpoint, remote);

        std::unique_ptr<PartitionerBase> cloned;
        ASSERT_TRUE(partitioner->clone(&ctx.state, cloned).ok());
        ASSERT_TRUE(cloned->open(&ctx.state).ok());
        auto* tablet_partitioner = assert_cast<TabletSinkHashPartitioner*>(cloned.get());
        EXPECT_EQ(tablet_partitioner->_row_distribution._remote_endpoint, remote);
    }
}

class RemotePartitionFrontend final : public FrontendServiceNull {
public:
    explicit RemotePartitionFrontend(int64_t index_id) : _index_id(index_id) {}

    void createPartition(TCreatePartitionResult& result,
                         const TCreatePartitionRequest& request) override {
        ++calls;
        EXPECT_EQ(request.partitionValues.size(), 1);
        TStatus status;
        status.__set_status_code(TStatusCode::OK);
        result.__set_status(status);
        TOlapTablePartition partition;
        partition.id = 3;
        partition.num_buckets = 1;
        partition.__set_is_mutable(true);
        TOlapTableIndexTablets index;
        index.index_id = _index_id;
        index.tablets = {300};
        partition.indexes = {index};
        partition.__set_start_keys({sink_test_utils::make_int_literal(10)});
        partition.__set_end_keys({sink_test_utils::make_int_literal(20)});
        result.__set_partitions({partition});
        TTabletLocation location;
        location.__set_tablet_id(300);
        location.__set_node_ids({1});
        result.__set_tablets({location});
    }

    std::atomic<int> calls {0};

private:
    int64_t _index_id;
};

TEST(TabletSinkHashPartitionerTest, ExchangeCreatesRemotePartitionWithoutLocalTlsCredentials) {
    auto old_tls = std::exchange(config::enable_tls, false);
    auto old_certificate = std::exchange(config::tls_certificate_path, "");
    auto old_excluded = std::exchange(config::tls_excluded_protocols, "");
    Defer restore_config {[&] {
        config::enable_tls = old_tls;
        config::tls_certificate_path = old_certificate;
        config::tls_excluded_protocols = old_excluded;
    }};
    DNSCache dns;
    auto* env = ExecEnv::GetInstance();
    auto* old_rpc_env = ThriftRpcHelper::get_exec_env();
    ThriftRpcHelper::setup(env);
    Defer restore_rpc_env {[&] { ThriftRpcHelper::setup(old_rpc_env); }};
    auto* old_dns = std::exchange(env->_dns_cache, &dns);
    Defer restore_dns {[&] { env->_dns_cache = old_dns; }};

    OperatorContext ctx;
    TOlapTableSchemaParam schema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, schema, tuple_id, index_id, false);
    auto service = std::make_shared<RemotePartitionFrontend>(index_id);
    ThriftServer server("remote-partition", std::make_shared<FrontendServiceProcessor>(service), 0);
    server.set_server_socket(
            std::make_shared<apache::thrift::transport::TServerSocket>("127.0.0.1", 0));
    ASSERT_TRUE(server.start().ok());
    Defer stop_server {[&] { server.stop_for_testing(); }};

    // External callbacks must not load the local cluster's private TLS identity.
    config::enable_tls = true;
    ClientCache<FrontendServiceClient> internal_cache(2, true);
    ClientCache<FrontendServiceClient> remote_cache(2, false);
    auto* old_internal = std::exchange(env->_frontend_client_cache, &internal_cache);
    auto* old_remote = std::exchange(env->_remote_frontend_client_cache, &remote_cache);
    Defer restore_caches {[&] {
        env->_frontend_client_cache = old_internal;
        env->_remote_frontend_client_cache = old_remote;
    }};

    auto row_desc = std::make_shared<MockRowDescriptor>(
            std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>()}, &ctx.pool);
    auto parent = _create_parent_operator(ctx, row_desc);
    ExchangeSinkLocalState local_state(parent.get(), &ctx.state);
    auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                 schema.slot_descs[0].id);
    TNetworkAddress address;
    address.__set_hostname("127.0.0.1");
    address.__set_port(server._server_socket->getPort());
    partition.__set_master_address(address);
    auto partitioner = _create_partitioner(ctx, &local_state, 2, 1, schema, partition,
                                           sink_test_utils::build_location_param(), tuple_id);
    auto input = ColumnHelper::create_block<DataTypeInt32>({15, 15});
    ASSERT_TRUE(partitioner->do_partitioning(&ctx.state, &input).ok());
    partitioner->mark_last_block();
    Block batched;
    auto status = partitioner->try_cut_in_line(batched);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(service->calls.load(), 1);
    EXPECT_EQ(batched.rows(), 2);
}

TEST(TabletSinkHashPartitionerTest, DoPartitioningSkipsImmutablePartitionAndHashesOthers) {
    OperatorContext ctx;
    constexpr size_t partition_count = 8;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto row_desc_holder = std::make_shared<doris::MockRowDescriptor>(
            std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>()}, &ctx.pool);
    auto parent_op = _create_parent_operator(ctx, row_desc_holder);
    ExchangeSinkLocalState local_state(parent_op.get(), &ctx.state);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    ASSERT_EQ(tpartition.partitions.size(), 2);
    // 1: [0, 10), 2: [20, 1000)
    tpartition.partitions[0].__set_is_mutable(false);
    auto tlocation = sink_test_utils::build_location_param();

    auto partitioner = _create_partitioner(ctx, &local_state, partition_count, txn_id, tschema,
                                           tpartition, tlocation, tablet_sink_tuple_id);

    // 1 -> no partition, 25 -> p1
    auto block = ColumnHelper::create_block<DataTypeInt32>({1, 25});
    auto st = partitioner->do_partitioning(&ctx.state, &block);
    ASSERT_TRUE(st.ok()) << st.to_string();

    const auto& skipped = partitioner->get_skipped();
    ASSERT_EQ(skipped.size(), block.rows());
    EXPECT_TRUE(skipped[0]);
    EXPECT_FALSE(skipped[1]);

    auto channel_ids = partitioner->get_channel_ids();
    ASSERT_EQ(channel_ids.size(), 2);
    EXPECT_EQ(channel_ids[0], partition_count); // skipped partition

    uint32_t tablet_id = 200;
    auto hash = HashUtil::zlib_crc_hash(&tablet_id, sizeof(uint32_t), 0);
    EXPECT_EQ(channel_ids[1], static_cast<uint32_t>(hash % partition_count));
}

TEST(TabletSinkHashPartitionerTest, TryCutInLineCreatesPartitionAndReturnsBatchedBlock) {
    OperatorContext ctx;
    HeartbeatFlags heartbeat_flags;
    auto* env = ExecEnv::GetInstance();
    auto* previous_flags = std::exchange(env->_heartbeat_flags, &heartbeat_flags);
    Defer restore_flags {[&] { env->_heartbeat_flags = previous_flags; }};
    constexpr size_t partition_count = 8;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);
    TSlotId partition_slot_id = tschema.slot_descs[0].id;

    auto row_desc_holder = std::make_shared<doris::MockRowDescriptor>(
            std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>()}, &ctx.pool);
    auto parent_op = _create_parent_operator(ctx, row_desc_holder);
    ExchangeSinkLocalState local_state(parent_op.get(), &ctx.state);

    auto tpartition = sink_test_utils::build_auto_partition_param(
            schema_index_id, tablet_sink_tuple_id, partition_slot_id);
    auto tlocation = sink_test_utils::build_location_param();

    auto partitioner = _create_partitioner(ctx, &local_state, partition_count, txn_id, tschema,
                                           tpartition, tlocation, tablet_sink_tuple_id);

    doris::config::enable_debug_points = true;
    doris::DebugPoints::instance()->clear();

    bool injected = false;
    std::function<void(doris::TCreatePartitionRequest*, doris::TCreatePartitionResult*)> handler =
            [&](doris::TCreatePartitionRequest* req, doris::TCreatePartitionResult* res) {
                injected = true;
                ASSERT_TRUE(req->__isset.partitionValues);
                ASSERT_EQ(req->partitionValues.size(), 1);
                ASSERT_EQ(req->partitionValues[0].size(), 1);
                ASSERT_TRUE(req->partitionValues[0][0].__isset.value);
                EXPECT_EQ(req->partitionValues[0][0].value, "15");

                doris::TStatus tstatus;
                tstatus.__set_status_code(doris::TStatusCode::OK);
                res->__set_status(tstatus);

                doris::TOlapTablePartition new_part;
                new_part.id = 3;
                new_part.num_buckets = 1;
                new_part.__set_is_mutable(true);
                {
                    doris::TOlapTableIndexTablets index_tablets;
                    index_tablets.index_id = schema_index_id;
                    index_tablets.tablets = {300};
                    new_part.indexes = {index_tablets};
                }
                new_part.__set_start_keys({sink_test_utils::make_int_literal(10)});
                new_part.__set_end_keys({sink_test_utils::make_int_literal(20)});
                res->__set_partitions({new_part});

                doris::TTabletLocation new_location;
                new_location.__set_tablet_id(300);
                new_location.__set_node_ids({1});
                res->__set_tablets({new_location});
            };
    doris::DebugPoints::instance()->add_with_callback(
            "VRowDistribution.automatic_create_partition.inject_result", handler);

    {
        auto block = ColumnHelper::create_block<DataTypeInt32>({15, 15});
        auto st = partitioner->do_partitioning(&ctx.state, &block);
        ASSERT_TRUE(st.ok()) << st.to_string();

        // Flush batching data at end-of-stream.
        partitioner->mark_last_block();
        Block batched;
        st = partitioner->try_cut_in_line(batched);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(injected);

        ASSERT_EQ(batched.rows(), 2);
        ASSERT_EQ(batched.columns(), 1);
        const auto& col = batched.get_by_position(0).column;
        ASSERT_EQ(col->size(), 2);
        EXPECT_EQ(assert_cast<const ColumnInt32&>(*col).get_data()[0], 15);
        EXPECT_EQ(assert_cast<const ColumnInt32&>(*col).get_data()[1], 15);
    }

    doris::DebugPoints::instance()->clear();
    doris::config::enable_debug_points = false;
}

TEST(TabletSinkHashPartitionerTest, OlapTabletFinderRoundRobinEveryBatch) {
    OperatorContext ctx;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto schema = std::make_shared<OlapTableSchemaParam>();
    auto st = schema->init(tschema);
    ASSERT_TRUE(st.ok()) << st.to_string();

    auto tpartition =
            sink_test_utils::build_partition_param_with_load_tablet_idx(schema_index_id, 0);
    auto vpartition = std::make_unique<VOlapTablePartitionParam>(schema, tpartition);
    st = vpartition->init();
    ASSERT_TRUE(st.ok()) << st.to_string();

    OlapTabletFinder finder(vpartition.get(),
                            OlapTabletFinder::FindTabletMode::FIND_TABLET_EVERY_BATCH);

    {
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
        std::vector<VOlapTablePartition*> partitions(block.rows(), nullptr);
        std::vector<uint32_t> tablet_index(block.rows(), 0);
        std::vector<bool> skip(block.rows(), false);

        st = finder.find_tablets(&ctx.state, &block, cast_set<int>(block.rows()), partitions,
                                 tablet_index, skip, nullptr);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(tablet_index[0], 0);
        EXPECT_EQ(tablet_index[1], 0);
        EXPECT_EQ(tablet_index[2], 0);
    }

    {
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2});
        std::vector<VOlapTablePartition*> partitions(block.rows(), nullptr);
        std::vector<uint32_t> tablet_index(block.rows(), 0);
        std::vector<bool> skip(block.rows(), false);

        st = finder.find_tablets(&ctx.state, &block, cast_set<int>(block.rows()), partitions,
                                 tablet_index, skip, nullptr);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(tablet_index[0], 1);
        EXPECT_EQ(tablet_index[1], 1);
    }

    {
        auto block = ColumnHelper::create_block<DataTypeInt32>({1});
        std::vector<VOlapTablePartition*> partitions(block.rows(), nullptr);
        std::vector<uint32_t> tablet_index(block.rows(), 0);
        std::vector<bool> skip(block.rows(), false);

        st = finder.find_tablets(&ctx.state, &block, cast_set<int>(block.rows()), partitions,
                                 tablet_index, skip, nullptr);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(tablet_index[0], 0);
    }
}

TEST(TabletSinkHashPartitionerTest, TimeStampNsRangePartitionKey) {
    OperatorContext ctx;

    TOlapTableSchemaParam tschema;
    int64_t schema_index_id = 0;
    _build_timestamp_ns_schema(ctx, tschema, schema_index_id);

    auto schema = std::make_shared<OlapTableSchemaParam>();
    auto st = schema->init(tschema);
    ASSERT_TRUE(st.ok()) << st.to_string();

    TOlapTablePartitionParam partition_param;
    partition_param.db_id = 1;
    partition_param.table_id = 2;
    partition_param.version = 0;
    partition_param.__set_partition_type(TPartitionType::RANGE_PARTITIONED);
    partition_param.__set_partition_columns({"dt"});

    auto before_epoch = _make_timestamp_ns_partition(1, schema_index_id);
    before_epoch.__set_end_keys({_make_timestamp_ns_literal("1970-01-01 00:00:00")});

    auto epoch = _make_timestamp_ns_partition(2, schema_index_id);
    epoch.__set_start_keys({_make_timestamp_ns_literal("1970-01-01 00:00:00")});
    epoch.__set_end_keys({_make_timestamp_ns_literal("1970-01-01 00:00:00.000000002")});

    auto after_epoch = _make_timestamp_ns_partition(3, schema_index_id);
    after_epoch.__set_start_keys({_make_timestamp_ns_literal("1970-01-01 00:00:00.000000002")});
    partition_param.partitions = {epoch, before_epoch, after_epoch};

    VOlapTablePartitionParam partitions(schema, partition_param);
    st = partitions.init();
    ASSERT_TRUE(st.ok()) << st.to_string();

    auto* slot = schema->tuple_desc()->slots().front();
    auto column = slot->get_empty_mutable_column();
    const TimeStampNsValue min_value(std::numeric_limits<int64_t>::min());
    column->insert_data(reinterpret_cast<const char*>(&min_value), 0);
    Block block({{std::move(column), slot->type(), slot->col_name()}});

    VOlapTablePartition* result = nullptr;
    EXPECT_TRUE(partitions.find_partition(&block, 0, result));
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->id, before_epoch.id);
}

TEST(TabletSinkHashPartitionerTest, UuidRangePartitionRejected) {
    OperatorContext ctx;

    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .type(TYPE_UUID)
                                   .nullable(false)
                                   .column_name("u")
                                   .column_pos(1)
                                   .build());
    tuple_builder.build(&dtb);
    auto thrift_desc_tbl = dtb.desc_tbl();
    DescriptorTbl* desc_tbl = nullptr;
    auto st = DescriptorTbl::create(ctx.state.obj_pool(), thrift_desc_tbl, &desc_tbl);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ctx.state.set_desc_tbl(desc_tbl);

    TOlapTableSchemaParam tschema;
    tschema.db_id = 1;
    tschema.table_id = 2;
    tschema.version = 0;
    tschema.slot_descs = thrift_desc_tbl.slotDescriptors;
    tschema.tuple_desc = thrift_desc_tbl.tupleDescriptors[0];
    TOlapTableIndexSchema index_schema;
    index_schema.id = 10;
    index_schema.columns = {"u"};
    index_schema.schema_hash = 123;
    tschema.indexes = {index_schema};

    TOlapTablePartitionParam tpartition;
    tpartition.db_id = 1;
    tpartition.table_id = 2;
    tpartition.version = 0;
    tpartition.__set_partition_type(TPartitionType::RANGE_PARTITIONED);
    tpartition.__set_partition_columns({"u"});
    tpartition.__set_distributed_columns({"u"});

    auto make_partition = [&](int64_t id, int64_t tablet_id, const std::string& start,
                              const std::string* end) {
        TOlapTablePartition partition;
        partition.id = id;
        partition.num_buckets = 1;
        partition.__set_is_mutable(true);
        TOlapTableIndexTablets index_tablets;
        index_tablets.index_id = index_schema.id;
        index_tablets.tablets = {tablet_id};
        partition.indexes = {index_tablets};
        partition.__set_start_keys({_make_uuid_literal(start)});
        if (end != nullptr) {
            partition.__set_end_keys({_make_uuid_literal(*end)});
        }
        return partition;
    };

    const std::string split = "80000000-0000-0000-0000-000000000000";
    tpartition.partitions = {
            make_partition(1, 100, "00000000-0000-0000-0000-000000000000", &split),
            make_partition(2, 200, split, nullptr),
    };

    auto schema = std::make_shared<OlapTableSchemaParam>();
    st = schema->init(tschema);
    ASSERT_TRUE(st.ok()) << st.to_string();
    auto vpartition = std::make_unique<VOlapTablePartitionParam>(schema, tpartition);
    st = vpartition->init();
    ASSERT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("unsupported partition column node type"), std::string::npos);
}
} // anonymous namespace
} // namespace doris
