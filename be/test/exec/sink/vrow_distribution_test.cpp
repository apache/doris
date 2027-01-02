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

#include "exec/sink/vrow_distribution.h"

#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/Partitions_types.h>
#include <gen_cpp/Status_types.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "common/config.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_timestamptz.h"
#include "exec/operator/operator_helper.h"
#include "exec/sink/sink_test_utils.h"
#include "exec/sink/vtablet_block_convertor.h"
#include "exec/sink/vtablet_finder.h"
#include "testutil/column_helper.h"
#include "testutil/datetime_ut_util.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

namespace {

using doris::OperatorContext;

struct VRowDistributionHarness {
    std::shared_ptr<OlapTableSchemaParam> schema;
    std::unique_ptr<VOlapTablePartitionParam> vpartition;
    std::unique_ptr<OlapTableLocationParam> location;
    std::unique_ptr<OlapTabletFinder> tablet_finder;
    std::unique_ptr<OlapTableBlockConvertor> block_convertor;
    VExprContextSPtrs output_expr_ctxs;
    std::unique_ptr<RowDescriptor> output_row_desc;
    VRowDistribution row_distribution;
};

Status _noop_create_partition_callback(void*, TCreatePartitionResult*) {
    return Status::OK();
}

Status _delegated_create_partition_callback(void* caller, TCreatePartitionResult* result) {
    return (*static_cast<std::function<Status(TCreatePartitionResult*)>*>(caller))(result);
}

std::unique_ptr<VRowDistributionHarness> _build_vrow_distribution_harness(
        OperatorContext& ctx, const TOlapTableSchemaParam& tschema,
        const TOlapTablePartitionParam& tpartition, const TOlapTableLocationParam& tlocation,
        TTupleId tablet_sink_tuple_id, int64_t txn_id,
        CreatePartitionCallback create_partition_callback = &_noop_create_partition_callback,
        void* caller = nullptr) {
    auto h = std::make_unique<VRowDistributionHarness>();

    h->schema = std::make_shared<OlapTableSchemaParam>();
    auto st = h->schema->init(tschema);
    EXPECT_TRUE(st.ok()) << st.to_string();

    h->vpartition = std::make_unique<VOlapTablePartitionParam>(h->schema, tpartition);
    st = h->vpartition->init();
    EXPECT_TRUE(st.ok()) << st.to_string();

    h->location = std::make_unique<OlapTableLocationParam>(tlocation);
    h->tablet_finder = std::make_unique<OlapTabletFinder>(
            h->vpartition.get(), OlapTabletFinder::FindTabletMode::FIND_TABLET_EVERY_ROW);
    h->block_convertor = std::make_unique<OlapTableBlockConvertor>(h->schema->tuple_desc());

    h->output_row_desc = std::make_unique<RowDescriptor>(
            ctx.state.desc_tbl(), std::vector<TTupleId> {tablet_sink_tuple_id});

    VRowDistribution::VRowDistributionContext rctx;
    rctx.state = &ctx.state;
    rctx.block_convertor = h->block_convertor.get();
    rctx.tablet_finder = h->tablet_finder.get();
    rctx.vpartition = h->vpartition.get();
    rctx.add_partition_request_timer = nullptr;
    rctx.txn_id = txn_id;
    rctx.pool = &ctx.pool;
    rctx.location = h->location.get();
    rctx.vec_output_expr_ctxs = &h->output_expr_ctxs;
    rctx.schema = h->schema;
    rctx.caller = caller;
    rctx.create_partition_callback = create_partition_callback;
    h->row_distribution.init(rctx);

    st = h->row_distribution.open(h->output_row_desc.get());
    EXPECT_TRUE(st.ok()) << st.to_string();

    return h;
}

void _build_timestamp_tz_schema(OperatorContext& ctx, TOlapTableSchemaParam& schema,
                                TTupleId& tuple_id, int64_t& index_id, bool nullable = false) {
    auto type = DataTypeTimeStampTz(6).to_thrift();
    TDescriptorTableBuilder builder;
    TTupleDescriptorBuilder tuple;
    tuple.add_slot(TSlotDescriptorBuilder()
                           .set_slotType(type)
                           .nullable(nullable)
                           .column_name("c1")
                           .column_pos(1)
                           .build());
    tuple.build(&builder);
    auto descriptors = builder.desc_tbl();
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(ctx.state.obj_pool(), descriptors, &desc_tbl).ok());
    ctx.state.set_desc_tbl(desc_tbl);
    schema.db_id = 1;
    schema.table_id = 2;
    schema.version = 0;
    schema.slot_descs = descriptors.slotDescriptors;
    schema.tuple_desc = descriptors.tupleDescriptors[0];
    TOlapTableIndexSchema index;
    index.id = 10;
    index.columns = {"c1"};
    index.schema_hash = 123;
    schema.indexes = {index};
    tuple_id = schema.tuple_desc.id;
    index_id = index.id;
}

TExpr _timestamp_tz_partition_expr(TSlotId slot_id, TTupleId tuple_id, bool range,
                                   bool nullable = false) {
    const auto type = DataTypeTimeStampTz(6).to_thrift();
    auto expr = sink_test_utils::make_slot_ref_expr(slot_id, tuple_id);
    expr.nodes[0].__set_type(type);
    expr.nodes[0].__set_is_nullable(nullable);
    if (range) {
        auto unit_type = create_type_desc(PrimitiveType::TYPE_STRING);
        TFunctionName name;
        name.__set_function_name("date_trunc");
        TFunction function;
        function.__set_name(name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        function.__set_arg_types({type, unit_type});
        function.__set_ret_type(type);
        function.__set_has_var_args(false);
        TExprNode call;
        call.__set_node_type(TExprNodeType::FUNCTION_CALL);
        call.__set_type(type);
        call.__set_fn(function);
        call.__set_num_children(2);
        call.__set_is_nullable(nullable);
        expr.nodes.insert(expr.nodes.begin(), call);
        TExprNode unit;
        unit.__set_node_type(TExprNodeType::STRING_LITERAL);
        unit.__set_type(unit_type);
        unit.__set_num_children(0);
        unit.__set_is_nullable(false);
        TStringLiteral literal;
        literal.__set_value("day");
        unit.__set_string_literal(literal);
        expr.nodes.push_back(unit);
    }
    return expr;
}

Block _timestamp_tz_block(std::initializer_list<TimestampTzValue> values) {
    auto column = ColumnTimeStampTz::create();
    for (auto value : values) {
        column->insert_value(value);
    }
    return Block({{std::move(column), std::make_shared<DataTypeTimeStampTz>(6), "c1"}});
}

TEST(VRowDistributionTest, TimestampTzAutomaticRequestsUseUtc) {
    for (const auto* zone : {"UTC", "Asia/Shanghai", "Asia/Kathmandu"}) {
        for (bool range : {false, true}) {
            for (bool remote : {false, true}) {
                SCOPED_TRACE(zone);
                SCOPED_TRACE(range);
                SCOPED_TRACE(remote);
                OperatorContext ctx;
                ctx.state.set_timezone(zone);
                // The test RuntimeState initializes the version without its Thrift isset bit.
                ctx.state._query_options.__set_be_exec_version(
                        ctx.state._query_options.be_exec_version);
                TOlapTableSchemaParam schema;
                TTupleId tuple_id = 0;
                int64_t index_id = 0;
                _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
                auto partition = sink_test_utils::build_auto_partition_param(
                        index_id, tuple_id, schema.slot_descs[0].id);
                partition.__set_partition_type(range ? TPartitionType::RANGE_PARTITIONED
                                                     : TPartitionType::LIST_PARTITIONED);
                partition.partitions.clear();
                partition.__set_partition_function_exprs(
                        {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, range)});
                if (remote) {
                    TNetworkAddress address;
                    address.__set_hostname("remote-master");
                    address.__set_port(9020);
                    partition.__set_master_address(address);
                }
                auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                                          sink_test_utils::build_location_param(),
                                                          tuple_id, 1);
                auto input = _timestamp_tz_block({make_timestamptz(2024, 1, 4, 1, 0, 0, 123456),
                                                  make_timestamptz(2024, 1, 4, 1, 0, 0, 123456)});
                std::shared_ptr<Block> converted;
                std::vector<RowPartTabletIds> rows;
                int64_t count = input.rows();
                auto status = h->row_distribution.generate_rows_distribution(input, converted, rows,
                                                                             count);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 1);
                EXPECT_EQ(h->row_distribution._partitions_need_create[0][0].value,
                          range ? "2024-01-04 00:00:00.000000+00:00"
                                : "2024-01-04 01:00:00.123456+00:00");
            }
        }
    }
}

TEST(VRowDistributionTest, TimestampTzExplicitRangesUseOriginalInstant) {
    OperatorContext ctx;
    ctx.state.set_timezone("Asia/Shanghai");
    ctx.state._query_options.__set_be_exec_version(ctx.state._query_options.be_exec_version);
    TOlapTableSchemaParam schema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
    _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
    auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                 schema.slot_descs[0].id);
    partition.__set_partition_function_exprs(
            {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true)});
    const auto bound = [](const char* value) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::DATE_LITERAL);
        node.__set_type(DataTypeTimeStampTz(6).to_thrift());
        TDateLiteral literal;
        literal.__set_value(value);
        node.__set_date_literal(literal);
        return node;
    };
    partition.partitions[0].__set_start_keys({bound("2024-01-03 16:00:00+00:00")});
    partition.partitions[0].__set_end_keys({bound("2024-01-04 16:00:00+00:00")});
    partition.partitions[1].__set_start_keys({bound("2024-01-04 16:00:00+00:00")});
    partition.partitions[1].__set_end_keys({bound("2024-01-05 16:00:00+00:00")});
    auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                              sink_test_utils::build_location_param(), tuple_id, 1);

    // Two adjacent explicit ranges and one row are sufficient: 20:00Z belongs to partition 2,
    // but its UTC day floor (00:00Z) belongs to partition 1. The old +08:00 day floor (16:00Z)
    // happened to select partition 2. UTC boundary generation must not change the row's owner.
    // Exercise the real expression and tablet finder, and check the physical destination,
    // the unchanged timestamp, and that reusing a range does not request another partition.
    auto input = _timestamp_tz_block({make_timestamptz(2024, 1, 4, 20, 0, 0, 0)});
    std::shared_ptr<Block> converted;
    std::vector<RowPartTabletIds> rows;
    int64_t count = input.rows();
    auto status = h->row_distribution.generate_rows_distribution(input, converted, rows, count);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows.size(), 1);
    ASSERT_EQ(rows[0].row_ids.size(), 1);
    EXPECT_EQ(rows[0].row_ids[0], 0);
    EXPECT_EQ(rows[0].partition_ids[0], 2);
    EXPECT_EQ(rows[0].tablet_ids[0], 200);
    EXPECT_EQ(converted->get_by_position(0).column->get_data_at(0),
              input.get_by_position(0).column->get_data_at(0));
    EXPECT_TRUE(h->row_distribution._partitions_need_create.empty());
}

TEST(VRowDistributionTest, GenerateRowsDistributionNonAutoPartitionBasic) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    auto tlocation = sink_test_utils::build_location_param();

    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                              tablet_sink_tuple_id, txn_id);

    auto input_block = ColumnHelper::create_block<DataTypeInt32>({1, 25});
    std::shared_ptr<Block> converted_block;
    std::vector<RowPartTabletIds> row_part_tablet_ids;
    int64_t rows_stat_val = input_block.rows();
    auto st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                             row_part_tablet_ids, rows_stat_val);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_NE(converted_block, nullptr);

    ASSERT_EQ(row_part_tablet_ids.size(), 1);
    ASSERT_EQ(row_part_tablet_ids[0].row_ids.size(), 2);
    EXPECT_EQ(row_part_tablet_ids[0].row_ids[0], 0);
    EXPECT_EQ(row_part_tablet_ids[0].row_ids[1], 1);
    EXPECT_EQ(row_part_tablet_ids[0].partition_ids[0], 1);
    EXPECT_EQ(row_part_tablet_ids[0].partition_ids[1], 2);
}

TEST(VRowDistributionTest, GenerateRowsDistributionSkipsImmutablePartition) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    ASSERT_EQ(tpartition.partitions.size(), 2);
    tpartition.partitions[0].__set_is_mutable(false);
    auto tlocation = sink_test_utils::build_location_param();

    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                              tablet_sink_tuple_id, txn_id);

    auto input_block = ColumnHelper::create_block<DataTypeInt32>({1});
    std::shared_ptr<Block> converted_block;
    std::vector<RowPartTabletIds> row_part_tablet_ids;
    int64_t rows_stat_val = input_block.rows();
    auto st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                             row_part_tablet_ids, rows_stat_val);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_EQ(row_part_tablet_ids.size(), 1);
    EXPECT_TRUE(row_part_tablet_ids[0].row_ids.empty());

    auto skipped = h->row_distribution.get_skipped();
    ASSERT_EQ(skipped.size(), 1);
    EXPECT_TRUE(skipped[0]);
}

TEST(VRowDistributionTest, GenerateRowsDistributionWhereClauseConstFalseFiltersAllRows) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    auto tlocation = sink_test_utils::build_location_param();

    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                              tablet_sink_tuple_id, txn_id);

    TExpr texpr;
    texpr.nodes.emplace_back(sink_test_utils::make_bool_literal(false));
    VExprContextSPtr where_ctx;
    auto st = VExpr::create_expr_tree(texpr, where_ctx);
    ASSERT_TRUE(st.ok()) << st.to_string();
    st = where_ctx->prepare(&ctx.state, *h->output_row_desc);
    ASSERT_TRUE(st.ok()) << st.to_string();
    st = where_ctx->open(&ctx.state);
    ASSERT_TRUE(st.ok()) << st.to_string();
    h->schema->indexes()[0]->where_clause = where_ctx;

    auto input_block = ColumnHelper::create_block<DataTypeInt32>({1, 25});
    std::shared_ptr<Block> converted_block;
    std::vector<RowPartTabletIds> row_part_tablet_ids;
    int64_t rows_stat_val = input_block.rows();
    st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                        row_part_tablet_ids, rows_stat_val);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(row_part_tablet_ids.size(), 1);
    EXPECT_TRUE(row_part_tablet_ids[0].row_ids.empty());
    EXPECT_TRUE(row_part_tablet_ids[0].partition_ids.empty());
    EXPECT_TRUE(row_part_tablet_ids[0].tablet_ids.empty());
}

TEST(VRowDistributionTest, GenerateRowsDistributionWhereClauseUInt8ColumnFiltersSomeRows) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    auto tlocation = sink_test_utils::build_location_param();

    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                              tablet_sink_tuple_id, txn_id);

    auto check = [&](const ColumnPtr& filter_col, const DataTypePtr& type) {
        auto where_ctx = VExprContext::create_shared(std::make_shared<MockSlotRef>(1, type));
        auto st = where_ctx->prepare(&ctx.state, *h->output_row_desc);
        ASSERT_TRUE(st.ok()) << st.to_string();
        st = where_ctx->open(&ctx.state);
        ASSERT_TRUE(st.ok()) << st.to_string();
        h->schema->indexes()[0]->where_clause = where_ctx;

        auto input_block = ColumnHelper::create_block<DataTypeInt32>({1, 25, 2});
        input_block.insert({filter_col, type, "f"});

        std::shared_ptr<Block> converted_block;
        std::vector<RowPartTabletIds> row_part_tablet_ids;
        int64_t rows_stat_val = input_block.rows();
        st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                            row_part_tablet_ids, rows_stat_val);
        ASSERT_TRUE(st.ok()) << st.to_string();

        ASSERT_EQ(row_part_tablet_ids.size(), 1);
        const auto& ids = row_part_tablet_ids[0];
        ASSERT_EQ(ids.row_ids.size(), 2);
        EXPECT_EQ(ids.row_ids[0], 0);
        EXPECT_EQ(ids.row_ids[1], 2);
        EXPECT_EQ(ids.partition_ids.size(), 2);
        EXPECT_EQ(ids.tablet_ids.size(), 2);
    };
    auto type = std::make_shared<DataTypeUInt8>();
    check(ColumnHelper::create_column<DataTypeUInt8>({1, 0, 1}), type);
    check(ColumnHelper::create_nullable_column<DataTypeUInt8>({1, 1, 1}, {0, 1, 0}),
          make_nullable(type));
}

TEST(VRowDistributionTest, AutoPartitionMissingValuesBatchingDedupAndCreatePartition) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    TSlotId partition_slot_id = tschema.slot_descs[0].id;
    auto tpartition = sink_test_utils::build_auto_partition_param(
            schema_index_id, tablet_sink_tuple_id, partition_slot_id);
    auto tlocation = sink_test_utils::build_location_param();

    VRowDistributionHarness* harness = nullptr;
    bool create_callback_called = false;
    std::function<Status(TCreatePartitionResult*)> create_callback =
            [&](TCreatePartitionResult* result) {
                create_callback_called = true;
                EXPECT_EQ(result->partitions.size(), 1);

                auto new_partition_block = ColumnHelper::create_block<DataTypeInt32>({15});
                VOlapTablePartition* new_part = nullptr;
                harness->vpartition->find_partition(&new_partition_block, 0, new_part);
                if (new_part == nullptr) {
                    return Status::InternalError("new partition is not found");
                }
                EXPECT_EQ(new_part->id, 3);
                return Status::OK();
            };

    auto h = _build_vrow_distribution_harness(
            ctx, tschema, tpartition, tlocation, tablet_sink_tuple_id, txn_id,
            &_delegated_create_partition_callback, &create_callback);
    harness = h.get();

    auto input_block = ColumnHelper::create_block<DataTypeInt32>({15, 15});
    std::shared_ptr<Block> converted_block;
    std::vector<RowPartTabletIds> row_part_tablet_ids;
    int64_t rows_stat_val = input_block.rows();
    auto st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                             row_part_tablet_ids, rows_stat_val);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_TRUE(h->row_distribution._batching_block);
    EXPECT_EQ(h->row_distribution._batching_block->rows(), 2);

    h->row_distribution._deal_batched = true;
    EXPECT_TRUE(h->row_distribution.need_deal_batching());

    doris::test::set_config(doris::config::enable_debug_points, true);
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

    st = h->row_distribution.automatic_create_partition();
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(injected);
    EXPECT_TRUE(create_callback_called);

    auto check_block = ColumnHelper::create_block<DataTypeInt32>({15});
    std::vector<VOlapTablePartition*> parts(1, nullptr);
    h->vpartition->find_partition(&check_block, 0, parts[0]);
    ASSERT_NE(parts[0], nullptr);
    EXPECT_EQ(parts[0]->id, 3);

    h->row_distribution.clear_batching_stats();
    EXPECT_FALSE(h->row_distribution.need_deal_batching());

    doris::DebugPoints::instance()->clear();
}

// A partition function over constant arguments may return a const column, e.g. date_trunc over a single
// NULL row of a nullable AUTO RANGE PARTITION column. Finding its partition compares that column with the
// full columns of the partition keys, so it must be expanded first.
TEST(VRowDistributionTest, AutoPartitionConstPartitionFunctionResult) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    tpartition.__set_enable_automatic_partition(true);
    TExpr const_function;
    const_function.nodes = {sink_test_utils::make_int_literal(25)};
    tpartition.__set_partition_function_exprs({const_function});
    auto tlocation = sink_test_utils::build_location_param();

    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                              tablet_sink_tuple_id, txn_id);

    auto input_block = ColumnHelper::create_block<DataTypeInt32>({1, 2});
    std::shared_ptr<Block> converted_block;
    std::vector<RowPartTabletIds> row_part_tablet_ids;
    int64_t rows_stat_val = input_block.rows();
    auto st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                             row_part_tablet_ids, rows_stat_val);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // both rows route by the function's value 25 into partition 2 = [20, 1000), none waits for a new one
    ASSERT_EQ(row_part_tablet_ids.size(), 1);
    ASSERT_EQ(row_part_tablet_ids[0].row_ids.size(), 2);
    EXPECT_EQ(row_part_tablet_ids[0].partition_ids[0], 2);
    EXPECT_EQ(row_part_tablet_ids[0].partition_ids[1], 2);
    EXPECT_EQ(row_part_tablet_ids[0].tablet_ids[0], 200);
    EXPECT_EQ(row_part_tablet_ids[0].tablet_ids[1], 200);
    ASSERT_TRUE(h->row_distribution._batching_block);
    EXPECT_EQ(h->row_distribution._batching_block->rows(), 0);
}

TEST(VRowDistributionTest, ReplaceOverwritingPartitionInjectedRequestDedupAndReplace) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    tpartition.__set_enable_auto_detect_overwrite(true);
    tpartition.__set_overwrite_group_id(123);
    auto tlocation = sink_test_utils::build_location_param();

    VRowDistributionHarness* harness = nullptr;
    bool create_callback_called = false;
    std::function<Status(TCreatePartitionResult*)> create_callback =
            [&](TCreatePartitionResult* result) {
                create_callback_called = true;
                EXPECT_EQ(result->partitions.size(), 2);

                auto old_partition_block = ColumnHelper::create_block<DataTypeInt32>({1});
                VOlapTablePartition* new_part = nullptr;
                harness->vpartition->find_partition(&old_partition_block, 0, new_part);
                if (new_part == nullptr) {
                    return Status::InternalError("new partition is not found");
                }
                EXPECT_EQ(new_part->id, 11);

                auto another_old_partition_block = ColumnHelper::create_block<DataTypeInt32>({25});
                VOlapTablePartition* another_new_part = nullptr;
                harness->vpartition->find_partition(&another_old_partition_block, 0,
                                                    another_new_part);
                if (another_new_part == nullptr) {
                    return Status::InternalError("another new partition is not found");
                }
                EXPECT_EQ(another_new_part->id, 12);
                return Status::OK();
            };

    auto h = _build_vrow_distribution_harness(
            ctx, tschema, tpartition, tlocation, tablet_sink_tuple_id, txn_id,
            &_delegated_create_partition_callback, &create_callback);
    harness = h.get();

    doris::test::set_config(doris::config::enable_debug_points, true);
    doris::DebugPoints::instance()->clear();

    int injected_times = 0;
    std::function<void(doris::TReplacePartitionRequest*, doris::TReplacePartitionResult*)> handler =
            [&](doris::TReplacePartitionRequest* req, doris::TReplacePartitionResult* res) {
                injected_times++;
                ASSERT_TRUE(req->__isset.partition_ids);
                ASSERT_EQ(req->partition_ids.size(), 2);
                EXPECT_EQ(req->partition_ids[0], 1);
                EXPECT_EQ(req->partition_ids[1], 2);
                ASSERT_TRUE(req->__isset.overwrite_group_id);
                EXPECT_EQ(req->overwrite_group_id, 123);

                doris::TStatus tstatus;
                tstatus.__set_status_code(doris::TStatusCode::OK);
                res->__set_status(tstatus);

                doris::TOlapTablePartition new_p1;
                new_p1.id = 11;
                new_p1.num_buckets = 1;
                new_p1.__set_is_mutable(true);
                {
                    doris::TOlapTableIndexTablets index_tablets;
                    index_tablets.index_id = schema_index_id;
                    index_tablets.tablets = {1100};
                    new_p1.indexes = {index_tablets};
                }

                doris::TOlapTablePartition new_p2;
                new_p2.id = 12;
                new_p2.num_buckets = 1;
                new_p2.__set_is_mutable(true);
                {
                    doris::TOlapTableIndexTablets index_tablets;
                    index_tablets.index_id = schema_index_id;
                    index_tablets.tablets = {1200};
                    new_p2.indexes = {index_tablets};
                }

                res->__set_partitions({new_p1, new_p2});

                doris::TTabletLocation loc1;
                loc1.__set_tablet_id(1100);
                loc1.__set_node_ids({1});
                doris::TTabletLocation loc2;
                loc2.__set_tablet_id(1200);
                loc2.__set_node_ids({1});
                res->__set_tablets({loc1, loc2});
            };
    doris::DebugPoints::instance()->add_with_callback(
            "VRowDistribution.replace_overwriting_partition.inject_result", handler);

    Status st;
    {
        auto input_block = ColumnHelper::create_block<DataTypeInt32>({1, 25});
        std::shared_ptr<Block> converted_block;
        std::vector<RowPartTabletIds> row_part_tablet_ids;
        int64_t rows_stat_val = input_block.rows();
        st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                            row_part_tablet_ids, rows_stat_val);
        EXPECT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(injected_times, 1);
        EXPECT_TRUE(create_callback_called);

        ASSERT_EQ(row_part_tablet_ids.size(), 1);
        ASSERT_EQ(row_part_tablet_ids[0].partition_ids.size(), 2);
        EXPECT_EQ(row_part_tablet_ids[0].partition_ids[0], 11);
        EXPECT_EQ(row_part_tablet_ids[0].partition_ids[1], 12);
        ASSERT_EQ(row_part_tablet_ids[0].tablet_ids.size(), 2);
        EXPECT_EQ(row_part_tablet_ids[0].tablet_ids[0], 1100);
        EXPECT_EQ(row_part_tablet_ids[0].tablet_ids[1], 1200);
    }

    {
        auto input_block = ColumnHelper::create_block<DataTypeInt32>({1});
        std::shared_ptr<Block> converted_block;
        std::vector<RowPartTabletIds> row_part_tablet_ids;
        int64_t rows_stat_val = input_block.rows();
        st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                            row_part_tablet_ids, rows_stat_val);
        EXPECT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(injected_times, 1);
    }

    doris::DebugPoints::instance()->clear();
}

Block _vrow_dist_nullable_int32_block(std::initializer_list<int32_t> values,
                                      std::initializer_list<UInt8> null_flags) {
    auto nested = ColumnInt32::create();
    for (int32_t v : values) {
        nested->insert_value(v);
    }
    auto null_map = ColumnUInt8::create();
    for (UInt8 flag : null_flags) {
        null_map->insert_value(flag);
    }
    auto col = ColumnNullable::create(std::move(nested), std::move(null_map));
    return Block({{std::move(col), make_nullable(std::make_shared<DataTypeInt32>()), "c1"}});
}

TEST(VRowDistributionTest, AutoPartitionSkipsFilteredRows) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    TSlotId partition_slot_id = tschema.slot_descs[0].id;
    auto tpartition = sink_test_utils::build_auto_partition_param(
            schema_index_id, tablet_sink_tuple_id, partition_slot_id);
    auto tlocation = sink_test_utils::build_location_param();

    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                              tablet_sink_tuple_id, txn_id);

    // Row 1 is NULL for NOT NULL column c1; its nested payload 15 does not match p1 [0, 10)
    // or p2 [20, 1000). It must be filtered without requesting auto-partition creation or batching.
    {
        auto input_block = _vrow_dist_nullable_int32_block({1, 15, 25}, {0, 1, 0});
        std::shared_ptr<Block> converted_block;
        std::vector<RowPartTabletIds> row_part_tablet_ids;
        int64_t rows_stat_val = input_block.rows();
        auto st = h->row_distribution.generate_rows_distribution(
                input_block, converted_block, row_part_tablet_ids, rows_stat_val);
        ASSERT_TRUE(st.ok()) << st.to_string();

        EXPECT_EQ(h->block_convertor->num_filtered_rows(), 1);
        EXPECT_EQ(h->tablet_finder->num_filtered_rows(), 0);
        EXPECT_TRUE(h->row_distribution._partitions_need_create.empty());
        ASSERT_TRUE(h->row_distribution._batching_block);
        EXPECT_EQ(h->row_distribution._batching_block->rows(), 0);
        EXPECT_EQ(rows_stat_val, 3);

        ASSERT_EQ(row_part_tablet_ids.size(), 1);
        ASSERT_EQ(row_part_tablet_ids[0].row_ids.size(), 2);
        EXPECT_EQ(row_part_tablet_ids[0].row_ids[0], 0);
        EXPECT_EQ(row_part_tablet_ids[0].row_ids[1], 2);
        EXPECT_EQ(row_part_tablet_ids[0].partition_ids[0], 1);
        EXPECT_EQ(row_part_tablet_ids[0].partition_ids[1], 2);

        auto skipped = h->row_distribution.get_skipped();
        ASSERT_EQ(skipped.size(), 3);
        EXPECT_FALSE(skipped[0]);
        EXPECT_TRUE(skipped[1]);
        EXPECT_FALSE(skipped[2]);
    }

    // Mix a valid missing-partition row (12) with a filtered NULL row (15): only the valid row
    // should be batched and request a new partition.
    {
        auto input_block = _vrow_dist_nullable_int32_block({12, 15}, {0, 1});
        std::shared_ptr<Block> converted_block;
        std::vector<RowPartTabletIds> row_part_tablet_ids;
        int64_t rows_stat_val = input_block.rows();
        auto st = h->row_distribution.generate_rows_distribution(
                input_block, converted_block, row_part_tablet_ids, rows_stat_val);
        ASSERT_TRUE(st.ok()) << st.to_string();

        EXPECT_EQ(h->block_convertor->num_filtered_rows(), 2);
        EXPECT_EQ(h->tablet_finder->num_filtered_rows(), 0);
        ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 1);
        ASSERT_EQ(h->row_distribution._partitions_need_create[0].size(), 1);
        EXPECT_EQ(h->row_distribution._partitions_need_create[0][0].value, "12");
        ASSERT_TRUE(h->row_distribution._batching_block);
        EXPECT_EQ(h->row_distribution._batching_block->rows(), 1);
        EXPECT_EQ(rows_stat_val, 1);

        ASSERT_EQ(row_part_tablet_ids.size(), 1);
        EXPECT_TRUE(row_part_tablet_ids[0].row_ids.empty());
    }
}

TEST(VRowDistributionTest, NonAutoPartitionSkipsFilteredRowsBeforeTabletLookup) {
    OperatorContext ctx;
    constexpr int64_t txn_id = 1;

    TOlapTableSchemaParam tschema;
    TTupleId tablet_sink_tuple_id = 0;
    int64_t schema_index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id, schema_index_id,
                                               false);

    auto tpartition = sink_test_utils::build_partition_param(schema_index_id);
    auto tlocation = sink_test_utils::build_location_param();

    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                              tablet_sink_tuple_id, txn_id);

    auto input_block = _vrow_dist_nullable_int32_block({1, 15, 25}, {0, 1, 0});
    std::shared_ptr<Block> converted_block;
    std::vector<RowPartTabletIds> row_part_tablet_ids;
    int64_t rows_stat_val = input_block.rows();
    auto st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                             row_part_tablet_ids, rows_stat_val);
    ASSERT_TRUE(st.ok()) << st.to_string();

    EXPECT_EQ(h->block_convertor->num_filtered_rows(), 1);
    EXPECT_EQ(h->tablet_finder->num_filtered_rows(), 0);

    ASSERT_EQ(row_part_tablet_ids.size(), 1);
    ASSERT_EQ(row_part_tablet_ids[0].row_ids.size(), 2);
    EXPECT_EQ(row_part_tablet_ids[0].row_ids[0], 0);
    EXPECT_EQ(row_part_tablet_ids[0].row_ids[1], 2);
    EXPECT_EQ(row_part_tablet_ids[0].partition_ids[0], 1);
    EXPECT_EQ(row_part_tablet_ids[0].partition_ids[1], 2);

    auto skipped = h->row_distribution.get_skipped();
    ASSERT_EQ(skipped.size(), 3);
    EXPECT_FALSE(skipped[0]);
    EXPECT_TRUE(skipped[1]);
    EXPECT_FALSE(skipped[2]);
}

TEST(VRowDistributionTest, AutoDetectOverwriteSkipsFilteredRows) {
    for (bool allow_auto_create : {false, true}) {
        SCOPED_TRACE(allow_auto_create);
        OperatorContext ctx;
        ctx.state._query_options.__set_enable_auto_create_when_overwrite(allow_auto_create);
        constexpr int64_t txn_id = 1;

        TOlapTableSchemaParam tschema;
        TTupleId tablet_sink_tuple_id = 0;
        int64_t schema_index_id = 0;
        sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tablet_sink_tuple_id,
                                                   schema_index_id, false);

        TSlotId partition_slot_id = tschema.slot_descs[0].id;
        auto tpartition =
                allow_auto_create
                        ? sink_test_utils::build_auto_partition_param(
                                  schema_index_id, tablet_sink_tuple_id, partition_slot_id)
                        : sink_test_utils::build_partition_param(schema_index_id);
        tpartition.__set_enable_auto_detect_overwrite(true);
        tpartition.__set_overwrite_group_id(123);
        auto tlocation = sink_test_utils::build_location_param();

        auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition, tlocation,
                                                  tablet_sink_tuple_id, txn_id);

        const std::string dp_name = "VRowDistribution.replace_overwriting_partition.inject_result";
        doris::test::set_config(doris::config::enable_debug_points, true);
        auto prev_dp = doris::DebugPoints::instance()->get_debug_point(dp_name);
        Defer restore_debug_point {[dp_name, prev_dp]() {
            if (prev_dp) {
                doris::DebugPoints::instance()->add(dp_name, prev_dp);
            } else {
                doris::DebugPoints::instance()->remove(dp_name);
            }
        }};

        int injected_times = 0;
        std::function<void(doris::TReplacePartitionRequest*, doris::TReplacePartitionResult*)>
                handler = [&](doris::TReplacePartitionRequest* req,
                              doris::TReplacePartitionResult* res) {
                    injected_times++;
                    doris::TStatus err_status;
                    err_status.__set_status_code(doris::TStatusCode::INTERNAL_ERROR);
                    err_status.__set_error_msgs({"unexpected replace partition request"});
                    res->__set_status(err_status);

                    // Only partition 1 (valid row 0) must be replaced; filtered row 2 (payload 25)
                    // must not trigger replacing partition 2.
                    ASSERT_TRUE(req->__isset.partition_ids);
                    ASSERT_EQ(req->partition_ids.size(), 1);
                    EXPECT_EQ(req->partition_ids[0], 1);

                    doris::TOlapTablePartition new_p1;
                    new_p1.id = 11;
                    new_p1.num_buckets = 1;
                    new_p1.__set_is_mutable(true);
                    {
                        doris::TOlapTableIndexTablets index_tablets;
                        index_tablets.index_id = schema_index_id;
                        index_tablets.tablets = {1100};
                        new_p1.indexes = {index_tablets};
                    }
                    res->__set_partitions({new_p1});

                    doris::TTabletLocation loc1;
                    loc1.__set_tablet_id(1100);
                    loc1.__set_node_ids({1});
                    res->__set_tablets({loc1});

                    doris::TStatus ok_status;
                    ok_status.__set_status_code(doris::TStatusCode::OK);
                    res->__set_status(ok_status);
                };
        doris::DebugPoints::instance()->add_with_callback(dp_name, handler);

        // Row 0 valid (p1), row 1 filtered NULL (payload 15, no partition),
        // row 2 filtered NULL (payload 25, matches p2).
        auto input_block = _vrow_dist_nullable_int32_block({1, 15, 25}, {0, 1, 1});
        std::shared_ptr<Block> converted_block;
        std::vector<RowPartTabletIds> row_part_tablet_ids;
        int64_t rows_stat_val = input_block.rows();
        auto st = h->row_distribution.generate_rows_distribution(
                input_block, converted_block, row_part_tablet_ids, rows_stat_val);
        EXPECT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(injected_times, 1);
        EXPECT_EQ(h->block_convertor->num_filtered_rows(), 2);
        EXPECT_EQ(h->tablet_finder->num_filtered_rows(), 0);
        EXPECT_TRUE(h->row_distribution._partitions_need_create.empty());
        ASSERT_TRUE(h->row_distribution._batching_block);
        EXPECT_EQ(h->row_distribution._batching_block->rows(), 0);

        ASSERT_EQ(row_part_tablet_ids.size(), 1);
        ASSERT_EQ(row_part_tablet_ids[0].row_ids.size(), 1);
        EXPECT_EQ(row_part_tablet_ids[0].row_ids[0], 0);
        EXPECT_EQ(row_part_tablet_ids[0].partition_ids[0], 11);
        EXPECT_EQ(row_part_tablet_ids[0].tablet_ids[0], 1100);

        // A valid (non-filtered) row with no origin partition must still fail when auto-create
        // on overwrite is disabled.
        if (!allow_auto_create) {
            auto missing_valid_block = _vrow_dist_nullable_int32_block({15}, {0});
            std::shared_ptr<Block> missing_converted;
            std::vector<RowPartTabletIds> missing_rows;
            int64_t missing_count = missing_valid_block.rows();
            auto missing_st = h->row_distribution.generate_rows_distribution(
                    missing_valid_block, missing_converted, missing_rows, missing_count);
            EXPECT_FALSE(missing_st.ok());
            EXPECT_TRUE(missing_st.is<ErrorCode::INVALID_ARGUMENT>()) << missing_st.to_string();
        }
    }
}

} // namespace

} // namespace doris
