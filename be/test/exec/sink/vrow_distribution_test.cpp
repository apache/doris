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

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_timestamptz.h"
#include "exec/operator/operator_helper.h"
#include "exec/sink/sink_test_utils.h"
#include "exec/sink/vtablet_block_convertor.h"
#include "exec/sink/vtablet_finder.h"
#include "runtime/exec_env.h"
#include "testutil/column_helper.h"
#include "testutil/datetime_ut_util.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

namespace {

using doris::OperatorContext;

class CountingPartitionExpr final : public VExpr {
public:
    CountingPartitionExpr(VExprSPtr delegate, size_t& evaluated_rows)
            : VExpr(*delegate), _delegate(std::move(delegate)), _evaluated_rows(evaluated_rows) {}

    const std::string& expr_name() const override { return _delegate->expr_name(); }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result) const override {
        _evaluated_rows += count;
        return _delegate->execute_column(context, block, selector, count, result);
    }

private:
    VExprSPtr _delegate;
    size_t& _evaluated_rows;
};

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
    // RuntimeState's test constructor assigns the version without setting the Thrift isset bit.
    ctx.state._query_options.__set_be_exec_version(ctx.state._query_options.be_exec_version);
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

TExprNode _timestamp_tz_literal(const std::string& value) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::DATE_LITERAL);
    node.__set_type(DataTypeTimeStampTz(6).to_thrift());
    node.__set_num_children(0);
    node.__set_is_nullable(false);
    TDateLiteral literal;
    literal.__set_value(value);
    node.__set_date_literal(literal);
    return node;
}

Block _timestamp_tz_block(std::initializer_list<TimestampTzValue> values) {
    auto column = ColumnTimeStampTz::create();
    for (auto value : values) {
        column->insert_value(value);
    }
    return Block({{std::move(column), std::make_shared<DataTypeTimeStampTz>(6), "c1"}});
}

TEST(VRowDistributionTest, TimestampTzListPreservesLegacyRequestText) {
    for (bool remote : {false, true}) {
        OperatorContext ctx;
        ctx.state.set_timezone("Asia/Shanghai");
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.__set_partition_type(TPartitionType::LIST_PARTITIONED);
        partition.partitions.clear();
        partition.__set_partition_function_exprs(
                {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, false)});
        if (remote) {
            TNetworkAddress address;
            address.__set_hostname("remote-master");
            address.__set_port(9020);
            partition.__set_master_address(address);
        }
        auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                                  sink_test_utils::build_location_param(), tuple_id,
                                                  1, &_noop_create_partition_callback, nullptr);
        auto input = _timestamp_tz_block({make_timestamptz(2024, 1, 4, 1, 0, 0, 123456)});
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        ASSERT_TRUE(
                h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
        ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 1);
        EXPECT_EQ(h->row_distribution._partitions_need_create[0][0].value,
                  "2024-01-04 09:00:00.123456+08:00");
    }
}

TEST(VRowDistributionTest, TimestampTzRangeRequestsPreserveLegacyFloorAndOriginalInstant) {
    for (bool remote : {false, true}) {
        OperatorContext ctx;
        ctx.state.set_timezone("Asia/Shanghai");
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.partitions.resize(1);
        partition.partitions[0].__set_start_keys(
                {_timestamp_tz_literal("2024-01-03 16:00:00+00:00")});
        partition.partitions[0].__set_end_keys(
                {_timestamp_tz_literal("2024-01-04 16:00:00+00:00")});
        partition.__set_partition_function_exprs(
                {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true)});
        if (remote) {
            TNetworkAddress address;
            address.__set_hostname("remote-master");
            address.__set_port(9020);
            partition.__set_master_address(address);
        }
        auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                                  sink_test_utils::build_location_param(), tuple_id,
                                                  1, &_noop_create_partition_callback, nullptr);
        auto input = _timestamp_tz_block({make_timestamptz(2024, 1, 4, 20, 0, 0, 0)});
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        ASSERT_TRUE(
                h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
        ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 1);
        EXPECT_EQ(h->row_distribution._partitions_need_create[0][0].value,
                  "2024-01-04 16:00:00.000000+00:00");
    }
}

TEST(VRowDistributionTest, TimestampTzRangeProjectsOnlyMissingRows) {
    OperatorContext ctx;
    ctx.state.set_timezone("Asia/Shanghai");
    TOlapTableSchemaParam schema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
    _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
    auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                 schema.slot_descs[0].id);
    partition.partitions.resize(1);
    partition.partitions[0].__set_start_keys({_timestamp_tz_literal("2024-01-03 16:00:00+00:00")});
    partition.partitions[0].__set_end_keys({_timestamp_tz_literal("2024-01-04 16:00:00+00:00")});
    partition.__set_partition_function_exprs(
            {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true)});
    auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                              sink_test_utils::build_location_param(), tuple_id, 1);
    size_t evaluated_rows = 0;
    auto& expression = h->vpartition->_partition_function[0];
    expression = std::make_shared<CountingPartitionExpr>(expression, evaluated_rows);
    const auto covered = make_timestamptz(2024, 1, 4, 1, 0, 0, 0);
    auto column = ColumnTimeStampTz::create();
    for (int i = 0; i < 8192; ++i) {
        column->insert_value(covered);
    }
    Block input({{std::move(column), std::make_shared<DataTypeTimeStampTz>(6), "c1"}});
    std::shared_ptr<Block> converted;
    std::vector<RowPartTabletIds> rows;
    int64_t count = input.rows();
    ASSERT_TRUE(h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
    ASSERT_EQ(rows.size(), 1);
    ASSERT_EQ(rows[0].partition_ids.size(), 8192);
    for (auto id : rows[0].partition_ids) {
        EXPECT_EQ(id, partition.partitions[0].id);
    }
    EXPECT_EQ(evaluated_rows, 0);

    input = _timestamp_tz_block({covered, make_timestamptz(2024, 1, 4, 20, 0, 0, 0), covered,
                                 make_timestamptz(2024, 1, 5, 4, 0, 0, 0)});
    count = input.rows();
    ASSERT_TRUE(h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
    EXPECT_EQ(evaluated_rows, 2);
    ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 2);
    for (const auto& value : h->row_distribution._partitions_need_create) {
        EXPECT_EQ(value[0].value, "2024-01-04 16:00:00.000000+00:00");
    }
    EXPECT_EQ(h->row_distribution._original_partition_values[0][0].value,
              "2024-01-04 20:00:00.000000+00:00");
    EXPECT_EQ(h->row_distribution._original_partition_values[1][0].value,
              "2024-01-05 04:00:00.000000+00:00");
    ASSERT_EQ(h->row_distribution._batching_block->rows(), 2);

    auto created = partition.partitions[0];
    created.id = 3;
    created.__set_start_keys({_timestamp_tz_literal("2024-01-04 16:00:00+00:00")});
    created.__set_end_keys({_timestamp_tz_literal("2024-01-06 00:00:00+00:00")});
    ASSERT_TRUE(h->vpartition->add_partitions({created}).ok());
    h->row_distribution._deal_batched = true;
    count = input.rows();
    ASSERT_TRUE(h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
    EXPECT_EQ(evaluated_rows, 2);
    ASSERT_EQ(rows[0].partition_ids.size(), 4);
    EXPECT_EQ(rows[0].partition_ids[0], partition.partitions[0].id);
    EXPECT_EQ(rows[0].partition_ids[1], created.id);
    EXPECT_EQ(rows[0].partition_ids[2], partition.partitions[0].id);
    EXPECT_EQ(rows[0].partition_ids[3], created.id);
    EXPECT_EQ(h->row_distribution._batching_block->rows(), 2);
}

TEST(VRowDistributionTest, TimestampTzMissingProjectionPreservesNullableRowSelection) {
    OperatorContext ctx;
    ctx.state.set_timezone("Asia/Shanghai");
    TOlapTableSchemaParam schema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
    _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id, true);
    auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                 schema.slot_descs[0].id);
    partition.partitions.resize(1);
    partition.partitions[0].__set_start_keys({_timestamp_tz_literal("2024-01-03 16:00:00+00:00")});
    partition.partitions[0].__set_end_keys({_timestamp_tz_literal("2024-01-04 16:00:00+00:00")});
    partition.__set_partition_function_exprs(
            {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true, true)});
    auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                              sink_test_utils::build_location_param(), tuple_id, 1);
    const auto covered = make_timestamptz(2024, 1, 4, 1, 0, 0, 0);
    auto input = _timestamp_tz_block({covered, make_timestamptz(2024, 1, 4, 20, 0, 0, 0), covered,
                                      covered, make_timestamptz(2024, 1, 5, 4, 0, 0, 0)});
    auto nulls = ColumnUInt8::create(input.rows(), 0);
    nulls->get_data()[3] = 1;
    auto& slot = input.get_by_position(0);
    slot.column = ColumnNullable::create(slot.column, std::move(nulls));
    slot.type = make_nullable(slot.type);
    std::shared_ptr<Block> converted;
    std::vector<RowPartTabletIds> rows;
    int64_t count = input.rows();
    auto status = h->row_distribution.generate_rows_distribution(input, converted, rows, count);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 3);
    ASSERT_EQ(h->row_distribution._original_partition_values.size(), 3);
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(h->row_distribution._partitions_need_create[i][0].is_null, i == 1);
        EXPECT_EQ(h->row_distribution._original_partition_values[i][0].is_null, i == 1);
    }
    EXPECT_EQ(h->row_distribution._original_partition_values[2][0].value,
              "2024-01-05 04:00:00.000000+00:00");
}

TEST(VRowDistributionTest, TimestampTzRangeSerializesYearZeroBoundary) {
    for (bool remote : {false, true}) {
        OperatorContext ctx;
        ctx.state.set_timezone("-08:00");
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.partitions.clear();
        partition.__set_partition_function_exprs(
                {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true)});
        if (remote) {
            TNetworkAddress address;
            address.__set_hostname("remote-master");
            address.__set_port(9020);
            partition.__set_master_address(address);
        }
        auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                                  sink_test_utils::build_location_param(), tuple_id,
                                                  1, &_noop_create_partition_callback, nullptr);
        auto input = _timestamp_tz_block({make_timestamptz(0, 1, 1, 12, 0, 0, 0)});
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        auto status = h->row_distribution.generate_rows_distribution(input, converted, rows, count);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 1);
        EXPECT_EQ(h->row_distribution._partitions_need_create[0][0].value,
                  "0000-01-01 08:00:00.000000+00:00");
    }
}

TEST(VRowDistributionTest, TimestampTzRangeRequestsKeepOriginalRowsWithinEachBatch) {
    for (bool remote : {false, true}) {
        OperatorContext ctx;
        ctx.state.set_timezone("Asia/Shanghai");
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.partitions.clear();
        partition.__set_partition_function_exprs(
                {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true)});
        if (remote) {
            TNetworkAddress address;
            address.__set_hostname("remote-master");
            address.__set_port(9020);
            partition.__set_master_address(address);
        }
        auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                                  sink_test_utils::build_location_param(), tuple_id,
                                                  1, &_noop_create_partition_callback, nullptr);
        auto input = _timestamp_tz_block({make_timestamptz(2024, 1, 4, 1, 0, 0, 0),
                                          make_timestamptz(2024, 1, 4, 2, 0, 0, 0),
                                          make_timestamptz(2024, 1, 4, 1, 0, 0, 0)});
        std::function<void(TCreatePartitionRequest*, TCreatePartitionResult*)> create =
                [&](TCreatePartitionRequest* request, TCreatePartitionResult* result) {
                    EXPECT_TRUE(request->__isset.original_partition_values);
                    ASSERT_EQ(request->original_partition_values.size(), 2);
                    ASSERT_EQ(request->partitionValues.size(), 2);
                    EXPECT_EQ(request->original_partition_values[0][0].value,
                              "2024-01-04 01:00:00.000000+00:00");
                    EXPECT_EQ(request->original_partition_values[1][0].value,
                              "2024-01-04 02:00:00.000000+00:00");
                    for (const auto& row : request->partitionValues) {
                        EXPECT_EQ(row[0].value, "2024-01-03 16:00:00.000000+00:00");
                    }
                    result->status.__set_status_code(TStatusCode::OK);
                };
        test::set_config(config::enable_debug_points, true);
        DebugPoints::instance()->add_with_callback(
                "VRowDistribution.automatic_create_partition.inject_result", create);
        for (int batch = 0; batch < 2; ++batch) {
            std::shared_ptr<Block> converted;
            std::vector<RowPartTabletIds> rows;
            int64_t count = input.rows();
            auto status =
                    h->row_distribution.generate_rows_distribution(input, converted, rows, count);
            EXPECT_TRUE(status.ok()) << status;
            EXPECT_TRUE(h->row_distribution.automatic_create_partition().ok());
            h->row_distribution.clear_batching_stats();
            h->row_distribution._batching_block->clear_column_data();
        }
        DebugPoints::instance()->remove(
                "VRowDistribution.automatic_create_partition.inject_result");
        test::set_config(config::enable_debug_points, false);
    }
}

TEST(VRowDistributionTest, TimestampTzRangeAlwaysRoutesOriginalInstants) {
    for (bool remote : {false, true}) {
        OperatorContext ctx;
        ctx.state.set_timezone("Asia/Shanghai");
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.partitions[0].__set_start_keys(
                {_timestamp_tz_literal("2024-01-04 16:00:00+00:00")});
        partition.partitions[0].__set_end_keys(
                {_timestamp_tz_literal("2024-01-05 00:00:00+00:00")});
        partition.partitions[1].__set_start_keys(
                {_timestamp_tz_literal("2024-01-05 00:00:00+00:00")});
        partition.partitions[1].__set_end_keys(
                {_timestamp_tz_literal("2024-01-06 00:00:00+00:00")});
        partition.__set_partition_function_exprs(
                {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true)});
        if (remote) {
            TNetworkAddress address;
            address.__set_hostname("remote-master");
            address.__set_port(9020);
            partition.__set_master_address(address);
        }
        auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                                  sink_test_utils::build_location_param(), tuple_id,
                                                  1, &_noop_create_partition_callback, nullptr);
        auto input = _timestamp_tz_block({make_timestamptz(2024, 1, 4, 20, 0, 0, 0),
                                          make_timestamptz(2024, 1, 5, 1, 0, 0, 0)});
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        ASSERT_TRUE(
                h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
        ASSERT_EQ(rows.size(), 1);
        ASSERT_EQ(rows[0].partition_ids.size(), 2);
        EXPECT_EQ(rows[0].partition_ids[0], 1);
        EXPECT_EQ(rows[0].partition_ids[1], 2);
        EXPECT_TRUE(h->row_distribution._partitions_need_create.empty());
    }
}

TEST(VRowDistributionTest, RemoteMasterUtcBoundaryContainsDstFallbackRow) {
    OperatorContext ctx;
    ctx.state.set_timezone("America/New_York");
    TOlapTableSchemaParam schema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
    _build_timestamp_tz_schema(ctx, schema, tuple_id, index_id);
    auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                 schema.slot_descs[0].id);
    auto created = partition.partitions[0];
    created.__set_start_keys({_timestamp_tz_literal("2024-11-04 00:00:00+00:00")});
    created.__set_end_keys({_timestamp_tz_literal("2024-11-05 00:00:00+00:00")});
    partition.partitions.clear();
    partition.__set_partition_function_exprs(
            {_timestamp_tz_partition_expr(schema.slot_descs[0].id, tuple_id, true)});
    TNetworkAddress remote;
    remote.__set_hostname("remote-master");
    remote.__set_port(9020);
    partition.__set_master_address(remote);
    auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                              sink_test_utils::build_location_param(), tuple_id, 1);
    // Nov 3 23:30 EST is Nov 4 04:30 UTC. The legacy local floor plus one UTC day
    // ends at Nov 4 04:00 UTC, so it cannot contain this row after the fall-back.
    auto input = _timestamp_tz_block({make_timestamptz(2024, 11, 4, 4, 30, 0, 0)});
    std::shared_ptr<Block> converted;
    std::vector<RowPartTabletIds> rows;
    int64_t count = input.rows();
    auto status = h->row_distribution.generate_rows_distribution(input, converted, rows, count);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 1);
    EXPECT_EQ(h->row_distribution._partitions_need_create[0][0].value,
              "2024-11-03 04:00:00.000000+00:00");
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->clear();
    std::function<void(TCreatePartitionRequest*, TCreatePartitionResult*)> create =
            [&](TCreatePartitionRequest*, TCreatePartitionResult* result) {
                result->status.__set_status_code(TStatusCode::OK);
                result->__set_partitions({created});
            };
    DebugPoints::instance()->add_with_callback(
            "VRowDistribution.automatic_create_partition.inject_result", create);
    status = h->row_distribution.automatic_create_partition();
    EXPECT_TRUE(status.ok()) << status;
    DebugPoints::instance()->clear();
    test::set_config(config::enable_debug_points, false);
    h->row_distribution._deal_batched = true;
    count = input.rows();
    status = h->row_distribution.generate_rows_distribution(input, converted, rows, count);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows.size(), 1);
    ASSERT_EQ(rows[0].partition_ids.size(), 1);
    EXPECT_EQ(rows[0].partition_ids[0], created.id);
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

    auto where_ctx = VExprContext::create_shared(
            std::make_shared<MockSlotRef>(1, std::make_shared<DataTypeUInt8>()));
    auto st = where_ctx->prepare(&ctx.state, *h->output_row_desc);
    ASSERT_TRUE(st.ok()) << st.to_string();
    st = where_ctx->open(&ctx.state);
    ASSERT_TRUE(st.ok()) << st.to_string();
    h->schema->indexes()[0]->where_clause = where_ctx;

    auto input_block = ColumnHelper::create_block<DataTypeInt32>({1, 25, 2});
    auto filter_col_mut = ColumnUInt8::create();
    filter_col_mut->get_data().push_back(1);
    filter_col_mut->get_data().push_back(0);
    filter_col_mut->get_data().push_back(1);
    ColumnPtr filter_col = std::move(filter_col_mut);
    input_block.insert({filter_col, std::make_shared<DataTypeUInt8>(), "f"});

    std::shared_ptr<Block> converted_block;
    std::vector<RowPartTabletIds> row_part_tablet_ids;
    int64_t rows_stat_val = input_block.rows();
    st = h->row_distribution.generate_rows_distribution(input_block, converted_block,
                                                        row_part_tablet_ids, rows_stat_val);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_EQ(row_part_tablet_ids.size(), 1);
    ASSERT_EQ(row_part_tablet_ids[0].row_ids.size(), 2);
    EXPECT_EQ(row_part_tablet_ids[0].row_ids[0], 0);
    EXPECT_EQ(row_part_tablet_ids[0].row_ids[1], 2);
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

TEST(VRowDistributionTest, OverwriteSendersUseTheSourcePlanVersion) {
    struct Case {
        int version;
        bool classified;
        bool must_replace;
        int64_t expected_target;
    };
    for (const auto& test_case :
         std::vector<Case> {{SUPPORT_AUTO_PARTITION_OVERWRITE_ROUTING_VERSION - 1, false, false, 3},
                            {SUPPORT_AUTO_PARTITION_OVERWRITE_ROUTING_VERSION - 1, true, true, 3},
                            {SUPPORT_AUTO_PARTITION_OVERWRITE_ROUTING_VERSION, false, false, 3},
                            {SUPPORT_AUTO_PARTITION_OVERWRITE_ROUTING_VERSION, true, false, 3},
                            {SUPPORT_AUTO_PARTITION_OVERWRITE_ROUTING_VERSION, true, true, 13}}) {
        OperatorContext ctx;
        ctx.state._query_options.__set_enable_auto_create_when_overwrite(true);
        ctx.state._query_options.__set_be_exec_version(test_case.version);
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        sink_test_utils::build_desc_tbl_and_schema(ctx, schema, tuple_id, index_id, false);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.__set_enable_auto_detect_overwrite(true);
        partition.__set_overwrite_group_id(123);
        auto formal = partition.partitions[0];
        formal.id = 3;
        formal.__set_start_keys({sink_test_utils::make_int_literal(10)});
        formal.__set_end_keys({sink_test_utils::make_int_literal(20)});
        formal.indexes[0].tablets = {300};
        auto temporary = formal;
        temporary.id = 13;
        temporary.indexes[0].tablets = {1300};
        test::set_config(config::enable_debug_points, true);
        DebugPoints::instance()->clear();
        Defer cleanup {[] { DebugPoints::instance()->clear(); }};
        int replacements = 0;
        std::function<void(TCreatePartitionRequest*, TCreatePartitionResult*)> create =
                [&](TCreatePartitionRequest* request, TCreatePartitionResult* result) {
                    EXPECT_TRUE(request->__isset.overwrite_group_id);
                    EXPECT_EQ(request->overwrite_group_id, 123);
                    result->status.__set_status_code(TStatusCode::OK);
                    result->__set_partitions({formal});
                    if (test_case.classified) {
                        result->__set_partition_ids_to_replace(
                                test_case.must_replace ? std::vector<int64_t> {formal.id}
                                                       : std::vector<int64_t> {});
                    }
                };
        std::function<void(TReplacePartitionRequest*, TReplacePartitionResult*)> replace =
                [&](TReplacePartitionRequest*, TReplacePartitionResult* result) {
                    ++replacements;
                    result->status.__set_status_code(TStatusCode::OK);
                    result->__set_partitions({temporary});
                };
        DebugPoints::instance()->add_with_callback(
                "VRowDistribution.automatic_create_partition.inject_result", create);
        DebugPoints::instance()->add_with_callback(
                "VRowDistribution.replace_overwriting_partition.inject_result", replace);
        // Both senders use one source-plan version, even when the destination FE is newer.
        for (int sender = 0; sender < 2; ++sender) {
            auto h = _build_vrow_distribution_harness(
                    ctx, schema, partition, sink_test_utils::build_location_param(), tuple_id, 1);
            auto input = ColumnHelper::create_block<DataTypeInt32>({15 + sender});
            std::shared_ptr<Block> converted;
            std::vector<RowPartTabletIds> rows;
            int64_t count = input.rows();
            ASSERT_TRUE(
                    h->row_distribution.generate_rows_distribution(input, converted, rows, count)
                            .ok());
            ASSERT_TRUE(h->row_distribution.automatic_create_partition().ok());
            h->row_distribution.clear_batching_stats();
            for (bool replay : {true, false}) {
                h->row_distribution._deal_batched = replay;
                rows.clear();
                count = input.rows();
                ASSERT_TRUE(h->row_distribution
                                    .generate_rows_distribution(input, converted, rows, count)
                                    .ok());
                ASSERT_EQ(rows.size(), 1);
                ASSERT_EQ(rows[0].partition_ids.size(), 1);
                EXPECT_EQ(rows[0].partition_ids[0], test_case.expected_target);
            }
        }
        EXPECT_EQ(replacements, test_case.expected_target == temporary.id ? 2 : 0);
    }
}

TEST(VRowDistributionTest, IdentityOverwriteRepliesKeepFormalMetadataAndTablets) {
    for (bool mixed : {false, true}) {
        OperatorContext ctx;
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        sink_test_utils::build_desc_tbl_and_schema(ctx, schema, tuple_id, index_id, false);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.__set_enable_auto_detect_overwrite(true);
        partition.__set_overwrite_group_id(123);
        int opened = 0;
        std::function<Status(TCreatePartitionResult*)> callback =
                [&](TCreatePartitionResult* result) {
                    ++opened;
                    EXPECT_EQ(result->partitions.size(), 1);
                    EXPECT_EQ(result->partitions[0].id, 12);
                    return Status::OK();
                };
        auto h = _build_vrow_distribution_harness(
                ctx, schema, partition, sink_test_utils::build_location_param(), tuple_id, 1,
                &_delegated_create_partition_callback, &callback);
        test::set_config(config::enable_debug_points, true);
        DebugPoints::instance()->clear();
        Defer cleanup {[] { DebugPoints::instance()->clear(); }};
        int replacements = 0;
        std::function<void(TReplacePartitionRequest*, TReplacePartitionResult*)> replace =
                [&](TReplacePartitionRequest* request, TReplacePartitionResult* result) {
                    ++replacements;
                    EXPECT_EQ(request->partition_ids, (std::vector<int64_t> {1, 2}));
                    result->status.__set_status_code(TStatusCode::OK);
                    result->__set_partitions(partition.partitions);
                    if (mixed) {
                        result->partitions[1].id = 12;
                        result->partitions[1].indexes[0].tablets = {1200};
                    }
                };
        DebugPoints::instance()->add_with_callback(
                "VRowDistribution.replace_overwriting_partition.inject_result", replace);
        auto input = ColumnHelper::create_block<DataTypeInt32>({1, 25});
        for (int batch = 0; batch < 2; ++batch) {
            std::shared_ptr<Block> converted;
            std::vector<RowPartTabletIds> rows;
            int64_t count = input.rows();
            ASSERT_TRUE(
                    h->row_distribution.generate_rows_distribution(input, converted, rows, count)
                            .ok());
            ASSERT_EQ(rows.size(), 1);
            ASSERT_EQ(rows[0].partition_ids.size(), 2);
            EXPECT_EQ(rows[0].partition_ids[0], 1);
            EXPECT_EQ(rows[0].partition_ids[1], mixed ? 12 : 2);
            EXPECT_EQ(rows[0].tablet_ids[0], partition.partitions[0].indexes[0].tablets[0]);
            EXPECT_EQ(rows[0].tablet_ids[1],
                      mixed ? 1200 : partition.partitions[1].indexes[0].tablets[0]);
            EXPECT_EQ(h->vpartition->get_partitions().size(), 2);
        }
        EXPECT_EQ(replacements, 1);
        EXPECT_EQ(opened, mixed ? 1 : 0);
    }
}

TEST(VRowDistributionTest, ReusedPartitionsStillRequireOverwriteReplacement) {
    OperatorContext ctx;
    TOlapTableSchemaParam tschema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, tschema, tuple_id, index_id, false);
    auto tpartition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                  tschema.slot_descs[0].id);
    tpartition.__set_enable_auto_detect_overwrite(true);
    tpartition.__set_overwrite_group_id(123);
    auto h = _build_vrow_distribution_harness(ctx, tschema, tpartition,
                                              sink_test_utils::build_location_param(), tuple_id, 1);
    auto original = tpartition.partitions[0];
    auto gap = original;
    gap.id = 3;
    gap.__set_start_keys({sink_test_utils::make_int_literal(10)});
    gap.__set_end_keys({sink_test_utils::make_int_literal(20)});
    gap.indexes[0].tablets = {300};
    auto replacement = original;
    replacement.id = 11;
    replacement.indexes[0].tablets = {1100};

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->clear();
    int creates = 0;
    std::function<void(TCreatePartitionRequest*, TCreatePartitionResult*)> create =
            [&](TCreatePartitionRequest*, TCreatePartitionResult* result) {
                result->status.__set_status_code(TStatusCode::OK);
                result->__set_partition_ids_to_replace({original.id});
                // A UTC bucket intersects an existing range and a gap. A later stale
                // response can mention the original range after it has been replaced.
                result->__set_partitions(creates++ == 0
                                                 ? std::vector<TOlapTablePartition> {original, gap}
                                                 : std::vector<TOlapTablePartition> {original});
            };
    DebugPoints::instance()->add_with_callback(
            "VRowDistribution.automatic_create_partition.inject_result", create);
    auto status = h->row_distribution.automatic_create_partition();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_FALSE(h->row_distribution._overwrite_target_partition_ids.contains(original.id));
    EXPECT_TRUE(h->row_distribution._overwrite_target_partition_ids.contains(gap.id));
    EXPECT_TRUE(h->row_distribution._known_partition_ids.contains(gap.id));

    auto block = ColumnHelper::create_block<DataTypeInt32>({1});
    VOlapTablePartition* partition = nullptr;
    EXPECT_TRUE(h->vpartition->find_partition(&block, 0, partition));
    h->row_distribution._partitions = {partition};
    h->block_convertor->_filter_map.assign(1, 0);
    int replacements = 0;
    std::function<void(TReplacePartitionRequest*, TReplacePartitionResult*)> replace =
            [&](TReplacePartitionRequest* request, TReplacePartitionResult* result) {
                ++replacements;
                EXPECT_EQ(request->partition_ids, std::vector<int64_t> {original.id});
                result->status.__set_status_code(TStatusCode::OK);
                result->__set_partitions({replacement});
            };
    DebugPoints::instance()->add_with_callback(
            "VRowDistribution.replace_overwriting_partition.inject_result", replace);
    status = h->row_distribution._replace_overwriting_partition();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_EQ(replacements, 1);
    status = h->row_distribution.automatic_create_partition();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_EQ(h->vpartition->get_partitions().size(), 3);
    partition = nullptr;
    EXPECT_TRUE(h->vpartition->find_partition(&block, 0, partition));
    EXPECT_EQ(partition->id, replacement.id);
    EXPECT_FALSE(h->row_distribution._overwrite_target_partition_ids.contains(original.id));
    DebugPoints::instance()->clear();
    test::set_config(config::enable_debug_points, false);
}

// The partition key is valid; only the non-partition NOT NULL value rejects row zero.
static std::unique_ptr<VRowDistributionHarness> build_rejected_row_harness(OperatorContext& ctx,
                                                                           bool overwrite,
                                                                           bool missing) {
    TDescriptorTableBuilder builder;
    TTupleDescriptorBuilder tuple;
    for (int i = 1; i <= 2; ++i) {
        tuple.add_slot(TSlotDescriptorBuilder()
                               .type(TYPE_INT)
                               .nullable(false)
                               .column_name("c" + std::to_string(i))
                               .column_pos(i)
                               .build());
    }
    tuple.build(&builder);
    auto descriptors = builder.desc_tbl();
    DescriptorTbl* desc_tbl = nullptr;
    EXPECT_TRUE(DescriptorTbl::create(ctx.state.obj_pool(), descriptors, &desc_tbl).ok());
    ctx.state.set_desc_tbl(desc_tbl);
    TOlapTableSchemaParam schema;
    schema.db_id = 1;
    schema.table_id = 2;
    schema.version = 0;
    schema.slot_descs = descriptors.slotDescriptors;
    schema.tuple_desc = descriptors.tupleDescriptors[0];
    TOlapTableIndexSchema index;
    index.id = 10;
    index.columns = {"c1", "c2"};
    index.schema_hash = 123;
    schema.indexes = {index};
    auto partition = sink_test_utils::build_auto_partition_param(index.id, schema.tuple_desc.id,
                                                                 schema.slot_descs[0].id);
    partition.__set_enable_auto_detect_overwrite(overwrite);
    partition.__set_overwrite_group_id(123);
    if (missing) {
        partition.partitions.clear();
    }
    ctx.state._query_options.__set_enable_auto_create_when_overwrite(true);
    return _build_vrow_distribution_harness(ctx, schema, partition,
                                            sink_test_utils::build_location_param(),
                                            schema.tuple_desc.id, 1);
}

static Block rejected_non_partition_value_block() {
    auto input = ColumnHelper::create_block<DataTypeInt32>({1, 25}, {0, 20});
    auto nulls = ColumnUInt8::create();
    nulls->get_data().assign({1, 0});
    auto& value = input.get_by_position(1);
    value.column = ColumnNullable::create(value.column, std::move(nulls));
    value.type = make_nullable(value.type);
    return input;
}

TEST(VRowDistributionTest, RejectedRowsNeverRequestMissingPartitions) {
    for (bool overwrite : {false, true}) {
        OperatorContext ctx;
        auto h = build_rejected_row_harness(ctx, overwrite, true);
        auto input = rejected_non_partition_value_block();
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        ASSERT_TRUE(
                h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
        EXPECT_EQ(h->block_convertor->num_filtered_rows(), 1);
        EXPECT_EQ(h->row_distribution._batching_rows, 1);
        ASSERT_EQ(h->row_distribution._partitions_need_create.size(), 1);
        EXPECT_EQ(h->row_distribution._partitions_need_create[0][0].value, "25");
        auto buffered = h->row_distribution._batching_block->to_block();
        EXPECT_EQ(buffered.get_by_position(0).column->get_int(0), 25);
        EXPECT_EQ(count, 1);
    }
}

TEST(VRowDistributionTest, RejectedRowsNeverReplacePartitionsOnFirstPassOrReplay) {
    test::set_config(config::enable_debug_points, true);
    Defer cleanup([] {
        DebugPoints::instance()->clear();
        test::set_config(config::enable_debug_points, false);
    });
    for (bool replay : {false, true}) {
        OperatorContext ctx;
        auto h = build_rejected_row_harness(ctx, true, false);
        h->row_distribution._deal_batched = replay;
        std::vector<int64_t> requested;
        auto formal = sink_test_utils::build_partition_param(10).partitions;
        std::function<void(TReplacePartitionRequest*, TReplacePartitionResult*)> replace =
                [&](TReplacePartitionRequest* request, TReplacePartitionResult* result) {
                    requested = request->partition_ids;
                    result->status.__set_status_code(TStatusCode::OK);
                    for (auto id : requested) {
                        auto temp = formal[id - 1];
                        temp.id += 10;
                        result->partitions.push_back(temp);
                    }
                };
        DebugPoints::instance()->add_with_callback(
                "VRowDistribution.replace_overwriting_partition.inject_result", replace);
        auto input = rejected_non_partition_value_block();
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        ASSERT_TRUE(
                h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
        EXPECT_EQ(requested, (std::vector<int64_t> {2}));
        ASSERT_EQ(rows.size(), 1);
        ASSERT_EQ(rows[0].row_ids.size(), 1);
        EXPECT_EQ(rows[0].row_ids[0], 1);
        EXPECT_EQ(rows[0].partition_ids[0], 12);
        DebugPoints::instance()->clear();
    }
}

TEST(VRowDistributionTest, AllRejectedRowsDoNotRequireAnOverwritePartition) {
    for (bool replay : {false, true}) {
        OperatorContext ctx;
        auto h = build_rejected_row_harness(ctx, true, true);
        h->row_distribution._deal_batched = replay;
        auto input = rejected_non_partition_value_block();
        input.set_num_rows(1);
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        ASSERT_TRUE(
                h->row_distribution.generate_rows_distribution(input, converted, rows, count).ok());
        EXPECT_EQ(h->row_distribution._batching_rows, 0);
        EXPECT_EQ(h->tablet_finder->num_filtered_rows(), 0);
        EXPECT_EQ(h->block_convertor->num_filtered_rows(), 1);
        EXPECT_TRUE(h->row_distribution._partitions_need_create.empty());
        ASSERT_EQ(rows.size(), 1);
        EXPECT_TRUE(rows[0].row_ids.empty());
    }
}

TEST(VRowDistributionTest, LearnedFormalPartitionsAreReplacedOnReplayAndLaterBatches) {
    for (bool middle_buffered : {false, true}) {
        OperatorContext ctx;
        ctx.state._query_options.__set_enable_auto_create_when_overwrite(true);
        TOlapTableSchemaParam schema;
        TTupleId tuple_id = 0;
        int64_t index_id = 0;
        sink_test_utils::build_desc_tbl_and_schema(ctx, schema, tuple_id, index_id, false);
        auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                     schema.slot_descs[0].id);
        partition.__set_enable_auto_detect_overwrite(true);
        partition.__set_overwrite_group_id(123);
        std::vector<TOlapTablePartition> formal;
        for (int i = 0; i < 3; ++i) {
            auto part = partition.partitions[0];
            part.id = i + 1;
            part.__set_start_keys({sink_test_utils::make_int_literal(i * 10)});
            part.__set_end_keys({sink_test_utils::make_int_literal((i + 1) * 10)});
            part.indexes[0].tablets = {(i + 1) * 100};
            formal.push_back(part);
        }
        partition.partitions.clear();
        auto h = _build_vrow_distribution_harness(
                ctx, schema, partition, sink_test_utils::build_location_param(), tuple_id, 1);
        test::set_config(config::enable_debug_points, true);
        DebugPoints::instance()->clear();
        std::function<void(TCreatePartitionRequest*, TCreatePartitionResult*)> create =
                [&](TCreatePartitionRequest*, TCreatePartitionResult* result) {
                    result->status.__set_status_code(TStatusCode::OK);
                    // The middle formal partition was added by another session after planning.
                    result->__set_partitions(formal);
                    result->__set_partition_ids_to_replace({1, 2, 3});
                };
        DebugPoints::instance()->add_with_callback(
                "VRowDistribution.automatic_create_partition.inject_result", create);
        std::vector<int64_t> replaced;
        std::function<void(TReplacePartitionRequest*, TReplacePartitionResult*)> replace =
                [&](TReplacePartitionRequest* request, TReplacePartitionResult* result) {
                    result->status.__set_status_code(TStatusCode::OK);
                    for (auto id : request->partition_ids) {
                        EXPECT_LE(id, 2); // The untouched right gap must not be replaced.
                        replaced.push_back(id);
                        auto temp = formal[id - 1];
                        temp.id += 10;
                        temp.indexes[0].tablets[0] += 1000;
                        result->partitions.push_back(temp);
                    }
                };
        DebugPoints::instance()->add_with_callback(
                "VRowDistribution.replace_overwriting_partition.inject_result", replace);
        auto input = middle_buffered ? ColumnHelper::create_block<DataTypeInt32>({2, 15})
                                     : ColumnHelper::create_block<DataTypeInt32>({2});
        std::shared_ptr<Block> converted;
        std::vector<RowPartTabletIds> rows;
        int64_t count = input.rows();
        auto status = h->row_distribution.generate_rows_distribution(input, converted, rows, count);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_TRUE(replaced.empty());
        ASSERT_TRUE(h->row_distribution.automatic_create_partition().ok());
        h->row_distribution._deal_batched = true;
        h->row_distribution.clear_batching_stats();
        rows.clear();
        count = input.rows();
        status = h->row_distribution.generate_rows_distribution(input, converted, rows, count);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows.size(), 1);
        ASSERT_EQ(rows[0].partition_ids.size(), input.rows());
        EXPECT_EQ(rows[0].partition_ids[0], 11);
        if (middle_buffered) {
            EXPECT_EQ(rows[0].partition_ids[1], 12);
        }
        h->row_distribution._deal_batched = false;
        auto later = ColumnHelper::create_block<DataTypeInt32>({15});
        for (int batch = 0; batch < 2; ++batch) {
            rows.clear();
            count = later.rows();
            status = h->row_distribution.generate_rows_distribution(later, converted, rows, count);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(rows[0].partition_ids.size(), 1);
            EXPECT_EQ(rows[0].partition_ids[0], 12);
        }
        EXPECT_EQ(replaced, (std::vector<int64_t> {1, 2}));
        EXPECT_EQ(h->row_distribution._batching_rows, 0);
        // An incomplete create response must fail replay, never recursively buffer the row.
        h->row_distribution._deal_batched = true;
        auto missing = ColumnHelper::create_block<DataTypeInt32>({99});
        rows.clear();
        count = missing.rows();
        status = h->row_distribution.generate_rows_distribution(missing, converted, rows, count);
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(h->row_distribution._batching_rows, 0);
        EXPECT_TRUE(h->row_distribution._partitions_need_create.empty());
        DebugPoints::instance()->clear();
        test::set_config(config::enable_debug_points, false);
    }
}

TEST(VRowDistributionTest, SuccessiveResponsesDoNotAddTheSamePartitionTwice) {
    OperatorContext ctx;
    TOlapTableSchemaParam schema;
    TTupleId tuple_id = 0;
    int64_t index_id = 0;
    sink_test_utils::build_desc_tbl_and_schema(ctx, schema, tuple_id, index_id, false);
    auto partition = sink_test_utils::build_auto_partition_param(index_id, tuple_id,
                                                                 schema.slot_descs[0].id);
    std::vector<TOlapTablePartition> returned;
    for (int i = 0; i < 3; ++i) {
        auto part = partition.partitions[0];
        part.id = i + 1;
        part.__set_start_keys({sink_test_utils::make_int_literal(i * 10)});
        part.__set_end_keys({sink_test_utils::make_int_literal((i + 1) * 10)});
        part.indexes[0].tablets = {(i + 1) * 100};
        returned.push_back(part);
    }
    partition.partitions.clear();
    int callbacks = 0;
    std::function<Status(TCreatePartitionResult*)> callback = [&](TCreatePartitionResult* result) {
        std::vector<int64_t> ids;
        for (const auto& part : result->partitions) {
            ids.push_back(part.id);
        }
        EXPECT_EQ(ids,
                  callbacks++ == 0 ? (std::vector<int64_t> {1, 2}) : (std::vector<int64_t> {3}));
        return Status::OK();
    };
    auto h = _build_vrow_distribution_harness(ctx, schema, partition,
                                              sink_test_utils::build_location_param(), tuple_id, 1,
                                              &_delegated_create_partition_callback, &callback);
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->clear();
    int requests = 0;
    std::function<void(TCreatePartitionRequest*, TCreatePartitionResult*)> create =
            [&](TCreatePartitionRequest*, TCreatePartitionResult* result) {
                result->status.__set_status_code(TStatusCode::OK);
                result->__set_partitions(
                        requests++ == 0
                                ? std::vector<TOlapTablePartition> {returned[0], returned[1]}
                                : std::vector<TOlapTablePartition> {returned[1], returned[2]});
            };
    DebugPoints::instance()->add_with_callback(
            "VRowDistribution.automatic_create_partition.inject_result", create);
    auto status = h->row_distribution.automatic_create_partition();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_EQ(h->vpartition->get_partitions().size(), 2);
    const auto first_key_rows = h->vpartition->_partition_block.rows();
    status = h->row_distribution.automatic_create_partition();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_EQ(callbacks, 2);
    EXPECT_EQ(h->vpartition->get_partitions().size(), 3);
    // Each new RANGE adds two endpoint rows; the reused middle range adds none.
    EXPECT_EQ(h->vpartition->_partition_block.rows(), first_key_rows + 2);
    DebugPoints::instance()->clear();
    test::set_config(config::enable_debug_points, false);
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
    EXPECT_TRUE(h->row_distribution._known_partition_ids.empty());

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

} // namespace

} // namespace doris
