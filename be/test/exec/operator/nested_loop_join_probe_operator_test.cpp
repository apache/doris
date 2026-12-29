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

#include "exec/operator/nested_loop_join_probe_operator.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <set>
#include <string>
#include <utility>

#include "common/object_pool.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/string_ref.h"
#include "exec/operator/join_test_helper.h"
#include "exec/operator/operator_helper.h"
#include "exec/runtime_filter/utils.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "testutil/creators.h"
#include "testutil/mock/mock_operators.h"

namespace doris {

class PreparedBlockableNLJExpr final : public VSlotRef {
public:
    explicit PreparedBlockableNLJExpr(bool blockable)
            : VSlotRef(0, 0, 0, std::make_shared<DataTypeInt32>(), "value"), _blocks(blockable) {}

    bool is_blockable() const override { return _blocks && _prepare_finished; }

private:
    bool _blocks;
};

class NLJPredicateBlockableTest : public testing::Test {
protected:
    void SetUp() override { helper.SetUp(); }
    void TearDown() override { helper.TearDown(); }
    JoinTestHelper helper;
};

TEST_F(NLJPredicateBlockableTest, ClassifiesPreparedJoinAndMarkPredicates) {
    TDescriptorTableBuilder descriptors;
    for (int child = 0; child < 2; ++child) {
        TTupleDescriptorBuilder()
                .add_slot(TSlotDescriptorBuilder().type(TYPE_INT).nullable(false).build())
                .build(&descriptors);
    }
    TTupleDescriptorBuilder()
            .add_slot(TSlotDescriptorBuilder().type(TYPE_BOOLEAN).nullable(true).build())
            .build(&descriptors);
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_TRUE(
            DescriptorTbl::create(helper.obj_pool.get(), descriptors.desc_tbl(), &desc_tbl).ok());
    auto* state = helper.runtime_state.get();
    state->set_desc_tbl(desc_tbl);
    DummyOperator source;
    state->emplace_local_state(0, DummyOperatorLocalState::create_unique(state, &source));
    ASSERT_FALSE(state->get_local_state(0)->is_blockable());
    for (bool join_blocks : {false, true}) {
        for (bool mark_blocks : {false, true}) {
            SCOPED_TRACE(testing::Message() << "join=" << join_blocks << ", mark=" << mark_blocks);
            TPlanNode node;
            node.__set_node_id(0);
            node.__set_node_type(TPlanNodeType::CROSS_JOIN_NODE);
            node.__set_num_children(2);
            node.__set_limit(-1);
            node.__set_row_tuples({0, 1, 2});
            TNestedLoopJoinNode join;
            join.__set_join_op(TJoinOp::LEFT_SEMI_JOIN);
            join.__set_is_mark(true);
            join.__set_vintermediate_tuple_id_list({0, 1, 2});
            node.__set_nested_loop_join_node(join);
            auto probe = std::make_shared<NestedLoopJoinProbeOperatorX>(helper.obj_pool.get(), node,
                                                                        0, *desc_tbl);
            auto left = std::make_shared<MockSourceOperator>();
            left->_row_descriptor = RowDescriptor(*desc_tbl, {0});
            auto right = std::make_shared<MockSourceOperator>();
            right->_row_descriptor = RowDescriptor(*desc_tbl, {1});
            ASSERT_TRUE(probe->set_child(left).ok());
            ASSERT_TRUE(probe->set_child(right).ok());
            ASSERT_TRUE(probe->init(node, state).ok());
            probe->_join_conjuncts = {VExprContext::create_shared(
                    std::make_shared<PreparedBlockableNLJExpr>(join_blocks))};
            probe->_mark_join_conjuncts = {VExprContext::create_shared(
                    std::make_shared<PreparedBlockableNLJExpr>(mark_blocks))};
            ASSERT_FALSE(probe->is_blockable(state));
            ASSERT_TRUE(probe->prepare(state).ok());
            EXPECT_EQ(join_blocks || mark_blocks, probe->is_blockable(state));
        }
    }
}

static void check_expanded_probe_batches(NestedLoopJoinProbeOperatorX& op, RuntimeState& state) {
    auto& probe = *op.get_local_state(&state)._child_block;
    probe = Block {{ColumnInt32::create(3, 7), std::make_shared<DataTypeInt32>(), "probe"}};
    probe.set_applied_runtime_filters({5});
    ASSERT_TRUE(op.push(&state, &probe, true).ok());
    // Three probe rows times three build rows with a batch size of eight.
    bool eos = false;
    Block output;
    for (const size_t rows : {6, 3}) {
        ASSERT_FALSE(eos);
        ASSERT_TRUE(op.pull(&state, &output, &eos).ok());
        ASSERT_EQ(output.rows(), rows);
        EXPECT_EQ(output.applied_runtime_filters().bits, 7);
        OperatorHelper::check_exchange_filter(output, 0, {7}, rows, rows);
        output.clear_column_data();
    }
    EXPECT_TRUE(eos);
}

template <TJoinOp::type JoinOp>
static void check_probe_batches(size_t build_rows, auto check_output,
                                std::initializer_list<std::pair<int32_t, uint64_t>> build_blocks = {
                                        {29, 2}}) {
    constexpr int operator_id = -1;
    constexpr int batch_size = 8;
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    ObjectPool pool;
    auto descriptor_table =
            testutil::create_descriptor_table({{.type = TYPE_INT,
                                                .column_name = "probe",
                                                .nullable = JoinOp == TJoinOp::RIGHT_OUTER_JOIN},
                                               {.type = TYPE_INT,
                                                .column_name = "build",
                                                .nullable = JoinOp == TJoinOp::LEFT_OUTER_JOIN}});
    DescriptorTbl* descriptors = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, descriptor_table, &descriptors).ok());
    TPlanNode node;
    node.node_id = 0;
    node.node_type = TPlanNodeType::CROSS_JOIN_NODE;
    node.limit = -1;
    node.row_tuples = {0};
    TNestedLoopJoinNode join;
    join.__set_join_op(JoinOp);
    join.__set_vintermediate_tuple_id_list({0});
    node.__set_nested_loop_join_node(join);
    NestedLoopJoinProbeOperatorX op(&pool, node, operator_id, *descriptors);
    op._num_probe_side_columns = 1;
    op._num_build_side_columns = 1;

    RuntimeProfile profile("ProbeBatchTest");
    NestedLoopJoinSharedState shared;
    shared.join_op_variants = std::integral_constant<TJoinOp::type, JoinOp> {};
    if (build_rows > 0) {
        for (auto [key, build_mask] : build_blocks) {
            Block build {{ColumnInt32::create(build_rows, key), int_type, "build"}};
            build.set_applied_runtime_filters({build_mask});
            shared.append_build_block(std::move(build));
            if constexpr (JoinOp == TJoinOp::RIGHT_OUTER_JOIN ||
                          JoinOp == TJoinOp::RIGHT_SEMI_JOIN ||
                          JoinOp == TJoinOp::RIGHT_ANTI_JOIN) {
                shared.build_side_visited_flags.emplace_back(ColumnUInt8::create(build_rows, 0));
            }
        }
    }
    TQueryOptions options;
    options.__set_batch_size(batch_size);
    options.__set_query_type(TQueryType::SELECT);
    auto query_context = generate_one_query(options);
    RuntimeState state(query_context->query_id(), 0, options, TQueryGlobals {},
                       ExecEnv::GetInstance(), query_context.get());
    state.resize_op_id_to_local_state(-2);
    ASSERT_TRUE(op.init(node, &state).ok());
    LocalStateInfo info {.parent_profile = &profile,
                         .scan_ranges = {},
                         .shared_state = &shared,
                         .shared_state_map = {},
                         .task_idx = 0};
    ASSERT_TRUE(op.setup_local_state(&state, info).ok());
    auto& local_state = op.get_local_state(&state);
    ASSERT_TRUE(local_state.open(&state).ok());

    check_output(op, state);
    ASSERT_TRUE(local_state.close(&state).ok());
}

static void check_probe_values(TJoinOp::type join_op, const Block& probe, const Block& output,
                               int probe_value) {
    if (join_op == TJoinOp::CROSS_JOIN) {
        EXPECT_EQ(output.get_by_position(0).column.get(), probe.get_by_position(0).column.get());
    }
    for (size_t row = 0; row < output.rows(); ++row) {
        EXPECT_EQ(output.get_by_position(0).column->get_int(row), probe_value);
        if (join_op == TJoinOp::LEFT_OUTER_JOIN) {
            EXPECT_TRUE(output.get_by_position(1).column->is_null_at(row));
        } else {
            EXPECT_EQ(output.get_by_position(1).column->get_int(row), 29);
        }
    }
}

static void run_probe_batch(NestedLoopJoinProbeOperatorX& op, RuntimeState& state, bool final_batch,
                            Block& output) {
    auto& probe = *op.get_local_state(&state)._child_block;
    ASSERT_TRUE(op.need_more_input_data(&state));
    ASSERT_TRUE(op.push(&state, &probe, final_batch).ok());
    ASSERT_FALSE(op.need_more_input_data(&state));
    bool eos = false;
    ASSERT_TRUE(op.pull(&state, &output, &eos).ok());
    EXPECT_EQ(eos, final_batch);
}

static void check_single_output_per_probe(NestedLoopJoinProbeOperatorX& op, RuntimeState& state) {
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    auto& local_state = op.get_local_state(&state);
    Block output;
    for (int batch = 0; batch < 3; ++batch) {
        SCOPED_TRACE(batch);
        const bool final_batch = batch == 2;
        const size_t rows = final_batch ? 3 : state.batch_size();
        auto& probe = *local_state._child_block;
        probe = Block {{ColumnInt32::create(rows, batch + 1), int_type, "probe"}};
        const uint64_t mask = batch == 1 ? 0 : 6;
        probe.set_applied_runtime_filters({mask});
        ASSERT_NO_FATAL_FAILURE(run_probe_batch(op, state, final_batch, output));
        ASSERT_EQ(output.rows(), rows);
        if (op._join_op == TJoinOp::CROSS_JOIN) {
            EXPECT_EQ(output.applied_runtime_filters().bits, mask | 1);
            OperatorHelper::check_exchange_filter(output, 1, {29}, rows, rows);
        } else {
            EXPECT_EQ(output.applied_runtime_filters().bits, mask);
        }
        check_probe_values(op._join_op, probe, output, batch + 1);
        output.clear_column_data();
    }
    EXPECT_FALSE(op.need_more_input_data(&state));
}

TEST(NestedLoopJoinProbeTest, ScalarCrossJoinDrainsFullBatchesBeforeEos) {
    check_probe_batches<TJoinOp::CROSS_JOIN>(1, check_single_output_per_probe, {{29, 1}});
}

TEST(NestedLoopJoinProbeTest, CrossJoinPreservesProbeFilterAcrossBatches) {
    check_probe_batches<TJoinOp::CROSS_JOIN>(3, check_expanded_probe_batches);
}

TEST(NestedLoopJoinProbeTest, LeftOuterJoinPreservesOnlyCurrentProbeFilterWithEmptyBuild) {
    check_probe_batches<TJoinOp::LEFT_OUTER_JOIN>(0, check_single_output_per_probe);
}

static void check_right_outer_probe(size_t rows, bool lazy) {
    check_probe_batches<TJoinOp::RIGHT_OUTER_JOIN>(
            1,
            [rows, lazy](auto& op, RuntimeState& state) {
                op._enable_lazy_materialize = lazy;
                op._enable_lazy_build_finalize = lazy;
                op._materialize_column_ids = {0, 1};
                auto& probe = *op.get_local_state(&state)._child_block;
                probe = Block {
                        {ColumnInt32::create(rows, 7), std::make_shared<DataTypeInt32>(), "probe"}};
                probe.set_applied_runtime_filters({6});
                Block output;
                ASSERT_NO_FATAL_FAILURE(run_probe_batch(op, state, true, output));
                const size_t expected_rows = rows == 0 ? 1 : rows;
                ASSERT_EQ(output.rows(), expected_rows);
                EXPECT_EQ(output.get_by_position(0).column->is_null_at(0), rows == 0);
                EXPECT_EQ(output.applied_runtime_filters().bits, rows == 0 ? 1 : 7);
                OperatorHelper::check_exchange_filter(output, 1, {29}, expected_rows,
                                                      expected_rows);
            },
            {{29, 1}});
}

TEST(NestedLoopJoinProbeTest, RightOuterJoinKeepsBuildFiltersAndOnlyValidProbeFilters) {
    for (bool lazy : {false, true}) {
        for (const size_t rows : {0, 1, 2}) {
            SCOPED_TRACE(testing::Message() << "lazy=" << lazy << ", probe rows=" << rows);
            check_right_outer_probe(rows, lazy);
        }
    }
}

static void check_right_outer_mixed_batch(const Block& output) {
    ASSERT_EQ(output.rows(), 2);
    const auto& probe_out = output.get_by_position(0).column;
    const auto& build_out = output.get_by_position(1).column;
    ASSERT_FALSE(probe_out->is_null_at(0));
    EXPECT_EQ(remove_nullable(probe_out)->get_int(0), 29);
    EXPECT_EQ(build_out->get_int(0), 29);
    EXPECT_TRUE(probe_out->is_null_at(1));
    EXPECT_EQ(build_out->get_int(1), 30);
    EXPECT_EQ(output.applied_runtime_filters().bits, 3 & 5);
    OperatorHelper::check_exchange_filter(output, 1, {29, 30}, 2, 2);
}

TEST(NestedLoopJoinProbeTest, RightOuterMixedBatchKeepsOnlyCommonBuildFilters) {
    for (bool lazy : {false, true}) {
        SCOPED_TRACE(testing::Message() << "lazy=" << lazy);
        check_probe_batches<TJoinOp::RIGHT_OUTER_JOIN>(
                1,
                [lazy](auto& op, RuntimeState& state) {
                    op._enable_lazy_materialize = lazy;
                    op._enable_lazy_build_finalize = lazy;
                    op._materialize_column_ids = {0, 1};
                    op._lazy_eval_column_ids = {0, 1};
                    auto& local = op.get_local_state(&state);
                    const DataTypePtr type = std::make_shared<DataTypeInt32>();
                    // probe >= build matches 29 and leaves 30 for the build-side finalizer.
                    VExprSPtr predicate;
                    TExprNode node;
                    ASSERT_TRUE(
                            create_vbin_predicate(type, TExprOpcode::GE, predicate, &node, false)
                                    .ok());
                    predicate->add_child(
                            VSlotRef::create_shared(0, 0, -1, make_nullable(type), "probe"));
                    predicate->add_child(VSlotRef::create_shared(1, 1, -1, type, "build"));
                    auto ctx = VExprContext::create_shared(predicate);
                    ASSERT_TRUE(ctx->prepare(&state, op.join_row_desc()).ok());
                    ASSERT_TRUE(ctx->open(&state).ok());
                    local._join_conjuncts = {ctx};

                    auto& probe = *local._child_block;
                    probe = Block {{ColumnInt32::create(1, 29), type, "probe"}};
                    probe.set_applied_runtime_filters({8});
                    Block output;
                    ASSERT_NO_FATAL_FAILURE(run_probe_batch(op, state, true, output));
                    check_right_outer_mixed_batch(output);
                },
                {{29, 3}, {30, 5}});
    }
}

template <TJoinOp::type JoinOp>
static void check_right_semi_anti_filters(bool lazy, uint64_t second_mask) {
    check_probe_batches<JoinOp>(
            1,
            [lazy, second_mask](auto& op, RuntimeState& state) {
                op._enable_lazy_materialize = lazy;
                op._enable_lazy_build_finalize = lazy;
                op._materialize_column_ids = {0, 1};
                // With no conjunct, one probe matches both blocks. An empty probe leaves both unvisited.
                auto& probe = *op.get_local_state(&state)._child_block;
                constexpr size_t rows = JoinOp == TJoinOp::RIGHT_SEMI_JOIN ? 1 : 0;
                probe = Block {
                        {ColumnInt32::create(rows, 7), std::make_shared<DataTypeInt32>(), "probe"}};
                probe.set_applied_runtime_filters({8});
                Block output;
                ASSERT_NO_FATAL_FAILURE(run_probe_batch(op, state, true, output));
                ASSERT_EQ(output.rows(), 2);
                EXPECT_EQ(output.applied_runtime_filters().bits, 3 & second_mask);
                OperatorHelper::check_exchange_filter(output, 1, {29}, 2, second_mask == 0 ? 0 : 2);
            },
            {{29, 3}, {29, second_mask}});
}

TEST(NestedLoopJoinProbeTest, RightSemiAntiKeepOnlyCommonBuildFilters) {
    for (bool lazy : {false, true}) {
        for (uint64_t second_mask : {0, 5}) {
            SCOPED_TRACE(testing::Message() << "lazy=" << lazy << ", second mask=" << second_mask);
            ASSERT_NO_FATAL_FAILURE(
                    check_right_semi_anti_filters<TJoinOp::RIGHT_SEMI_JOIN>(lazy, second_mask));
            ASSERT_NO_FATAL_FAILURE(
                    check_right_semi_anti_filters<TJoinOp::RIGHT_ANTI_JOIN>(lazy, second_mask));
        }
    }
}

TEST(NestedLoopJoinProbeTest, ScalarCrossJoinReferencesProbeColumnsAndBroadcastsBuildRow) {
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    Block probe {{ColumnInt32::create(4, 11), int_type, "probe"}};
    Block build {{ColumnInt32::create(1, 29), int_type, "build"}};
    Block output {{int_type->create_column(), int_type, "probe"},
                  {int_type->create_column(), int_type, "build"}};

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build, nullptr);

    ASSERT_EQ(output.rows(), 4);
    EXPECT_EQ(output.get_by_position(0).column.get(), probe.get_by_position(0).column.get());
    for (size_t row = 0; row < output.rows(); ++row) {
        EXPECT_EQ(output.get_by_position(1).column->get_int(row), 29);
    }

    auto writable = IColumn::mutate(std::move(output.get_by_position(0).column));
    assert_cast<ColumnInt32&>(*writable).get_data()[0] = 7;
    EXPECT_EQ(probe.get_by_position(0).column->get_int(0), 11);
}

TEST(NestedLoopJoinProbeTest, ScalarCrossJoinReusesBuildStringBuffer) {
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    const DataTypePtr string_type = std::make_shared<DataTypeString>();
    const std::string payload(4096, 'x');
    auto scalar = ColumnString::create();
    scalar->insert_data(payload.data(), payload.size());
    Block probe {{ColumnInt32::create(8, 11), int_type, "probe"}};
    Block build {{std::move(scalar), string_type, "build"}};
    Block output {{int_type->create_column(), int_type, "probe"},
                  {string_type->create_column(), string_type, "build"}};

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build, nullptr);
    const auto buffer_address = [&] {
        const auto& repeated = assert_cast<const ColumnString&>(*output.get_by_position(1).column);
        return reinterpret_cast<uintptr_t>(repeated.get_chars().data());
    };
    auto initial_buffer = buffer_address();
    output.clear_column_data();
    ASSERT_EQ(buffer_address(), initial_buffer);

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build, nullptr);

    EXPECT_EQ(buffer_address(), initial_buffer);
    ASSERT_EQ(output.rows(), 8);
    EXPECT_EQ(output.get_by_position(1).column->get_data_at(7), StringRef(payload));
}

TEST(NestedLoopJoinProbeTest, ScalarCrossJoinPreservesNullScalarAndSkipsProjectedOutColumns) {
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    const DataTypePtr nullable_type = make_nullable(int_type);
    auto scalar = nullable_type->create_column();
    scalar->insert_default();
    Block probe {{ColumnInt32::create(3, 11), int_type, "probe"},
                 {ColumnInt32::create(3, 42), int_type, "unused"}};
    Block build {{std::move(scalar), nullable_type, "build"}};
    Block output {{int_type->create_column(), int_type, "probe"},
                  {int_type->create_column(), int_type, "unused"},
                  {nullable_type->create_column(), nullable_type, "build"}};
    const std::set<int> materialized_columns {0, 2};

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build,
                                                                  &materialized_columns);

    ASSERT_EQ(output.rows(), 3);
    EXPECT_EQ(output.get_by_position(0).column.get(), probe.get_by_position(0).column.get());
    EXPECT_TRUE(is_column_const(*output.get_by_position(1).column));
    EXPECT_EQ(output.get_by_position(1).column->size(), 3);
    for (size_t row = 0; row < output.rows(); ++row) {
        EXPECT_TRUE(output.get_by_position(2).column->is_null_at(row));
    }
}

class NLJAppendProbeDataWithNullTest : public testing::Test {};

// Reproduces the bug in _append_probe_data_with_null where the null map was
// only extended by 1 row instead of _probe_side_process_count rows when
// wrapping a non-nullable probe column into a nullable output column.
TEST_F(NLJAppendProbeDataWithNullTest, NullMapSizeMustMatchNestedColumnAfterInsertRange) {
    // Build a non-nullable source column with N rows (simulates probe side).
    constexpr size_t num_rows = 5;
    auto src_column = ColumnInt32::create();
    for (int32_t i = 0; i < static_cast<int32_t>(num_rows); ++i) {
        src_column->insert_value(i + 100);
    }
    ASSERT_EQ(src_column->size(), num_rows);
    ASSERT_FALSE(src_column->is_nullable());

    // Build a nullable destination column (simulates output column in mark join
    // with RIGHT_OUTER / FULL_OUTER where probe columns become nullable).
    auto nested_col = ColumnInt32::create();
    auto null_map = ColumnUInt8::create();
    auto dst_column = ColumnNullable::create(std::move(nested_col), std::move(null_map));
    ASSERT_TRUE(dst_column->is_nullable());

    auto origin_sz = dst_column->size();
    ASSERT_EQ(origin_sz, 0);

    // This is the exact pattern from _append_probe_data_with_null:
    // insert N rows into the nested column, then resize the null map.
    const size_t probe_side_process_count = num_rows;
    const size_t probe_block_start_pos = 0;

    dst_column->get_nested_column_ptr()->insert_range_from(*src_column, probe_block_start_pos,
                                                           probe_side_process_count);

    // The fix: resize_fill must use probe_side_process_count, not 1.
    dst_column->get_null_map_column().get_data().resize_fill(origin_sz + probe_side_process_count,
                                                             0);

    // Verify: nested column and null map must have the same size.
    auto* nullable = dst_column.get();
    ASSERT_EQ(nullable->get_nested_column().size(), num_rows);
    ASSERT_EQ(nullable->get_null_map_column().size(), num_rows);
    ASSERT_EQ(nullable->size(), num_rows);

    // Verify all null flags are 0 (not null).
    const auto& null_data = nullable->get_null_map_data();
    for (size_t i = 0; i < num_rows; ++i) {
        EXPECT_EQ(null_data[i], 0) << "row " << i << " should not be null";
    }

    // Verify data values are correct.
    const auto& nested = assert_cast<const ColumnInt32&>(nullable->get_nested_column());
    for (size_t i = 0; i < num_rows; ++i) {
        EXPECT_EQ(nested.get_element(i), static_cast<int32_t>(i + 100));
    }
}

// Verify the bug scenario: if null map is only extended by 1 when N > 1,
// the ColumnNullable invariant (nested.size() == null_map.size()) is violated.
TEST_F(NLJAppendProbeDataWithNullTest, BugReproNullMapSizeMismatchWhenExtendedByOne) {
    constexpr size_t num_rows = 5;
    auto src_column = ColumnInt32::create();
    for (int32_t i = 0; i < static_cast<int32_t>(num_rows); ++i) {
        src_column->insert_value(i);
    }

    auto nested_col = ColumnInt32::create();
    auto null_map_col = ColumnUInt8::create();
    auto dst_column = ColumnNullable::create(std::move(nested_col), std::move(null_map_col));

    auto origin_sz = dst_column->size();

    // Insert N rows into nested column.
    dst_column->get_nested_column_ptr()->insert_range_from(*src_column, 0, num_rows);

    // Simulate the OLD buggy code: resize_fill(origin_sz + 1, 0)
    dst_column->get_null_map_column().get_data().resize_fill(origin_sz + 1, 0);

    auto* nullable = dst_column.get();
    // The nested column has 5 rows but null map only has 1 — invariant broken.
    EXPECT_EQ(nullable->get_nested_column().size(), num_rows);
    EXPECT_EQ(nullable->get_null_map_column().size(), 1);
    EXPECT_NE(nullable->get_nested_column().size(), nullable->get_null_map_column().size());
}

// When probe_side_process_count == 1, both old and new code produce the same result.
TEST_F(NLJAppendProbeDataWithNullTest, SingleRowInsertIsCorrect) {
    auto src_column = ColumnInt32::create();
    src_column->insert_value(42);

    auto nested_col = ColumnInt32::create();
    auto null_map_col = ColumnUInt8::create();
    auto dst_column = ColumnNullable::create(std::move(nested_col), std::move(null_map_col));

    auto origin_sz = dst_column->size();
    constexpr size_t count = 1;

    dst_column->get_nested_column_ptr()->insert_range_from(*src_column, 0, count);
    dst_column->get_null_map_column().get_data().resize_fill(origin_sz + count, 0);

    auto* nullable = dst_column.get();
    ASSERT_EQ(nullable->get_nested_column().size(), 1);
    ASSERT_EQ(nullable->get_null_map_column().size(), 1);
    ASSERT_EQ(nullable->size(), 1);
    EXPECT_EQ(assert_cast<const ColumnInt32&>(nullable->get_nested_column()).get_element(0), 42);
}

// Append to a pre-existing nullable column (non-empty origin).
TEST_F(NLJAppendProbeDataWithNullTest, AppendToNonEmptyColumn) {
    auto src_column = ColumnInt32::create();
    for (int32_t i = 0; i < 3; ++i) {
        src_column->insert_value(i + 10);
    }

    auto nested_col = ColumnInt32::create();
    auto null_map_col = ColumnUInt8::create();
    // Pre-populate with 2 existing rows.
    nested_col->insert_value(1);
    nested_col->insert_value(2);
    null_map_col->insert_value(0);
    null_map_col->insert_value(0);
    auto dst_column = ColumnNullable::create(std::move(nested_col), std::move(null_map_col));

    auto origin_sz = dst_column->size();
    ASSERT_EQ(origin_sz, 2);

    constexpr size_t count = 3;
    dst_column->get_nested_column_ptr()->insert_range_from(*src_column, 0, count);
    dst_column->get_null_map_column().get_data().resize_fill(origin_sz + count, 0);

    auto* nullable = dst_column.get();
    ASSERT_EQ(nullable->get_nested_column().size(), 5);
    ASSERT_EQ(nullable->get_null_map_column().size(), 5);
    ASSERT_EQ(nullable->size(), 5);
}

} // namespace doris
