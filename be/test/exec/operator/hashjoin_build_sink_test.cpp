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

#include "exec/operator/hashjoin_build_sink.h"

#include <gen_cpp/DataSinks_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>
#include <gmock/gmock-actions.h>
#include <gmock/gmock-function-mocker.h>
#include <gmock/gmock-spec-builders.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <string>
#include <variant>
#include <vector>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exec/operator/hash_join_test_helper.h"
#include "exec/operator/operator.h"
#include "exec/operator/partitioned_hash_join_probe_operator.h"
#include "exec/operator/partitioned_hash_join_sink_operator.h"
#include "exec/pipeline/pipeline_task.h"
#include "exprs/vexpr_context.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

class HashJoinBuildSinkTest : public testing::Test {
public:
    void SetUp() override { _helper.SetUp(); }
    void TearDown() override { _helper.TearDown(); }

    template <typename Func>
    void run_test_block(Func test_block) {
        auto testing_join_ops = {TJoinOp::INNER_JOIN,
                                 TJoinOp::LEFT_OUTER_JOIN,
                                 TJoinOp::RIGHT_OUTER_JOIN,
                                 TJoinOp::FULL_OUTER_JOIN,
                                 TJoinOp::LEFT_SEMI_JOIN,
                                 TJoinOp::RIGHT_SEMI_JOIN,
                                 TJoinOp::LEFT_ANTI_JOIN,
                                 TJoinOp::RIGHT_ANTI_JOIN,
                                 TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN,
                                 TJoinOp::NULL_AWARE_LEFT_SEMI_JOIN};
        auto testing_key_types = {
                TPrimitiveType::BOOLEAN,    TPrimitiveType::TINYINT,    TPrimitiveType::SMALLINT,
                TPrimitiveType::INT,        TPrimitiveType::BIGINT,     TPrimitiveType::FLOAT,
                TPrimitiveType::DOUBLE,     TPrimitiveType::DATE,       TPrimitiveType::DATETIME,
                TPrimitiveType::BINARY,     TPrimitiveType::CHAR,       TPrimitiveType::LARGEINT,
                TPrimitiveType::VARCHAR,    TPrimitiveType::DECIMALV2,  TPrimitiveType::STRING,
                TPrimitiveType::DATEV2,     TPrimitiveType::DATETIMEV2, TPrimitiveType::TIMEV2,
                TPrimitiveType::DECIMAL32,  TPrimitiveType::DECIMAL64,  TPrimitiveType::DECIMAL128I,
                TPrimitiveType::DECIMAL256, TPrimitiveType::IPV4,       TPrimitiveType::IPV6};

        for (const auto& op_type : testing_join_ops) {
            for (const auto key_type : testing_key_types) {
                for (auto left_nullable : {true, false}) {
                    for (auto right_nullable : {true, false}) {
                        test_block(op_type, {key_type}, {left_nullable}, {right_nullable});
                    }
                }

                for (const auto key_type2 : testing_key_types) {
                    for (auto left_nullable : {true, false}) {
                        for (auto right_nullable : {true, false}) {
                            test_block(op_type, {key_type, key_type2},
                                       {left_nullable, right_nullable},
                                       {right_nullable, left_nullable});
                        }
                    }
                }
            }
        }
    }

protected:
    HashJoinTestHelper _helper;
};

class MockAsofBuildExpr : public VExpr {
public:
    explicit MockAsofBuildExpr(DataTypePtr type)
            : VExpr(std::move(type), TExprNodeType::FUNCTION_CALL) {}

    const std::string& expr_name() const override { return _name; }

    MOCK_METHOD(Status, execute_column_impl,
                (VExprContext*, const Block*, const Selector*, size_t, ColumnPtr&),
                (const, override));

private:
    const std::string _name = "asof_key";
};

TEST_F(HashJoinBuildSinkTest, TinyAsofBuildReleasesBucketScratchBeforeProbe) {
    auto* state = _helper.runtime_state.get();
    state->_batch_size = 65535;
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_INNER_JOIN, {TPrimitiveType::INT},
                                              {false}, {false});
    auto [probe, sink] = _helper.create_operators(node);
    auto shared = HashJoinSharedState::create_shared();
    auto& ctx = shared->hash_table_variant_vector.front()
                        ->method_variant.emplace<DirectPrimaryTypeHashTableContext<UInt32>>(5, 5);
    ctx.hash_table->prepare_build<TJoinOp::ASOF_LEFT_INNER_JOIN>(2, state->batch_size(), false,
                                                                 ctx.direct_mapping_range());
    const std::array<UInt32, 2> keys {0, 5};
    ctx.hash_table->init_asof_build(keys.data(), false);
    ctx.bucket_nums = {0, 1};

    RuntimeProfile::Counter timer(TUnit::TIME_NS);
    RuntimeProfile::Counter ht_mem(TUnit::BYTES);
    RuntimeProfile::HighWaterMarkCounter used_mem(TUnit::BYTES, 1, "");
    HashJoinBuildSinkLocalState local(sink.get(), state);
    local._shared_state = shared.get();
    local._hash_table_memory_usage = &ht_mem;
    local._memory_used_counter = &used_mem;
    local._asof_index_total_timer = &timer;
    local._asof_index_group_timer = &timer;
    local._asof_index_sort_timer = &timer;
    local._asof_build_col_id = 0;
    Block block = ColumnHelper::create_block<DataTypeDateTimeV2>(
            std::vector<DataTypeDateTimeV2::FieldType>(2));
    ASSERT_TRUE(local.build_asof_index(block).ok());
    EXPECT_EQ(ctx.bucket_nums.capacity(), 0U);
    const auto& groups = std::get<std::vector<AsofIndexGroup<uint64_t>>>(shared->asof_index_groups);
    ASSERT_EQ(groups.size(), 1U);
    EXPECT_EQ(groups.front().row_indexes, (std::vector<uint32_t> {1}));
}

TEST_F(HashJoinBuildSinkTest, MaterializeAsofKeyWithoutEvaluatingMockRow) {
    for (const auto join_op : {TJoinOp::ASOF_LEFT_INNER_JOIN, TJoinOp::ASOF_LEFT_OUTER_JOIN}) {
        for (bool nullable : {false, true}) {
            for (bool constant : {false, true}) {
                auto tnode = _helper.create_test_plan_node(join_op, {TPrimitiveType::INT}, {false},
                                                           {false});
                auto [probe, sink] = _helper.create_operators(tnode);
                HashJoinBuildSinkLocalState local_state(sink.get(), _helper.runtime_state.get());
                DataTypePtr type = std::make_shared<DataTypeInt32>();
                ColumnPtr keys = ColumnHelper::create_column<DataTypeInt32>({1800, 1801, 1802});
                if (nullable) {
                    type = make_nullable(type);
                    keys = ColumnHelper::create_nullable_column<DataTypeInt32>({1800, 0, 1802},
                                                                               {0, 1, 0});
                }
                if (constant) {
                    keys = ColumnConst::create(keys->cut(0, 1), 3);
                }
                auto expr = std::make_shared<testing::StrictMock<MockAsofBuildExpr>>(type);
                sink->_asof_build_side_expr = std::make_shared<VExprContext>(expr);
                RuntimeProfile::Counter timer(TUnit::TIME_NS);
                VExprContextSPtrs equality_exprs;
                std::vector<int> equality_ids;

                // No execute call is permitted for the synthetic default input.
                Block mock {{ColumnHelper::create_column<DataTypeInt32>({1970}),
                             std::make_shared<DataTypeInt32>(), "dt"}};
                auto st = local_state._do_evaluate(mock, equality_exprs, timer, equality_ids, true);
                ASSERT_TRUE(st.ok()) << st;
                ASSERT_EQ(local_state._asof_build_col_id, 1);
                ASSERT_EQ(mock.get_by_position(1).column->size(), 1);

                Block real {{ColumnHelper::create_column<DataTypeInt32>({2200, 2201, 2202}),
                             std::make_shared<DataTypeInt32>(), "dt"}};
                EXPECT_CALL(*expr,
                            execute_column_impl(testing::_, testing::_, nullptr, 3, testing::_))
                        .Times(2)
                        .WillRepeatedly(testing::DoAll(testing::SetArgReferee<4>(keys),
                                                       testing::Return(Status::OK())));
                st = local_state._do_evaluate(real, equality_exprs, timer, equality_ids);
                ASSERT_TRUE(st.ok()) << st;
                auto materialized = real.get_by_position(1).column;
                EXPECT_FALSE(is_column_const(*materialized));
                EXPECT_TRUE(ColumnHelper::column_equal(materialized,
                                                       keys->convert_to_full_column_if_const()));

                auto merged = MutableBlock::build_mutable_block(std::move(mock));
                ASSERT_TRUE(merged.merge_ignore_overflow(std::move(real)).ok());
                Block next {{ColumnHelper::create_column<DataTypeInt32>({2200, 2201, 2202}),
                             std::make_shared<DataTypeInt32>(), "dt"}};
                ASSERT_TRUE(
                        local_state._do_evaluate(next, equality_exprs, timer, equality_ids).ok());
                ASSERT_TRUE(merged.merge_ignore_overflow(std::move(next)).ok());
                auto block = merged.to_block();
                ASSERT_EQ(block.rows(), 7);
                EXPECT_TRUE(ColumnHelper::column_equal(block.get_by_position(1).column->cut(1, 3),
                                                       materialized));
                EXPECT_TRUE(ColumnHelper::column_equal(block.get_by_position(1).column->cut(4, 3),
                                                       materialized));
            }
        }
    }
}

TEST_F(HashJoinBuildSinkTest, PropagateAsofKeyEvaluationError) {
    auto tnode = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_INNER_JOIN, {TPrimitiveType::INT},
                                               {false}, {false});
    auto [probe, sink] = _helper.create_operators(tnode);
    HashJoinBuildSinkLocalState local_state(sink.get(), _helper.runtime_state.get());
    auto type = std::make_shared<DataTypeInt32>();
    auto expr = std::make_shared<testing::StrictMock<MockAsofBuildExpr>>(type);
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(expr);
    RuntimeProfile::Counter timer(TUnit::TIME_NS);
    VExprContextSPtrs equality_exprs;
    std::vector<int> equality_ids;
    Block mock {{ColumnHelper::create_column<DataTypeInt32>({1970}), type, "dt"}};
    ASSERT_TRUE(local_state._do_evaluate(mock, equality_exprs, timer, equality_ids, true).ok());
    Block real {{ColumnHelper::create_column<DataTypeInt32>({1600}), type, "dt"}};
    EXPECT_CALL(*expr, execute_column_impl(testing::_, &real, nullptr, 1, testing::_))
            .WillOnce(testing::Return(Status::InvalidArgument("TIMESTAMP_NS overflow")));
    auto st = local_state._do_evaluate(real, equality_exprs, timer, equality_ids);
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("TIMESTAMP_NS overflow"), std::string::npos);
    EXPECT_EQ(real.columns(), 1);
}

TEST_F(HashJoinBuildSinkTest, Init) {
    auto test_block = [&](TJoinOp::type op_type, const std::vector<TPrimitiveType::type>& key_types,
                          const std::vector<bool>& left_nullables,
                          const std::vector<bool>& right_nullables) {
        auto tnode =
                _helper.create_test_plan_node(op_type, key_types, left_nullables, right_nullables);
        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        auto shared_state = sink_operator->create_shared_state();
        ASSERT_TRUE(shared_state);

        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = _helper.runtime_profile.get(),
                                 .sender_id = 0,
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = shared_state_map,
                                 .tsink = TDataSink()};
        st = sink_operator->setup_local_state(runtime_state.get(), info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        st = probe_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();
        st = probe_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        LocalStateInfo info2 {.parent_profile = _helper.runtime_profile.get(),
                              .scan_ranges = {},
                              .shared_state = shared_state.get(),
                              .shared_state_map = shared_state_map,
                              .task_idx = 0};

        st = probe_operator->setup_local_state(runtime_state.get(), info2);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        auto* probe_local_state = runtime_state->get_local_state(probe_operator->operator_id());
        ASSERT_TRUE(probe_local_state);

        st = probe_local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        auto* local_state = reinterpret_cast<HashJoinBuildSinkLocalState*>(
                runtime_state->get_sink_local_state());
        ASSERT_TRUE(local_state);

        st = local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        ASSERT_GT(sink_operator->get_memory_usage_debug_str(runtime_state.get()).size(), 0);

        st = local_state->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = sink_operator->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = probe_operator->close(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = probe_local_state->close(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();
    };

    run_test_block(test_block);
}

TEST_F(HashJoinBuildSinkTest, RejectBroadcastJoinThatRequiresBuildSideFinalize) {
    for (const auto join_op : {TJoinOp::RIGHT_OUTER_JOIN, TJoinOp::FULL_OUTER_JOIN,
                               TJoinOp::RIGHT_SEMI_JOIN, TJoinOp::RIGHT_ANTI_JOIN}) {
        auto tnode =
                _helper.create_test_plan_node(join_op, {TPrimitiveType::INT}, {false}, {false});
        tnode.hash_join_node.__set_is_broadcast_join(true);

        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.is<ErrorCode::NOT_IMPLEMENTED_ERROR>())
                << "broadcast " << to_string(join_op)
                << " should be rejected, got: " << st.to_string();
    }
}

TEST_F(HashJoinBuildSinkTest, RightAntiMarkJoinRejected) {
    auto tnode = _helper.create_test_plan_node(TJoinOp::RIGHT_ANTI_JOIN,
                                               {TPrimitiveType::INT, TPrimitiveType::STRING},
                                               {false, false}, {false, false}, true, 1);
    auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
    ASSERT_TRUE(probe_operator);
    ASSERT_TRUE(sink_operator);

    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_ctx = _helper.query_ctx.get();
    runtime_state->_query_id = _helper.query_ctx->query_id();
    runtime_state->resize_op_id_to_local_state(-100);
    runtime_state->set_max_operator_id(-100);
    runtime_state->set_desc_tbl(_helper.desc_tbl);

    auto st = sink_operator->init(tnode, runtime_state.get());
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), testing::HasSubstr("right anti mark join"));
    EXPECT_THAT(st.to_string(), testing::HasSubstr("node=0"));
}

TEST_F(HashJoinBuildSinkTest, Sink) {
    auto test_block = [&](TJoinOp::type op_type, const std::vector<TPrimitiveType::type>& key_types,
                          const std::vector<bool>& left_nullables,
                          const std::vector<bool>& right_nullables) {
        auto tnode =
                _helper.create_test_plan_node(op_type, key_types, left_nullables, right_nullables);
        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(TDataSink());
        ASSERT_FALSE(st.ok());

        st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        auto shared_state = sink_operator->create_shared_state();
        ASSERT_TRUE(shared_state);

        shared_state->create_source_dependency(sink_operator->operator_id(), tnode.node_id,
                                               "HashJoinSinkTestDep");

        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = _helper.runtime_profile.get(),
                                 .sender_id = 0,
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = shared_state_map,
                                 .tsink = TDataSink()};
        st = sink_operator->setup_local_state(runtime_state.get(), info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        auto* local_state = reinterpret_cast<HashJoinBuildSinkLocalState*>(
                runtime_state->get_sink_local_state());
        ASSERT_TRUE(local_state);

        st = local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), false), 0);

        const auto& row_desc = sink_operator->child()->operator_row_desc_after_projection();
        Block block(row_desc.tuple_descriptors()[0]->slots(), 0);

        auto mutable_block = MutableBlock(block.clone_empty());
        for (auto& col : mutable_block.mutable_columns()) {
            col->insert_default();
            if (col->is_nullable()) {
                auto& nullable_column = assert_cast<ColumnNullable&>(*col);
                nullable_column.insert_not_null_elements(1);
            } else {
                col->insert_default();
            }
        }

        auto block2 = mutable_block.to_block();
        st = sink_operator->sink(runtime_state.get(), &block2, false);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        ASSERT_GT(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);
        st = sink_operator->sink(runtime_state.get(), &block, true);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);

        ASSERT_GT(sink_operator->get_memory_usage(runtime_state.get()), 0);

        st = local_state->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = sink_operator->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();
    };

    run_test_block(test_block);
}

TEST_F(HashJoinBuildSinkTest, BroadcastJoinRequiredDataDistribution) {
    auto tnode = _helper.create_test_plan_node(TJoinOp::INNER_JOIN, {TPrimitiveType::INT}, {false},
                                               {false});
    tnode.hash_join_node.__set_is_broadcast_join(true);
    auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
    ASSERT_TRUE(probe_operator);
    ASSERT_TRUE(sink_operator);

    EXPECT_EQ(sink_operator->required_data_distribution(_helper.runtime_state.get())
                      .distribution_type,
              TLocalPartitionType::NOOP);

    sink_operator->child()->set_serial_operator();
    _helper.runtime_state->_enable_share_hash_table_for_broadcast_join = true;
    EXPECT_EQ(sink_operator->required_data_distribution(_helper.runtime_state.get())
                      .distribution_type,
              TLocalPartitionType::PASS_TO_ONE);

    _helper.runtime_state->_enable_share_hash_table_for_broadcast_join = false;
    EXPECT_EQ(sink_operator->required_data_distribution(_helper.runtime_state.get())
                      .distribution_type,
              TLocalPartitionType::BROADCAST);
}

TEST_F(HashJoinBuildSinkTest, Terminate) {
    auto test_block = [&](TJoinOp::type op_type, const std::vector<TPrimitiveType::type>& key_types,
                          const std::vector<bool>& left_nullables,
                          const std::vector<bool>& right_nullables) {
        auto tnode =
                _helper.create_test_plan_node(op_type, key_types, left_nullables, right_nullables);
        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(TDataSink());
        ASSERT_FALSE(st.ok());

        st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        auto shared_state = sink_operator->create_shared_state();
        ASSERT_TRUE(shared_state);

        shared_state->create_source_dependency(sink_operator->operator_id(), tnode.node_id,
                                               "HashJoinSinkTestDep");

        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = _helper.runtime_profile.get(),
                                 .sender_id = 0,
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = shared_state_map,
                                 .tsink = TDataSink()};
        st = sink_operator->setup_local_state(runtime_state.get(), info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        auto* local_state = reinterpret_cast<HashJoinBuildSinkLocalState*>(
                runtime_state->get_sink_local_state());
        ASSERT_TRUE(local_state);

        st = local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), false), 0);

        const auto& row_desc = sink_operator->child()->operator_row_desc_after_projection();
        Block block(row_desc.tuple_descriptors()[0]->slots(), 0);

        auto mutable_block = MutableBlock(block.clone_empty());
        for (auto& col : mutable_block.mutable_columns()) {
            col->insert_default();
            if (col->is_nullable()) {
                auto& nullable_column = assert_cast<ColumnNullable&>(*col);
                nullable_column.insert_not_null_elements(1);
            } else {
                col->insert_default();
            }
        }

        auto block2 = mutable_block.to_block();
        st = sink_operator->sink(runtime_state.get(), &block2, false);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        st = sink_operator->terminate(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "terminate failed: " << st.to_string();

        ASSERT_GT(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);
        st = sink_operator->sink(runtime_state.get(), &block, true);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);

        ASSERT_GT(sink_operator->get_memory_usage(runtime_state.get()), 0);

        st = local_state->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = sink_operator->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();
    };

    run_test_block(test_block);
}

// ============================================================================
// Tests for shared hash table signaling when builder task is terminated.
//
// The problematic timing sequence (before the fix):
//   Thread A: triggers make_all_runnable
//   Thread A: make_all_runnable wakes up task0 (the builder)
//   Thread B: task0 is terminated (wake_up_early) and close() runs ->
//             unconditionally sets _signaled=true and wakes other tasks
//   Thread C: task1 (non-builder) wakes up, calls sink() ->
//             sees _signaled=true, enters std::visit on monostate hash table -> crash
//   Thread A: make_all_runnable continues
//
// The fix: In close(), only set _signaled=true when the builder was NOT terminated
// (i.e., the hash table was actually built). When terminated, _signaled stays false,
// so non-builder tasks return EOF safely.
// ============================================================================

class SharedHashTableSignalTest : public testing::Test {
public:
    void SetUp() override { _helper.SetUp(); }
    void TearDown() override { _helper.TearDown(); }

protected:
    // Set up a broadcast join with shared hash table containing num_instances tasks.
    // Returns the sink operator, shared state, and runtime states for all tasks.
    struct BroadcastJoinSetup {
        std::shared_ptr<HashJoinBuildSinkOperatorX> sink_op;
        std::shared_ptr<HashJoinProbeOperatorX> probe_op;
        std::shared_ptr<BasicSharedState> shared_state;
        // runtime_state for the builder (task_idx=0)
        MockRuntimeState* builder_state;
        // runtime_states for non-builder tasks (task_idx=1..N-1)
        std::vector<std::shared_ptr<MockRuntimeState>> non_builder_states;
    };

    BroadcastJoinSetup setup_broadcast_join(int num_instances) {
        BroadcastJoinSetup result;

        auto tnode = _helper.create_test_plan_node(TJoinOp::INNER_JOIN, {TPrimitiveType::INT},
                                                   {false}, {false});

        tnode.hash_join_node.__isset.is_broadcast_join = true;
        tnode.hash_join_node.is_broadcast_join = true;

        auto [probe_op, sink_op] = _helper.create_operators(tnode);
        EXPECT_TRUE(probe_op);
        EXPECT_TRUE(sink_op);

        auto st = sink_op->init(tnode, _helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        st = sink_op->prepare(_helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        st = probe_op->init(tnode, _helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        st = probe_op->prepare(_helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        // Create shared state for broadcast join with num_instances
        auto shared_state = HashJoinSharedState::create_shared(num_instances);
        shared_state->create_source_dependencies(num_instances, sink_op->operator_id(),
                                                 sink_op->node_id(), "HASH_JOIN_PROBE");

        // Set up non-builder tasks first (task_idx=1..N-1)
        for (int i = 1; i < num_instances; i++) {
            auto non_builder_state = std::make_shared<MockRuntimeState>();
            non_builder_state->_query_ctx = _helper.runtime_state->_query_ctx;
            non_builder_state->_query_id = _helper.runtime_state->_query_id;
            non_builder_state->resize_op_id_to_local_state(-100);
            non_builder_state->set_max_operator_id(-100);

            LocalSinkStateInfo info {
                    .task_idx = i,
                    .parent_profile = _helper.runtime_profile.get(),
                    .sender_id = 0,
                    .shared_state = shared_state.get(),
                    .shared_state_map = {},
                    .tsink = TDataSink(),
            };
            st = sink_op->setup_local_state(non_builder_state.get(), info);
            EXPECT_TRUE(st.ok()) << st.to_string();

            auto* local_state = assert_cast<HashJoinBuildSinkLocalState*>(
                    non_builder_state->get_sink_local_state());
            EXPECT_TRUE(local_state);
            st = local_state->open(non_builder_state.get());
            EXPECT_TRUE(st.ok()) << st.to_string();

            // Non-builder should have _should_build_hash_table=false
            EXPECT_FALSE(local_state->_should_build_hash_table);

            result.non_builder_states.push_back(non_builder_state);
        }

        // Set up builder task (task_idx=0) using _helper.runtime_state
        LocalSinkStateInfo builder_info {
                .task_idx = 0,
                .parent_profile = _helper.runtime_profile.get(),
                .sender_id = 0,
                .shared_state = shared_state.get(),
                .shared_state_map = {},
                .tsink = TDataSink(),
        };
        st = sink_op->setup_local_state(_helper.runtime_state.get(), builder_info);
        EXPECT_TRUE(st.ok()) << st.to_string();

        auto* builder_local_state = assert_cast<HashJoinBuildSinkLocalState*>(
                _helper.runtime_state->get_sink_local_state());
        EXPECT_TRUE(builder_local_state);
        st = builder_local_state->open(_helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        // Builder should have _should_build_hash_table=true
        EXPECT_TRUE(builder_local_state->_should_build_hash_table);

        result.sink_op = sink_op;
        result.probe_op = probe_op;
        result.shared_state = shared_state;
        result.builder_state = _helper.runtime_state.get();

        return result;
    }

    HashJoinTestHelper _helper;
};

// Test the fix: when the builder task is terminated (woken up early because the probe side
// finished first), close() should NOT set _signaled=true. This prevents non-builder tasks
// from entering std::visit on an uninitialized (monostate) hash table.
//
// Reproduces the problematic timing sequence:
//   1. Builder task is woken up and gets terminated (wake_up_early)
//   2. Builder's terminate() sets _terminated=true (like pipeline_task.cpp's Defer)
//   3. Builder's close() runs — should NOT set _signaled=true
//   4. Non-builder task calls sink(eos=true) — should see _signaled=false and return EOF
TEST_F(SharedHashTableSignalTest, BuilderTerminatedDoesNotSignal) {
    auto setup = setup_broadcast_join(2);

    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    // Verify initial state: _signaled should be false, hash table should be monostate
    ASSERT_FALSE(setup.sink_op->_signaled);
    ASSERT_TRUE(
            std::holds_alternative<std::monostate>(setup.shared_state->cast<HashJoinSharedState>()
                                                           ->hash_table_variant_vector.front()
                                                           ->method_variant));

    // Step 1-2: Simulate the builder being terminated (wake_up_early path).
    // In the real code path, pipeline_task.cpp's execute() Defer calls terminate()
    // BEFORE close() runs.
    auto st = builder_local_state->terminate(setup.builder_state);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(builder_local_state->_terminated);

    // Step 3: Builder's close() runs. With the fix, _signaled should stay false
    // because the builder was terminated without building the hash table.
    st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Key assertion: _signaled must remain false after terminated builder's close()
    ASSERT_FALSE(setup.sink_op->_signaled) << "_signaled should NOT be set when builder was "
                                              "terminated without building hash table";

    // Step 4: Non-builder task calls sink(eos=true).
    // It should see _signaled=false and return EOF, NOT crash on monostate.
    auto* non_builder_state = setup.non_builder_states[0].get();
    Block empty_block;
    st = setup.sink_op->sink(non_builder_state, &empty_block, true);
    ASSERT_TRUE(st.is<ErrorCode::END_OF_FILE>())
            << "Non-builder should return EOF when builder was terminated, got: " << st.to_string();

    // Clean up the non-builder
    st = setup.sink_op->close(non_builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
}

TEST_F(SharedHashTableSignalTest, UnbuiltHashTableDoesNotSignal) {
    auto setup = setup_broadcast_join(2);
    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    ASSERT_FALSE(builder_local_state->_terminated);
    ASSERT_TRUE(
            std::holds_alternative<std::monostate>(setup.shared_state->cast<HashJoinSharedState>()
                                                           ->hash_table_variant_vector.front()
                                                           ->method_variant));

    auto st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_FALSE(setup.sink_op->_signaled)
            << "_signaled should NOT be set when build failed before hash table was built";

    auto* non_builder_state = setup.non_builder_states[0].get();
    Block empty_block;
    st = setup.sink_op->sink(non_builder_state, &empty_block, true);
    ASSERT_TRUE(st.is<ErrorCode::END_OF_FILE>())
            << "Non-builder should return EOF after builder failure, got: " << st.to_string();

    st = setup.sink_op->close(non_builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
}

// These tasks skip prepare() and have no scheduler. Count wake-ups here since only
// the next execute() transitions a blocked task back to RUNNABLE.
static std::shared_ptr<int> prepare_hash_join_probe_wait(PipelineTask& task,
                                                         const DependencySPtr& filter) {
    auto wakeups = std::make_shared<int>(0);
    task._wake_up_callback = [wakeups] { ++*wakeups; };
    task._execution_dependencies.push_back(filter);
    task._exec_state = PipelineTask::State::RUNNABLE;
    return wakeups;
}

TEST_F(HashJoinBuildSinkTest, EmptyPartitionedJoinBypassesLowerShuffleWait) {
    auto* state = _helper.runtime_state.get();
    state->set_enable_spill(true);
    auto node = _helper.create_test_plan_node(TJoinOp::INNER_JOIN, {TPrimitiveType::INT}, {false},
                                              {false});
    node.hash_join_node.__set_is_broadcast_join(false);
    node.hash_join_node.__set_dist_type(TJoinDistributionType::PARTITIONED);
    auto [inner_probe, inner_sink] = _helper.create_operators(node);
    ASSERT_TRUE(inner_probe->init(node, state).ok());
    ASSERT_TRUE(inner_probe->prepare(state).ok());
    ASSERT_TRUE(inner_sink->init(node, state).ok());
    ASSERT_TRUE(inner_sink->prepare(state).ok());

    auto* pool = _helper.obj_pool.get();
    auto lower =
            std::make_shared<PartitionedHashJoinProbeOperatorX>(pool, node, -1, state->desc_tbl());
    auto upper =
            std::make_shared<PartitionedHashJoinProbeOperatorX>(pool, node, -2, state->desc_tbl());
    auto sink = std::make_shared<PartitionedHashJoinSinkOperatorX>(pool, -3, -2, node,
                                                                   state->desc_tbl());
    lower->set_inner_operators(inner_sink, inner_probe);
    upper->set_inner_operators(inner_sink, inner_probe);
    ASSERT_TRUE(lower->init(node, state).ok());
    sink->set_inner_operators(inner_sink, inner_probe);
    ASSERT_TRUE(upper->init(node, state).ok());
    ASSERT_TRUE(sink->init(node, state).ok());
    auto first = PartitionedHashJoinSharedState::create_shared();
    auto second = PartitionedHashJoinSharedState::create_shared();
    auto* profile = _helper.runtime_profile.get();
    LocalStateInfo first_info {profile, {}, first.get(), {}, 0};
    LocalStateInfo second_info {profile, {}, second.get(), {}, 0};
    ASSERT_TRUE(lower->setup_local_state(state, first_info).ok());
    ASSERT_TRUE(upper->setup_local_state(state, second_info).ok());
    LocalSinkStateInfo sink_info {0, profile, 0, second.get(), {}, {}};
    ASSERT_TRUE(sink->setup_local_state(state, sink_info).ok());

    auto filter = Dependency::create_shared(1, 1, "Exchange RF");
    auto& task = _helper.pipeline_task;
    task->_task_profile = std::make_unique<RuntimeProfile>("probe");
    task->_operators = {lower, upper};
    for (const auto& op : task->_operators) {
        state->get_local_state(op->operator_id())->register_probe_rf_dependencies({filter});
    }
    task->_read_dependencies = {{first->source_deps[0]}, {second->source_deps[0]}};
    auto wakeups = prepare_hash_join_probe_wait(*task, filter);
    state->get_query_ctx()->get_execution_dependency()->set_ready();
    ASSERT_TRUE(task->_wait_to_start());
    ASSERT_EQ(task->_blocked_dep, filter.get());
    EXPECT_EQ(*wakeups, 0);

    Block empty;
    ASSERT_TRUE(sink->sink(state, &empty, true).ok());
    ASSERT_FALSE(second->_is_spilled);
    ASSERT_TRUE(second->_inner_shared_state->short_circuit_for_probe);
    ASSERT_TRUE(filter->always_ready());
    EXPECT_EQ(*wakeups, 1);
    EXPECT_FALSE(task->_wait_to_start());
    EXPECT_FALSE(task->_is_blocked());
    bool eos = false;
    ASSERT_TRUE(upper->get_block_impl(state, &empty, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_FALSE(first->source_deps[0]->ready());
    ASSERT_TRUE(sink->close(state, Status::OK()).ok());
}

TEST_F(SharedHashTableSignalTest, EmptyUpperBuildReleasesOnlyItsProbeChannel) {
    auto setup = setup_broadcast_join(2);
    auto* state = setup.builder_state;
    auto* shared = setup.shared_state->cast<HashJoinSharedState>();
    LocalStateInfo info {_helper.runtime_profile.get(),
                         {},
                         nullptr,
                         {{setup.probe_op->operator_id(), {setup.shared_state, {}}}},
                         0};
    ASSERT_TRUE(setup.probe_op->setup_local_state(state, info).ok());
    auto& probe =
            state->get_local_state(setup.probe_op->operator_id())->cast<HashJoinProbeLocalState>();
    auto lower_build = Dependency::create_shared(1, 1, "lower build");
    auto filter = Dependency::create_shared(1, 1, "source RF");
    auto other_filter = Dependency::create_shared(1, 1, "other source RF");
    probe.register_probe_rf_dependencies({filter});
    auto* other_state = setup.non_builder_states.front().get();
    LocalStateInfo other_info {info.parent_profile, {}, nullptr, info.shared_state_map, 1};
    ASSERT_TRUE(setup.probe_op->setup_local_state(other_state, other_info).ok());
    other_state->get_local_state(setup.probe_op->operator_id())
            ->cast<HashJoinProbeLocalState>()
            .register_probe_rf_dependencies({other_filter});

    auto& task = _helper.pipeline_task;
    task->_task_profile = std::make_unique<RuntimeProfile>("probe");
    task->_operators.insert(task->_operators.begin(), std::make_shared<DummyOperator>());
    task->_read_dependencies = {{lower_build}, {shared->source_deps[0]}};
    auto wakeups = prepare_hash_join_probe_wait(*task, filter);
    state->get_query_ctx()->get_execution_dependency()->set_ready();
    ASSERT_TRUE(task->_wait_to_start());
    ASSERT_EQ(task->_blocked_dep, filter.get());
    auto other = std::make_shared<PipelineTask>(task->_pipeline, 1, other_state, nullptr, nullptr,
                                                task->_shared_state_map, 1);
    other->_task_profile = std::make_unique<RuntimeProfile>("other probe");
    auto other_wakeups = prepare_hash_join_probe_wait(*other, other_filter);
    ASSERT_TRUE(other->_wait_to_start());
    ASSERT_EQ(other->_blocked_dep, other_filter.get());
    EXPECT_EQ(*wakeups, 0);
    EXPECT_EQ(*other_wakeups, 0);

    Block empty;
    ASSERT_TRUE(setup.sink_op->sink(state, &empty, true).ok());
    ASSERT_TRUE(shared->short_circuit_for_probe);
    ASSERT_EQ(*wakeups, 1);
    EXPECT_EQ(*other_wakeups, 0);
    EXPECT_FALSE(task->_wait_to_start());
    ASSERT_TRUE(probe.open(state).ok());
    EXPECT_FALSE(task->_is_blocked());
    bool eos = false;
    ASSERT_TRUE(setup.probe_op->pull(state, &empty, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_FALSE(lower_build->ready());
    EXPECT_EQ(other->_exec_state, PipelineTask::State::BLOCKED);
    EXPECT_FALSE(other_filter->ready());
    EXPECT_FALSE(shared->source_deps[1]->ready());
    ASSERT_TRUE(setup.sink_op->close(state, Status::OK()).ok());
    EXPECT_EQ(*other_wakeups, 0);
    ASSERT_TRUE(setup.sink_op->sink(setup.non_builder_states[0].get(), &empty, true).ok());
    EXPECT_TRUE(other_filter->ready());
    EXPECT_EQ(*other_wakeups, 1);
    EXPECT_EQ(*wakeups, 1);
    ASSERT_TRUE(setup.sink_op->close(other_state, Status::OK()).ok());
}

// Test the normal path: when the builder completes normally (not terminated),
// close() should set _signaled=true, and non-builder tasks should proceed
// to share the hash table successfully.
TEST_F(SharedHashTableSignalTest, BuilderNormalCompletionSignals) {
    auto setup = setup_broadcast_join(2);

    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    // Verify initial state
    ASSERT_FALSE(setup.sink_op->_signaled);
    ASSERT_FALSE(builder_local_state->_terminated);

    // Builder sinks data normally
    auto build_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    auto st = setup.sink_op->sink(setup.builder_state, &build_block, false);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Builder receives eos
    Block empty_block;
    st = setup.sink_op->sink(setup.builder_state, &empty_block, true);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Hash table should have been built (no longer monostate)
    ASSERT_FALSE(
            std::holds_alternative<std::monostate>(setup.shared_state->cast<HashJoinSharedState>()
                                                           ->hash_table_variant_vector.front()
                                                           ->method_variant));

    // Builder closes normally (not terminated)
    ASSERT_FALSE(builder_local_state->_terminated);
    st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Key assertion: _signaled should be true after normal builder close
    ASSERT_TRUE(setup.sink_op->_signaled)
            << "_signaled should be set when builder completed normally";

    // Non-builder task calls sink(eos=true) — should succeed, sharing the hash table
    auto* non_builder_state = setup.non_builder_states[0].get();
    st = setup.sink_op->sink(non_builder_state, &empty_block, true);
    ASSERT_TRUE(st.ok()) << "Non-builder should succeed when builder signaled, got: "
                         << st.to_string();

    // Clean up
    st = setup.sink_op->close(non_builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
}

// Test with multiple non-builder tasks: when builder is terminated,
// ALL non-builder tasks should return EOF safely (no crash on monostate).
TEST_F(SharedHashTableSignalTest, MultipleNonBuildersAllReturnEOFWhenTerminated) {
    constexpr int num_instances = 4;
    auto setup = setup_broadcast_join(num_instances);

    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    // Terminate the builder (simulate wake_up_early)
    auto st = builder_local_state->terminate(setup.builder_state);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Builder close — should NOT set _signaled
    st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_FALSE(setup.sink_op->_signaled);

    // All non-builder tasks should return EOF safely
    for (int i = 0; i < num_instances - 1; i++) {
        auto* non_builder_state = setup.non_builder_states[i].get();
        Block empty_block;
        st = setup.sink_op->sink(non_builder_state, &empty_block, true);
        ASSERT_TRUE(st.is<ErrorCode::END_OF_FILE>())
                << "Non-builder task " << (i + 1) << " should return EOF, got: " << st.to_string();

        st = setup.sink_op->close(non_builder_state, Status::OK());
        ASSERT_TRUE(st.ok()) << st.to_string();
    }
}

} // namespace doris
