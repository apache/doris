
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

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <optional>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exec/common/template_helpers.hpp"
#include "exec/exchange/local_exchange_source_operator.h"
#include "exec/operator/aggregation_sink_operator.h"
#include "exec/operator/aggregation_source_operator.h"
#include "exec/operator/assert_num_rows_operator.h"
#include "exec/operator/bucketed_aggregation_sink_operator.h"
#include "exec/operator/bucketed_aggregation_source_operator.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/operator_helper.h"
#include "exec/pipeline/dependency.h"
#include "exec/pipeline/pipeline.h"
#include "exec/pipeline/shared_state.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_agg_fn_evaluator.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"

namespace doris {

auto static init_sink_and_source(std::shared_ptr<AggSinkOperatorX> sink_op,
                                 std::shared_ptr<AggSourceOperatorX> source_op,
                                 OperatorContext& ctx) {
    auto shared_state = sink_op->create_shared_state();
    {
        auto local_state = AggSinkOperatorX::LocalState ::create_unique(sink_op.get(), &ctx.state);
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = &ctx.profile,
                                 .sender_id = 0,
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = {},
                                 .tsink = TDataSink {}};
        EXPECT_TRUE(local_state->init(&ctx.state, info).ok());
        ctx.state.emplace_sink_local_state(0, std::move(local_state));
    }

    {
        auto local_state =
                AggSourceOperatorX::LocalState::create_unique(&ctx.state, source_op.get());
        LocalStateInfo info {.parent_profile = &ctx.profile,
                             .scan_ranges = {},
                             .shared_state = shared_state.get(),
                             .shared_state_map = {},
                             .task_idx = 0};

        EXPECT_TRUE(local_state->init(&ctx.state, info).ok());
        ctx.state.resize_op_id_to_local_state(-100);
        ctx.state.emplace_local_state(source_op->operator_id(), std::move(local_state));
    }

    {
        auto* sink_local_state = ctx.state.get_sink_local_state();
        EXPECT_TRUE(sink_local_state->open(&ctx.state).ok());
    }

    {
        auto* source_local_state = ctx.state.get_local_state(source_op->operator_id());
        EXPECT_TRUE(source_local_state->open(&ctx.state).ok());
    }
    return shared_state;
}

struct MockAggsinkOperator : public AggSinkOperatorX {
    MockAggsinkOperator() = default;

    Status _init_probe_expr_ctx(RuntimeState* state) override { return Status::OK(); }

    Status _init_aggregate_evaluators(RuntimeState* state) override {
        _is_merge = false;
        for (auto* evaluator : _aggregate_evaluators) {
            _is_merge |= evaluator->is_merge();
        }
        return Status::OK();
    }

    Status _check_agg_fn_output() override { return Status::OK(); }
};

struct MockAggSourceOperator : public AggSourceOperatorX {
    MockAggSourceOperator() = default;
    void set_mock_row_descriptor(RowDescriptor* row_desc) {
        mock_row_descriptor.reset(row_desc);
        _row_descriptor = *mock_row_descriptor;
    }
    std::unique_ptr<RowDescriptor> mock_row_descriptor;
};

class MockDistributionOperator final : public OperatorX<MockLocalState> {
public:
    MockDistributionOperator(TLocalPartitionType::type exchange_type)
            : _exchange_type(exchange_type) {}

    Status get_block_impl(RuntimeState* /*state*/, Block* /*block*/, bool* eos) override {
        *eos = true;
        return Status::OK();
    }

    DataDistribution required_data_distribution(RuntimeState* /*state*/) const override {
        return {_exchange_type};
    }

private:
    TLocalPartitionType::type _exchange_type;
};

std::shared_ptr<AggSinkOperatorX> create_agg_sink_op(OperatorContext& ctx, bool is_merge,
                                                     bool without_key) {
    auto op = std::make_shared<MockAggsinkOperator>();
    op->_aggregate_evaluators.push_back(
            create_mock_agg_fn_evaluator(ctx.pool, is_merge, without_key));
    op->_pool = &ctx.pool;
    EXPECT_TRUE(op->prepare(&ctx.state).ok());
    return op;
}

TEST(AggOperatorRequiredDistributionTest, require_hash_shuffle_after_non_hash_child_exchange) {
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_partition_exprs.emplace_back();
    sink_op->_needs_finalize = false;
    OperatorPtr child =
            std::make_shared<MockDistributionOperator>(TLocalPartitionType::ADAPTIVE_PASSTHROUGH);
    sink_op->_child = child;

    const auto distribution = sink_op->required_data_distribution(&ctx.state);
    EXPECT_EQ(TLocalPartitionType::GLOBAL_EXECUTION_HASH_SHUFFLE, distribution.distribution_type);
}

TEST(AggOperatorRequiredDistributionTest, require_hash_shuffle_after_non_hash_local_exchange) {
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_needs_finalize = false;
    OperatorPtr child = std::make_shared<LocalExchangeSourceOperatorX>();
    EXPECT_TRUE(child->init(TLocalPartitionType::ADAPTIVE_PASSTHROUGH).ok());
    sink_op->_child = child;

    TExpr distinct_agg_expr;
    distinct_agg_expr.nodes.emplace_back();
    distinct_agg_expr.nodes[0].fn.name.function_name = "multi_distinct_count";
    TPlanNode tnode;
    tnode.agg_node.aggregate_functions.push_back(distinct_agg_expr);
    tnode.__set_distribute_expr_lists({{TExpr {}}});
    sink_op->update_operator(tnode, false, false);

    const auto distribution = sink_op->required_data_distribution(&ctx.state);
    EXPECT_EQ(TLocalPartitionType::GLOBAL_EXECUTION_HASH_SHUFFLE, distribution.distribution_type);

    Pipeline pipeline(0, 4, 4);
    EXPECT_TRUE(pipeline.add_operator(child, 0).ok());
    pipeline.set_data_distribution(
            DataDistribution(TLocalPartitionType::GLOBAL_EXECUTION_HASH_SHUFFLE));
    EXPECT_TRUE(pipeline.need_to_local_exchange(distribution, 1));
}

// An expression that may block in execute(), like an AI or remote function.
class MockBlockableExpr final : public VSlotRef {
public:
    MockBlockableExpr() { _node_type = TExprNodeType::SLOT_REF; }

    Status execute(VExprContext* context, Block* block, int* result_column_id) const override {
        *result_column_id = 0;
        return Status::OK();
    }
    const std::string& expr_name() const override { return _name; }
    bool is_blockable() const override { return true; }

private:
    std::string _name = "MockBlockableExpr";
};

TEST(AggOperatorBlockableTest, bucketed_agg_follows_blockable_aggregate) {
    OperatorContext sink_ctx;
    OperatorContext source_ctx;
    DescriptorTbl descs;

    auto sink_op =
            std::make_shared<BucketedAggSinkOperatorX>(&sink_ctx.pool, 0, 0, TPlanNode {}, descs);
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(sink_ctx.pool));
    // is_blockable() is asked when the task is submitted, before the local state is opened.
    sink_ctx.state.emplace_sink_local_state(
            0, BucketedAggSinkLocalState::create_unique(sink_op.get(), &sink_ctx.state));

    MockDescriptorTbl source_descs {{std::make_shared<DataTypeInt64>()}, &source_ctx.pool};
    TPlanNode source_tnode;
    source_tnode.row_tuples.push_back(0);
    source_tnode.nullable_tuples.push_back(false);
    auto source_op = std::make_shared<BucketedAggSourceOperatorX>(&source_ctx.pool, source_tnode, 0,
                                                                  source_descs);
    source_op->set_sink_operator(sink_op);
    source_ctx.state.resize_op_id_to_local_state(-1);
    source_ctx.state.emplace_local_state(
            source_op->operator_id(),
            BucketedAggLocalState::create_unique(&source_ctx.state, source_op.get()));
    // The sink of the source pipeline itself never blocks.
    auto downstream_sink_op =
            std::make_shared<BucketedAggSinkOperatorX>(&source_ctx.pool, 1, 1, TPlanNode {}, descs);
    source_ctx.state.emplace_sink_local_state(
            1,
            BucketedAggSinkLocalState::create_unique(downstream_sink_op.get(), &source_ctx.state));

    EXPECT_FALSE(sink_op->has_blockable_aggregate());
    EXPECT_FALSE(sink_op->is_blockable(&sink_ctx.state));
    EXPECT_FALSE(source_op->is_blockable(&source_ctx.state));

    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            sink_ctx.pool, {VExprContext::create_shared(std::make_shared<MockBlockableExpr>())}));

    EXPECT_TRUE(sink_op->has_blockable_aggregate());
    EXPECT_TRUE(sink_op->is_blockable(&sink_ctx.state));
    // The source merges and finalizes the same aggregate functions.
    EXPECT_TRUE(source_op->is_blockable(&source_ctx.state));
}

// Two sink instances and one running source instance on a single BucketedAggSharedState,
// wired the same way as PipelineFragmentContext does it.
struct BucketedAggOperatorTest : public testing::Test {
    static constexpr int SOURCE_OPERATOR_ID = 0;
    static constexpr int NUM_INSTANCES = 2;
    static constexpr const char* FAIL_MERGE_DEBUG_POINT =
            "BucketedAggLocalState._merge_bucket.fail_merge";

    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(setup_grouping(std::make_shared<DataTypeInt64>(),
                                               create_mock_agg_fn_evaluator(pool),
                                               BUCKETED_AGG_NUM_BUCKETS));
    }

    void setup_grouping(const DataTypePtr& key_type, AggFnEvaluator* evaluator, int num_buckets) {
        sink_op = std::make_shared<BucketedAggSinkOperatorX>(&pool, 1, SOURCE_OPERATOR_ID,
                                                             TPlanNode {}, DescriptorTbl {});
        sink_op->_num_buckets = num_buckets;
        sink_op->_aggregate_evaluators.push_back(evaluator);
        sink_op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(key_type);
        sink_op->_offsets_of_aggregate_states = {0};
        sink_op->_total_size_of_aggregate_states = evaluator->size_of_data();
        sink_op->_align_aggregate_states = evaluator->align_of_data();

        MockDescriptorTbl source_descs {{key_type, std::make_shared<DataTypeInt64>()}, &pool};
        TPlanNode source_tnode;
        source_tnode.row_tuples.push_back(0);
        source_tnode.nullable_tuples.push_back(false);
        source_tnode.limit = -1;
        source_tnode.bucketed_agg_node.need_finalize = true;
        source_op = std::make_shared<BucketedAggSourceOperatorX>(&pool, source_tnode,
                                                                 SOURCE_OPERATOR_ID, source_descs);
        source_op->set_sink_operator(sink_op);

        shared_state = BucketedAggSharedState::create_shared();
        for (int i = 0; i < NUM_INSTANCES; ++i) {
            auto sink_dep = std::make_shared<Dependency>(SOURCE_OPERATOR_ID, 0,
                                                         "BUCKETED_AGG_SINK_DEPENDENCY");
            shared_state->sink_deps.push_back(sink_dep);
        }
        shared_state->create_source_dependencies(NUM_INSTANCES, SOURCE_OPERATOR_ID, 0,
                                                 "BUCKETED_AGG_SOURCE");
        shared_state_map.insert({SOURCE_OPERATOR_ID, {shared_state, shared_state->sink_deps}});

        for (int i = 0; i < NUM_INSTANCES; ++i) {
            auto& ctx = sink_ctxs[i];
            ctx.state.set_task_num(NUM_INSTANCES);
            auto local_state = BucketedAggSinkLocalState::create_unique(sink_op.get(), &ctx.state);
            LocalSinkStateInfo info {.task_idx = i,
                                     .parent_profile = &ctx.profile,
                                     .sender_id = 0,
                                     .shared_state = nullptr,
                                     .shared_state_map = shared_state_map,
                                     .tsink = TDataSink {}};
            ASSERT_TRUE(local_state->init(&ctx.state, info).ok());
            ctx.state.emplace_sink_local_state(sink_op->operator_id(), std::move(local_state));
            ASSERT_TRUE(ctx.state.get_sink_local_state()->open(&ctx.state).ok());
        }

        auto local_state = BucketedAggLocalState::create_unique(&source_ctx.state, source_op.get());
        LocalStateInfo info {.parent_profile = &source_ctx.profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = shared_state_map,
                             .task_idx = 0};
        ASSERT_TRUE(local_state->init(&source_ctx.state, info).ok());
        source_ctx.state.resize_op_id_to_local_state(-100);
        source_ctx.state.emplace_local_state(source_op->operator_id(), std::move(local_state));
        ASSERT_TRUE(source_ctx.state.get_local_state(source_op->operator_id())
                            ->open(&source_ctx.state)
                            .ok());

        test::set_config(config::enable_debug_points, true);
    }

    void TearDown() override { DebugPoints::instance()->remove(FAIL_MERGE_DEBUG_POINT); }

    Status sink(int instance, const std::vector<int64_t>& keys, bool eos) {
        Block block = ColumnHelper::create_block<DataTypeInt64>(keys);
        return sink_op->sink(&sink_ctxs[instance].state, &block, eos);
    }

    std::map<int64_t, int64_t> read_until_eos() {
        std::map<int64_t, int64_t> result;
        bool eos = false;
        for (int round = 0; round < 1000 && !eos; ++round) {
            Block block;
            auto st = source_op->get_block(&source_ctx.state, &block, &eos);
            if (!st.ok()) {
                ADD_FAILURE() << st.msg();
                break;
            }
            if (block.rows() == 0) {
                continue;
            }
            const auto& keys =
                    assert_cast<const ColumnInt64&>(*block.get_by_position(0).column).get_data();
            const auto& sums =
                    assert_cast<const ColumnInt64&>(*block.get_by_position(1).column).get_data();
            for (size_t i = 0; i < block.rows(); ++i) {
                EXPECT_TRUE(result.emplace(keys[i], sums[i]).second) << "duplicate key " << keys[i];
            }
        }
        EXPECT_TRUE(eos);
        return result;
    }

    // Number of aggregate states still referenced by a sink instance's bucket hash table,
    // i.e. the states BucketedAggSharedState destroys when the query is torn down.
    int count_live_states() {
        int live_states = 0;
        for (auto& instance : shared_state->per_instance_data) {
            for (auto& bucket : instance.bucket_agg_data) {
                std::visit(Overload {[&](std::monostate& arg) -> void {},
                                     [&](auto& context) -> void {
                                         context.table().for_each_mapped([&](auto& mapped) {
                                             if (mapped) {
                                                 ++live_states;
                                             }
                                         });
                                         if (context.table().has_null_key_data()) {
                                             ++live_states;
                                         }
                                     }},
                           bucket->context);
            }
        }
        return live_states;
    }

    // Declared first: the shared state destroys its aggregate states with evaluators owned
    // by the pool.
    ObjectPool pool;
    std::shared_ptr<BucketedAggSinkOperatorX> sink_op;
    std::shared_ptr<BucketedAggSourceOperatorX> source_op;
    std::shared_ptr<BucketedAggSharedState> shared_state;
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    OperatorContext sink_ctxs[NUM_INSTANCES];
    OperatorContext source_ctx;
};

TEST_F(BucketedAggOperatorTest, merges_two_sinks) {
    ASSERT_TRUE(sink(0, {1, 2, 3}, true).ok());
    ASSERT_TRUE(sink(1, {1, 2, 4}, true).ok());

    EXPECT_EQ(read_until_eos(), (std::map<int64_t, int64_t> {{1, 2}, {2, 4}, {3, 3}, {4, 4}}));
}

struct BucketedNullableAggOperatorTest : BucketedAggOperatorTest {
    void SetUp() override {
        const auto value_type = std::make_shared<DataTypeInt64>();
        auto* sum = create_mock_agg_fn_evaluator(pool,
                                                 MockSlotRef::create_mock_contexts(1, value_type));
        // A single bucket and one-row output blocks force the same iterator
        // to resume after outputting the separate NULL slot.
        source_ctx.state._batch_size = 1;
        ASSERT_NO_FATAL_FAILURE(setup_grouping(make_nullable(value_type), sum, 1));
    }

    Status sink_nullable(int instance, const std::vector<int64_t>& keys,
                         const std::vector<UInt8>& nulls, const std::vector<int64_t>& values) {
        Block block {ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(keys, nulls),
                     ColumnHelper::create_column_with_name<DataTypeInt64>(values)};
        return sink_op->sink(&sink_ctxs[instance].state, &block, true);
    }
};

TEST_F(BucketedNullableAggOperatorTest, NullSlotAndIteratorShareBatchLimit) {
    ASSERT_TRUE(sink_nullable(0, {91, 0, 2}, {1, 0, 0}, {10, 20, 30}).ok());
    ASSERT_TRUE(sink_nullable(1, {0, 92}, {0, 1}, {3, 7}).ok());
    ASSERT_EQ(count_live_states(), 5);
    std::map<std::optional<int64_t>, int64_t> sums;
    bool eos = false;
    for (int i = 0; i < 5 && !eos; ++i) {
        Block block;
        ASSERT_TRUE(source_op->get_block(&source_ctx.state, &block, &eos).ok());
        if (block.rows() == 0) {
            continue;
        }
        ASSERT_EQ(block.rows(), 1);
        const auto& column = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        std::optional<int64_t> key;
        if (!column.is_null_at(0)) {
            key = column.get_nested_column().get_int(0);
        }
        ASSERT_TRUE(sums.emplace(key, block.get_by_position(1).column->get_int(0)).second);
    }
    EXPECT_TRUE(eos);
    EXPECT_EQ(count_live_states(), 3);
    EXPECT_EQ(sums, (decltype(sums) {{std::nullopt, 17}, {0, 23}, {2, 30}}));
}

TEST_F(BucketedNullableAggOperatorTest, FailedNullMergeKeepsBothStatesForCleanup) {
    ASSERT_TRUE(sink_nullable(0, {1}, {1}, {10}).ok());
    ASSERT_TRUE(sink_nullable(1, {2}, {1}, {20}).ok());
    DebugPoints::instance()->add(FAIL_MERGE_DEBUG_POINT);
    Block block;
    bool eos = false;
    EXPECT_THROW(static_cast<void>(source_op->get_block(&source_ctx.state, &block, &eos)),
                 Exception);
    EXPECT_EQ(count_live_states(), 2);
}

// A merge that throws must leave the source state in its slot, so that the shared state
// still destroys it when the failed query is torn down.
TEST_F(BucketedAggOperatorTest, failed_source_merge_keeps_every_state_for_cleanup) {
    ASSERT_TRUE(sink(0, {1, 2, 3}, true).ok());
    // Every non-empty bucket must merge a duplicate before get_block can return output,
    // independently of the bucket routing and traversal order.
    ASSERT_TRUE(sink(1, {1, 2, 3}, true).ok());
    ASSERT_EQ(count_live_states(), 6);

    DebugPoints::instance()->add(FAIL_MERGE_DEBUG_POINT);
    Block block;
    bool eos = false;
    bool thrown = false;
    try {
        static_cast<void>(source_op->get_block(&source_ctx.state, &block, &eos));
    } catch (const doris::Exception& e) {
        thrown = true;
        EXPECT_TRUE(e.to_string().find("injected merge failure") != std::string::npos)
                << e.to_string();
    }
    DebugPoints::instance()->remove(FAIL_MERGE_DEBUG_POINT);
    ASSERT_TRUE(thrown);

    // The first key whose merge fails still has both its destination and its source state.
    EXPECT_EQ(count_live_states(), 6);
}

std::shared_ptr<AggSourceOperatorX> create_agg_source_op(OperatorContext& ctx, bool without_key,
                                                         bool needs_finalize) {
    auto op = std::make_shared<MockAggSourceOperator>();
    op->set_mock_row_descriptor(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &ctx.pool});
    op->_without_key = without_key;
    op->_needs_finalize = needs_finalize;
    EXPECT_TRUE(op->prepare(&ctx.state).ok());
    return op;
}

TEST(AggOperatorTestWithOutGroupBy, test_need_finalize) {
    OperatorContext ctx;

    auto sink_op = create_agg_sink_op(ctx, false, true);

    auto source_op = create_agg_source_op(ctx, true, true);

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source_op->get_block(&ctx.state, &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 1);
        EXPECT_TRUE(
                ColumnHelper::block_equal(block, ColumnHelper::create_block<DataTypeInt64>({6})));
    }
}

TEST(AggOperatorTestWithOutGroupBy, test_no_need_finalize) {
    OperatorContext ctx;

    auto sink_op = create_agg_sink_op(ctx, false, true);

    auto source_op = create_agg_source_op(ctx, true, false);

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source_op->get_block(&ctx.state, &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 1);
        EXPECT_TRUE(
                check_and_get_column<ColumnFixedLengthObject>(*block.get_by_position(0).column));
    }
}

Block test_agg_1_phase(Block origin_block) {
    OperatorContext ctx;

    auto sink_op = create_agg_sink_op(ctx, false, true);

    auto source_op = create_agg_source_op(ctx, true, false);

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    EXPECT_TRUE(sink_op->sink(&ctx.state, &origin_block, true).ok());

    Block serialize_block = ColumnHelper::create_block<DataTypeInt64>({});

    bool eos = false;
    EXPECT_TRUE(source_op->get_block(&ctx.state, &serialize_block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(serialize_block.rows(), 1);
    EXPECT_TRUE(check_and_get_column<ColumnFixedLengthObject>(
            *serialize_block.get_by_position(0).column));

    return serialize_block;
}

void test_agg_2_phase(Block serialize_block) {
    OperatorContext ctx;

    auto sink_op = create_agg_sink_op(ctx, true, false);

    auto source_op = create_agg_source_op(ctx, true, true);

    auto shared_state2 = init_sink_and_source(sink_op, source_op, ctx);

    EXPECT_TRUE(sink_op->sink(&ctx.state, &serialize_block, true).ok());

    Block result_block = ColumnHelper::create_block<DataTypeInt64>({});

    bool eos = false;
    EXPECT_TRUE(source_op->get_block(&ctx.state, &result_block, &eos).ok());

    EXPECT_TRUE(eos);
    EXPECT_EQ(result_block.rows(), 1);
    EXPECT_TRUE(ColumnHelper::block_equal(result_block,
                                          ColumnHelper::create_block<DataTypeInt64>({6})));
}

TEST(AggOperatorTestWithOutGroupBy, test_2_phase) {
    auto serialize_block = test_agg_1_phase(ColumnHelper::create_block<DataTypeInt64>({1, 2, 3}));
    test_agg_2_phase(serialize_block);
}

TEST(AggOperatorTestWithOutGroupBy, test_multi_input) {
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            ctx.pool, MockSlotRef::create_mock_contexts(0, std::make_shared<const DataTypeInt64>()),
            false, true));
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<const DataTypeInt64>()),
            false, true));
    sink_op->_pool = &ctx.pool;
    EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
    source_op->_without_key = true;
    source_op->_needs_finalize = true;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({4, 5, 6})};
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block;
        bool eos = false;
        auto st = source_op->get_block(&ctx.state, &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, Block {ColumnHelper::create_column_with_name<DataTypeInt64>({6}),
                              ColumnHelper::create_column_with_name<DataTypeInt64>({15})}));
    }
}

struct AggOperatorTestWithGroupBy : public testing::Test {
public:
    void SetUp() override {}
};

TEST_F(AggOperatorTestWithGroupBy, test_need_finalize_only_key) {
    /*
    group by key  and sum(value)    
    +---------------+
    |column(Int64)  |
    +---------------+
    |              1|
    |              2|
    |              3|
    |              1|
    |              2|
    |              3|
    +---------------+

    +---------------+---------------+
    |(Int64)        |(Int64)        |
    +---------------+---------------+
    |              1|              2|
    |              2|              4|
    |              3|              6|
    +---------------+---------------+
*/

    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(ctx.pool, false, false));
    sink_op->_pool = &ctx.pool;
    EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
    sink_op->_probe_expr_ctxs =
            MockSlotRef::create_mock_contexts(std::make_shared<DataTypeInt64>());

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
    source_op->_without_key = false;
    source_op->_needs_finalize = true;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 1, 2, 3});
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block;
        bool eos = false;
        auto st = source_op->get_block(&ctx.state, &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, Block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3}),
                              ColumnHelper::create_column_with_name<DataTypeInt64>({2, 4, 6})}));
    }
}

TEST_F(AggOperatorTestWithGroupBy, test_need_finalize) {
    /*
         group by key   |  sum(value)    
        +---------------+---------------+
        |column(Int64)  |column(Int64)  |
        +---------------+---------------+
        |              1|              1|
        |              1|              1|
        |              2|            100|
        |              2|            100|
        |              2|            100|
        |              3|           1000|
        +---------------+---------------+

        +---------------+---------------+
        |(Int64)        |(Int64)        |
        +---------------+---------------+
        |              1|              2|
        |              2|            300|
        |              3|           1000|
        +---------------+---------------+
    */
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
            false, false));
    sink_op->_pool = &ctx.pool;
    EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
    sink_op->_probe_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
    source_op->_without_key = false;
    source_op->_needs_finalize = true;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2, 2, 2, 3}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block;
        bool eos = false;
        auto st = source_op->get_block(&ctx.state, &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(ColumnHelper::block_equal(
                block,
                Block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3}),
                       ColumnHelper::create_column_with_name<DataTypeInt64>({2, 300, 1000})}));
    }
}

TEST_F(AggOperatorTestWithGroupBy, test_need_finalize_mem_reuse_with_shared_output_columns) {
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
            false, false));
    sink_op->_pool = &ctx.pool;
    EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
    sink_op->_probe_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
    source_op->_without_key = false;
    source_op->_needs_finalize = true;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2, 2, 2, 3}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({}),
                 ColumnHelper::create_column_with_name<DataTypeInt64>({})};
    auto old_key_column = block.get_by_position(0).column;
    auto old_value_column = block.get_by_position(1).column;
    bool eos = false;
    auto st = source_op->get_block(&ctx.state, &block, &eos);
    ASSERT_TRUE(st.ok()) << st.to_string();

    EXPECT_TRUE(eos);
    EXPECT_EQ(old_key_column->size(), 0);
    EXPECT_EQ(old_value_column->size(), 0);
    EXPECT_TRUE(ColumnHelper::block_equal(
            block, Block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3}),
                          ColumnHelper::create_column_with_name<DataTypeInt64>({2, 300, 1000})}));
}

TEST_F(AggOperatorTestWithGroupBy, test_no_need_finalize_mem_reuse_with_shared_output_columns) {
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
            false, false));
    sink_op->_pool = &ctx.pool;
    EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
    sink_op->_probe_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
    source_op->_without_key = false;
    source_op->_needs_finalize = false;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2, 2, 2, 3}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    const auto* aggregate_function = sink_op->_aggregate_evaluators[0];
    auto serialized_type = aggregate_function->get_serialized_type();
    Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({}),
                 ColumnWithTypeAndName(aggregate_function->create_serialize_column(),
                                       serialized_type, "")};
    auto old_key_column = block.get_by_position(0).column;
    auto old_value_column = block.get_by_position(1).column;
    bool eos = false;
    auto st = source_op->get_block(&ctx.state, &block, &eos);
    ASSERT_TRUE(st.ok()) << st.to_string();

    EXPECT_TRUE(eos);
    EXPECT_EQ(block.rows(), 3);
    EXPECT_EQ(old_key_column->size(), 0);
    EXPECT_EQ(old_value_column->size(), 0);
    EXPECT_TRUE(check_and_get_column<ColumnFixedLengthObject>(*block.get_by_position(1).column));
}

TEST_F(AggOperatorTestWithGroupBy, test_2_phase) {
    /*
         group by key   |  sum(value)    
        +---------------+---------------+
        |column(Int64)  |column(Int64)  |
        +---------------+---------------+
        |              1|              1|
        |              1|              1|
        |              2|            100|
        |              2|            100|
        |              2|            100|
        |              3|           1000|
        +---------------+---------------+

        +---------------+---------------+
        |(Int64)        |(Int64)        |
        +---------------+---------------+
        |              1|              2|
        |              2|            300|
        |              3|           1000|
        +---------------+---------------+
    */
    auto phase1 = []() {
        OperatorContext ctx;
        auto sink_op = std::make_shared<MockAggsinkOperator>();
        sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
                ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
                false, false));
        sink_op->_pool = &ctx.pool;
        EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
        sink_op->_probe_expr_ctxs =
                MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

        auto source_op = std::make_shared<MockAggSourceOperator>();
        source_op->set_mock_row_descriptor(new MockRowDescriptor {
                {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
        source_op->_without_key = false;
        source_op->_needs_finalize = false;
        EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

        auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

        {
            Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2, 2, 2, 3}),
                         ColumnHelper::create_column_with_name<DataTypeInt64>(
                                 {1, 1, 100, 100, 100, 1000})};
            auto st = sink_op->sink(&ctx.state, &block, true);
            EXPECT_TRUE(st.ok()) << st.msg();
        }

        {
            Block block;
            bool eos = false;
            auto st = source_op->get_block(&ctx.state, &block, &eos);
            EXPECT_TRUE(st.ok()) << st.msg();
            return block;
        }
    };

    auto phase2 = [](Block& serialize_block) {
        OperatorContext ctx;
        auto sink_op = std::make_shared<MockAggsinkOperator>();
        sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
                ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
                true, false));
        sink_op->_pool = &ctx.pool;
        EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
        sink_op->_probe_expr_ctxs =
                MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

        auto source_op = std::make_shared<MockAggSourceOperator>();
        source_op->set_mock_row_descriptor(new MockRowDescriptor {
                {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
        source_op->_without_key = false;
        source_op->_needs_finalize = true;
        EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

        auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

        {
            auto st = sink_op->sink(&ctx.state, &serialize_block, true);
            EXPECT_TRUE(st.ok()) << st.msg();
        }

        {
            Block block;
            bool eos = false;
            auto st = source_op->get_block(&ctx.state, &block, &eos);
            EXPECT_TRUE(st.ok()) << st.msg();
            EXPECT_TRUE(ColumnHelper::block_equal(
                    block,
                    Block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3}),
                           ColumnHelper::create_column_with_name<DataTypeInt64>({2, 300, 1000})}));
        }
    };
    auto block = phase1();
    phase2(block);
}

TEST_F(AggOperatorTestWithGroupBy, other_case_1) {
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
            false, false));
    sink_op->_pool = &ctx.pool;
    EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
    sink_op->_is_merge = true;
    sink_op->_probe_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &ctx.pool});
    source_op->_without_key = false;
    source_op->_needs_finalize = false;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2, 2, 2, 3}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
}

TEST(AggOperatorTestWithOutGroupBy, other_case_1) {
    OperatorContext ctx;

    auto sink_op = create_agg_sink_op(ctx, false, true);

    sink_op->_is_merge = true;

    auto source_op = create_agg_source_op(ctx, true, true);

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source_op->get_block(&ctx.state, &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 1);
        EXPECT_TRUE(
                ColumnHelper::block_equal(block, ColumnHelper::create_block<DataTypeInt64>({6})));
    }
}

TEST(AggOperatorTestWithOutGroupBy, other_case_2) {
    OperatorContext ctx;

    auto sink_op = create_agg_sink_op(ctx, false, true);

    sink_op->_is_merge = true;

    auto source_op = create_agg_source_op(ctx, true, true);

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    static_cast<AggSharedState*>(shared_state.get())->make_nullable_keys.push_back(0);

    auto* local_state =
            static_cast<AggLocalState*>(ctx.state.get_local_state(source_op->operator_id()));

    Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
    local_state->make_nullable_output_key(&block);
    EXPECT_TRUE(ColumnHelper::block_equal(block, ColumnHelper::create_nullable_block<DataTypeInt64>(
                                                         {1, 2, 3}, {false, false, false})));
}

TEST_F(AggOperatorTestWithGroupBy, NullableOutputDoesNotChangePackedKeyLayout) {
    test::set_config(config::topn_agg_limit_multiplier, int16_t {2});
    for (bool ordered : {false, true}) {
        SCOPED_TRACE(ordered);
        OperatorContext ctx;
        auto key_type = std::make_shared<DataTypeInt16>();
        auto sum_type = std::make_shared<DataTypeInt64>();
        auto sink = std::make_shared<MockAggsinkOperator>();
        sink->_pool = &ctx.pool;
        sink->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
                ctx.pool, MockSlotRef::create_mock_contexts(2, sum_type)));
        sink->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(DataTypes {key_type, key_type});
        // Only the output tuple widens the first key to nullable. The packed input has no bitmap.
        sink->_make_nullable_keys = {0};
        sink->_have_conjuncts = false;
        sink->_limit = ordered ? 1 : -1;
        sink->_do_sort_limit = ordered;
        sink->_order_directions = {1, 1};
        sink->_null_directions = {1, 1};
        ASSERT_TRUE(sink->prepare(&ctx.state));

        auto source = std::make_shared<MockAggSourceOperator>();
        source->set_mock_row_descriptor(
                new MockRowDescriptor {{make_nullable(key_type), key_type, sum_type}, &ctx.pool});
        source->_without_key = false;
        source->_needs_finalize = true;
        ASSERT_TRUE(source->prepare(&ctx.state));
        auto shared_state = init_sink_and_source(sink, source, ctx);
        Block input {ColumnHelper::create_column_with_name<DataTypeInt16>({257, 257, 258}),
                     ColumnHelper::create_column_with_name<DataTypeInt16>({512, 512, 513}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({2, 5, 9})};
        ASSERT_TRUE(sink->sink(&ctx.state, &input, true));
        ASSERT_EQ(shared_state->cast<AggSharedState>()->reach_limit, ordered);
        Block output;
        bool eos = false;
        ASSERT_TRUE(source->get_block(&ctx.state, &output, &eos));
        ASSERT_TRUE(eos);
        Block expected {ColumnHelper::create_nullable_column_with_name<DataTypeInt16>(
                                {257, 258}, {false, false}),
                        ColumnHelper::create_column_with_name<DataTypeInt16>({512, 513}),
                        ColumnHelper::create_column_with_name<DataTypeInt64>({7, 9})};
        if (ordered) {
            expected.set_num_rows(1);
        }
        EXPECT_TRUE(ColumnHelper::block_equal(output, expected)) << output.dump_data();
    }
}

TEST_F(AggOperatorTestWithGroupBy, NullableKeysShareOneNullGroup) {
    OperatorContext ctx;
    auto sink_op = std::make_shared<MockAggsinkOperator>();
    sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>())));
    sink_op->_pool = &ctx.pool;
    EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
    sink_op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(
            std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()));

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()),
             std::make_shared<DataTypeInt64>()},
            &ctx.pool});
    source_op->_without_key = false;
    source_op->_needs_finalize = true;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block {ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                             {1, 2, 3, 1, 2, 3}, {false, false, false, true, true, true}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3, 4, 5, 6})};
        auto* local_state =
                static_cast<AggSinkOperatorX::LocalState*>(ctx.state.get_sink_local_state());

        ASSERT_TRUE(sink_op->sink(&ctx.state, &block, true).ok());
        EXPECT_EQ(local_state->get_hash_table_size(), 4); // [1,2,3,null]
        EXPECT_EQ(local_state->_places[3], local_state->_places[4]);
        EXPECT_EQ(local_state->_places[4], local_state->_places[5]);
    }

    // The three ordinary keys fill the first intermediate block exactly.
    // A spill or a streaming consumer must receive the NULL group on the next pull.
    ctx.state._batch_size = 3;
    Block output;
    bool eos = false;
    ASSERT_TRUE(source_op->get_serialized_block(&ctx.state, &output, &eos).ok());
    ASSERT_EQ(output.rows(), 3);
    EXPECT_FALSE(eos);
    output.clear_column_data();
    ASSERT_TRUE(source_op->get_serialized_block(&ctx.state, &output, &eos).ok());
    ASSERT_EQ(output.rows(), 1);
    EXPECT_TRUE(eos);
    EXPECT_TRUE(
            assert_cast<const ColumnNullable&>(*output.get_by_position(0).column).is_null_at(0));
}

TEST_F(AggOperatorTestWithGroupBy, other_case_3) {
    auto phase1 = []() {
        OperatorContext ctx;
        auto sink_op = std::make_shared<MockAggsinkOperator>();
        sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
                ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
                false, false));
        sink_op->_pool = &ctx.pool;
        EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
        sink_op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(
                0, std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()));

        auto source_op = std::make_shared<MockAggSourceOperator>();
        source_op->set_mock_row_descriptor(new MockRowDescriptor {
                {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()),
                 std::make_shared<DataTypeInt64>()},
                &ctx.pool});
        source_op->_without_key = false;
        source_op->_needs_finalize = false;
        EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

        auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

        {
            Block block {ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                                 {1, 1, 2, 2, 2, 3}, {false, false, false, true, false, false}),
                         ColumnHelper::create_column_with_name<DataTypeInt64>(
                                 {1, 1, 100, 100, 100, 1000})};
            auto st = sink_op->sink(&ctx.state, &block, true);
            EXPECT_TRUE(st.ok()) << st.msg();
        }

        {
            Block block;
            bool eos = false;
            auto st = source_op->get_block(&ctx.state, &block, &eos);
            EXPECT_TRUE(st.ok()) << st.msg();
            return block;
        }
    };

    auto phase2 = [](Block& serialize_block) {
        OperatorContext ctx;
        auto sink_op = std::make_shared<MockAggsinkOperator>();
        sink_op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
                ctx.pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()),
                true, false));
        sink_op->_pool = &ctx.pool;
        EXPECT_TRUE(sink_op->prepare(&ctx.state).ok());
        sink_op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(
                0, std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()));

        auto source_op = std::make_shared<MockAggSourceOperator>();
        source_op->set_mock_row_descriptor(new MockRowDescriptor {
                {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()),
                 std::make_shared<DataTypeInt64>()},
                &ctx.pool});
        source_op->_without_key = false;
        source_op->_needs_finalize = true;
        EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

        auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

        {
            auto st = sink_op->sink(&ctx.state, &serialize_block, true);
            EXPECT_TRUE(st.ok()) << st.msg();
        }

        {
            Block block;
            bool eos = false;
            auto st = source_op->get_block(&ctx.state, &block, &eos);
            EXPECT_TRUE(st.ok()) << st.msg();

            std::cout << block.dump_data() << std::endl;
            EXPECT_TRUE(ColumnHelper::block_equal(
                    block, Block {ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                                          {1, 2, 3, 0}, {false, false, false, true}),
                                  ColumnHelper::create_column_with_name<DataTypeInt64>(
                                          {2, 200, 1000, 100})}));
        }
    };
    auto block = phase1();
    phase2(block);
}

TEST(AggOperatorTestWithOutGroupBy, other_case_3) {
    OperatorContext ctx;

    auto sink_op = create_agg_sink_op(ctx, false, true);

    sink_op->_is_merge = true;

    auto source_op = std::make_shared<MockAggSourceOperator>();
    source_op->set_mock_row_descriptor(new MockRowDescriptor {
            {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())}, &ctx.pool});
    source_op->_without_key = true;
    source_op->_needs_finalize = true;
    EXPECT_TRUE(source_op->prepare(&ctx.state).ok());

    auto shared_state = init_sink_and_source(sink_op, source_op, ctx);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
        auto st = sink_op->sink(&ctx.state, &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source_op->get_block(&ctx.state, &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 1);
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_nullable_block<DataTypeInt64>({6}, {false})));
    }
}

} // namespace doris
