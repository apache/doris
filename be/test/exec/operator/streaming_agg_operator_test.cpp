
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

#include <array>
#include <cstring>
#include <initializer_list>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/value/bitmap_value.h"
#include "exec/exchange/local_exchange_source_operator.h"
#include "exec/operator/aggregation_sink_operator.h"
#include "exec/operator/aggregation_source_operator.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/operator_helper.h"
#include "exec/operator/streaming_agg_memory_limit.h"
#include "exec/operator/streaming_aggregation_operator.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/io_context.h"
#include "runtime/workload_management/memory_context.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_agg_fn_evaluator.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"
#include "util/jsonb_document.h"

namespace doris {

struct MockStreamingAggOperatorX : public StreamingAggOperatorX {
    using StreamingAggOperatorX::StreamingAggOperatorX;

    Status _init_probe_expr_ctx(RuntimeState* state) override { return Status::OK(); }

    Status _init_aggregate_evaluators(RuntimeState* state) override { return Status::OK(); }
};

struct MockStreamingAggLocalState : public StreamingAggLocalState {
    MockStreamingAggLocalState(RuntimeState* state, OperatorXBase* parent)
            : StreamingAggLocalState(state, parent) {}

    bool _should_not_do_pre_agg(size_t rows) override {
        static_cast<void>(_should_expand_preagg_hash_tables()); // mock the function
        static_cast<void>(_memory_usage());                     // mock the function
        const bool real_decision = StreamingAggLocalState::_should_not_do_pre_agg(rows);
        return use_real_decision ? real_decision : should_not_do_pre_agg;
    }

    bool should_not_do_pre_agg = false;
    bool use_real_decision = false;
};

class MockStreamingAggOperatorChildOperator : public OperatorXBase {
public:
    Status get_block_after_projects(RuntimeState* state, Block* block, bool* eos) override {
        return Status::OK();
    }

    Status get_block_impl(RuntimeState* state, Block* block, bool* eos) override {
        return Status::OK();
    }
    Status setup_local_state(RuntimeState* state, LocalStateInfo& info) override {
        return Status::OK();
    }

    void set_mock_row_desc(std::unique_ptr<MockRowDescriptor> row_desc) {
        _mock_row_desc = std::move(row_desc);
        _row_descriptor = *_mock_row_desc;
    }

private:
    std::unique_ptr<MockRowDescriptor> _mock_row_desc;
};
struct StreamingAggOperatorTest : public testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        op = std::make_shared<MockStreamingAggOperatorX>();
        child_op = std::make_shared<MockStreamingAggOperatorChildOperator>();
        child_op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt64>(),
                                          std::make_shared<DataTypeInt64>()},
                &pool));
    }

    std::shared_ptr<MockStreamingAggOperatorX> op;
    std::shared_ptr<MockStreamingAggOperatorChildOperator> child_op;

    std::shared_ptr<MockRuntimeState> state;

    RuntimeProfile profile {""};

    MockStreamingAggLocalState* local_state = nullptr;

    ObjectPool pool;
};

TEST(StreamingAggMemoryLimitTest, budget_floor_and_fixed_limit) {
    constexpr int64_t MB = 1024 * 1024;
    // One fifth of the per-task share of the query limit.
    EXPECT_EQ(streaming_agg_memory_limit(5000 * MB, 5, 0), size_t(200 * MB));
    // parallel_tasks <= 0 is treated as 1.
    EXPECT_EQ(streaming_agg_memory_limit(1000 * MB, 0, 0), size_t(200 * MB));
    // Floor: a small query limit still leaves twice the last cache tier (32MB) ...
    EXPECT_EQ(streaming_agg_memory_limit(2048 * MB, 16, 0), size_t(32 * MB));
    // ... but never more than the per-task share of the query limit.
    EXPECT_EQ(streaming_agg_memory_limit(64 * MB, 16, 0), size_t(4 * MB));
    EXPECT_EQ(streaming_agg_memory_limit(10, 2, 0), size_t(5));
    // A positive query limit smaller than the task count still yields a cap, never "no cap".
    EXPECT_EQ(streaming_agg_memory_limit(1, 2, 0), size_t(1));
    EXPECT_EQ(streaming_agg_memory_limit(1, 2, 256 * MB), size_t(1));
    // The fixed bound (spill_streaming_agg_mem_limit) is applied last: it never raises the
    // budget, and an explicit small value beats the floor.
    EXPECT_EQ(streaming_agg_memory_limit(5000 * MB, 5, 256 * MB), size_t(200 * MB));
    EXPECT_EQ(streaming_agg_memory_limit(50000 * MB, 5, 256 * MB), size_t(256 * MB));
    EXPECT_EQ(streaming_agg_memory_limit(2048 * MB, 16, 8 * MB), size_t(8 * MB));
    // Unknown query limit: only the fixed bound, or no cap at all.
    EXPECT_EQ(streaming_agg_memory_limit(0, 4, 256 * MB), size_t(256 * MB));
    EXPECT_EQ(streaming_agg_memory_limit(-1, 4, 0), size_t(0));
}

TEST_F(StreamingAggOperatorTest, test1) {
    auto* memory_context = state->get_query_ctx()->resource_ctx()->memory_context();
    memory_context->set_mem_limit(5000LL * 1024 * 1024);
    op->set_parallel_tasks(5);

    op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()), false,
            false));
    op->_pool = &pool;
    op->_needs_finalize = false;

    EXPECT_TRUE(op->set_child(child_op));

    EXPECT_TRUE(op->prepare(state.get()).ok());
    op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

    {
        auto local_state = std::make_unique<MockStreamingAggLocalState>(state.get(), op.get());
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};

        EXPECT_TRUE(local_state->init(state.get(), info).ok());
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state));
    }

    {
        local_state =
                static_cast<MockStreamingAggLocalState*>(state->get_local_state(op->operator_id()));
        EXPECT_TRUE(local_state->open(state.get()).ok());
        auto* memory_use_limit = local_state->custom_profile()->get_counter("MemoryUseLimit");
        ASSERT_NE(memory_use_limit, nullptr);
        EXPECT_EQ(memory_use_limit->value(), 200 * 1024 * 1024);
    }

    {
        memory_context->set_mem_limit(2500LL * 1024 * 1024);
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2, 2, 2, 3}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
        EXPECT_EQ(local_state->custom_profile()->get_counter("MemoryUseLimit")->value(),
                  100 * 1024 * 1024);
    }

    {
        // With spilling enabled, spill_streaming_agg_mem_limit caps the budget.
        state->set_enable_spill(true);
        op->_spill_streaming_agg_mem_limit = 16 * 1024 * 1024;
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({1, 100, 1000})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_EQ(local_state->custom_profile()->get_counter("MemoryUseLimit")->value(),
                  16 * 1024 * 1024);
    }

    {
        // Low-memory mode never raises a tighter bound.
        op->_spill_streaming_agg_mem_limit = 512 * 1024;
        op->set_low_memory_mode(state.get());
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({2, 2, 2, 2, 4, 4}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 4);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
        EXPECT_EQ(local_state->custom_profile()->get_counter("MemoryUseLimit")->value(),
                  512 * 1024);
    }

    { EXPECT_TRUE(local_state->close(state.get()).ok()); }
}

TEST_F(StreamingAggOperatorTest, memory_limit_pass_through_and_recover) {
    // A real aggregate function so that the pass-through serialization path is exercised.
    op->_aggregate_evaluators.push_back(create_agg_fn(pool, "sum",
                                                      {std::make_shared<DataTypeInt64>()},
                                                      std::make_shared<DataTypeInt64>(), false));
    op->_pool = &pool;
    op->_needs_finalize = false;
    // A LIMIT pushed down to this local stage (pure distinct through the regular operator).
    op->_limit = 2;
    op->set_parallel_tasks(5);

    EXPECT_TRUE(op->set_child(child_op));
    EXPECT_TRUE(op->prepare(state.get()).ok());
    op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());

    {
        auto local_state = std::make_unique<MockStreamingAggLocalState>(state.get(), op.get());
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        EXPECT_TRUE(local_state->init(state.get(), info).ok());
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state));
    }
    local_state =
            static_cast<MockStreamingAggLocalState*>(state->get_local_state(op->operator_id()));
    EXPECT_TRUE(local_state->open(state.get()).ok());
    // Let the production decision drive push() instead of the mock's fixed answer.
    local_state->use_real_decision = true;
    auto* memory_context = state->get_query_ctx()->resource_ctx()->memory_context();
    auto* memory_use_limit = local_state->custom_profile()->get_counter("MemoryUseLimit");
    auto* io_context = state->get_query_ctx()->resource_ctx()->io_context();

    {
        memory_context->set_mem_limit(5000LL * 1024 * 1024);
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(local_state->_get_hash_table_size(), 2);
        EXPECT_EQ(local_state->_pre_aggregated_block->rows(), 0);
    }

    {
        // Query limit lowered below the current usage: the block passes through untouched, the
        // hash table does not grow, and the duplicate keys do not count against the limit.
        memory_context->set_mem_limit(10);
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({100, 1000, 1000}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({2, 3, 3})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(memory_use_limit->value(), 2); // 10 / 5 tasks, floor capped by the share
        EXPECT_EQ(local_state->_get_hash_table_size(), 2);
        EXPECT_EQ(local_state->_pre_aggregated_block->rows(), 3);

        // Pass-through rows are not counted against the pushed-down limit (no eos), but they
        // are still reported as processed rows.
        const int64_t process_rows_before = io_context->process_rows();
        Block out;
        bool eos = false;
        EXPECT_TRUE(op->pull(state.get(), &out, &eos).ok());
        EXPECT_EQ(out.rows(), 3);
        EXPECT_FALSE(eos);
        EXPECT_EQ(io_context->process_rows(), process_rows_before + 3);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
    }

    {
        // Query limit restored: aggregation resumes against the retained hash table.
        memory_context->set_mem_limit(5000LL * 1024 * 1024);
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1000, 1}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({3, 4})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(local_state->_get_hash_table_size(), 4);
        EXPECT_EQ(local_state->_pre_aggregated_block->rows(), 0);
    }

    { EXPECT_TRUE(local_state->close(state.get()).ok()); }
}

TEST_F(StreamingAggOperatorTest, sort_limit_boundary_survives_pass_through_and_recover) {
    // TopN(k ASC, 2) pushed down as a sort limit on the group key, with a real aggregate so
    // that the pass-through serialization path is exercised. The mock sum reads column 0 and
    // the group key slot reads column 1.
    op->_aggregate_evaluators.push_back(create_agg_fn(pool, "sum",
                                                      {std::make_shared<DataTypeInt64>()},
                                                      std::make_shared<DataTypeInt64>(), false));
    op->_pool = &pool;
    op->_needs_finalize = false;
    op->_do_sort_limit = true;
    op->_sort_limit = 2;
    op->_order_directions = {1};
    op->_null_directions = {1};
    op->set_parallel_tasks(5);

    EXPECT_TRUE(op->set_child(child_op));
    EXPECT_TRUE(op->prepare(state.get()).ok());
    op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());

    {
        auto local_state = std::make_unique<MockStreamingAggLocalState>(state.get(), op.get());
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        EXPECT_TRUE(local_state->init(state.get(), info).ok());
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state));
    }
    local_state =
            static_cast<MockStreamingAggLocalState*>(state->get_local_state(op->operator_id()));
    EXPECT_TRUE(local_state->open(state.get()).ok());
    local_state->use_real_decision = true;
    auto* memory_context = state->get_query_ctx()->resource_ctx()->memory_context();

    auto boundary_key = [&]() {
        return local_state->limit_columns[0]->get_int(local_state->limit_columns_min);
    };

    {
        // Two groups seed the heap: candidates {10, 20}, boundary 20.
        memory_context->set_mem_limit(5000LL * 1024 * 1024);
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({10, 20})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(local_state->_get_hash_table_size(), 2);
        EXPECT_EQ(local_state->need_do_sort_limit, 1);
        EXPECT_EQ(boundary_key(), 20);
    }

    {
        // Query limit lowered: the mixed block passes through. Key 30 is beyond the boundary
        // and is dropped; key 5 is forwarded without entering the hash table, so it must not
        // tighten the boundary either.
        memory_context->set_mem_limit(10);
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({5, 30})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(local_state->_get_hash_table_size(), 2);
        EXPECT_EQ(local_state->_pre_aggregated_block->rows(), 1);
        EXPECT_EQ(local_state->_pre_aggregated_block->get_by_position(0).column->get_int(0), 5);
        EXPECT_EQ(boundary_key(), 20);

        Block out;
        bool eos = false;
        EXPECT_TRUE(op->pull(state.get(), &out, &eos).ok());
        EXPECT_EQ(out.rows(), 1);
        EXPECT_FALSE(eos);
    }

    {
        // Query limit restored: key 5 is new to the hash table and enters the heap exactly
        // once, so the candidates become {5, 10} with boundary 10, not {5, 5}.
        memory_context->set_mem_limit(5000LL * 1024 * 1024);
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({5})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_EQ(local_state->_pre_aggregated_block->rows(), 0);
        EXPECT_EQ(boundary_key(), 10);
    }

    {
        // Key 7 belongs in the TopN result {5, 7}: it must be kept, and it tightens the
        // boundary to 7.
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({7})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(local_state->_get_hash_table_size(), 4);
        EXPECT_EQ(boundary_key(), 7);
    }

    {
        // Key 8 is beyond the boundary and is dropped without touching the hash table.
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1}),
                     ColumnHelper::create_column_with_name<DataTypeInt64>({8})};
        auto st = op->push(state.get(), &block, false);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(local_state->_get_hash_table_size(), 4);
        EXPECT_EQ(local_state->_pre_aggregated_block->rows(), 0);
        EXPECT_EQ(boundary_key(), 7);
    }

    { EXPECT_TRUE(local_state->close(state.get()).ok()); }
}

TEST_F(StreamingAggOperatorTest, require_hash_shuffle_after_non_hash_local_exchange) {
    state->_query_options.__set_enable_local_exchange_before_agg(false);
    op->_needs_finalize = false;
    op->_partition_exprs.emplace_back();

    OperatorPtr child = std::make_shared<LocalExchangeSourceOperatorX>();
    EXPECT_TRUE(child->init(TLocalPartitionType::ADAPTIVE_PASSTHROUGH).ok());
    EXPECT_TRUE(op->set_child(child));

    const auto distribution = op->required_data_distribution(state.get());
    EXPECT_EQ(TLocalPartitionType::GLOBAL_EXECUTION_HASH_SHUFFLE, distribution.distribution_type);
}

TEST_F(StreamingAggOperatorTest, test2) {
    op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()), false,
            false));
    op->_pool = &pool;
    op->_needs_finalize = false;

    EXPECT_TRUE(op->set_child(child_op));

    EXPECT_TRUE(op->prepare(state.get()).ok());
    op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

    {
        auto local_state = std::make_unique<MockStreamingAggLocalState>(state.get(), op.get());
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};

        EXPECT_TRUE(local_state->init(state.get(), info).ok());
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state));
    }

    {
        local_state =
                static_cast<MockStreamingAggLocalState*>(state->get_local_state(op->operator_id()));
        EXPECT_TRUE(local_state->open(state.get()).ok());
    }

    {
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 2, 2, 2, 3}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
    }

    {
        local_state->should_not_do_pre_agg = true;
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({2, 2, 2, 2, 4, 4}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_FALSE(op->need_more_input_data(state.get()));
    }

    {
        bool eos = false;
        Block block;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        EXPECT_EQ(block.rows(), 6);
    }

    {
        op->_make_nullable_keys = {0}; // make key nullable
        bool eos = false;
        Block block;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 3);
    }

    { EXPECT_TRUE(local_state->close(state.get()).ok()); }
}

TEST_F(StreamingAggOperatorTest, test3) {
    op->_aggregate_evaluators.push_back(create_mock_agg_fn_evaluator(
            pool, MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>()), false,
            false));
    op->_pool = &pool;
    op->_needs_finalize = false;

    EXPECT_TRUE(op->set_child(child_op));

    EXPECT_TRUE(op->prepare(state.get()).ok());
    op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(
            0, std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()));

    {
        auto local_state = std::make_unique<MockStreamingAggLocalState>(state.get(), op.get());
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};

        EXPECT_TRUE(local_state->init(state.get(), info).ok());
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state));
    }

    {
        local_state =
                static_cast<MockStreamingAggLocalState*>(state->get_local_state(op->operator_id()));
        EXPECT_TRUE(local_state->open(state.get()).ok());
    }

    {
        Block block {
                ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                        {1, 1, 2, 2, 2, 3}, {false, false, false, false, false, true}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
    }

    {
        local_state->should_not_do_pre_agg = true;
        Block block {
                ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                        {2, 2, 2, 2, 4, 4}, {false, false, false, false, false, false}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_FALSE(op->need_more_input_data(state.get()));
    }

    {
        bool eos = false;
        Block block;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        EXPECT_EQ(block.rows(), 6);
    }

    {
        op->_make_nullable_keys = {0}; // make key nullable
        bool eos = false;
        Block block;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 3);
    }

    { EXPECT_TRUE(local_state->close(state.get()).ok()); }
}

TEST_F(StreamingAggOperatorTest, test4) {
    op->_aggregate_evaluators.push_back(create_agg_fn(pool, "bitmap_union",
                                                      {std::make_shared<DataTypeBitMap>()},
                                                      std::make_shared<DataTypeBitMap>(), false));
    op->_pool = &pool;
    op->_needs_finalize = false;

    EXPECT_TRUE(op->set_child(child_op));

    EXPECT_TRUE(op->prepare(state.get()).ok());
    op->_probe_expr_ctxs = MockSlotRef::create_mock_contexts(
            1, std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()));

    {
        auto local_state = std::make_unique<MockStreamingAggLocalState>(state.get(), op.get());
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};

        EXPECT_TRUE(local_state->init(state.get(), info).ok());
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state));
    }

    {
        local_state =
                static_cast<MockStreamingAggLocalState*>(state->get_local_state(op->operator_id()));
        EXPECT_TRUE(local_state->open(state.get()).ok());
    }

    {
        std::vector<BitmapValue> bitmaps = {BitmapValue(1), BitmapValue(2), BitmapValue(3),
                                            BitmapValue(4), BitmapValue(5), BitmapValue(6)};

        Block block {ColumnHelper::create_column_with_name<DataTypeBitMap>(bitmaps),
                     ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                             {1, 1, 2, 2, 2, 3}, {false, false, false, false, false, true})};
        local_state->should_not_do_pre_agg = false;
        local_state->_should_expand_hash_table = true;
        std::cout << block.dump_data() << std::endl;
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 3);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
    }

    {
        local_state->should_not_do_pre_agg = false;
        local_state->_should_expand_hash_table = false;
        std::vector<BitmapValue> bitmaps2 = {BitmapValue(6), BitmapValue(7),  BitmapValue(8),
                                             BitmapValue(9), BitmapValue(10), BitmapValue(11)};
        Block block {ColumnHelper::create_column_with_name<DataTypeBitMap>(bitmaps2),
                     ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                             {2, 2, 2, 2, 4, 4}, {false, false, false, false, false, false})};
        std::cout << block.dump_data() << std::endl;
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 4);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
    }

    {
        bool eos = false;
        Block block;
        auto st = op->pull(state.get(), &block, &eos);
        std::cout << block.dump_data() << std::endl;
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 4);
        std::vector<BitmapValue> bitmaps_res = {BitmapValue({1, 2}),
                                                BitmapValue({3, 4, 5, 6, 7, 8, 9}),
                                                BitmapValue({10, 11}), BitmapValue(6)};
        Block res_block {ColumnHelper::create_nullable_column_with_name<DataTypeInt64>(
                                 {1, 2, 4, 5}, {false, false, false, true}),
                         ColumnHelper::create_column_with_name<DataTypeBitMap>(bitmaps_res)};
        // In the past, because of the to_string implementation problem of bitmap, the specific implementation of different interfaces of two to_strings was different, resulting in different results.
        // Annotate the case for the time being, and delete one of the bottoms in the futur
        // EXPECT_TRUE(ColumnHelper::block_equal_with_sort(block, res_block))
        //         << "Expected: " << res_block.dump_data() << ", but got: " << block.dump_data();
    }

    { EXPECT_TRUE(local_state->close(state.get()).ok()); }
}

namespace {

auto key_strings(std::initializer_list<std::string_view> values) {
    auto col = ColumnString::create();
    for (auto value : values) {
        col->insert_data(value.data(), value.size());
    }
    return col;
}

TEST_F(StreamingAggOperatorTest, short_string_cache_hit_and_batch_fallback) {
    auto key_type = std::make_shared<DataTypeString>();
    auto value_type = std::make_shared<DataTypeInt64>();
    MockDescriptorTbl descriptors({key_type, key_type, value_type}, &pool);
    TPlanNode plan;
    plan.__set_node_type(TPlanNodeType::AGGREGATION_NODE);
    plan.__set_limit(-1);
    plan.__set_row_tuples({0});
    plan.agg_node.__set_is_first_phase(true);
    plan.agg_node.__set_need_finalize(false);
    op = std::make_shared<MockStreamingAggOperatorX>(&pool, -1, plan, descriptors);
    child_op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
            std::vector<DataTypePtr> {value_type, key_type, key_type}, &pool));
    ASSERT_TRUE(op->set_child(child_op));
    ASSERT_TRUE(op->init(plan, state.get()).ok());
    op->_aggregate_evaluators.push_back(
            create_agg_fn(pool, "sum", {value_type}, value_type, false));
    op->_probe_expr_ctxs = {MockSlotRef::create_mock_context(1, key_type),
                            MockSlotRef::create_mock_context(2, key_type)};
    ASSERT_TRUE(op->prepare(state.get()).ok());

    auto owned_state = std::make_unique<StreamingAggLocalState>(state.get(), op.get());
    auto* agg_state = owned_state.get();
    LocalStateInfo info {.parent_profile = &profile,
                         .scan_ranges = {},
                         .shared_state = nullptr,
                         .shared_state_map = {},
                         .task_idx = 0};
    ASSERT_TRUE(agg_state->init(state.get(), info).ok());
    state->resize_op_id_to_local_state(-100);
    state->emplace_local_state(op->operator_id(), std::move(owned_state));
    ASSERT_TRUE(agg_state->open(state.get()).ok());
    Defer close_state {[&] { EXPECT_TRUE(agg_state->close(state.get()).ok()); }};

    const auto* hits = agg_state->custom_profile()->get_counter("PackedGroupKeyRows");
    const auto* fallback = agg_state->custom_profile()->get_counter("PackedGroupKeyFallbackRows");
    const auto* seeded = agg_state->custom_profile()->get_counter("PackedGroupKeySeedRows");
    ASSERT_NE(hits, nullptr);
    ASSERT_NE(fallback, nullptr);
    ASSERT_NE(seeded, nullptr);
    auto push_batch = [&](std::initializer_list<std::string_view> left,
                          std::initializer_list<std::string_view> right,
                          const std::vector<int64_t>& values) {
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>(values),
                     {key_strings(left), key_type, "left"},
                     {key_strings(right), key_type, "right"}};
        return op->push(state.get(), &block, false);
    };
    ASSERT_TRUE(push_batch({"A", "B"}, {"x", "y"}, {1, 2}).ok());
    EXPECT_EQ(hits->value(), 0);
    EXPECT_EQ(fallback->value(), 2);
    EXPECT_EQ(seeded->value(), 2);

    ASSERT_TRUE(push_batch({"B", "A"}, {"y", "x"}, {4, 8}).ok());
    EXPECT_EQ(hits->value(), 2);
    EXPECT_EQ(fallback->value(), 2);

    // The first row hits, but the second uses a fresh slot in the same page.
    ASSERT_TRUE(push_batch({"A", "A"}, {"x", "z"}, {16, 32}).ok());
    EXPECT_EQ(hits->value(), 2);
    EXPECT_EQ(fallback->value(), 4);
    EXPECT_EQ(seeded->value(), 4);

    // The canonical table fits in the budget, but 64 new lookup pages push it over.
    constexpr size_t budget = 512 * 1024;
    constexpr int group_count = 64;
    state->set_enable_spill(true);
    op->_spill_streaming_agg_mem_limit = budget;
    auto push_many_groups = [&] {
        auto left = ColumnString::create();
        auto right = ColumnString::create();
        for (int key = 1; key <= group_count; ++key) {
            const auto byte = static_cast<char>(key);
            left->insert_data(&byte, 1);
            right->insert_data("X", 1);
        }
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>(
                             std::vector<int64_t>(group_count, 1)),
                     {std::move(left), key_type, "left"},
                     {std::move(right), key_type, "right"}};
        return op->push(state.get(), &block, false);
    };
    ASSERT_TRUE(push_many_groups().ok());
    ASSERT_TRUE(op->need_more_input_data(state.get()));
    ASSERT_NE(agg_state->_packed_group_keys, nullptr);
    const auto memory = agg_state->_memory_usage();
    ASSERT_GT(memory, budget);
    ASSERT_LE(memory - agg_state->_packed_group_keys->memory_usage(), budget);
    for (int batch = 0; batch < 3; ++batch) {
        ASSERT_TRUE(push_many_groups().ok());
        ASSERT_TRUE(op->need_more_input_data(state.get()));
    }
    EXPECT_EQ(agg_state->_packed_group_keys, nullptr);

    Block output;
    bool eos = false;
    ASSERT_TRUE(op->pull(state.get(), &output, &eos).ok());
    EXPECT_TRUE(eos);
    ASSERT_EQ(output.columns(), 3);
    ASSERT_EQ(output.rows(), 3 + group_count);
    std::map<std::pair<std::string, std::string>, int64_t> sums;
    for (size_t row = 0; row < output.rows(); ++row) {
        const auto left = output.get_by_position(0).column->get_data_at(row);
        const auto right = output.get_by_position(1).column->get_data_at(row);
        const auto serialized_sum = output.get_by_position(2).column->get_data_at(row);
        int64_t value = 0;
        ASSERT_EQ(serialized_sum.size, sizeof(value));
        std::memcpy(&value, serialized_sum.data, sizeof(value));
        sums.emplace(std::pair {left.to_string(), right.to_string()}, value);
    }
    decltype(sums) expected {{{"A", "x"}, 25}, {{"A", "z"}, 32}, {{"B", "y"}, 6}};
    for (int key = 1; key <= group_count; ++key) {
        expected[{std::string(1, static_cast<char>(key)), "X"}] = 4;
    }
    EXPECT_EQ(sums, expected);
}

TEST(PackedGroupKeyCacheTest, RememberVariableLengthKeysWithoutConflatingBoundaries) {
    PackedGroupKeyCache cache;
    auto left = key_strings({"paid", "refunded", "A", "AB", "ABCDEFGHIJKLM", "AB"});
    auto right = key_strings({"CN", "US", "BC", "C", "Z", std::string_view("C\0", 2)});
    std::array<char, 6> states {};
    std::array<AggregateDataPtr, 6> seeded {states.data(), &states[1], &states[2],
                                            &states[3],    &states[4], &states[5]};
    std::array<AggregateDataPtr, 6> places {};
    auto keys = cache.key_columns({left.get(), right.get()}, seeded.size());
    ASSERT_TRUE(keys);
    EXPECT_FALSE(cache.find_all(*keys, seeded.size(), places.data()));
    cache.remember(*keys, seeded.size(), seeded.data());

    const std::array<uint32_t, 6> order {5, 3, 0, 4, 3, 2};
    auto reordered_left = ColumnString::create();
    auto reordered_right = ColumnString::create();
    reordered_left->insert_indices_from(*left, order.data(), order.data() + order.size());
    reordered_right->insert_indices_from(*right, order.data(), order.data() + order.size());
    keys = cache.key_columns({reordered_left.get(), reordered_right.get()}, order.size());
    ASSERT_TRUE(keys);
    ASSERT_TRUE(cache.find_all(*keys, order.size(), places.data()));
    for (size_t i = 0; i < order.size(); ++i) {
        EXPECT_EQ(places[i], seeded[order[i]]);
    }
}

TEST(PackedGroupKeyCacheTest, ReleasesShortKeyCacheAboveCapacity) {
    PackedGroupKeyCache cache;
    const size_t initial = cache.memory_usage();
    auto small = key_strings({"paid", "new"});
    auto region = key_strings({"CN", "CA"});
    std::array<char, 65> states {};
    std::array<AggregateDataPtr, 2> small_states {states.data(), &states[1]};
    auto keys = cache.key_columns({small.get(), region.get()}, small_states.size());
    ASSERT_TRUE(keys);
    cache.remember(*keys, small_states.size(), small_states.data());
    EXPECT_GT(cache.memory_usage(), initial);

    auto many = ColumnString::create();
    auto regions = ColumnString::create();
    std::array<AggregateDataPtr, 65> many_states {};
    for (size_t i = 0; i < many_states.size(); ++i) {
        const auto key = "key" + std::to_string(i);
        many->insert_data(key.data(), key.size());
        regions->insert_data("CN", 2);
        many_states[i] = &states[i];
    }
    keys = cache.key_columns({many.get(), regions.get()}, many_states.size());
    ASSERT_TRUE(keys);
    cache.remember(*keys, many_states.size(), many_states.data());
    EXPECT_EQ(cache.memory_usage(), initial);
    EXPECT_FALSE(cache.key_columns({small.get(), region.get()}, small_states.size()));

    // The direct one-byte lookup remains available.
    auto byte = key_strings({"A", "B"});
    keys = cache.key_columns({byte.get(), byte.get()}, small_states.size());
    ASSERT_TRUE(keys);
    cache.remember(*keys, small_states.size(), small_states.data());
    std::array<AggregateDataPtr, 2> places {};
    ASSERT_TRUE(cache.find_all(*keys, places.size(), places.data()));
    EXPECT_EQ(places, small_states);
}

TEST(PackedGroupKeyCacheTest, RejectsOversizeRowsEvenWhenAverageFits) {
    PackedGroupKeyCache cache;
    auto small = key_strings({"paid", "new"});
    auto region = key_strings({"CN", "CA"});
    std::array<char, 2> states {};
    std::array<AggregateDataPtr, 2> expected {states.data(), &states[1]};
    auto keys = cache.key_columns({small.get(), region.get()}, expected.size());
    ASSERT_TRUE(keys);
    cache.remember(*keys, expected.size(), expected.data());

    auto mixed = key_strings({"a", "ABCDEFGHIJKLM"});
    keys = cache.key_columns({mixed.get(), region.get()}, expected.size());
    ASSERT_TRUE(keys);
    std::array<AggregateDataPtr, 2> places {};
    EXPECT_FALSE(cache.find_all(*keys, places.size(), places.data()));
    cache.remember(*keys, expected.size(), expected.data());
    EXPECT_FALSE(cache.key_columns({small.get(), region.get()}, expected.size()));
}

TEST(PackedGroupKeyCacheTest, RememberAndLookupSelectedRows) {
    PackedGroupKeyCache cache;
    auto left = key_strings({"A", "N", "N", "R"});
    auto right = key_strings({"F", "F", "O", "F"});
    std::array<char, 4> states {};
    std::array<AggregateDataPtr, 4> seeded {states.data(), &states[1], &states[2], &states[3]};
    std::array<AggregateDataPtr, 4> places {};
    auto keys = cache.key_columns({left.get(), right.get()}, 4);
    ASSERT_TRUE(keys);
    EXPECT_FALSE(cache.find_all(*keys, 4, places.data()));
    cache.remember(*keys, 4, seeded.data());

    // Materialize disjoint source rows, in a different order, with one repeated group.
    std::array<uint32_t, 4> selected {3, 0, 3, 2};
    auto a = ColumnString::create();
    auto b = ColumnString::create();
    a->insert_indices_from(*left, selected.data(), selected.data() + selected.size());
    b->insert_indices_from(*right, selected.data(), selected.data() + selected.size());
    keys = cache.key_columns({a.get(), b.get()}, selected.size());
    ASSERT_TRUE(keys);
    ASSERT_TRUE(cache.find_all(*keys, selected.size(), places.data()));
    for (size_t i = 0; i < selected.size(); ++i) {
        EXPECT_EQ(places[i], seeded[selected[i]]);
    }

    auto next = key_strings({"F", "F", "X", "F"});
    keys = cache.key_columns({left.get(), next.get()}, 4);
    ASSERT_TRUE(keys);
    EXPECT_FALSE(cache.find_all(*keys, 4, places.data()));
    keys = cache.key_columns({left.get(), right.get()}, 4);
    ASSERT_TRUE(keys);
    ASSERT_TRUE(cache.find_all(*keys, 4, places.data()));
    EXPECT_EQ(seeded, places);
}

TEST(PackedGroupKeyCacheTest, RejectAmbiguousOffsetsAndNulls) {
    PackedGroupKeyCache cache;
    auto mixed = key_strings({"", "AB"});
    auto plain = key_strings({"A", "B"});
    EXPECT_FALSE(cache.key_columns({mixed.get(), plain.get()}, 2));
    EXPECT_FALSE(cache.key_columns({plain.get(), mixed.get()}, 2));
    EXPECT_FALSE(cache.key_columns({plain.get()}, 2));
    EXPECT_FALSE(cache.key_columns({plain.get(), plain.get()}, 0));
    auto nulls = ColumnUInt8::create();
    nulls->get_data().push_back(0);
    nulls->get_data().push_back(1);
    auto nullable = ColumnNullable::create(key_strings({"A", "B"}), std::move(nulls));
    EXPECT_FALSE(cache.key_columns({nullable.get(), plain.get()}, 2));
    EXPECT_FALSE(cache.key_columns({plain.get(), nullable.get()}, 2));
    auto all_present = ColumnNullable::create(key_strings({"A", "B"}), ColumnUInt8::create(2, 0));
    EXPECT_TRUE(cache.key_columns({all_present.get(), plain.get()}, 2));
    EXPECT_FALSE(cache.key_columns({plain.get(), all_present.get()}, 2));
    EXPECT_FALSE(cache.key_columns({plain.get(), plain.get()}, 2));
    EXPECT_TRUE(cache.key_columns({all_present.get(), plain.get()}, 2));
}

TEST(PackedGroupKeyCacheTest, DistinguishAllBytePairsAcrossBatches) {
    std::vector<char> states(65536);
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                    "packed-group-key-pages");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto memory_consumption = [&] {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        return tracker->consumption();
    };
    const auto initial_charge = memory_consumption();
    auto cache = std::make_unique<PackedGroupKeyCache>();
    const size_t initial_usage = cache->memory_usage();
    constexpr size_t keys_per_batch = 256;
    const size_t num_batches = states.size() / keys_per_batch;
    // Seed the pairs in ascending order, then look them up in descending order.
    for (size_t batch = 0; batch < 2 * num_batches; ++batch) {
        const bool reverse = batch >= num_batches;
        auto left = ColumnString::create();
        auto right = ColumnString::create();
        std::array<AggregateDataPtr, keys_per_batch> expected {};
        std::array<AggregateDataPtr, keys_per_batch> places {};
        for (size_t row = 0; row < places.size(); ++row) {
            const size_t index = (batch % num_batches) * places.size() + row;
            const size_t group = reverse ? states.size() - 1 - index : index;
            char a = static_cast<char>(group >> 8);
            char b = static_cast<char>(group & 0xff);
            left->insert_data(&a, 1);
            right->insert_data(&b, 1);
            expected[row] = &states[group];
        }
        auto keys = cache->key_columns({left.get(), right.get()}, places.size());
        ASSERT_TRUE(keys);
        if (!reverse) {
            ASSERT_FALSE(cache->find_all(*keys, places.size(), places.data()));
            cache->remember(*keys, places.size(), expected.data());
        } else {
            ASSERT_TRUE(cache->find_all(*keys, places.size(), places.data()));
            ASSERT_EQ(expected, places);
        }
    }
    const size_t page_bytes = states.size() * sizeof(AggregateDataPtr);
    EXPECT_GE(cache->memory_usage() - initial_usage, page_bytes);
    EXPECT_EQ(memory_consumption() - initial_charge, static_cast<int64_t>(page_bytes));
    cache.reset();
    EXPECT_EQ(memory_consumption(), initial_charge);
}

} // namespace
} // namespace doris
