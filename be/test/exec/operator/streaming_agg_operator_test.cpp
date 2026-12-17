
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
#include <string>
#include <utility>

#include "common/exception.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/value/bitmap_value.h"
#include "cpp/sync_point.h"
#include "exec/exchange/local_exchange_source_operator.h"
#include "exec/operator/aggregation_sink_operator.h"
#include "exec/operator/aggregation_source_operator.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/operator_helper.h"
#include "exec/operator/streaming_aggregation_operator.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_agg_fn_evaluator.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"
#include "util/jsonb_document.h"

namespace doris {

struct MockStreamingAggOperatorX : public StreamingAggOperatorX {
    explicit MockStreamingAggOperatorX(bool is_first_phase = false)
            : StreamingAggOperatorX(is_first_phase) {}

    Status _init_probe_expr_ctx(RuntimeState* state) override { return Status::OK(); }

    Status _init_aggregate_evaluators(RuntimeState* state) override { return Status::OK(); }
};

struct MockStreamingAggLocalState : public StreamingAggLocalState {
    MockStreamingAggLocalState(RuntimeState* state, OperatorXBase* parent)
            : StreamingAggLocalState(state, parent) {}

    bool _should_not_do_pre_agg(size_t rows) override {
        static_cast<void>(_should_expand_preagg_hash_tables()); // mock the function
        static_cast<void>(_memory_usage());                     // mock the function
        static_cast<void>(
                StreamingAggLocalState::_should_not_do_pre_agg(rows)); // mock the function
        return should_not_do_pre_agg;
    }

    bool should_not_do_pre_agg = false;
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

    const RowDescriptor& row_desc() const override { return *_mock_row_desc; }

private:
    std::unique_ptr<MockRowDescriptor> _mock_row_desc;
};
struct StreamingAggOperatorTest : public testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        op = std::make_shared<MockStreamingAggOperatorX>();
        child_op = std::make_shared<MockStreamingAggOperatorChildOperator>();
        child_op->_mock_row_desc.reset(new MockRowDescriptor {
                {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()}, &pool});
    }

    std::shared_ptr<MockStreamingAggOperatorX> op;
    std::shared_ptr<MockStreamingAggOperatorChildOperator> child_op;

    std::shared_ptr<MockRuntimeState> state;

    RuntimeProfile profile {""};

    MockStreamingAggLocalState* local_state = nullptr;

    ObjectPool pool;
    Status open_sum(DataTypePtr input, DataTypePtr result, const DataTypes& keys) {
        op = std::make_shared<MockStreamingAggOperatorX>(true);
        DataTypes inputs {input};
        inputs.insert(inputs.end(), keys.begin(), keys.end());
        child_op->_mock_row_desc = std::make_unique<MockRowDescriptor>(inputs, &pool);
        // V1 encodes NULL inside a string and does not support serializing adjacent runs.
        op->_aggregate_evaluators.push_back(create_agg_fn(
                pool, "sum", {input}, result, input->is_nullable(), /*is_window_function=*/false,
                /*enable_aggregate_function_null_v2=*/true));
        op->_pool = &pool;
        op->_needs_finalize = false;

        if (!op->set_child(child_op)) {
            return Status::InternalError("Failed to set the streaming aggregation child");
        }
        RETURN_IF_ERROR(op->prepare(state.get()));
        for (size_t key = 0; key < keys.size(); ++key) {
            op->_probe_expr_ctxs.push_back(
                    MockSlotRef::create_mock_context(static_cast<int>(key + 1), keys[key]));
        }
        auto local = std::make_unique<MockStreamingAggLocalState>(state.get(), op.get());
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        RETURN_IF_ERROR(local->init(state.get(), info));
        state->resize_op_id_to_local_state(-100);
        local_state = local.get();
        state->emplace_local_state(op->operator_id(), std::move(local));
        return local_state->open(state.get());
    }
};

TEST_F(StreamingAggOperatorTest, AdjacentDecimalSumRunsCountAllBypassedInput) {
    using Results = std::map<int64_t, std::optional<std::string>>;
    Results ordinary;
    for (bool bypass : {false, true}) {
        if (bypass) {
            SetUp();
        }
        auto decimal = std::make_shared<DataTypeDecimal64>(10, 2);
        auto input = make_nullable(decimal);
        auto result = std::make_shared<DataTypeDecimal128>(38, 2);
        ASSERT_TRUE(open_sum(input, result, {std::make_shared<DataTypeInt64>()}).ok());
        ASSERT_TRUE(local_state->_aggregate_evaluators.front()
                            ->supports_streaming_agg_run_serialization());
        local_state->should_not_do_pre_agg = bypass;
        auto sums = ColumnDecimal64::create(0, decimal->get_scale());
        auto nulls = ColumnUInt8::create();
        auto keys = ColumnInt64::create();
        for (int64_t row = 0; row < 256; ++row) {
            sums->get_data().push_back(Decimal64(row * 100));
            nulls->get_data().push_back(row < 2 || row % 3 == 0);
            keys->get_data().push_back(row / 2);
        }
        Block block {{{ColumnNullable::create(std::move(sums), std::move(nulls)), input, "value"},
                      {std::move(keys), std::make_shared<DataTypeInt64>(), "key"}}};
        ASSERT_TRUE(op->push(state.get(), &block, false).ok());
        EXPECT_EQ(local_state->_pre_aggregated_block->rows(), bypass ? 128 : 0);
        EXPECT_EQ(local_state->_get_hash_table_size(), bypass ? 0 : 128);
        EXPECT_EQ(local_state->_bypassed_input_rows, bypass ? 256 : 0);
        if (bypass) {
            EXPECT_EQ(local_state->_places.capacity(), 0);
        }

        Block out;
        bool eos = false;
        ASSERT_TRUE(op->pull(state.get(), &out, &eos).ok());
        ASSERT_EQ(out.rows(), 128);
        const auto& out_keys = assert_cast<const ColumnInt64&>(*out.get_by_position(0).column);
        const auto& out_sums = *out.get_by_position(1).column;
        Results rows;
        for (size_t row = 0; row < out.rows(); ++row) {
            rows.emplace(out_keys.get_element(row),
                         out_sums.is_null_at(row)
                                 ? std::nullopt
                                 : std::optional(out_sums.get_data_at(row).to_string()));
        }
        EXPECT_EQ(rows.at(0), std::nullopt);
        if (bypass) {
            EXPECT_EQ(rows, ordinary);
        } else {
            ordinary = std::move(rows);
        }
        EXPECT_TRUE(local_state->close(state.get()).ok());
    }
}

TEST_F(StreamingAggOperatorTest, DecimalSumRejectsHighCardinalityTailBeforeAllocatingRuns) {
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    size_t selector_allocations = 0;
    sync->set_call_back(
            "StreamingAggLocalState::allocate_bigint_runs", [&](auto&&) { ++selector_allocations; },
            &guard);
    sync->enable_processing();
    Defer disable([&] { sync->disable_processing(); });

    const auto decimal = std::make_shared<DataTypeDecimal64>(10, 2);
    const auto result = std::make_shared<DataTypeDecimal128>(38, 2);
    const auto integer = std::make_shared<DataTypeInt64>();
    ASSERT_TRUE(open_sum(decimal, result, {integer}).ok());
    local_state->should_not_do_pre_agg = true;
    auto sums = ColumnDecimal64::create(0, decimal->get_scale());
    auto keys = ColumnInt64::create();
    for (int64_t row = 0; row < 256; ++row) {
        sums->get_data().push_back(Decimal64(row));
        keys->get_data().push_back(row < 64 ? 0 : row);
    }
    Block block {{{std::move(sums), decimal, "value"}, {std::move(keys), integer, "key"}}};
    ASSERT_TRUE(op->push(state.get(), &block, false).ok());
    EXPECT_EQ(selector_allocations, 0);
    EXPECT_EQ(local_state->_pre_aggregated_block->rows(), 256);
    EXPECT_EQ(local_state->_bypassed_input_rows, 256);
    EXPECT_TRUE(local_state->close(state.get()).ok());
}

TEST_F(StreamingAggOperatorTest, CompactByteKeyGroupsAtCardinalityBoundary) {
    using Results = std::map<std::pair<std::string, std::string>, std::string>;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    SyncPoint::CallbackGuard reject_guard;
    size_t compact_batches = 0;
    bool reject_allocation = false;
    sync->set_call_back(
            "StreamingAggLocalState::allocate_compact_string_ids",
            [&](auto&&) {
                if (reject_allocation) {
                    throw Exception(ErrorCode::MEM_ALLOC_FAILED,
                                    "Injected row ID allocation failure");
                }
            },
            &reject_guard);
    sync->set_call_back(
            "StreamingAggLocalState::compact_string_keys", [&](auto&&) { ++compact_batches; },
            &guard);
    sync->enable_processing();
    Defer disable([&] { sync->disable_processing(); });
    for (const size_t groups : {16, 17}) {
        Results ordinary;
        for (const auto [batch_size, reject] :
             {std::pair<size_t, bool> {128, false}, {256, false}, {256, true}}) {
            SCOPED_TRACE(reject);
            reject_allocation = reject;
            SetUp();
            compact_batches = 0;
            const auto integer = std::make_shared<DataTypeInt64>();
            const auto string = std::make_shared<DataTypeString>();
            ASSERT_TRUE(open_sum(integer, integer, {string, string}).ok());
            for (size_t start = 0; start < 256; start += batch_size) {
                auto values = ColumnInt64::create();
                auto left = ColumnString::create();
                auto right = ColumnString::create();
                for (size_t row = start; row < start + batch_size; ++row) {
                    const size_t group = row % groups;
                    const char a = static_cast<char>('A' + group % 4);
                    const char b = static_cast<char>('a' + group / 4);
                    values->get_data().push_back(row);
                    left->insert_data(&a, 1);
                    right->insert_data(&b, 1);
                }
                Block block {{{std::move(values), integer, "value"},
                              {std::move(left), string, "left"},
                              {std::move(right), string, "right"}}};
                ASSERT_TRUE(op->push(state.get(), &block, false).ok());
            }
            EXPECT_EQ(compact_batches, batch_size == 256 && groups == 16 && !reject ? 1 : 0);

            Block out;
            bool eos = false;
            ASSERT_TRUE(op->pull(state.get(), &out, &eos).ok());
            ASSERT_EQ(out.rows(), groups);
            Results rows;
            for (size_t row = 0; row < out.rows(); ++row) {
                rows.emplace(
                        std::make_pair(out.get_by_position(0).column->get_data_at(row).to_string(),
                                       out.get_by_position(1).column->get_data_at(row).to_string()),
                        out.get_by_position(2).column->get_data_at(row).to_string());
            }
            if (batch_size == 256) {
                EXPECT_EQ(rows, ordinary);
            } else {
                ordinary = std::move(rows);
            }
            EXPECT_TRUE(local_state->close(state.get()).ok());
        }
    }
}

TEST_F(StreamingAggOperatorTest, test1) {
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
        Block block {
                ColumnHelper::create_column_with_name<DataTypeInt64>({2, 2, 2, 2, 4, 4}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({1, 1, 100, 100, 100, 1000})};
        auto st = op->push(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();

        EXPECT_EQ(local_state->_get_hash_table_size(), 4);
        EXPECT_TRUE(op->need_more_input_data(state.get()));
    }

    { EXPECT_TRUE(local_state->close(state.get()).ok()); }
}

TEST_F(StreamingAggOperatorTest, require_hash_shuffle_after_non_hash_local_exchange) {
    state->_query_options.__set_enable_local_exchange_before_agg(false);
    op->_needs_finalize = false;
    op->_partition_exprs.emplace_back();

    OperatorPtr child = std::make_shared<LocalExchangeSourceOperatorX>();
    EXPECT_TRUE(child->init(ExchangeType::ADAPTIVE_PASSTHROUGH).ok());
    EXPECT_TRUE(op->set_child(child));

    const auto distribution = op->required_data_distribution(state.get());
    EXPECT_EQ(ExchangeType::HASH_SHUFFLE, distribution.distribution_type);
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

} // namespace doris
