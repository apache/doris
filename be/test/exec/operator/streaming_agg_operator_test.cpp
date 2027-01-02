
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

#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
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
#include "exec/operator/streaming_agg_memory_limit.h"
#include "exec/operator/streaming_aggregation_operator.h"
#include "exprs/aggregate/aggregate_function.h"
#include "runtime/workload_management/io_context.h"
#include "runtime/workload_management/memory_context.h"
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

    Status open_sum(DataTypePtr input, DataTypePtr result, const DataTypes& keys) {
        return open_aggregates({input}, keys,
                               {create_agg_fn(pool, "sum", {input}, result, input->is_nullable())});
    }

    Status open_aggregates(DataTypes inputs, const DataTypes& keys,
                           std::vector<AggFnEvaluator*> functions) {
        op = std::make_shared<MockStreamingAggOperatorX>(true);
        const size_t key_start = inputs.size();
        inputs.insert(inputs.end(), keys.begin(), keys.end());
        child_op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(inputs, &pool));
        op->_aggregate_evaluators = std::move(functions);
        op->_pool = &pool;
        op->_needs_finalize = false;

        if (!op->set_child(child_op)) {
            return Status::InternalError("Failed to set the streaming aggregation child");
        }
        RETURN_IF_ERROR(op->prepare(state.get()));
        for (size_t key = 0; key < keys.size(); ++key) {
            op->_probe_expr_ctxs.push_back(
                    MockSlotRef::create_mock_context(static_cast<int>(key_start + key), keys[key]));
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

    // Read the actual partial states after the producer has reset and destroyed its accumulator.
    Field merge_runs(const Block& out, size_t column, std::initializer_list<size_t> rows) {
        const auto& fn = local_state->_aggregate_evaluators[column - 1]->_function;
        Arena arena;
        AggregateFunctionGuard merged(fn.get());
        for (const size_t row : rows) {
            AggregateFunctionGuard part(fn.get());
            fn->deserialize_from_column_row(part.data(), *out.get_by_position(column).column, row,
                                            arena);
            fn->merge(merged.data(), part.data(), arena);
        }
        auto result = fn->get_return_type()->create_column();
        fn->insert_result_into(merged.data(), *result);
        return (*result)[0];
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

TEST_F(StreamingAggOperatorTest, SharedRunsMergeAcrossAnAllNullGroup) {
    const auto integer = std::make_shared<DataTypeInt64>();
    const auto input = make_nullable(integer);
    const auto fp = std::make_shared<DataTypeFloat64>();
    ASSERT_TRUE(open_aggregates({input}, {integer},
                                {create_agg_fn(pool, "sum", {input}, integer, true),
                                 create_agg_fn(pool, "count", {}, integer, false),
                                 create_agg_fn(pool, "count", {input}, integer, false),
                                 create_agg_fn(pool, "avg", {input}, fp, true),
                                 create_agg_fn(pool, "min", {input}, integer, true),
                                 create_agg_fn(pool, "max", {input}, integer, true),
                                 create_agg_fn(pool, "any_value", {input}, integer, true)})
                        .ok());
    local_state->should_not_do_pre_agg = true;
    auto values = ColumnInt64::create();
    auto nulls = ColumnUInt8::create();
    auto keys = ColumnInt64::create();
    for (int64_t i = 0; i < 256; ++i) {
        // Key 0 has valid values [1,2,3,4] and [34,35] in separate runs.
        // The intervening run has no valid values.
        const auto run = i / 16;
        keys->get_data().push_back(run == 2 ? 0 : run);
        values->get_data().push_back(i + 1);
        nulls->get_data().push_back(run == 1 || (run == 2 ? i != 33 && i != 34 : i % 16 >= 4));
    }
    Block in {{{ColumnNullable::create(std::move(values), std::move(nulls)), input, "value"},
               {std::move(keys), integer, "key"}}};
    ASSERT_TRUE(op->push(state.get(), &in, false).ok());
    const auto& out = *local_state->_pre_aggregated_block;
    ASSERT_EQ(out.rows(), 16);
    ASSERT_EQ(out.columns(), 8);
    for (const auto& column : out) {
        ASSERT_EQ(column.column->size(), 16);
    }
    EXPECT_EQ(local_state->_bypassed_input_rows, 256);
    EXPECT_EQ(local_state->_get_hash_table_size(), 0);
    EXPECT_EQ(out.get_by_position(0).column->get_int(2), 0);
    EXPECT_EQ(merge_runs(out, 1, {0, 2}).get<TYPE_BIGINT>(), 79);
    EXPECT_EQ(merge_runs(out, 2, {0, 2}).get<TYPE_BIGINT>(), 32);
    EXPECT_EQ(merge_runs(out, 3, {0, 2}).get<TYPE_BIGINT>(), 6);
    EXPECT_DOUBLE_EQ(merge_runs(out, 4, {0, 2}).get<TYPE_DOUBLE>(), 79.0 / 6);
    EXPECT_EQ(merge_runs(out, 5, {0, 2}).get<TYPE_BIGINT>(), 1);
    EXPECT_EQ(merge_runs(out, 6, {0, 2}).get<TYPE_BIGINT>(), 35);
    EXPECT_EQ(merge_runs(out, 7, {2}).get<TYPE_BIGINT>(), 34);
    EXPECT_EQ(merge_runs(out, 2, {1}).get<TYPE_BIGINT>(), 16);
    EXPECT_EQ(merge_runs(out, 3, {1}).get<TYPE_BIGINT>(), 0);
    for (size_t column : {1, 4, 5, 6, 7}) {
        EXPECT_TRUE(merge_runs(out, column, {1}).is_null());
    }
    EXPECT_TRUE(local_state->close(state.get()).ok());
}

TEST_F(StreamingAggOperatorTest, StringRunsKeepIndependentWinners) {
    const auto integer = std::make_shared<DataTypeInt64>();
    const auto value = make_nullable(std::make_shared<DataTypeString>());
    const auto rank = make_nullable(integer);
    const auto str = std::make_shared<DataTypeString>();
    ASSERT_TRUE(open_aggregates({value, rank}, {integer},
                                {create_agg_fn(pool, "min", {value}, str, true),
                                 create_agg_fn(pool, "max", {value}, str, true),
                                 create_agg_fn(pool, "any_value", {value}, str, true),
                                 create_agg_fn(pool, "min_by", {value, rank}, str, true),
                                 create_agg_fn(pool, "max_by", {value, rank}, str, true)})
                        .ok());
    local_state->should_not_do_pre_agg = true;
    for (bool with_nulls : {false, true}) {
        auto strings = ColumnString::create();
        auto ranks = ColumnInt64::create();
        auto nulls = ColumnUInt8::create();
        auto rank_nulls = ColumnUInt8::create();
        auto keys = ColumnInt64::create();
        const std::string urls[] = {std::string(256, 'm'), std::string("a\0x", 3), "z", "b"};
        const int64_t scores[] = {10, 30, 30, 5};
        for (size_t i = 0; i < 256; ++i) {
            keys->get_data().push_back(i / 4);
            const auto& url = urls[i % 4];
            strings->insert_data(url.data(), url.size());
            ranks->get_data().push_back(scores[i % 4]);
            nulls->get_data().push_back(with_nulls && (i / 4 == 1 || i == 9));
            rank_nulls->get_data().push_back(with_nulls && i == 11);
        }
        Block in {{{ColumnNullable::create(std::move(strings), std::move(nulls)), value, "url"},
                   {ColumnNullable::create(std::move(ranks), std::move(rank_nulls)), rank, "rank"},
                   {std::move(keys), integer, "key"}}};
        ASSERT_TRUE(op->push(state.get(), &in, false).ok());
        Block out;
        bool eos = false;
        ASSERT_TRUE(op->pull(state.get(), &out, &eos).ok());
        ASSERT_EQ(out.rows(), 64);
        ASSERT_EQ(out.columns(), 6);
        EXPECT_EQ(merge_runs(out, 1, {0}).get<TYPE_STRING>(), urls[1]);
        EXPECT_EQ(merge_runs(out, 2, {0}).get<TYPE_STRING>(), urls[2]);
        EXPECT_EQ(merge_runs(out, 3, {0}).get<TYPE_STRING>(), urls[0]);
        // Tied maximums keep the first valid value, and NULL in either BY argument skips the row.
        EXPECT_EQ(merge_runs(out, 4, {2}).get<TYPE_STRING>(), with_nulls ? urls[0] : urls[3]);
        EXPECT_EQ(merge_runs(out, 5, {2}).get<TYPE_STRING>(), with_nulls ? urls[2] : urls[1]);
        if (with_nulls) {
            for (size_t column = 1; column <= 5; ++column) {
                EXPECT_TRUE(merge_runs(out, column, {1}).is_null());
                // Current receivers skip NULL runs without reading the nested string.
                const auto& states =
                        assert_cast<const ColumnNullable&>(*out.get_by_position(column).column);
                EXPECT_EQ(states.get_nested_column().get_data_at(1).size, 0);
            }
        }
    }
    EXPECT_TRUE(local_state->close(state.get()).ok());
}

TEST_F(StreamingAggOperatorTest, FixedWidthRunsRequireSufficientReduction) {
    const auto integer = std::make_shared<DataTypeInt64>();
    ASSERT_TRUE(open_aggregates({}, {integer}, {create_agg_fn(pool, "count", {}, integer, false)})
                        .ok());
    local_state->should_not_do_pre_agg = true;
    for (int length : {8, 16}) {
        auto keys = ColumnInt64::create();
        for (int i = 0; i < 256; ++i) {
            keys->get_data().push_back(i / length);
        }
        Block in {{{std::move(keys), integer, "key"}}};
        Block out;
        ASSERT_TRUE(local_state->do_pre_agg(state.get(), &in, &out).ok());
        ASSERT_EQ(out.rows(), length == 8 ? 256 : 16);
        EXPECT_EQ(merge_runs(out, 1, {0}).get<TYPE_BIGINT>(), length == 8 ? 1 : 16);
    }
    EXPECT_TRUE(local_state->close(state.get()).ok());
}

TEST_F(StreamingAggOperatorTest, NullableBigintRunsRequireAllValidKeys) {
    const auto integer = std::make_shared<DataTypeInt64>();
    const auto key_type = make_nullable(integer);
    ASSERT_TRUE(open_aggregates({}, {key_type}, {create_agg_fn(pool, "count", {}, integer, false)})
                        .ok());
    local_state->should_not_do_pre_agg = true;
    for (size_t rows : {255, 256}) {
        for (bool has_null : {false, true}) {
            auto nulls = ColumnUInt8::create(rows, 0);
            if (has_null) {
                // NULL and zero share the same nested value but belong to different groups.
                for (size_t i = 1; i < rows; i += 2) {
                    nulls->get_data()[i] = 1;
                }
            }
            auto keys = ColumnNullable::create(ColumnInt64::create(rows, 0), std::move(nulls));
            Block in {{{std::move(keys), key_type, "key"}}};
            Block out;
            ASSERT_TRUE(local_state->do_pre_agg(state.get(), &in, &out).ok());
            const bool compact = rows == 256 && !has_null;
            ASSERT_EQ(out.rows(), compact ? 1 : rows);
            EXPECT_EQ(merge_runs(out, 1, {0}).get<TYPE_BIGINT>(), compact ? 256 : 1);
            const auto& result = *out.get_by_position(0).column;
            for (size_t i = 0; i < out.rows(); ++i) {
                EXPECT_EQ(result.is_null_at(i), has_null && i % 2 == 1);
            }
        }
    }
    EXPECT_TRUE(local_state->close(state.get()).ok());
}

TEST_F(StreamingAggOperatorTest, UnsupportedAggregateKeepsAllColumnsOnPerRowPath) {
    const auto fp = std::make_shared<DataTypeFloat64>();
    const auto integer = std::make_shared<DataTypeInt64>();
    ASSERT_TRUE(open_aggregates({fp}, {integer},
                                {create_agg_fn(pool, "count", {}, integer, false),
                                 create_agg_fn(pool, "sum", {fp}, fp, false)})
                        .ok());
    local_state->should_not_do_pre_agg = true;
    Block in {{{ColumnFloat64::create(256, 1.5), fp, "value"},
               {ColumnInt64::create(256, 7), integer, "key"}}};
    ASSERT_TRUE(op->push(state.get(), &in, false).ok());
    const auto& out = *local_state->_pre_aggregated_block;
    ASSERT_EQ(out.rows(), 256);
    EXPECT_EQ(merge_runs(out, 1, {0, 255}).get<TYPE_BIGINT>(), 2);
    EXPECT_EQ(merge_runs(out, 2, {0, 255}).get<TYPE_DOUBLE>(), 3.0);
    EXPECT_TRUE(local_state->close(state.get()).ok());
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

} // namespace doris
