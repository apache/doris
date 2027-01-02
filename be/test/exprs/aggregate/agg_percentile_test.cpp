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

#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "common/exception.h"
#include "core/arena.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/string_buffer.hpp"
#include "core/value/quantile_state.h"
#include "exprs/aggregate/aggregate_function_percentile.h"
#include "exprs/aggregate/aggregate_function_quantile_state.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_state_combine.h"
#include "exprs/function/function_agg_state_finalize.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/tdigest.h"

namespace doris {

namespace {

AggregateFunctionPtr create_percentile_approx_array_function(bool has_compression) {
    DataTypes argument_types {
            std::make_shared<DataTypeFloat64>(),
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat64>()))};
    if (has_compression) {
        argument_types.push_back(std::make_shared<DataTypeFloat64>());
    }
    auto result_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat64>()));
    return AggregateFunctionSimpleFactory::instance().get(
            "percentile_approx_array", argument_types, result_type, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
}

MutableColumnPtr create_values(const std::vector<double>& values) {
    auto column = ColumnFloat64::create();
    for (double value : values) {
        column->insert_value(value);
    }
    return column;
}

MutableColumnPtr create_quantiles(const std::vector<double>& quantiles, size_t rows,
                                  std::optional<size_t> null_index = std::nullopt) {
    auto nested_column = ColumnFloat64::create();
    auto null_map = ColumnUInt8::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (size_t row = 0; row < rows; ++row) {
        for (size_t i = 0; i < quantiles.size(); ++i) {
            nested_column->insert_value(quantiles[i]);
            null_map->insert_value(null_index.has_value() && *null_index == i);
        }
        offsets->insert_value((row + 1) * quantiles.size());
    }
    return ColumnArray::create(
            ColumnNullable::create(std::move(nested_column), std::move(null_map)),
            std::move(offsets));
}

std::vector<double> read_result(const AggregateFunctionPtr& function, AggregateDataPtr place) {
    auto result_column = ColumnArray::create(
            ColumnNullable::create(ColumnFloat64::create(), ColumnUInt8::create()),
            ColumnArray::ColumnOffsets::create());
    function->insert_result_into(place, *result_column);
    const auto& nullable_data = assert_cast<const ColumnNullable&>(result_column->get_data());
    const auto& data = assert_cast<const ColumnFloat64&>(nullable_data.get_nested_column());
    return {data.get_data().begin(), data.get_data().end()};
}

std::vector<double> expected_quantiles(const std::vector<double>& values,
                                       const std::vector<double>& quantiles, float compression) {
    TDigest digest(compression);
    for (double value : values) {
        digest.add(value);
    }
    std::vector<double> result;
    result.reserve(quantiles.size());
    for (double quantile : quantiles) {
        result.push_back(digest.quantile(quantile));
    }
    return result;
}

void expect_results_equal(const std::vector<double>& actual, const std::vector<double>& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < actual.size(); ++i) {
        EXPECT_DOUBLE_EQ(actual[i], expected[i]);
    }
}

void expect_reset_quantile_state(size_t count, bool is_window) {
    auto type = std::make_shared<DataTypeQuantileState>();
    auto function = create_aggregate_function_quantile_state_union(
            "quantile_union", {type}, type, false,
            {.is_window_function = is_window, .column_names = {}});
    std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
    auto* place = memory.get();
    function->create(place);
    Defer destroy([&] { function->destroy(place); });
    Arena arena;
    auto input = ColumnQuantileState::create();
    QuantileState seed(10000);
    for (size_t i = 0; i < count; ++i) {
        seed.add_value(20);
    }
    input->insert_value(seed);
    QuantileState next(2048);
    next.add_value(30);
    input->insert_value(next);
    const IColumn* columns[] = {input.get()};

    auto results = ColumnQuantileState::create();
    function->insert_result_into(place, *results);
    function->add(place, columns, 0, arena);
    function->insert_result_into(place, *results);
    function->reset(place);
    function->insert_result_into(place, *results);
    function->reset(place);
    function->insert_result_into(place, *results);
    function->add(place, columns, 1, arena);
    function->insert_result_into(place, *results);

    ASSERT_EQ(5, results->size());
    for (double percentile : {0.0, 0.5, 1.0}) {
        EXPECT_TRUE(std::isnan(results->get_element(0).get_value_by_percentile(percentile)));
        EXPECT_DOUBLE_EQ(20, results->get_element(1).get_value_by_percentile(percentile));
        EXPECT_TRUE(std::isnan(results->get_element(2).get_value_by_percentile(percentile)));
        EXPECT_TRUE(std::isnan(results->get_element(3).get_value_by_percentile(percentile)));
        EXPECT_DOUBLE_EQ(30, results->get_element(4).get_value_by_percentile(percentile));
        EXPECT_DOUBLE_EQ(20, input->get_element(0).get_value_by_percentile(percentile));
    }
    EXPECT_EQ(sizeof(float) + 1, results->get_element(2).get_serialized_size());
    EXPECT_EQ(sizeof(float) + 1, results->get_element(3).get_serialized_size());
}

void append_explicit_frame(const AggregateFunctionPtr& function, AggregateDataPtr place,
                           const IColumn** columns, size_t row, size_t frame_size, Arena& arena,
                           ColumnQuantileState& results, QuantileState& accumulator) {
    for (size_t sample = 0; sample < frame_size; ++sample) {
        function->add(place, columns, row, arena);
    }
    ASSERT_EQ(EXPLICIT, accumulator._type);
    const size_t capacity = accumulator._explicit_data.capacity();
    ASSERT_GE(capacity, frame_size);
    function->insert_result_into(place, results);
    function->reset(place);
    EXPECT_EQ(EMPTY, accumulator._type);
    EXPECT_TRUE(accumulator._explicit_data.empty());
    // Bounded ROWS frames reset on every row; the warmed vector must survive each reset.
    EXPECT_EQ(capacity, accumulator._explicit_data.capacity());
    function->insert_result_into(place, results);
    function->add(place, columns, row, arena);
    EXPECT_EQ(capacity, accumulator._explicit_data.capacity());
    function->reset(place);
}

void expect_repeated_explicit_frames_reuse_capacity(size_t frame_size) {
    auto type = std::make_shared<DataTypeQuantileState>();
    auto function = create_aggregate_function_quantile_state_union(
            "quantile_union", {type}, type, false,
            {.is_window_function = true, .column_names = {}});
    std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
    auto* place = memory.get();
    function->create(place);
    Defer destroy([&] { function->destroy(place); });
    Arena arena;
    auto input = ColumnQuantileState::create();
    for (double value : {20.0, 30.0}) {
        QuantileState state;
        state.add_value(value);
        input->insert_value(state);
    }
    const IColumn* columns[] = {input.get()};
    using Data = AggregateFunctionQuantileStateData<AggregateFunctionQuantileStateUnionOp>;
    auto& accumulator = reinterpret_cast<Data*>(place)->value;

    auto results = ColumnQuantileState::create();
    for (size_t frame = 0; frame < 3; ++frame) {
        append_explicit_frame(function, place, columns, frame % 2, frame_size, arena, *results,
                              accumulator);
    }
    ASSERT_EQ(6, results->size());
    for (size_t frame = 0; frame < 3; ++frame) {
        const double expected = frame % 2 == 0 ? 20 : 30;
        EXPECT_DOUBLE_EQ(expected, results->get_element(2 * frame).get_value_by_percentile(0.5));
        EXPECT_TRUE(std::isnan(results->get_element(2 * frame + 1).get_value_by_percentile(0.5)));
    }
}

} // namespace

TEST(AggregateFunctionQuantileStateTest, EmptyWindowAfterNonemptyWindow) {
    auto type = std::make_shared<DataTypeQuantileState>();
    auto function = create_aggregate_function_quantile_state_union(
            "quantile_union", {type}, type, false,
            {.is_window_function = true, .column_names = {}});
    std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
    auto* place = memory.get();
    function->create(place);
    Defer destroy([&] { function->destroy(place); });
    Arena arena;
    auto input = ColumnQuantileState::create();
    QuantileState state;
    state.add_value(20);
    input->insert_value(state);
    const IColumn* columns[] = {input.get()};

    auto results = ColumnQuantileState::create();
    function->insert_result_into(place, *results);
    function->add(place, columns, 0, arena);
    function->insert_result_into(place, *results);
    function->reset(place);
    function->insert_result_into(place, *results);

    ASSERT_EQ(3, results->size());
    for (double percentile : {0.0, 0.5, 1.0}) {
        EXPECT_TRUE(std::isnan(results->get_element(0).get_value_by_percentile(percentile)));
        EXPECT_DOUBLE_EQ(20, results->get_element(1).get_value_by_percentile(percentile));
        EXPECT_TRUE(std::isnan(results->get_element(2).get_value_by_percentile(percentile)));
    }
}

TEST(AggregateFunctionQuantileStateTest, ResetClearsAllRepresentations) {
    for (bool is_window : {false, true}) {
        for (size_t count : {size_t(1), size_t(3), size_t(QUANTILE_STATE_EXPLICIT_MAX_NUM + 1)}) {
            expect_reset_quantile_state(count, is_window);
        }
    }
}

TEST(AggregateFunctionQuantileStateTest, RestoredAccumulatorMergesNextPartial) {
    using Data = AggregateFunctionQuantileStateData<AggregateFunctionQuantileStateUnionOp>;
    for (float compression : {128.0F, 2048.0F}) {
        Data original;
        QuantileState first(compression);
        for (int i = 0; i < 480; ++i) {
            first.add_value(10);
        }
        original.merge(first);
        auto serialized = ColumnString::create();
        BufferWritable writer(*serialized);
        original.write(writer);
        writer.commit();

        Data restored;
        BufferReadable reader(serialized->get_data_at(0));
        restored.read(reader);
        QuantileState next(compression);
        for (int i = 0; i < 480; ++i) {
            next.add_value(20);
        }
        restored.merge(next);
        EXPECT_FALSE(restored.is_first);
        EXPECT_EQ(compression, restored.value._compression);
        EXPECT_EQ(10, restored.value.get_value_by_percentile(0));
        EXPECT_EQ(20, restored.value.get_value_by_percentile(1));
        if (compression == 128) {
            EXPECT_EQ(960, restored.value._mutable_tdigest().total_weight());
        } else {
            EXPECT_EQ(960, restored.value._explicit_data.size());
        }
    }
}

static QuantileState make_compaction_input(float compression, int first_value) {
    QuantileState state(compression);
    for (int i = 0; i < 480; ++i) {
        state.add_value(i + first_value);
    }
    return state;
}

static void expect_reader_quantile_roundtrip(const QuantileState& result, float compression,
                                             int count) {
    std::vector<uint8_t> bytes(result.get_serialized_size());
    ASSERT_EQ(bytes.size(), result.serialize(bytes.data()));
    float serialized_compression;
    std::memcpy(&serialized_compression, bytes.data(), sizeof(serialized_compression));
    EXPECT_EQ(compression, serialized_compression);
    QuantileState restored(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size()));
    EXPECT_EQ(compression, restored._compression);
    EXPECT_EQ(0, restored.get_value_by_percentile(0));
    EXPECT_EQ(count - 1, restored.get_value_by_percentile(1));
}

static void expect_reader_quantile_result(const QuantileState& result, float compression,
                                          int count) {
    EXPECT_EQ(compression, result._compression);
    EXPECT_EQ(0, result.get_value_by_percentile(0));
    EXPECT_EQ(count - 1, result.get_value_by_percentile(1));
    // Every caller includes a 480-sample C32 digest, even when the selected C is higher.
    ASSERT_EQ(TDIGEST, result._type);
    auto copy = result;
    EXPECT_EQ(compression, copy._mutable_tdigest().compression());
    EXPECT_EQ(count, copy._mutable_tdigest().total_weight());
    expect_reader_quantile_roundtrip(result, compression, count);
}

static void expect_reader_quantile_merge(float right_compression, bool reverse) {
    auto left = make_compaction_input(32, 0);
    auto right = make_compaction_input(right_compression, 480);
    for (const auto* name : {"quantile_union", "quantile_union_reader", "quantile_union_load"}) {
        SCOPED_TRACE(name);
        auto type = std::make_shared<DataTypeQuantileState>();
        auto function = AggregateFunctionSimpleFactory::instance().get(
                name, {type}, type, false, BeExecVersionManager::get_newest_version(),
                {.column_names = {}});
        ASSERT_NE(nullptr, function);
        std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
        auto* place = memory.get();
        function->create(place);
        Defer destroy([&] { function->destroy(place); });
        Arena arena;
        auto input = ColumnQuantileState::create();
        input->insert_value(reverse ? right : left);
        input->insert_value(reverse ? left : right);
        const IColumn* columns[] = {input.get()};
        function->add(place, columns, 0, arena);
        auto single = ColumnQuantileState::create();
        function->insert_result_into(place, *single);
        const auto& first = single->get_element(0);
        EXPECT_EQ(reverse ? right_compression : 32, first._compression);
        EXPECT_EQ(reverse ? 480 : 0, first.get_value_by_percentile(0));
        EXPECT_EQ(reverse ? 959 : 479, first.get_value_by_percentile(1));
        function->add(place, columns, 1, arena);
        auto merged = ColumnQuantileState::create();
        function->insert_result_into(place, *merged);
        expect_reader_quantile_result(merged->get_element(0), right_compression, 960);
        // The first retained result must not be changed by subsequent aggregation.
        EXPECT_EQ(reverse ? right_compression : 32, first._compression);
        EXPECT_EQ(reverse ? 959 : 479, first.get_value_by_percentile(1));
    }
    EXPECT_EQ(32, left._compression);
    EXPECT_EQ(right_compression, right._compression);
}

TEST(AggregateFunctionQuantileStateTest, ReaderSelectsMaximumCompression) {
    for (float compression : {32.0F, 128.0F, 2048.0F, 10000.0F}) {
        expect_reader_quantile_merge(compression, false);
        expect_reader_quantile_merge(compression, true);
    }
}

TEST(AggregateFunctionQuantileStateTest, ReaderPreservesSingleLowState) {
    using Data = AggregateFunctionQuantileStateData<AggregateFunctionQuantileStateUnionOp>;
    auto low = make_compaction_input(32, 0);
    Data single;
    single.add(low);
    expect_reader_quantile_result(single.value, 32, 480);
    EXPECT_EQ(32, low._compression);
}

TEST(AggregateFunctionQuantileStateTest, RepeatedExplicitFramesReuseCapacity) {
    for (size_t frame_size : {size_t(2), size_t(3), size_t(QUANTILE_STATE_EXPLICIT_MAX_NUM)}) {
        expect_repeated_explicit_frames_reuse_capacity(frame_size);
    }
}

TEST(AggregateFunctionQuantileStateTest, NullOnlyWindowAfterResetIsEmpty) {
    auto type = std::make_shared<DataTypeQuantileState>();
    auto function = create_aggregate_function_quantile_state_union(
            "quantile_union", {make_nullable(type)}, type, false,
            {.is_window_function = true, .column_names = {}});
    std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
    auto* place = memory.get();
    function->create(place);
    Defer destroy([&] { function->destroy(place); });
    Arena arena;
    auto nested = ColumnQuantileState::create();
    QuantileState state;
    state.add_value(20);
    nested->insert_value(state);
    nested->insert_default();
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(1);
    auto input = ColumnNullable::create(std::move(nested), std::move(null_map));
    const IColumn* columns[] = {input.get()};

    auto results = ColumnQuantileState::create();
    function->add(place, columns, 0, arena);
    function->insert_result_into(place, *results);
    function->reset(place);
    function->add(place, columns, 1, arena);
    function->insert_result_into(place, *results);

    ASSERT_EQ(2, results->size());
    for (double percentile : {0.0, 0.5, 1.0}) {
        EXPECT_DOUBLE_EQ(20, results->get_element(0).get_value_by_percentile(percentile));
        EXPECT_TRUE(std::isnan(results->get_element(1).get_value_by_percentile(percentile)));
    }
}

TEST(AggregateFunctionQuantileStateTest, GrowingWindowKeepsResultsCompact) {
    auto type = std::make_shared<DataTypeQuantileState>();
    auto function = create_aggregate_function_quantile_state_union(
            "quantile_union", {type}, type, false,
            {.is_window_function = true, .column_names = {}});
    std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
    auto* place = memory.get();
    function->create(place);
    Defer destroy([&] { function->destroy(place); });
    Arena arena;
    auto input = ColumnQuantileState::create();
    QuantileState seed(10000);
    constexpr size_t seed_count = 4096;
    for (size_t i = 0; i < seed_count; ++i) {
        seed.add_value(10);
    }
    input->insert_value(std::move(seed));
    const IColumn* columns[] = {input.get()};
    function->add(place, columns, 0, arena);
    input->clear();
    using Data = AggregateFunctionQuantileStateData<AggregateFunctionQuantileStateUnionOp>;
    auto& accumulator = reinterpret_cast<Data*>(place)->value;
    auto* original = accumulator._tdigest_ptr.get();
    const size_t initial_unprocessed = accumulator._mutable_tdigest().unprocessed().size();
    auto results = ColumnQuantileState::create();
    // Retaining each result keeps the accumulator's copy-on-write behavior observable. The
    // per-result capacity checks and centroid counts exercise that behavior from the first row.
    constexpr size_t result_count = 2048;
    results->reserve(result_count);
    bool reused_accumulator = true;
    size_t unprocessed_centroids = 0;
    for (size_t row = 0; row < result_count; ++row) {
        QuantileState value;
        value.add_value(20 + row);
        input->clear();
        input->insert_value(std::move(value));
        function->add(place, columns, 0, arena);
        unprocessed_centroids += accumulator._mutable_tdigest().unprocessed().size();
        function->insert_result_into(place, *results);
        reused_accumulator &= accumulator._tdigest_ptr.get() == original;
    }
    EXPECT_TRUE(reused_accumulator);
    // Each sample should enter result-insertion sorting only once across the window.
    EXPECT_EQ(initial_unprocessed + result_count, unprocessed_centroids);
    RecordProperty("unprocessed_centroids", std::to_string(unprocessed_centroids));
    EXPECT_NE(accumulator._tdigest_ptr, results->get_element(result_count - 1)._tdigest_ptr);
    // Inspect actual capacities independently of the column's approximate accounting.
    size_t digest_bytes = 0;
    for (auto& result : results->get_data()) {
        auto& digest = result._mutable_tdigest();
        ASSERT_EQ(0, digest._unprocessed.capacity());
        ASSERT_EQ(digest._processed.size(), digest._processed.capacity());
        ASSERT_EQ(digest._cumulative.size(), digest._cumulative.capacity());
        digest_bytes +=
                (digest._processed.capacity() + digest._unprocessed.capacity()) * sizeof(Centroid) +
                digest._cumulative.capacity() * sizeof(Weight);
    }
    RecordProperty("retained_digest_bytes", std::to_string(digest_bytes));
    EXPECT_LT(digest_bytes, result_count * 160 * 1024);
    for (size_t row : {size_t(0), result_count / 2, result_count - 1}) {
        auto& result = results->get_element(row);
        EXPECT_EQ(0, result._mutable_tdigest().unprocessed().capacity());
        EXPECT_EQ(10, result.get_value_by_percentile(0));
        EXPECT_EQ(20 + row, result.get_value_by_percentile(1));
        std::vector<double> values(seed_count, 10);
        for (size_t i = 0; i <= row; ++i) {
            values.push_back(20 + i);
        }
        const std::vector<double> quantiles {0.5, 0.9, 0.99};
        const auto expected = expected_quantiles(values, quantiles, 10000);
        for (size_t i = 0; i < quantiles.size(); ++i) {
            EXPECT_NEAR(expected[i], result.get_value_by_percentile(quantiles[i]), 1.0);
        }
    }
    // The accumulator keeps its write buffer for later rows instead of shrinking like a
    // result copy: its unprocessed vector still has spare capacity after the window, while
    // the retained result digests above are sized exactly.
    EXPECT_GT(accumulator._mutable_tdigest().unprocessed().capacity(), 0);
    EXPECT_FALSE(accumulator._mutable_tdigest().have_unprocessed());
}

class AggregateFunctionQuantileStateRangeTest : public testing::TestWithParam<bool> {};

TEST_P(AggregateFunctionQuantileStateRangeTest, RangeResultsShareOneSavedDigest) {
    const bool is_window = GetParam();
    auto type = std::make_shared<DataTypeQuantileState>();
    auto function = create_aggregate_function_quantile_state_union(
            "quantile_union", {type}, type, false,
            {.is_window_function = is_window, .column_names = {}});
    std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
    auto* place = memory.get();
    function->create(place);
    Defer destroy([&] { function->destroy(place); });
    Arena arena;
    auto input = ColumnQuantileState::create();
    QuantileState state(10000);
    for (int i = 0; i < 4096; ++i) {
        state.add_value(10);
    }
    input->insert_value(state);
    const IColumn* columns[] = {input.get()};
    function->add(place, columns, 0, arena);
    auto results = ColumnQuantileState::create();
    results->insert_many_defaults(3);
    function->insert_result_into_range(place, *results, 3, 12003);
    function->insert_result_into_range(place, *results, 12003, 12003);
    ASSERT_EQ(12003, results->size());
    const size_t column_bytes = results->allocated_bytes();
    const auto& first = results->get_element(3);
    for (size_t row = 3; row < results->size(); ++row) {
        EXPECT_EQ(first._tdigest_ptr, results->get_element(row)._tdigest_ptr);
    }
    if (is_window) {
        EXPECT_NE(state._tdigest_ptr, first._tdigest_ptr);
    } else {
        EXPECT_EQ(state._tdigest_ptr, first._tdigest_ptr);
    }
    auto modified = first;
    modified.add_value(110);
    EXPECT_EQ(110, modified.get_value_by_percentile(1));
    EXPECT_EQ(10, first.get_value_by_percentile(1));
    EXPECT_EQ(10, state.get_value_by_percentile(1));
    EXPECT_EQ(column_bytes, results->allocated_bytes());
}

INSTANTIATE_TEST_SUITE_P(AggregateAndWindow, AggregateFunctionQuantileStateRangeTest,
                         testing::Bool());

TEST(AggregateFunctionPercentileApproxArrayTest, AddAndBatchPaths) {
    const std::vector<double> values {1, 2, 3, 4, 5, 100, std::numeric_limits<double>::quiet_NaN()};
    const std::vector<double> quantiles {0.9, 0.0, 0.5, 0.5, 1.0};
    auto function = create_percentile_approx_array_function(false);
    ASSERT_NE(function, nullptr);

    auto value_column = create_values(values);
    auto quantile_column = create_quantiles(quantiles, values.size());
    const IColumn* columns[] = {value_column.get(), quantile_column.get()};
    Arena arena;

    std::unique_ptr<char[]> row_memory(new char[function->size_of_data()]);
    AggregateDataPtr row_place = row_memory.get();
    function->create(row_place);
    for (size_t i = 0; i < values.size(); ++i) {
        function->add(row_place, columns, i, arena);
    }

    std::unique_ptr<char[]> batch_memory(new char[function->size_of_data()]);
    AggregateDataPtr batch_place = batch_memory.get();
    function->create(batch_place);
    function->add_batch_single_place(values.size(), batch_place, columns, arena);

    std::unique_ptr<char[]> range_memory(new char[function->size_of_data()]);
    AggregateDataPtr range_place = range_memory.get();
    function->create(range_place);
    function->add_batch_range(1, 4, range_place, columns, arena, false);

    const auto expected = expected_quantiles(values, quantiles, 10000);
    expect_results_equal(read_result(function, row_place), expected);
    expect_results_equal(read_result(function, batch_place), expected);
    expect_results_equal(read_result(function, range_place),
                         expected_quantiles({2, 3, 4, 5}, quantiles, 10000));

    function->destroy(row_place);
    function->destroy(batch_place);
    function->destroy(range_place);
}

TEST(AggregateFunctionPercentileApproxArrayTest, CompressionSerializationAndMerge) {
    const std::vector<double> values {5, 10, 15, 20, 25, 30};
    const std::vector<double> quantiles {0.25, 0.5, 0.75};
    auto function = create_percentile_approx_array_function(true);
    ASSERT_NE(function, nullptr);

    auto value_column = create_values(values);
    auto quantile_column = create_quantiles(quantiles, values.size());
    auto compression_column = ColumnFloat64::create();
    compression_column->insert_value(2048);
    const IColumn* columns[] = {value_column.get(), quantile_column.get(),
                                compression_column.get()};
    Arena arena;

    std::unique_ptr<char[]> source_memory(new char[function->size_of_data()]);
    AggregateDataPtr source_place = source_memory.get();
    function->create(source_place);
    function->add_batch_single_place(values.size(), source_place, columns, arena);

    ColumnString serialized_column;
    VectorBufferWriter writer(serialized_column);
    function->serialize(source_place, writer);
    writer.commit();

    std::unique_ptr<char[]> restored_memory(new char[function->size_of_data()]);
    AggregateDataPtr restored_place = restored_memory.get();
    function->create(restored_place);
    VectorBufferReader reader(serialized_column.get_data_at(0));
    function->deserialize(restored_place, reader, arena);

    std::unique_ptr<char[]> merged_memory(new char[function->size_of_data()]);
    AggregateDataPtr merged_place = merged_memory.get();
    function->create(merged_place);
    function->merge(merged_place, restored_place, arena);

    const auto expected = expected_quantiles(values, quantiles, 2048);
    expect_results_equal(read_result(function, restored_place), expected);
    expect_results_equal(read_result(function, merged_place), expected);

    function->destroy(source_place);
    function->destroy(restored_place);
    function->destroy(merged_place);
}

TEST(AggregateFunctionPercentileApproxArrayTest, MergeCompatibleInitializedStates) {
    const std::vector<double> left_values {5, 10, 15};
    const std::vector<double> right_values {20, 25, 30};
    const std::vector<double> quantiles {0.25, 0.5, 0.75};
    auto function = create_percentile_approx_array_function(true);
    ASSERT_NE(function, nullptr);
    Arena arena;

    auto create_state = [&](const std::vector<double>& values) {
        auto value_column = create_values(values);
        auto quantile_column = create_quantiles(quantiles, values.size());
        auto compression_column = ColumnFloat64::create();
        compression_column->insert_value(2048);
        const IColumn* columns[] = {value_column.get(), quantile_column.get(),
                                    compression_column.get()};
        std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
        function->create(memory.get());
        function->add_batch_single_place(values.size(), memory.get(), columns, arena);
        return memory;
    };

    auto left = create_state(left_values);
    auto right = create_state(right_values);
    function->merge(left.get(), right.get(), arena);

    std::vector<double> all_values = left_values;
    all_values.insert(all_values.end(), right_values.begin(), right_values.end());
    expect_results_equal(read_result(function, left.get()),
                         expected_quantiles(all_values, quantiles, 2048));

    function->destroy(left.get());
    function->destroy(right.get());
}

TEST(AggregateFunctionPercentileApproxArrayTest, EmptyQuantilesAndInvalidQuantile) {
    auto function = create_percentile_approx_array_function(false);
    ASSERT_NE(function, nullptr);
    Arena arena;

    auto value_column = create_values({1, 2, 3});
    auto empty_quantile_column = create_quantiles({}, 3);
    const IColumn* empty_columns[] = {value_column.get(), empty_quantile_column.get()};
    std::unique_ptr<char[]> empty_memory(new char[function->size_of_data()]);
    AggregateDataPtr empty_place = empty_memory.get();
    function->create(empty_place);
    function->add_batch_single_place(3, empty_place, empty_columns, arena);
    EXPECT_TRUE(read_result(function, empty_place).empty());
    const auto& empty_state = *reinterpret_cast<const PercentileApproxArrayState*>(empty_place);
    EXPECT_TRUE(empty_state.init_flag);
    EXPECT_EQ(empty_state.digest.get(), nullptr);

    ColumnString serialized_column;
    VectorBufferWriter writer(serialized_column);
    function->serialize(empty_place, writer);
    writer.commit();
    std::unique_ptr<char[]> restored_memory(new char[function->size_of_data()]);
    AggregateDataPtr restored_place = restored_memory.get();
    function->create(restored_place);
    VectorBufferReader reader(serialized_column.get_data_at(0));
    function->deserialize(restored_place, reader, arena);
    const auto& restored_state =
            *reinterpret_cast<const PercentileApproxArrayState*>(restored_place);
    EXPECT_FALSE(restored_state.init_flag);
    EXPECT_EQ(restored_state.digest.get(), nullptr);
    EXPECT_TRUE(read_result(function, restored_place).empty());

    std::unique_ptr<char[]> merged_memory(new char[function->size_of_data()]);
    AggregateDataPtr merged_place = merged_memory.get();
    function->create(merged_place);
    function->merge(merged_place, restored_place, arena);
    const auto& merged_state = *reinterpret_cast<const PercentileApproxArrayState*>(merged_place);
    EXPECT_FALSE(merged_state.init_flag);
    EXPECT_EQ(merged_state.digest.get(), nullptr);
    EXPECT_TRUE(read_result(function, merged_place).empty());

    auto invalid_quantile_column = create_quantiles({0.5, 0.9}, 3, 1);
    const IColumn* invalid_columns[] = {value_column.get(), invalid_quantile_column.get()};
    std::unique_ptr<char[]> invalid_memory(new char[function->size_of_data()]);
    AggregateDataPtr invalid_place = invalid_memory.get();
    function->create(invalid_place);
    EXPECT_THROW(function->add_batch_single_place(3, invalid_place, invalid_columns, arena),
                 Exception);

    function->destroy(empty_place);
    function->destroy(restored_place);
    function->destroy(merged_place);
    function->destroy(invalid_place);
}

TEST(AggregateFunctionPercentileApproxArrayTest, RejectsIncompatibleStates) {
    auto function = create_percentile_approx_array_function(true);
    ASSERT_NE(function, nullptr);
    Arena arena;

    auto create_state = [&](const std::vector<double>& quantiles, double compression) {
        auto value_column = create_values({1, 2, 3});
        auto quantile_column = create_quantiles(quantiles, 3);
        auto compression_column = ColumnFloat64::create();
        compression_column->insert_value(compression);
        const IColumn* columns[] = {value_column.get(), quantile_column.get(),
                                    compression_column.get()};
        std::unique_ptr<char[]> memory(new char[function->size_of_data()]);
        function->create(memory.get());
        function->add_batch_single_place(3, memory.get(), columns, arena);
        return memory;
    };

    auto destination = create_state({0.5}, 2048);
    auto different_quantiles = create_state({0.9}, 2048);
    auto different_compression = create_state({0.5}, 10000);
    EXPECT_THROW(function->merge(destination.get(), different_quantiles.get(), arena), Exception);
    EXPECT_THROW(function->merge(destination.get(), different_compression.get(), arena), Exception);

    function->destroy(destination.get());
    function->destroy(different_quantiles.get());
    function->destroy(different_compression.get());
}

TEST(AggregateFunctionPercentileApproxArrayTest, HandlesNonFiniteParameters) {
    const std::vector<double> non_finite_values {std::numeric_limits<double>::quiet_NaN(),
                                                 std::numeric_limits<double>::infinity(),
                                                 -std::numeric_limits<double>::infinity()};
    auto value_column = create_values({1, 2, 3});
    Arena arena;

    auto function_without_compression = create_percentile_approx_array_function(false);
    ASSERT_NE(function_without_compression, nullptr);
    for (double quantile : non_finite_values) {
        auto quantile_column = create_quantiles({quantile}, 3);
        const IColumn* columns[] = {value_column.get(), quantile_column.get()};
        std::unique_ptr<char[]> memory(new char[function_without_compression->size_of_data()]);
        function_without_compression->create(memory.get());
        EXPECT_THROW(function_without_compression->add_batch_single_place(3, memory.get(), columns,
                                                                          arena),
                     Exception);
        function_without_compression->destroy(memory.get());
    }

    auto function_with_compression = create_percentile_approx_array_function(true);
    ASSERT_NE(function_with_compression, nullptr);
    auto quantile_column = create_quantiles({0.5}, 3);
    const auto expected = expected_quantiles({1, 2, 3}, {0.5}, 10000);
    for (double compression : non_finite_values) {
        auto compression_column = ColumnFloat64::create();
        compression_column->insert_value(compression);
        const IColumn* columns[] = {value_column.get(), quantile_column.get(),
                                    compression_column.get()};
        std::unique_ptr<char[]> memory(new char[function_with_compression->size_of_data()]);
        function_with_compression->create(memory.get());
        function_with_compression->add_batch_single_place(3, memory.get(), columns, arena);
        const auto& state = *reinterpret_cast<const PercentileApproxArrayState*>(memory.get());
        EXPECT_FLOAT_EQ(state.compressions, 10000);
        expect_results_equal(read_result(function_with_compression, memory.get()), expected);
        function_with_compression->destroy(memory.get());
    }
}

namespace agg_percentile_tracking_test {

AggregateFunctionPtr get_agg_function(const std::string& name, const DataTypes& args,
                                      const DataTypePtr& result_type, bool result_nullable) {
    auto fn = AggregateFunctionSimpleFactory::instance().get(
            name, args, result_type, result_nullable, BeExecVersionManager::get_newest_version(),
            {.column_names = {}});
    if (fn) {
        fn->set_version(BeExecVersionManager::get_newest_version());
    }
    return fn;
}

MutableColumnPtr make_nullable_doubles(const std::vector<std::optional<double>>& values) {
    auto nested = ColumnFloat64::create();
    auto null_map = ColumnUInt8::create();
    for (const auto& v : values) {
        nested->insert_value(v.value_or(0.0));
        null_map->insert_value(v.has_value() ? 0 : 1);
    }
    return ColumnNullable::create(std::move(nested), std::move(null_map));
}

void assert_unprocessed_tracked(const std::shared_ptr<MemTrackerLimiter>& tracker,
                                const char* place, bool is_array) {
    const TDigest* digest =
            is_array ? reinterpret_cast<const PercentileApproxArrayState*>(place)->digest.get()
                     : reinterpret_cast<const PercentileApproxState*>(place)->digest.get();
    ASSERT_NE(digest, nullptr);
    ASSERT_NE(digest->unprocessed().data(), nullptr);
    EXPECT_TRUE(tracker->_address_sanitizers.contains(
            const_cast<Centroid*>(digest->unprocessed().data())));
}

void verify_lifecycle(const std::shared_ptr<MemTrackerLimiter>& tracker,
                      const AggregateFunctionPtr& fn, std::vector<const IColumn*> cols,
                      size_t num_rows, bool is_array, Arena& arena) {
    ASSERT_NE(fn, nullptr);
    auto serialized_col = fn->create_serialize_column();
    auto result_col = fn->get_return_type()->create_column();
    serialized_col->reserve(4);
    result_col->reserve(4);

    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const int64_t baseline = tracker->consumption();

    {
        AggregateFunctionGuard place1(fn.get());
        AggregateFunctionGuard place2(fn.get());
        fn->add_batch_single_place(num_rows, place1.data(), cols.data(), arena);
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_GT(tracker->consumption() - baseline, 0);
        assert_unprocessed_tracked(tracker, place1.data(), is_array);

        {
            VectorBufferWriter writer(assert_cast<ColumnString&>(*serialized_col));
            fn->serialize(place1.data(), writer);
            writer.commit();
        }
        {
            VectorBufferReader reader(serialized_col->get_data_at(0));
            fn->deserialize(place2.data(), reader, arena);
        }
        fn->merge(place1.data(), place2.data(), arena);
        fn->insert_result_into(place1.data(), *result_col);
        fn->reset(place1.data());
        fn->reset(place2.data());
    }
    serialized_col.reset();
    result_col.reset();
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_LE(tracker->consumption(), baseline);
    EXPECT_TRUE(tracker->_error_address_sanitizers.empty());
}

MutableColumnPtr serialize_nullable_groups(
        const AggregateFunctionPtr& fn,
        const std::vector<std::vector<std::optional<double>>>& groups, const IColumn* q_col,
        const IColumn* c_col, Arena& arena) {
    auto states_col = fn->create_serialize_column();
    for (const auto& group : groups) {
        auto nullable_vals = make_nullable_doubles(group);
        const IColumn* group_cols[] = {nullable_vals.get(), q_col, c_col};
        AggregateFunctionGuard guard(fn.get());
        fn->add_batch_single_place(group.size(), guard.data(), group_cols, arena);
        auto one_state = fn->create_serialize_column();
        fn->serialize_without_key_to_column(guard.data(), *one_state);
        states_col->insert_range_from(*one_state, 0, 1);
    }
    return states_col;
}

void assert_three_group_nullable_result(const IColumn& col) {
    const auto& nullable = assert_cast<const ColumnNullable&>(col);
    ASSERT_EQ(nullable.size(), 3);
    EXPECT_FALSE(nullable.is_null_at(0));
    EXPECT_TRUE(nullable.is_null_at(1));
    EXPECT_FALSE(nullable.is_null_at(2));
    const auto& vals = assert_cast<const ColumnFloat64&>(nullable.get_nested_column());
    EXPECT_NEAR(vals.get_element(0), 25.0, 1.0);
    EXPECT_NEAR(vals.get_element(2), 15.0, 1.0);
}

ColumnPtr build_serialized_state(const AggregateFunctionPtr& fn, std::vector<const IColumn*> cols,
                                 size_t num_rows) {
    Arena build_arena;
    AggregateFunctionGuard guard(fn.get());
    fn->add_batch_single_place(num_rows, guard.data(), cols.data(), build_arena);
    auto col = fn->create_serialize_column();
    fn->serialize_without_key_to_column(guard.data(), *col);
    return col;
}

int64_t measure_deserialize_bytes(const std::shared_ptr<MemTrackerLimiter>& tracker,
                                  const AggregateFunctionPtr& fn, const ColumnPtr& states_col) {
    int64_t deserialize_bytes = 0;
    {
        Arena probe_arena;
        AggregateFunctionGuard probe(fn.get());
        fn->deserialize_from_column_row(probe.data(), *states_col, 0, probe_arena);
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        deserialize_bytes = tracker->consumption();
    }
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_GE(deserialize_bytes, 256 * 1024);
    return deserialize_bytes;
}

void verify_finalize_function_oom(const std::shared_ptr<MemTrackerLimiter>& tracker,
                                  const AggregateFunctionPtr& fn, const ColumnPtr& states_col,
                                  int64_t deserialize_bytes) {
    auto finalize_fn = FunctionAggStateFinalize::create({fn->get_serialized_type()},
                                                        fn->get_return_type(), fn);
    {
        auto probe_tracker = MemTrackerLimiter::create_shared(
                MemTrackerLimiter::Type::QUERY, "PercentileApproxFinalizePeak", 16 * 1024 * 1024);
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(probe_tracker);
        Block probe_block {{states_col, fn->get_serialized_type(), "state"},
                           {nullptr, fn->get_return_type(), "result"}};
        ASSERT_TRUE(finalize_fn->execute(nullptr, probe_block, {0}, 1, states_col->size()).ok());
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        ASSERT_GT(probe_tracker->peak_consumption(), deserialize_bytes + 64 * 1024);
    }

    Block block {{states_col, fn->get_serialized_type(), "state"},
                 {nullptr, fn->get_return_type(), "result"}};
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const int64_t baseline = tracker->consumption();

    tracker->set_limit(baseline + deserialize_bytes + 32 * 1024);
    ++enable_thread_catch_bad_alloc;
    Defer restore_catch {[] { --enable_thread_catch_bad_alloc; }};

    Status st = finalize_fn->execute(nullptr, block, {0}, 1, states_col->size());
    EXPECT_EQ(st.code(), ErrorCode::MEM_ALLOC_FAILED);
    EXPECT_EQ(block.get_by_position(1).column.get(), nullptr);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), baseline);
    EXPECT_TRUE(tracker->_address_sanitizers.empty());
    EXPECT_TRUE(tracker->_error_address_sanitizers.empty());
}

void verify_direct_insert_result_oom(const std::shared_ptr<MemTrackerLimiter>& tracker,
                                     const AggregateFunctionPtr& fn, const ColumnPtr& states_col) {
    {
        tracker->set_limit(16 * 1024 * 1024);
        auto output = fn->get_return_type()->create_column();
        output->reserve(4);
        Arena eval_arena;
        AggregateFunctionGuard guard(fn.get());
        fn->deserialize_from_column_row(guard.data(), *states_col, 0, eval_arena);
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        tracker->set_limit(tracker->consumption() + 512);
        ++enable_thread_catch_bad_alloc;
        Defer restore_catch {[] { --enable_thread_catch_bad_alloc; }};

        bool caught = false;
        try {
            fn->insert_result_into(guard.data(), *output);
        } catch (const Exception& e) {
            caught = (e.code() == ErrorCode::MEM_ALLOC_FAILED);
        }
        EXPECT_TRUE(caught);
    }
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_TRUE(tracker->_address_sanitizers.empty());
    EXPECT_TRUE(tracker->_error_address_sanitizers.empty());
}

void verify_finalize_and_insert_oom(const AggregateFunctionPtr& fn, const ColumnPtr& states_col) {
    auto tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::QUERY, "PercentileApproxFinalizeOOM", 16 * 1024 * 1024);
    tracker->set_enable_check_limit(true);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);

    const int64_t deserialize_bytes = measure_deserialize_bytes(tracker, fn, states_col);
    verify_finalize_function_oom(tracker, fn, states_col, deserialize_bytes);
    verify_direct_insert_result_oom(tracker, fn, states_col);
}

} // namespace agg_percentile_tracking_test

class PercentileApproxMemoryTrackingTest : public ::testing::Test {};

DORIS_TEST_SUITE_CONFIG(PercentileApproxMemoryTrackingTest) {
    config::crash_in_memory_tracker_inaccurate = true;
}

TEST_F(PercentileApproxMemoryTrackingTest, ScalarWeightedArrayLifecycleTracked) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "PercentileApproxTracking_Lifecycle");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);

    const auto double_type = std::make_shared<DataTypeFloat64>();
    const auto array_type = std::make_shared<DataTypeArray>(make_nullable(double_type));

    constexpr size_t kRows = 1024;
    std::vector<double> raw_values(kRows);
    std::vector<double> raw_weights(kRows);
    for (size_t i = 0; i < kRows; ++i) {
        raw_values[i] = static_cast<double>((i * 37) % 1000);
        raw_weights[i] = static_cast<double>((i % 5) + 1);
    }
    auto val_col = create_values(raw_values);
    auto weight_col = create_values(raw_weights);
    auto q_col = create_values(std::vector<double>(kRows, 0.5));
    auto c_col = create_values(std::vector<double>(kRows, 2048.0));
    auto q_arr_col = create_quantiles({0.1, 0.5, 0.9}, kRows);
    Arena arena;

    agg_percentile_tracking_test::verify_lifecycle(
            tracker,
            agg_percentile_tracking_test::get_agg_function("percentile_approx",
                                                           {double_type, double_type, double_type},
                                                           double_type, false),
            {val_col.get(), q_col.get(), c_col.get()}, kRows, false, arena);

    agg_percentile_tracking_test::verify_lifecycle(
            tracker,
            agg_percentile_tracking_test::get_agg_function(
                    "percentile_approx_weighted",
                    {double_type, double_type, double_type, double_type}, double_type, false),
            {val_col.get(), weight_col.get(), q_col.get(), c_col.get()}, kRows, false, arena);

    agg_percentile_tracking_test::verify_lifecycle(
            tracker,
            agg_percentile_tracking_test::get_agg_function("percentile_approx_array",
                                                           {double_type, array_type, double_type},
                                                           array_type, false),
            {val_col.get(), q_arr_col.get(), c_col.get()}, kRows, true, arena);

    val_col.reset();
    weight_col.reset();
    q_col.reset();
    c_col.reset();
    q_arr_col.reset();
    arena.clear(true);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_TRUE(tracker->_address_sanitizers.empty());
    EXPECT_TRUE(tracker->_error_address_sanitizers.empty());
}

TEST_F(PercentileApproxMemoryTrackingTest, NullableCombineAndAggStateFinalizeTracked) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "PercentileApproxTracking_Nullable");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);

    const auto double_type = std::make_shared<DataTypeFloat64>();
    const auto nullable_double = make_nullable(double_type);
    const std::vector<std::vector<std::optional<double>>> groups {
            {10.0, 20.0, 30.0, 40.0},
            {std::nullopt, std::nullopt, std::nullopt},
            {std::nullopt, 5.0, std::nullopt, 15.0, 25.0},
    };
    {
        auto q_small = create_values(std::vector<double>(5, 0.5));
        auto c_small = create_values(std::vector<double>(5, 2048.0));
        Arena arena;

        // 1. Nullable V2 serialized via ColumnNullable(ColumnString) + AggregateStateCombine.
        auto nullable_fn = agg_percentile_tracking_test::get_agg_function(
                "percentile_approx", {nullable_double, double_type, double_type}, nullable_double,
                true);
        ASSERT_NE(nullable_fn, nullptr);
        auto states_col = agg_percentile_tracking_test::serialize_nullable_groups(
                nullable_fn, groups, q_small.get(), c_small.get(), arena);
        ASSERT_TRUE(is_column_nullable(*states_col));

        auto combine_fn = AggregateStateCombine::create(nullable_fn,
                                                        {nullable_double, double_type, double_type},
                                                        nullable_fn->get_serialized_type());
        ASSERT_NE(combine_fn, nullptr);
        auto combined_res = nullable_double->create_column();
        for (size_t row = 0; row < states_col->size(); ++row) {
            AggregateFunctionGuard guard(combine_fn.get());
            combine_fn->deserialize_from_column_row(guard.data(), *states_col, row, arena);
            nullable_fn->insert_result_into(guard.data(), *combined_res);
        }
        agg_percentile_tracking_test::assert_three_group_nullable_result(*combined_res);

        // 2. Persistent DataTypeAggState (ColumnString) + FunctionAggStateFinalize.
        auto agg_state_type = std::make_shared<DataTypeAggState>(
                DataTypes {nullable_double, double_type, double_type}, true, "percentile_approx",
                BeExecVersionManager::get_newest_version(), double_type);
        auto agg_state_fn = agg_state_type->get_nested_function();
        ASSERT_NE(agg_state_fn, nullptr);
        auto agg_states_col = agg_percentile_tracking_test::serialize_nullable_groups(
                agg_state_fn, groups, q_small.get(), c_small.get(), arena);
        auto finalize_fn =
                FunctionAggStateFinalize::create({agg_state_type}, nullable_double, agg_state_fn);
        Block block {{std::move(agg_states_col), agg_state_type, "state"},
                     {nullptr, nullable_double, "result"}};
        ASSERT_TRUE(finalize_fn->execute(nullptr, block, {0}, 1, groups.size()).ok());
        agg_percentile_tracking_test::assert_three_group_nullable_result(
                *block.get_by_position(1).column);
    }

    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_TRUE(tracker->_address_sanitizers.empty());
    EXPECT_TRUE(tracker->_error_address_sanitizers.empty());
}

TEST_F(PercentileApproxMemoryTrackingTest, FinalizeAndArrayOutputLazyCompressFailureCleansUp) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    const bool wait_gc = memory.wait_gc();
    Defer restore_wait_gc {[&] {
        if (wait_gc) {
            memory.enable_wait_gc();
        } else {
            memory.disable_wait_gc();
        }
    }};
    // Flush tracker consumption at 1 KiB granularity so finalize peak measurement and
    // check_limit() observe deserialize() and lazy _process() allocations immediately.
    test::set_config(config::mem_tracker_consume_min_size_bytes, 1024);
    const auto double_type = std::make_shared<DataTypeFloat64>();
    const auto array_type = std::make_shared<DataTypeArray>(make_nullable(double_type));

    constexpr size_t kSamples = 32768;
    std::vector<double> values(kSamples);
    for (size_t i = 0; i < kSamples; ++i) {
        values[i] = static_cast<double>(i);
    }

    auto val_col = create_values(values);
    auto q_col = create_values(std::vector<double>(kSamples, 0.5));
    auto c_col = create_values(std::vector<double>(kSamples, 10000.0));
    auto q_arr_col = create_quantiles({0.1, 0.5, 0.9}, kSamples);

    auto scalar_fn = agg_percentile_tracking_test::get_agg_function(
            "percentile_approx", {double_type, double_type, double_type}, double_type, false);
    auto array_fn = agg_percentile_tracking_test::get_agg_function(
            "percentile_approx_array", {double_type, array_type, double_type}, array_type, false);
    ASSERT_NE(scalar_fn, nullptr);
    ASSERT_NE(array_fn, nullptr);

    auto scalar_state_col = agg_percentile_tracking_test::build_serialized_state(
            scalar_fn, {val_col.get(), q_col.get(), c_col.get()}, kSamples);
    auto array_state_col = agg_percentile_tracking_test::build_serialized_state(
            array_fn, {val_col.get(), q_arr_col.get(), c_col.get()}, kSamples);

    agg_percentile_tracking_test::verify_finalize_and_insert_oom(scalar_fn, scalar_state_col);
    agg_percentile_tracking_test::verify_finalize_and_insert_oom(array_fn, array_state_col);
}

} // namespace doris
