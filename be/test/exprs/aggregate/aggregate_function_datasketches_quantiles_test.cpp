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

#include <limits>
#include <optional>
#include <quantiles_sketch.hpp>
#include <string_view>
#include <utility>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/string_buffer.hpp"
#include "exec/common/hash_table/hash.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/unaligned.h"

namespace doris::quantiles_agg_test {

class DataSketchesQuantilesTest : public ::testing::Test {
protected:
    using Sketch = datasketches::quantiles_sketch<double>;

    void SetUp() override {
        auto str = std::make_shared<DataTypeString>();
        fn = AggregateFunctionSimpleFactory::instance().get(
                "ds_quantiles_doubles_estimate", {str, std::make_shared<DataTypeFloat64>(), str},
                nullptr, true, BeExecVersionManager::get_newest_version());
        ASSERT_NE(fn, nullptr);
    }

    static std::string image(uint16_t k, int count, double start = 1) {
        Sketch sketch(k);
        for (int i = 0; i < count; ++i) {
            sketch.update(start + i);
        }
        const auto bytes = sketch.serialize();
        return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
    }

    static std::string repeated_image(uint16_t k, int count, double value) {
        Sketch sketch(k);
        for (int i = 0; i < count; ++i) {
            sketch.update(value);
        }
        const auto bytes = sketch.serialize();
        return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
    }

    void add(AggregateDataPtr place, const std::string& bytes, double rank = 0.5,
             std::string_view criterion = "INCLUSIVE") {
        auto input = ColumnString::create();
        input->insert_data(bytes.data(), bytes.size());
        auto ranks = ColumnFloat64::create();
        ranks->insert_value(rank);
        auto criteria = ColumnString::create();
        criteria->insert_data(criterion.data(), criterion.size());
        const IColumn* columns[] = {input.get(), ranks.get(), criteria.get()};
        fn->add(place, columns, 0, arena);
    }

    std::string serialize(AggregateDataPtr place) {
        auto output = ColumnString::create();
        BufferWritable writer(*output);
        fn->serialize(place, writer);
        writer.commit();
        return output->get_data_at(0).to_string();
    }

    void restore(AggregateDataPtr place, const std::string& bytes) {
        BufferReadable reader(StringRef(bytes.data(), bytes.size()));
        fn->deserialize(place, reader, arena);
        EXPECT_FALSE(reader.has_remaining());
    }

    static Sketch payload(const std::string& state) {
        constexpr size_t offset = 2 + sizeof(double) + sizeof(uint32_t);
        return Sketch::deserialize(state.data() + offset, state.size() - offset);
    }

    std::optional<double> result(AggregateDataPtr place) {
        auto column = fn->get_return_type()->create_column();
        fn->insert_result_into(place, *column);
        const auto& nullable = assert_cast<const ColumnNullable&>(*column);
        if (nullable.is_null_at(0)) {
            return std::nullopt;
        }
        return assert_cast<const ColumnFloat64&>(nullable.get_nested_column()).get_element(0);
    }

    Arena arena;
    AggregateFunctionPtr fn;
};

TEST_F(DataSketchesQuantilesTest, EmptyAndReset) {
    AggregateFunctionGuard state(fn.get());
    AggregateFunctionGuard empty(fn.get());
    auto* place = state.data();
    add(place, image(2, 0));
    EXPECT_FALSE(result(place));
    EXPECT_EQ(serialize(place), std::string("\x01\x00", 2));
    add(place, image(128, 4), 0.5, "EXCLUSIVE");
    fn->merge(place, empty.data(), arena);
    EXPECT_EQ(payload(serialize(place)).get_k(), 128);
    EXPECT_EQ(result(place), 3);
    restore(place, serialize(empty.data()));
    EXPECT_FALSE(result(place));
    add(place, image(128, 4));
    EXPECT_EQ(result(place), 2);
    fn->reset(place);
    EXPECT_FALSE(result(place));
}

TEST_F(DataSketchesQuantilesTest, RestoreFirstPartialInPlace) {
    AggregateFunctionGuard dst(fn.get());
    AggregateFunctionGuard src(fn.get());
    AggregateFunctionGuard scratch(fn.get());
    auto merge_partial = [&] {
        fn->reset(scratch.data());
        const auto bytes = serialize(src.data());
        BufferReadable reader(StringRef(bytes.data(), bytes.size()));
        fn->deserialize_and_merge(dst.data(), scratch.data(), reader, arena);
        EXPECT_FALSE(reader.has_remaining());
    };

    merge_partial();
    EXPECT_FALSE(result(dst.data()));
    add(src.data(), image(128, 4), 0.5, "EXCLUSIVE");
    merge_partial();
    // Only the destination should own the first sketch.
    EXPECT_FALSE(result(scratch.data()));
    EXPECT_EQ(result(dst.data()), 3);
    fn->reset(src.data());
    merge_partial();
    EXPECT_EQ(result(dst.data()), 3);
    add(src.data(), image(64, 4, 5), 0.5, "EXCLUSIVE");
    merge_partial();
    EXPECT_EQ(result(dst.data()), 5);
}

TEST_F(DataSketchesQuantilesTest, RestoreDenseFirstPartialInPlace) {
    // Exercise the dense (n >= k) path where adopt() moves instead of copying.
    // At k = 4096 and n = 32767 (8*k - 1), the base buffer (8191 items) and two levels
    // (4096 items each) are populated (~128 KiB retained), so deserialize + merge peaks ~96 KiB
    // higher than in-place deserialize_and_merge.
    AggregateFunctionGuard dst(fn.get());
    AggregateFunctionGuard src(fn.get());
    AggregateFunctionGuard scratch(fn.get());
    add(src.data(), image(4096, 32767), 0.5, "INCLUSIVE");
    const auto dense_bytes = serialize(src.data());
    const auto expected_dense_result = result(src.data());
    fn->reset(src.data());

    int64_t in_place_peak = 0;
    {
        SCOPED_PEAK_MEM(&in_place_peak);
        BufferReadable reader(StringRef(dense_bytes.data(), dense_bytes.size()));
        fn->deserialize_and_merge(dst.data(), scratch.data(), reader, arena);
        EXPECT_FALSE(reader.has_remaining());
    }
    EXPECT_FALSE(result(scratch.data()));
    EXPECT_EQ(result(dst.data()), expected_dense_result);

    fn->reset(dst.data());
    fn->reset(scratch.data());
    int64_t copy_merge_peak = 0;
    {
        SCOPED_PEAK_MEM(&copy_merge_peak);
        restore(scratch.data(), dense_bytes);
        fn->merge(dst.data(), scratch.data(), arena);
    }
    EXPECT_EQ(result(dst.data()), expected_dense_result);
    EXPECT_GT(in_place_peak, 0);
    EXPECT_LT(in_place_peak, 200 * 1024);
    EXPECT_GT(copy_merge_peak - in_place_peak, 64 * 1024);
}

TEST_F(DataSketchesQuantilesTest, MixedPrecisionAcrossExchange) {
    const auto small = image(2, 2);
    const auto large = image(128, 256, 3);
    for (bool small_first : {true, false}) {
        AggregateFunctionGuard local(fn.get());
        AggregateFunctionGuard partial(fn.get());
        AggregateFunctionGuard final_state(fn.get());
        add(local.data(), small);
        add(local.data(), small_first ? small : large);
        restore(partial.data(), serialize(local.data()));
        if (small_first) {
            fn->merge(final_state.data(), partial.data(), arena);
            add(final_state.data(), large);
        } else {
            add(final_state.data(), small);
            fn->merge(final_state.data(), partial.data(), arena);
        }
        const auto state = serialize(final_state.data());
        restore(final_state.data(), state);
        auto sketch = payload(serialize(final_state.data()));
        EXPECT_EQ(sketch.get_n(), 260);
        EXPECT_EQ(sketch.get_k(), small_first ? 2 : 128);
        EXPECT_EQ(sketch.get_min_item(), 1);
        EXPECT_EQ(sketch.get_max_item(), 258);
    }
}

TEST_F(DataSketchesQuantilesTest, MixedCompactedPrecisionInteriorQuantile) {
    struct Case {
        std::string small;
        std::string large;
        uint64_t expected_n;
        double low_rank;
        double high_rank;
    };
    const Case cases[] = {
            // k=2 (16 x 10.0, weight 8) + k=8 (64 x 1000.0, weight 8) => 20% at 10, 80% at 1000.
            {.small = repeated_image(2, 16, 10.0),
             .large = repeated_image(8, 64, 1000.0),
             .expected_n = 80,
             .low_rank = 0.15,
             .high_rank = 0.5},
            // k=2 (64 x 10.0) + k=8 (32 x 1000.0) => 66.7% at 10, 33.3% at 1000.
            {.small = repeated_image(2, 64, 10.0),
             .large = repeated_image(8, 32, 1000.0),
             .expected_n = 96,
             .low_rank = 0.5,
             .high_rank = 0.8},
    };
    for (const auto& c : cases) {
        for (bool small_first : {true, false}) {
            for (const auto& [rank, expected] :
                 {std::pair {c.low_rank, 10.0}, std::pair {c.high_rank, 1000.0}}) {
                AggregateFunctionGuard local(fn.get());
                AggregateFunctionGuard partial(fn.get());
                AggregateFunctionGuard final_state(fn.get());
                add(local.data(), small_first ? c.small : c.large, rank);
                restore(partial.data(), serialize(local.data()));
                add(final_state.data(), small_first ? c.large : c.small, rank);
                fn->merge(final_state.data(), partial.data(), arena);
                const auto state = serialize(final_state.data());
                restore(final_state.data(), state);
                const auto sketch = payload(serialize(final_state.data()));
                EXPECT_EQ(sketch.get_n(), c.expected_n);
                EXPECT_EQ(sketch.get_k(), 2);
                EXPECT_EQ(result(final_state.data()), expected);
            }
        }
    }
}

TEST_F(DataSketchesQuantilesTest, ExactMixedPrecisionOrderIndependent) {
    auto skewed_k16 = [&]() {
        Sketch sketch(16);
        for (int i = 0; i < 15; ++i) {
            sketch.update(10.0);
        }
        sketch.update(1000.0);
        const auto bytes = sketch.serialize();
        return std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }();
    struct Case {
        std::string small;
        std::string large;
        uint64_t expected_n;
        bool expected_estimation;
        double expected_median;
    };
    const Case cases[] = {
            {.small = skewed_k16,
             .large = repeated_image(128, 16, 1000.0),
             .expected_n = 32,
             .expected_estimation = false,
             .expected_median = 1000.0},
            {.small = repeated_image(16, 16, 10.0),
             .large = repeated_image(128, 240, 1000.0),
             .expected_n = 256,
             .expected_estimation = true,
             .expected_median = 1000.0},
    };
    for (const auto& c : cases) {
        for (bool small_first : {true, false}) {
            // Direct merge in both arrival orders.
            {
                AggregateFunctionGuard state(fn.get());
                add(state.data(), small_first ? c.small : c.large, 0.5);
                add(state.data(), small_first ? c.large : c.small, 0.5);
                const auto sketch = payload(serialize(state.data()));
                EXPECT_EQ(sketch.get_n(), c.expected_n);
                EXPECT_EQ(sketch.get_k(), 128);
                EXPECT_EQ(sketch.is_estimation_mode(), c.expected_estimation);
                EXPECT_EQ(result(state.data()), c.expected_median);
            }
            // Merge across exchange serialize/restore in both arrival orders.
            {
                AggregateFunctionGuard local(fn.get());
                AggregateFunctionGuard partial(fn.get());
                AggregateFunctionGuard final_state(fn.get());
                add(local.data(), small_first ? c.small : c.large, 0.5);
                restore(partial.data(), serialize(local.data()));
                add(final_state.data(), small_first ? c.large : c.small, 0.5);
                fn->merge(final_state.data(), partial.data(), arena);
                const auto state = serialize(final_state.data());
                restore(final_state.data(), state);
                const auto sketch = payload(serialize(final_state.data()));
                EXPECT_EQ(sketch.get_n(), c.expected_n);
                EXPECT_EQ(sketch.get_k(), 128);
                EXPECT_EQ(sketch.is_estimation_mode(), c.expected_estimation);
                EXPECT_EQ(result(final_state.data()), c.expected_median);
            }
        }
    }
}

TEST_F(DataSketchesQuantilesTest, EndpointsAndNativeRounding) {
    AggregateFunctionGuard state(fn.get());
    for (const auto* criterion : {"INCLUSIVE", "EXCLUSIVE", "inClusive", "exclusive"}) {
        for (double rank : {0.0, -0.0, 1.0}) {
            fn->reset(state.data());
            add(state.data(), image(2, 4), rank, criterion);
            EXPECT_EQ(result(state.data()), rank == 0 ? 1 : 4);
            if (rank == 0) {
                const auto state_bytes = serialize(state.data());
                EXPECT_EQ(unaligned_load<uint64_t>(state_bytes.data() + 2), 0ULL);
            }
        }
    }
    fn->reset(state.data());
    add(state.data(), image(2, 4), -0.0, "inClusive");
    add(state.data(), image(2, 4), 0.0, "INCLUSIVE");
    EXPECT_EQ(result(state.data()), 1);
    fn->reset(state.data());
    add(state.data(), image(128, 4), 0.5, "inClusive");
    EXPECT_EQ(result(state.data()), 2);
    fn->reset(state.data());
    add(state.data(), image(128, 4), 0.5, "exclusive");
    EXPECT_EQ(result(state.data()), 3);
    fn->reset(state.data());
    add(state.data(), image(128, 100), 0.07);
    EXPECT_EQ(result(state.data()), 8);
}

TEST_F(DataSketchesQuantilesTest, RejectInvalidSketch) {
    AggregateFunctionGuard state(fn.get());
    auto* place = state.data();
    const auto good = image(128, 4);
    add(place, good);
    const auto expect_invalid = [&](const std::string& bytes) {
        EXPECT_THROW(add(place, bytes), Exception);
    };
    for (size_t i = 0; i < good.size(); ++i) {
        expect_invalid(good.substr(0, i));
    }
    for (size_t offset : {0, 1, 2, 3, 4, 8}) {
        auto invalid = good;
        invalid[offset] = 0;
        expect_invalid(invalid);
    }
    auto invalid = good;
    invalid[3] |= 1;
    expect_invalid(invalid);
    auto truncated = good.substr(0, 32);
    unaligned_store<uint16_t>(truncated.data() + 4, 32768);
    unaligned_store<uint64_t>(truncated.data() + 8, std::numeric_limits<uint64_t>::max());
    expect_invalid(truncated);
    expect_invalid(good + "x");
    expect_invalid(image(2, 0) + "x");
    for (size_t offset : {16, 24, 32, 56}) {
        auto nan = good;
        unaligned_store<double>(nan.data() + offset, std::numeric_limits<double>::quiet_NaN());
        expect_invalid(nan);
    }
    EXPECT_EQ(payload(serialize(place)).get_n(), 4);
}

TEST_F(DataSketchesQuantilesTest, RejectInvalidExchange) {
    AggregateFunctionGuard state(fn.get());
    auto* place = state.data();
    add(place, image(128, 4));
    const auto good = serialize(place);
    const auto expect_invalid = [&](const std::string& bytes) {
        try {
            restore(place, bytes);
            FAIL() << "expected corrupt aggregate state";
        } catch (const Exception& e) {
            EXPECT_EQ(e.code(), ErrorCode::CORRUPTION);
        }
    };
    for (size_t i = 0; i < good.size(); ++i) {
        expect_invalid(good.substr(0, i));
    }
    expect_invalid(good + "x");
    auto invalid = good;
    invalid[0] = 2;
    expect_invalid(invalid);
    for (int flags : {0, 2, 4, 7}) {
        invalid = good;
        invalid[1] = flags;
        expect_invalid(invalid);
    }
    for (double rank : {-0.1, 1.1, std::numeric_limits<double>::quiet_NaN()}) {
        invalid = good;
        unaligned_store<double>(invalid.data() + 2, rank);
        expect_invalid(invalid);
    }
    invalid = good.substr(0, 2 + sizeof(double) + sizeof(uint32_t)) + image(128, 0);
    unaligned_store<uint32_t>(invalid.data() + 2 + sizeof(double), 8);
    expect_invalid(invalid);
    invalid = good;
    // Corrupt the recorded minimum inside an otherwise valid state envelope.
    unaligned_store<double>(invalid.data() + 2 + sizeof(double) + sizeof(uint32_t) + 16, 0.0);
    expect_invalid(invalid);
}

TEST_F(DataSketchesQuantilesTest, RejectMismatchedParameters) {
    AggregateFunctionGuard state(fn.get());
    AggregateFunctionGuard partial(fn.get());
    auto* place = state.data();
    add(place, image(128, 4));
    add(partial.data(), image(2, 1), 0.5, "EXCLUSIVE");
    EXPECT_THROW(fn->merge(place, partial.data(), arena), Exception);
    AggregateFunctionGuard scratch(fn.get());
    const auto bytes = serialize(partial.data());
    BufferReadable reader(StringRef(bytes.data(), bytes.size()));
    EXPECT_THROW(fn->deserialize_and_merge(place, scratch.data(), reader, arena), Exception);
    EXPECT_EQ(result(place), 2);
    fn->reset(partial.data());
    add(partial.data(), image(2, 1), 0.9);
    EXPECT_THROW(fn->merge(place, partial.data(), arena), Exception);
}

TEST_F(DataSketchesQuantilesTest, ValidateExtremaAndOrdering) {
    AggregateFunctionGuard state(fn.get());
    auto* place = state.data();
    const auto expect_invalid = [&](const std::string& bytes) {
        EXPECT_THROW(add(place, bytes), Exception);
    };
    auto exact = image(128, 4);
    for (size_t offset : {16, 24}) {
        auto invalid = exact;
        unaligned_store<double>(invalid.data() + offset, offset == 16 ? 0.0 : 100.0);
        expect_invalid(invalid);
    }
    // Swap the two middle items. Only an unsorted base buffer may contain this order.
    unaligned_store<double>(exact.data() + 40, 3.0);
    unaligned_store<double>(exact.data() + 48, 2.0);
    expect_invalid(exact);
    exact[3] &= ~0x10;
    add(place, exact);
    EXPECT_EQ(result(place), 2);

    // The two weight-2 samples need not include either recorded endpoint.
    auto level = image(2, 4);
    level[3] &= ~0x10;
    unaligned_store<double>(level.data() + 32, 3.0);
    unaligned_store<double>(level.data() + 40, 2.0);
    expect_invalid(level);
    unaligned_store<double>(level.data() + 32, 2.0);
    unaligned_store<double>(level.data() + 40, 3.0);
    add(place, level);
    EXPECT_EQ(payload(serialize(place)).get_n(), 8);
}

TEST_F(DataSketchesQuantilesTest, SparseStateAndTemporaryView) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                    "QuantilesSparseState");
    auto switch_tracker = SwitchThreadMemTrackerLimiter(tracker);
    auto consumed = [&] {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        return tracker->consumption();
    };
    AggregateFunctionGuard state(fn.get());
    auto* place = state.data();
    const auto small = image(32768, 4);
    const auto baseline = consumed();
    add(place, small);
    // A native reader reserves 512 KiB for this 4-item input.
    EXPECT_LT(consumed() - baseline, 4096);
    const auto saved = serialize(place);
    fn->reset(place);
    const auto before_restore = consumed();
    restore(place, saved);
    EXPECT_LT(consumed() - before_restore, 4096);
    add(place, small);
    EXPECT_EQ(payload(serialize(place)).get_n(), 8);
    const auto before_result = consumed();
    EXPECT_EQ(result(place), 2);
    EXPECT_EQ(consumed(), before_result);
    EXPECT_EQ(result(place), 2);
}

TEST_F(DataSketchesQuantilesTest, RejectInvalidParameters) {
    AggregateFunctionGuard state(fn.get());
    const auto bytes = image(128, 4);
    EXPECT_THROW(add(state.data(), bytes, 1.5), Exception);
    EXPECT_THROW(add(state.data(), bytes, std::numeric_limits<double>::quiet_NaN()), Exception);
    EXPECT_THROW(add(state.data(), bytes, 0.5, "other"), Exception);
    EXPECT_FALSE(result(state.data()));
    EXPECT_THROW(AggregateFunctionSimpleFactory::instance().get(
                         fn->get_name(), fn->get_argument_types(), nullptr, false,
                         BeExecVersionManager::get_newest_version()),
                 Exception);
}

TEST_F(DataSketchesQuantilesTest, RejectSampleCountOverflow) {
    AggregateFunctionGuard state(fn.get());
    auto bytes = image(2, 4);
    // A single occupied level still contains two items at n = 2^63.
    unaligned_store<uint64_t>(bytes.data() + 8, uint64_t {1} << 63);
    add(state.data(), bytes);
    EXPECT_THROW(add(state.data(), bytes), Exception);
    EXPECT_EQ(payload(serialize(state.data())).get_n(), uint64_t {1} << 63);
}

TEST_F(DataSketchesQuantilesTest, LargeRepresentableCountMergeAndFinalize) {
    auto half = repeated_image(2, 4, 10.0);
    unaligned_store<uint64_t>(half.data() + 8, uint64_t {1} << 62);
    auto quarter = repeated_image(2, 4, 100.0);
    unaligned_store<uint64_t>(quarter.data() + 8, uint64_t {1} << 61);
    constexpr uint64_t expected_n = (uint64_t {1} << 63) + (uint64_t {1} << 61);

    AggregateFunctionGuard last(fn.get());
    for (const auto& [rank, expected] : {std::pair {0.5, 10.0}, std::pair {0.9, 100.0}}) {
        AggregateFunctionGuard state(fn.get());
        AggregateFunctionGuard restored(fn.get());
        add(state.data(), half, rank);
        add(state.data(), half, rank);
        add(state.data(), quarter, rank);
        restore(restored.data(), serialize(state.data()));
        EXPECT_EQ(payload(serialize(restored.data())).get_n(), expected_n);
        EXPECT_EQ(result(restored.data()), expected);
        if (rank == 0.9) {
            restore(last.data(), serialize(restored.data()));
        }
    }
    constexpr uint64_t max_merged_n = expected_n + (uint64_t {1} << 62);
    add(last.data(), half, 0.9);
    EXPECT_EQ(payload(serialize(last.data())).get_n(), max_merged_n);
    EXPECT_THROW(add(last.data(), half, 0.9), Exception);
    EXPECT_EQ(payload(serialize(last.data())).get_n(), max_merged_n);
}

TEST_F(DataSketchesQuantilesTest, PreserveAllocationFailure) {
    AggregateFunctionGuard state(fn.get());
    AggregateFunctionGuard empty(fn.get());
    add(state.data(), image(128, 4));
    const auto saved = serialize(state.data());
    auto output = fn->get_return_type()->create_column();
    output->reserve(1);
    auto expect_failure = [&](auto operation) {
        const auto old_probability = config::mem_alloc_fault_probability;
        test::set_config(config::mem_alloc_fault_probability, 1.0);
        ++enable_thread_catch_bad_alloc;
        DEFER({
            --enable_thread_catch_bad_alloc;
            test::set_config(config::mem_alloc_fault_probability, old_probability);
        });
        try {
            operation();
            FAIL() << "expected allocation failure";
        } catch (const Exception& e) {
            EXPECT_EQ(e.code(), ErrorCode::MEM_ALLOC_FAILED);
        }
    };
    expect_failure([&] { restore(empty.data(), saved); });
    expect_failure([&] { fn->merge(empty.data(), state.data(), arena); });
    expect_failure([&] { fn->insert_result_into(state.data(), *output); });
    EXPECT_EQ(result(state.data()), 2);
}

} // namespace doris::quantiles_agg_test
