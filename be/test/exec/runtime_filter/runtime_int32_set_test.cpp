// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exec/runtime_filter/runtime_int32_set.h"

#include <gtest/gtest.h>

#include <array>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <thread>
#include <utility>

#include "common/exception.h"
#include "core/column/column_nullable.h"
#include "exec/runtime_filter/runtime_filter_wrapper.h"
#include "runtime/thread_context.h"
#include "util/mem_info.h"

namespace doris {
namespace {

template <typename Key, size_t Rows>
std::array<uint8_t, Rows> probe(const HybridSetBase& set, const std::array<Key, Rows>& values,
                                std::array<uint8_t, Rows> matches) {
    std::array<uint8_t, Rows * sizeof(Key) + 1> unaligned {};
    std::memcpy(unaligned.data() + 1, values.data(), Rows * sizeof(Key));
    set.find_batch_raw_fixed(unaligned.data() + 1, Rows, sizeof(Key), matches.data());
    return matches;
}

void prime_bitmap(const RuntimeInt32Set& set) {
    // A large initial probe enables the bitmap for the signed and mutation tests' short probes.
    probe(set, std::array<int32_t, 128> {}, std::array<uint8_t, 128> {});
}

TEST(RuntimeInt32SetTest, ExactSignedMembershipAndExistingMask) {
    RuntimeInt32Set set(true);
    for (int32_t i = -128; i < 128; i += 2) {
        set.insert(&i);
    }
    set.insert(static_cast<const void*>(nullptr));
    prime_bitmap(set);
    const std::array<int32_t, 9> values {
            std::numeric_limits<int32_t>::min(), -129, -128, -127, -2, 0, 126, 128,
            std::numeric_limits<int32_t>::max()};
    const std::array<uint8_t, 9> input {1, 1, 1, 1, 1, 0, 0xFF, 1, 1};
    const std::array<uint8_t, 9> expected {0, 0, 1, 0, 1, 0, 1, 0, 0};
    EXPECT_EQ(probe(set, values, input), expected);
    EXPECT_TRUE(set.contain_null());
}

template <PrimitiveType Type>
void check_typed_probes() {
    using Key = typename PrimitiveTypeTraits<Type>::CppType;
    using Column = typename PrimitiveTypeTraits<Type>::ColumnType;
    RuntimeIntegerSet<Type> set(true);
    HybridSet<Type> reference(true);
    HybridSetBase& runtime = set;
    auto values = Column::create();
    NullMap nulls;
    IColumn::Filter active;
    for (int i = -128; i < 128; ++i) {
        const Key value = i;
        if (i % 2 == 0) {
            set.insert(&value);
            reference.insert(&value);
        }
        values->insert_value(value);
        nulls.push_back(i % 3 == 0);
        active.push_back(i % 5 == 0 ? 0 : 0xff);
    }
    set.insert(static_cast<const void*>(nullptr));
    reference.insert(static_cast<const void*>(nullptr));
    auto check = [&](bool nullable, const uint8_t* mask) {
        const size_t rows = values->size();
        ColumnUInt8::Container actual(rows, 9);
        ColumnUInt8::Container expected(rows, 9);
        if (nullable) {
            runtime.find_batch_nullable(*values, rows, nulls, actual, mask);
            reference.find_batch_nullable(*values, rows, nulls, expected, mask);
        } else {
            runtime.find_batch(*values, rows, actual, mask);
            reference.find_batch(*values, rows, expected, mask);
        }
        for (size_t i = 0; i < rows; ++i) {
            ASSERT_EQ(actual[i], expected[i]) << i;
        }
    };
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    ASSERT_TRUE(memory.try_reserve(64 * 1024).ok());
    Defer release([&] { memory.shrink_reserved(); });
    const auto before = memory.reserved_mem();
    check(true, active.data());
    ASSERT_TRUE(set._bitmap.words);
    EXPECT_EQ(memory.reserved_mem(), before);
    check(false, active.data());
    check(true, nullptr);
    check(false, nullptr);
    Key odd = -63;
    set.insert(&odd);
    reference.insert(&odd);
    ASSERT_FALSE(set._bitmap_ready.load());
    check(false, nullptr);
    ASSERT_TRUE(set._bitmap.words);
    Key extreme = std::numeric_limits<Key>::max();
    set.insert(&extreme);
    reference.insert(&extreme);
    check(true, active.data());
    ASSERT_FALSE(set._bitmap.words);
    check(false, active.data());
}

TEST(RuntimeInt32SetTest, TypedMembershipPreservesNullAndInactiveRows) {
    check_typed_probes<TYPE_INT>();
    check_typed_probes<TYPE_BIGINT>();
}

TEST(RuntimeInt32SetTest, DigestMatchesSortedSetAcrossSeedsMergeNullAndReuse) {
    RuntimeInt32Set set(true);
    HybridSet<TYPE_INT> expected(true);
    auto compare = [&] {
        for (uint64_t seed : {11, 23, 11, 31, 23}) {
            EXPECT_EQ(set.get_digest(seed), expected.get_digest(seed));
        }
    };
    for (int round = 0; round < 2; ++round) {
        for (int i = round; i < 130; ++i) {
            set.insert(&i);
            expected.insert(&i);
        }
        compare();
        auto appended = ColumnInt32::create();
        appended->insert_value(201 + round);
        ColumnPtr batch = std::move(appended);
        set.insert_fixed_len(batch, 0);
        expected.insert_fixed_len(batch, 0);
        compare();
        int extra = -100;
        set.insert(&extra);
        expected.insert(&extra);
        compare();
        RuntimeInt32Set only_null(true);
        only_null.insert(static_cast<const void*>(nullptr));
        const auto size_before = set.size();
        const auto digest_before = set.get_digest(11);
        HybridSetBase& base = set;
        base.insert(&only_null);
        expected.insert(static_cast<const void*>(nullptr));
        EXPECT_EQ(set.size(), size_before);
        EXPECT_TRUE(set.contain_null());
        if (round == 0) {
            EXPECT_NE(set.get_digest(11), digest_before);
        }
        compare();
        set.clear();
        expected.clear();
    }
}

TEST(RuntimeInt32SetTest, DigestHitUsesCachedValue) {
    RuntimeInt32Set set(false);
    for (int i = 0; i < 128; ++i) {
        set.insert(&i);
    }
    const auto value = set.get_digest(11);
    ASSERT_EQ(1, set._digest_count);
    // A distinct sentinel makes a fresh sort/hash observable without production counters.
    set._digests[0].value = ~value;
    EXPECT_EQ(~value, set.get_digest(11));
}

TEST(RuntimeInt32SetTest, TypedBitmapCountsActiveRows) {
    RuntimeInt32Set set(false);
    for (int i = 0; i < 40960; ++i) {
        set.insert(&i);
    }
    auto values = ColumnInt32::create();
    values->get_data().resize_fill(4096);
    IColumn::Filter active(4096, 0);
    IColumn::Filter out(4096, 9);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    ASSERT_TRUE(memory.try_reserve(64 * 1024).ok());
    Defer release([&] { memory.shrink_reserved(); });
    active[0] = 0xff;
    set.find_batch(*values, 4096, out, active.data());
    EXPECT_EQ(1, out[0]);
    EXPECT_EQ(9, out[1]);
    EXPECT_FALSE(set._bitmap_ready.load());
    EXPECT_EQ(1, set._typed_probe_rows.load());
}

TEST(RuntimeInt32SetTest, TypedProbeProtectsScanBudgetAndAllowsRawRetry) {
    RuntimeInt32Set set(false);
    auto values = ColumnInt32::create();
    std::array<int32_t, 4096> keys;
    for (int i = 0; i < 4096; ++i) {
        keys[i] = i * 512;
        set.insert(&keys[i]);
        values->insert_value(keys[i]);
    }
    IColumn::Filter out(4096, 0);
    auto owner = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                  "typed-scan-budget", 440 * 1024);
    owner->set_enable_check_limit(true);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
    set.find_batch(*values, 4096, out);
    EXPECT_EQ(4096, std::count(out.begin(), out.end(), 1));
    EXPECT_FALSE(set._bitmap_ready.load());
    EXPECT_TRUE(owner->check_limit(256 * 1024).ok());
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    ASSERT_TRUE(memory.try_reserve(256 * 1024).ok());
    Defer release([&] { memory.shrink_reserved(); });
    set.find_batch(*values, 2048, out);
    set.find_batch(*values, 2048, out);
    EXPECT_TRUE(set._typed_rejected.load());
    // The short raw probe has not yet paid for a build, even after 4096 typed probes.
    EXPECT_EQ(1, probe(set, std::array<int32_t, 1> {0}, {1})[0]);
    EXPECT_FALSE(set._bitmap_ready.load());
    EXPECT_EQ(256 * 1024, memory.reserved_mem());
    memory.shrink_reserved();
    owner->set_limit(1024 * 1024);
    std::array<uint8_t, 4096> matches;
    matches.fill(1);
    EXPECT_EQ(probe(set, keys, matches), matches);
    EXPECT_TRUE(set._bitmap.words);
}

TEST(RuntimeInt32SetTest, TypedAllocationFailureReturnsOnlyBitmapReservation) {
    RuntimeInt32Set set(false);
    auto values = ColumnInt32::create();
    for (int i = 0; i < 4096; ++i) {
        int key = i * 512;
        set.insert(&key);
        values->insert_value(key + (i % 2));
    }
    IColumn::Filter result(4096, 0);
    constexpr int64_t scan = 64 * 1024;
    auto owner = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "typed-rollback",
                                                  scan + 440 * 1024);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    ASSERT_TRUE(memory.try_reserve(scan).ok());
    Defer release([&] { memory.shrink_reserved(); });
    int64_t during = 0;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "RuntimeIntegerSet::allocate_bitmap",
            [&](auto&& args) {
                during = memory.reserved_mem();
                *std::any_cast<bool*>(args.front()) = true;
            },
            &guard);
    sync->enable_processing();
    Defer disable([&] { sync->disable_processing(); });
    set.find_batch(*values, values->size(), result);
    EXPECT_EQ(during, scan + 262088);
    EXPECT_EQ(memory.reserved_mem(), scan);
    EXPECT_EQ(owner->consumption(), scan);
    EXPECT_EQ(owner->reserved_consumption(), scan);
    ASSERT_TRUE(memory.try_reserve(256 * 1024).ok());
    for (size_t i = 0; i < result.size(); ++i) {
        ASSERT_EQ(result[i], i % 2 == 0);
    }
}

TEST(RuntimeInt32SetTest, TypedProbeDoesNotWaitForBitmapBuilder) {
    RuntimeInt32Set set(false);
    auto values = ColumnInt32::create();
    for (int i = 0; i < 128; ++i) {
        set.insert(&i);
        values->insert_value(i * 2);
    }
    IColumn::Filter result(128, 0);
    std::unique_lock builder(set._bitmap_mutex);
    auto worker = std::async(std::launch::async, [&] {
        SCOPED_INIT_THREAD_CONTEXT();
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        ASSERT_TRUE(memory.try_reserve(64 * 1024).ok());
        Defer release([&] { memory.shrink_reserved(); });
        set.find_batch(*values, values->size(), result);
    });
    const auto status = worker.wait_for(std::chrono::seconds(5));
    builder.unlock();
    worker.get();
    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_FALSE(set._bitmap_ready.load());
    EXPECT_FALSE(set._typed_rejected.load());
    for (size_t i = 0; i < result.size(); ++i) {
        ASSERT_EQ(result[i], i < 64);
    }
}

TEST(RuntimeInt32SetTest, WideAndSmallSetsUseExactFallback) {
    RuntimeInt32Set set(false);
    const std::array<int32_t, 4> values {std::numeric_limits<int32_t>::min(), -1, 10000000, 17};
    const std::array<uint8_t, 4> input {1, 1, 1, 0};
    set.insert(&values[0]);
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 0, 0}));
    for (int32_t i = 0; i < 65; ++i) {
        set.insert(&i);
    }
    set.insert(&values[2]);
    prime_bitmap(set);
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 1, 0}));
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 1, 0}));
}

TEST(RuntimeInt32SetTest, WrapperBuildsBitmapAfterALargeEnoughProbe) {
    const RuntimeFilterParams params {.filter_type = RuntimeFilterType::IN_FILTER,
                                      .column_return_type = TYPE_INT,
                                      .max_in_num = 64};
    RuntimeFilterWrapper wrapper(&params);
    auto keys = ColumnInt32::create();
    for (int32_t i = 0; i < 64; ++i) {
        keys->insert_value(i * 2);
    }
    ASSERT_TRUE(wrapper.insert(std::move(keys), 0).ok());
    auto set = std::dynamic_pointer_cast<RuntimeInt32Set>(wrapper.hybrid_set());
    ASSERT_NE(set, nullptr);
    EXPECT_EQ(probe(*set, std::array<int32_t, 1> {0}, {1}), (std::array<uint8_t, 1> {1}));
    EXPECT_FALSE(set->_bitmap_ready.load());

    std::array<int32_t, 64> values;
    std::array<uint8_t, 64> input;
    std::array<uint8_t, 64> expected;
    for (size_t row = 0; row < values.size(); ++row) {
        values[row] = static_cast<int32_t>(row);
        input[row] = row != 0;
        expected[row] = input[row] && row % 2 == 0;
    }
    EXPECT_EQ(probe(*set, values, input), expected);
    EXPECT_TRUE(set->_bitmap_ready.load());
    EXPECT_EQ(set->_bitmap.span, 127U);
    EXPECT_EQ(probe(*set, std::array<int32_t, 1> {1}, {1}), (std::array<uint8_t, 1> {0}));
}

TEST(RuntimeInt32SetTest, CachesDensityRejectionWithinSpanCap) {
    RuntimeInt32Set set(false);
    std::array<int32_t, 64> values;
    std::array<uint8_t, 64> input;
    std::array<uint8_t, 64> expected;
    for (size_t row = 0; row < values.size(); ++row) {
        const int32_t key = static_cast<int32_t>(row) * 1024;
        set.insert(&key);
        values[row] = key + static_cast<int32_t>(row % 2);
        input[row] = 1;
        expected[row] = row % 2 == 0;
    }
    // The 64,513-value span fits the absolute cap but exceeds the per-key word budget.
    EXPECT_EQ(probe(set, values, input), expected);
    EXPECT_TRUE(set._bitmap_ready.load());
    EXPECT_EQ(set._bitmap.span, 0U);
    EXPECT_EQ(probe(set, values, input), expected);
}

TEST(RuntimeInt32SetTest, UsesBoundedBitmapForSparseInt32Keys) {
    RuntimeInt32Set set(false);
    constexpr int32_t first = -600000;
    constexpr int32_t stride = 1200;
    constexpr int32_t key_count = 1001;
    for (int32_t i = 0; i < key_count; ++i) {
        const int32_t key = first + i * stride;
        set.insert(&key);
    }
    std::array<int32_t, 4096> values;
    std::array<uint8_t, 4096> input;
    std::array<uint8_t, 4096> expected;
    for (size_t row = 0; row < values.size(); ++row) {
        values[row] = first + static_cast<int32_t>(row % key_count) * stride +
                      static_cast<int32_t>(row % 2);
        input[row] = row % 7 == 0 ? 0 : 0xFF;
        expected[row] = (input[row] & 1) && row % 2 == 0;
    }
    EXPECT_EQ(probe(set, values, input), expected);
    ASSERT_TRUE(set._bitmap.words);
    EXPECT_EQ(set._bitmap.span, 1200001U);
    EXPECT_EQ(probe(set, std::array<int32_t, 4> {-600001, -600000, 600000, 600001}, {1, 1, 1, 1}),
              (std::array<uint8_t, 4> {0, 1, 1, 0}));
}

TEST(RuntimeInt32SetTest, FullProbeBatchCanIndexMoreKeysThanRows) {
    RuntimeInt32Set set(false);
    for (int32_t key = 0; key < 32000; ++key) {
        const int32_t value = key * 25;
        set.insert(&value);
    }
    EXPECT_EQ(probe(set, std::array<int32_t, 1> {25}, {1}), (std::array<uint8_t, 1> {1}));
    EXPECT_FALSE(set._bitmap_ready.load());

    std::array<int32_t, 4096> values;
    std::array<uint8_t, 4096> input;
    std::array<uint8_t, 4096> expected;
    for (size_t row = 0; row < values.size(); ++row) {
        values[row] = static_cast<int32_t>(row);
        input[row] = 1;
        expected[row] = row % 25 == 0;
    }
    EXPECT_EQ(probe(set, values, input), expected);
    EXPECT_TRUE(set._bitmap.words);
}

TEST(RuntimeInt32SetTest, RepeatedShortProbeSpansCanBuildBitmap) {
    RuntimeInt32Set set(false);
    for (int32_t key = 0; key < 8000; ++key) {
        const int32_t value = key * 3;
        set.insert(&value);
    }
    const std::array<int32_t, 4> values {0, 1, 3, 4};
    const std::array<uint8_t, 4> input {1, 1, 1, 1};
    const std::array<uint8_t, 4> expected {1, 0, 1, 0};
    for (size_t i = 0; i < 1023; ++i) {
        ASSERT_EQ(probe(set, values, input), expected);
    }
    EXPECT_FALSE(set._bitmap_ready.load());
    EXPECT_EQ(probe(set, values, input), expected);
    EXPECT_TRUE(set._bitmap.words);
}

TEST(RuntimeInt32SetTest, BitmapChargeFollowsAllocationTrackerAcrossThreads) {
    auto set = std::make_shared<RuntimeInt32Set>(false);
    std::array<int32_t, 64> values;
    std::array<uint8_t, 64> matches;
    for (size_t row = 0; row < values.size(); ++row) {
        values[row] = static_cast<int32_t>(row) * 2;
        set->insert(&values[row]);
    }
    matches.fill(1);
    // Admission reserves both the two bitmap words and a padded output batch.
    constexpr int64_t bitmap_bytes = 2 * sizeof(uint64_t);
    const int64_t output_bytes =
            PaddedPODArray<int32_t>::allocated_bytes_for_elements(values.size());
    auto owner = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::QUERY, "runtime-in-bitmap-owner", bitmap_bytes + output_bytes);
    owner->set_enable_check_limit(true);
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
        EXPECT_EQ(probe(*set, values, matches), matches);
        ASSERT_TRUE(set->_bitmap.words);
        // Only the bitmap stays charged after the unused output reservation is released.
        EXPECT_EQ(owner->reserved_consumption(), 0);
        EXPECT_EQ(owner->consumption(), bitmap_bytes);
        EXPECT_TRUE(owner->check_limit(output_bytes).ok());
        EXPECT_FALSE(owner->check_limit(output_bytes + 1).ok());
    }

    auto cleanup = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "runtime-in-bitmap-cleanup");
    std::jthread worker([last_owner = std::move(set), cleanup]() mutable {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(cleanup);
        last_owner.reset();
    });
    worker.join();
    EXPECT_EQ(owner->consumption(), 0);
}

TEST(RuntimeInt32SetTest, FallsBackWhenBitmapExceedsQueryLimit) {
    RuntimeInt32Set set(false);
    std::array<int32_t, 1024> values;
    std::array<uint8_t, 1024> matches;
    std::array<uint8_t, 1024> expected;
    for (size_t row = 0; row < values.size(); ++row) {
        const int32_t key = static_cast<int32_t>(row) * 512;
        set.insert(&key);
        values[row] = key + static_cast<int32_t>(row % 2);
        matches[row] = row != 0;
        expected[row] = matches[row] && row % 2 == 0;
    }
    // The bitmap needs 65,480 bytes. The hash set is already built when the limit applies.
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "runtime-in-bitmap-budget", 32 * 1024);
    tracker->set_enable_check_limit(true);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    ++enable_thread_catch_bad_alloc;
    Defer restore_alloc_check {[&] { --enable_thread_catch_bad_alloc; }};

    std::array<uint8_t, 1024> actual;
    ASSERT_NO_THROW(actual = probe(set, values, matches));
    EXPECT_EQ(actual, expected);
    EXPECT_TRUE(set._bitmap_ready.load());
    EXPECT_FALSE(set._bitmap.words);
    EXPECT_EQ(tracker->consumption(), 0);

    // Once rejected, the immutable filter keeps using the hash set on subsequent probes.
    tracker->set_limit(128 * 1024);
    EXPECT_EQ(probe(set, values, matches), expected);
    EXPECT_FALSE(set._bitmap.words);
}

TEST(RuntimeInt32SetTest, LeavesHeadroomForProjectedInt32Batch) {
    RuntimeInt32Set set(false);
    std::array<int32_t, 4096> values;
    std::array<uint8_t, 4096> matches;
    for (size_t i = 0; i < values.size() / 2; ++i) {
        const auto key = static_cast<int32_t>(i * 512);
        set.insert(&key);
        values[i] = values[i + values.size() / 2] = key;
    }
    matches.fill(1);

    // The 131,016-byte bitmap fits, but the 32 KiB padded output would no longer fit.
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "runtime-in-output-headroom", 144 * 1024);
    tracker->set_enable_check_limit(true);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    ++enable_thread_catch_bad_alloc;
    Defer restore_alloc_check {[&] { --enable_thread_catch_bad_alloc; }};
    EXPECT_EQ(probe(set, values, matches), matches);
    EXPECT_FALSE(set._bitmap.words);
    PaddedPODArray<int32_t> output;
    EXPECT_NO_THROW(output.resize(values.size()));
}

TEST(RuntimeInt32SetTest, ConcurrentFiltersShareOneQueryBitmapBudget) {
    RuntimeInt32Set first_set(false);
    RuntimeInt32Set second_set(false);
    std::array<int32_t, 4096> values;
    std::array<uint8_t, 4096> matches;
    for (size_t i = 0; i < values.size() / 2; ++i) {
        const auto key = static_cast<int32_t>(i * 512);
        first_set.insert(&key);
        second_set.insert(&key);
        values[i] = values[i + values.size() / 2] = key;
    }
    matches.fill(1);

    // The shared limiter has room for one bitmap and its output, but only one index.
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "runtime-in-shared-output", 160 * 1024);
    std::barrier start(2);
    auto run_probe = [&](RuntimeInt32Set& set) {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        start.arrive_and_wait();
        EXPECT_EQ(probe(set, values, matches), matches);
    };
    std::jthread first(run_probe, std::ref(first_set));
    std::jthread second(run_probe, std::ref(second_set));
    first.join();
    second.join();
    EXPECT_NE(static_cast<bool>(first_set._bitmap.words),
              static_cast<bool>(second_set._bitmap.words));
    EXPECT_EQ(tracker->reserved_consumption(), 0);
    EXPECT_EQ(tracker->consumption(), 131016);
}

TEST(RuntimeInt32SetTest, OptionalBitmapPreservesGcWaitAfterPressure) {
    RuntimeInt32Set set(false);
    for (int32_t key = 0; key < 128; ++key) {
        set.insert(&key);
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "runtime-in-bitmap-pressure");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    const bool saved_wait_gc = memory.wait_gc();
    Defer restore_wait([&] {
        if (saved_wait_gc) {
            memory.enable_wait_gc();
        } else {
            memory.disable_wait_gc();
        }
    });
    memory.enable_wait_gc();

    const auto saved_max_wait = config::thread_wait_gc_max_milliseconds;
    Defer restore_max_wait([&] { config::thread_wait_gc_max_milliseconds = saved_max_wait; });
    config::thread_wait_gc_max_milliseconds = 0;
    std::array<int32_t, 128> values;
    values.fill(1);
    values.back() = 128;
    std::array<uint8_t, 128> matches;
    matches.fill(1);
    auto expected = matches;
    expected.back() = 0;
    {
        // Reservation checks the soft limit. Keep the hard limit low as well so an
        // accidental checked allocation would enter the GC wait path.
        const auto saved_limit = MemInfo::mem_limit();
        const auto saved_soft_limit = MemInfo::soft_mem_limit();
        Defer restore_limits([&] {
            MemInfo::set_mem_limit_for_test(saved_limit);
            MemInfo::set_soft_mem_limit_for_test(saved_soft_limit);
        });
        MemInfo::set_soft_mem_limit_for_test(1);
        MemInfo::set_mem_limit_for_test(1);
        EXPECT_EQ(probe(set, values, matches), expected);
    }
    EXPECT_TRUE(memory.wait_gc());
    EXPECT_TRUE(set._bitmap_ready.load());
    EXPECT_FALSE(set._bitmap.words);
    EXPECT_EQ(tracker->reserved_consumption(), 0);
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(RuntimeInt32SetTest, ProbeAfterInsertMergeAndClear) {
    RuntimeInt32Set set(true);
    for (int32_t i = 0; i < 64; ++i) {
        set.insert(&i);
    }
    prime_bitmap(set);
    const std::array<int32_t, 4> values {0, 64, 65, 66};
    const std::array<uint8_t, 4> input {1, 1, 1, 1};
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 0, 0}));

    int32_t next = 64;
    HybridSetBase& base = set;
    base.insert(&next, sizeof(next));
    EXPECT_FALSE(set._bitmap_ready.load());
    prime_bitmap(set);
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 1, 0, 0}));

    auto data = ColumnInt32::create();
    data->get_data().push_back(65);
    data->get_data().push_back(66);
    auto null_map = ColumnUInt8::create();
    null_map->get_data().push_back(0);
    null_map->get_data().push_back(1);
    set.insert_fixed_len(ColumnNullable::create(std::move(data), std::move(null_map)), 0);
    EXPECT_TRUE(set.contain_null());
    EXPECT_FALSE(set._bitmap_ready.load());
    prime_bitmap(set);
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 1, 1, 0}));

    HybridSet<TYPE_INT> other(false);
    other.insert(&values[3]);
    base.insert(&other);
    EXPECT_FALSE(set._bitmap_ready.load());
    prime_bitmap(set);
    EXPECT_EQ(probe(set, values, input), input);

    set.clear();
    for (int32_t i = 100; i < 164; ++i) {
        set.insert(&i);
    }
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {}));
}

TEST(RuntimeInt64SetTest, DenseSignedBoundaryAndFullRangeFallback) {
    RuntimeInt64Set set(false);
    constexpr int64_t low = std::numeric_limits<int64_t>::min();
    constexpr int64_t high = std::numeric_limits<int64_t>::max();
    for (int64_t key = low; key < low + 256; key += 2) {
        set.insert(&key);
    }
    const std::array<int64_t, 132> large_probe {};
    const std::array<uint8_t, 132> mask {};
    probe(set, large_probe, mask);
    EXPECT_TRUE(set._bitmap.words);
    const std::array<int64_t, 6> values {low, low + 1, low + 254, low + 256, 0, high};
    const std::array<uint8_t, 6> input {1, 1, 1, 1, 0, 1};
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 6> {1, 0, 1, 0, 0, 0}));

    set.insert(&high);
    probe(set, large_probe, mask);
    EXPECT_FALSE(set._bitmap.words);
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 6> {1, 0, 1, 0, 0, 1}));
}

TEST(RuntimeInt64SetTest, WrapperAccumulatesShortProbesAcrossZeroAndResetsOnClear) {
    const RuntimeFilterParams params {.filter_type = RuntimeFilterType::IN_FILTER,
                                      .column_return_type = TYPE_BIGINT,
                                      .max_in_num = 64};
    RuntimeFilterWrapper wrapper(&params);
    auto keys = ColumnInt64::create();
    for (int64_t key = -64; key < 64; key += 2) {
        keys->insert_value(key);
    }
    ASSERT_TRUE(wrapper.insert(std::move(keys), 0).ok());
    auto set = std::dynamic_pointer_cast<RuntimeInt64Set>(wrapper.hybrid_set());
    ASSERT_NE(set, nullptr);
    // The last key has the same low 32 bits as a member. Truncation would produce a false hit.
    const std::array<int64_t, 8> values {-65, -64, -2, 0, 1, 62, 64, int64_t {1} << 32};
    const std::array<uint8_t, 8> input {1, 1, 0, 0xff, 1, 1, 1, 1};
    const std::array<uint8_t, 8> expected {0, 1, 0, 1, 0, 1, 0, 0};
    for (int i = 0; i < 7; ++i) {
        ASSERT_EQ(probe(*set, values, input), expected);
    }
    EXPECT_FALSE(set->_bitmap_ready.load());
    set->clear();
    for (int64_t key = -64; key < 64; key += 2) {
        set->insert(&key);
    }
    for (int i = 0; i < 7; ++i) {
        ASSERT_EQ(probe(*set, values, input), expected);
    }
    EXPECT_FALSE(set->_bitmap_ready.load());
    EXPECT_EQ(probe(*set, values, input), expected);
    ASSERT_TRUE(set->_bitmap.words);
    EXPECT_EQ(probe(*set, values, input), expected);
}

TEST(RuntimeInt32SetTest, ConcurrentFirstProbe) {
    RuntimeInt32Set set(false);
    for (int32_t i = -64; i < 64; ++i) {
        set.insert(&i);
    }
    std::array<int32_t, 132> values;
    std::array<uint8_t, 132> input;
    std::array<uint8_t, 132> expected;
    for (size_t row = 0; row < values.size(); ++row) {
        values[row] = static_cast<int32_t>(row) - 66;
        input[row] = row % 2;
        expected[row] = input[row] && values[row] >= -64 && values[row] < 64;
    }
    std::array<std::jthread, 4> workers;
    std::array<decltype(input), 4> results {};
    std::barrier start(workers.size());
    for (size_t i = 0; i < workers.size(); ++i) {
        workers[i] = std::jthread([&, i] {
            start.arrive_and_wait();
            results[i] = probe(set, values, input);
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    for (const auto& result : results) {
        EXPECT_EQ(result, expected);
    }
    EXPECT_TRUE(set._bitmap_ready.load());
    EXPECT_EQ(set._bitmap.span, 128U);
}

} // namespace
} // namespace doris
