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

#include "core/value/bitmap_value.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <roaring/memory.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <cstdint>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"
#include "util/bitmap_intersect.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/url_coding.h"

namespace doris {
using roaring::Roaring;

TEST(BitmapMemoryTest, BatchBufferDefersTrackerUntilOverflow) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-buffer");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    const auto owners = tracker.use_count();
    {
        detail::BitmapBatchBuffer<uint64_t> buffer;
        EXPECT_TRUE(buffer.view().empty());
        EXPECT_EQ(tracker.use_count(), owners);
        for (uint64_t i = 0; i < 16; ++i) {
            buffer.push_back(i);
        }
        memory.flush_untracked_mem();
        EXPECT_EQ(tracker.use_count(), owners);
        EXPECT_EQ(tracker->consumption(), 0);
        // The first heap allocation must check the query limit, leaving the
        // inline values available if reserve throws.
        tracker->set_limit(1);
        tracker->set_enable_check_limit(true);
        {
            ++enable_thread_catch_bad_alloc;
            Defer restore([&] { --enable_thread_catch_bad_alloc; });
            EXPECT_THROW(buffer.push_back(16), Exception);
        }
        ASSERT_EQ(buffer.view().size(), 16);
        EXPECT_EQ(tracker.use_count(), owners);
        tracker->set_enable_check_limit(false);
        buffer.push_back(16);
        memory.flush_untracked_mem();
        EXPECT_GE(tracker->consumption(), 17 * static_cast<int64_t>(sizeof(uint64_t)));
        for (uint64_t i = 17; i < 65; ++i) {
            buffer.push_back(i);
        }
        ASSERT_EQ(buffer.view().size(), 65);
        for (uint64_t i = 0; i < 65; ++i) {
            EXPECT_EQ(buffer.view()[i], i);
        }
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker.use_count(), owners);
    EXPECT_EQ(tracker->consumption(), 0);
}

DORIS_TEST_CONFIG(BitmapMemoryTest, FastUnionMixedBatchOverflow) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapMemoryTest, FastUnionMixedBatchOverflow) {
    // Each of the three independently grown buffers crosses its inline capacity.
    std::vector<BitmapValue> inputs(17 * 4);
    std::vector<const BitmapValue*> batch;
    for (uint64_t i = 0; i < 17; ++i) {
        const auto start = i * 64;
        auto* group = &inputs[i * 4];
        for (uint64_t j = 0; j < 33; ++j) {
            group[0].add(start + j);
        }
        group[1].add(start + 40);
        group[1].add(start + 41);
        ASSERT_EQ(group[1].get_type_code(), BitmapTypeCode::SET);
        group[2] = BitmapValue(start + 48);
        ASSERT_EQ(group[2].get_type_code(), BitmapTypeCode::SINGLE32);
        // group[3] stays empty.
        for (size_t j = 0; j < 4; ++j) {
            batch.push_back(&group[j]);
        }
    }
    // Reuse the same unshared bitmap or a set that already contains the input.
    // Only the classification buffer can allocate during these unions.
    auto check = [](BitmapValue& target, const BitmapValue& value) {
        SCOPED_TRACE(value.get_type_code());
        for (int count : {16, 17}) {
            std::vector<const BitmapValue*> repeated(count, &value);
            MemTracker memory("union-buffer");
            SCOPED_CONSUME_MEM_TRACKER(&memory);
            target.fastunion(repeated);
            if (count == 16) {
                EXPECT_EQ(memory.peak_consumption(), 0);
            } else {
                EXPECT_GE(memory.peak_consumption(), 17 * static_cast<int64_t>(sizeof(void*)));
            }
            EXPECT_EQ(memory.consumption(), 0);
        }
    };
    check(inputs[0], inputs[0]);
    BitmapValue target = inputs[1];
    target.add(48);
    check(target, inputs[1]);
    check(target, inputs[2]);

    BitmapValue result;
    result.fastunion(batch);
    EXPECT_EQ(result.cardinality(), 17 * 36);
    for (uint64_t i = 0; i < 17; ++i) {
        EXPECT_TRUE(result.contains(i * 64 + 32));
        EXPECT_TRUE(result.contains(i * 64 + 41));
        EXPECT_TRUE(result.contains(i * 64 + 48));
    }
}

TEST(BitmapMemoryTest, TracksSparseContainersWithinOneMapEntry) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-growth");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    {
        BitmapValue bitmap;
        for (uint64_t i = 0; i < 64; ++i) {
            bitmap.add(i);
        }
        memory.flush_untracked_mem();
        const auto initial = tracker->consumption();
        EXPECT_GT(initial, 0);
        // Keep the high 32 bits fixed. Only the inner Roaring directory and its
        // array containers grow, even after the outer map is tracked.
        for (uint64_t i = 1; i <= 1024; ++i) {
            bitmap.add(i << 16);
        }
        memory.flush_untracked_mem();
        EXPECT_EQ(bitmap.cardinality(), 1088);
        EXPECT_GT(tracker->consumption(), initial + 2048);
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

DORIS_TEST_CONFIG(BitmapMemoryTest, PromotionSharingAndLastRelease) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapMemoryTest, PromotionSharingAndLastRelease) {
    auto owner = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-owner");
    auto other = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-other");
    BitmapValue moved;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        BitmapValue value;
        for (uint64_t i = 0; i < 32; ++i) {
            value.add(i);
        }
        memory.flush_untracked_mem();
        EXPECT_EQ(value.get_type_code(), BitmapTypeCode::SET);
        EXPECT_EQ(owner->consumption(), 0);
        value.add(32);
        memory.flush_untracked_mem();
        const auto promoted = owner->consumption();
        ASSERT_GT(promoted, 0);
        value.add(32);
        BitmapValue shared = value;
        memory.flush_untracked_mem();
        EXPECT_EQ(owner->consumption(), promoted);
        {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(other);
            shared.add(uint64_t {1} << 40);
            memory.flush_untracked_mem();
            EXPECT_GT(other->consumption(), 0);
            EXPECT_EQ(shared.cardinality(), 34);
            EXPECT_EQ(value.cardinality(), 33);
            shared.reset();
        }
        EXPECT_EQ(other->consumption(), 0);
        moved = std::move(value);
        memory.flush_untracked_mem();
        EXPECT_EQ(owner->consumption(), promoted);
    }
    std::jthread worker([last = std::move(moved), other]() mutable {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(other);
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        // Switching to the owner would flush this unrelated thread's pending charge.
        memory.consume(123);
        last.reset();
        EXPECT_EQ(memory.untracked_mem(), 123);
        memory.consume(-123);
    });
    worker.join();
    EXPECT_EQ(owner->consumption(), 0);
    EXPECT_EQ(other->consumption(), 0);
}

DORIS_TEST_CONFIG(BitmapMemoryTest, ReleaseWithoutThreadContext) {
    config::crash_in_memory_tracker_inaccurate = true;
}

TEST(BitmapMemoryTest, ReleaseWithoutThreadContext) {
    auto owner = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-owner");
    BitmapValue value;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
        for (uint64_t i = 0; i < 64; ++i) {
            value.add(i << 32);
        }
    }
    ASSERT_GT(owner->consumption(), 0);
    EXPECT_FALSE(owner->_address_sanitizers.empty());
    std::jthread worker([last = std::move(value)]() mutable {
        EXPECT_FALSE(pthread_context_ptr_init);
        last.reset();
        EXPECT_FALSE(pthread_context_ptr_init);
    });
    worker.join();
    EXPECT_EQ(owner->consumption(), 0);
    EXPECT_TRUE(owner->_address_sanitizers.empty());
    EXPECT_TRUE(owner->_error_address_sanitizers.empty());
}

TEST(BitmapMemoryTest, XorLimitIncludesPendingBytes) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-xor");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    detail::Roaring64Map rhs;
    detail::Roaring64Map lhs;
    // Each outer key owns one dense 8 KiB bitset. XOR visits the keys in order.
    for (uint64_t i = 0; i < 5000; ++i) {
        lhs.add(2 * i);
        rhs.add(2 * i);
        rhs.add((uint64_t {1} << 32) + 2 * i);
    }
    memory.flush_untracked_mem();
    tracker->set_enable_check_limit(true);
    ++enable_thread_catch_bad_alloc;
    Defer restore([&] { --enable_thread_catch_bad_alloc; });

    // The first key frees enough room to copy the second, without flushing the thread.
    tracker->set_limit(tracker->consumption() + 4096);
    EXPECT_NO_THROW(lhs ^= rhs);
    EXPECT_EQ(lhs.cardinality(), 5000);
    lhs.clear();
    memory.flush_untracked_mem();

    // Both keys now grow the result. Either fits alone, but the pair exceeds the limit.
    tracker->set_limit(tracker->consumption() + 12 * 1024);
    EXPECT_THROW(lhs ^= rhs, Exception);
    lhs.clear();
    rhs.clear();
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapMemoryTest, XorReusesPendingReleaseForMapNode) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "xor-node");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    detail::Roaring64Map lhs;
    detail::Roaring64Map rhs;
    for (uint64_t i = 0; i < 5000; ++i) {
        lhs.add(2 * i);
        lhs.add((uint64_t {1} << 16) + 2 * i);
        rhs.add(2 * i);
        rhs.add((uint64_t {1} << 16) + 2 * i);
        rhs.add((uint64_t {1} << 32) + 2 * i);
    }
    memory.flush_untracked_mem();
    // The old balance cannot fit even a map node. XOR frees two bitsets before
    // allocating the new key, so both the node and its single bitset fit.
    tracker->set_limit(tracker->consumption() + sizeof(Roaring));
    tracker->set_enable_check_limit(true);
    ++enable_thread_catch_bad_alloc;
    Defer restore([&] { --enable_thread_catch_bad_alloc; });
    EXPECT_NO_THROW(lhs ^= rhs);
    EXPECT_EQ(lhs.cardinality(), 5000);
    lhs.clear();
    rhs.clear();
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapMemoryTest, PeakBeforeNodeRelease) {
    // Even an empty result needs a temporary array descriptor before the bitset is freed.
    auto check = [](const char* name, uint64_t offset, auto operation) {
        SCOPED_TRACE(name);
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, name);
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        {
            detail::Roaring64Map lhs;
            detail::Roaring64Map rhs;
            for (uint64_t i = 0; i < 5000; ++i) {
                lhs.add(2 * i);
                rhs.add(2 * i + offset);
            }
            memory.flush_untracked_mem();
            tracker->set_limit(tracker->consumption());
            tracker->set_enable_check_limit(true);
            ++enable_thread_catch_bad_alloc;
            Defer restore([&] { --enable_thread_catch_bad_alloc; });
            EXPECT_THROW(operation(lhs, rhs), Exception);
        }
        memory.flush_untracked_mem();
        EXPECT_EQ(tracker->consumption(), 0);
    };
    check("xor", 0, [](auto& lhs, const auto& rhs) { lhs ^= rhs; });
    check("and", 1, [](auto& lhs, const auto& rhs) { lhs &= rhs; });
    check("andnot", 0, [](auto& lhs, const auto& rhs) { lhs -= rhs; });
}

TEST(BitmapMemoryTest, ShrinkPeakBeforeNodeRelease) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-shrink");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    {
        detail::Roaring64Map map;
        // Shrink reallocates the first directory before erasing the second, empty key.
        map.add(uint32_t {1});
        constexpr uint64_t next = uint64_t {1} << 32;
        map.add(next);
        map.remove(next);
        memory.flush_untracked_mem();
        tracker->set_limit(tracker->consumption());
        tracker->set_enable_check_limit(true);
        ++enable_thread_catch_bad_alloc;
        Defer restore([&] { --enable_thread_catch_bad_alloc; });
        EXPECT_THROW(map.shrinkToFit(), Exception);
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

template <typename Operation>
static void check_bitmap_peak_limit(int64_t peak, Operation operation) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-peak");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    tracker->set_enable_check_limit(true);
    ++enable_thread_catch_bad_alloc;
    Defer restore([&] { --enable_thread_catch_bad_alloc; });

    tracker->set_limit(peak);
    EXPECT_NO_THROW(operation());
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);

    tracker->set_limit(peak - 1);
    EXPECT_THROW(operation(), Exception);
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapMemoryTest, BulkPeakBeforeNextMapNode) {
    std::vector<uint64_t> values(4098);
    std::iota(values.begin(), values.end(), 0);
    values.back() = uint64_t {1} << 32;

    // At 4097 the bitset and old array coexist briefly. Measure that peak
    // separately from inserting the next key, without assuming allocator sizes.
    MemTracker reference("split-batch");
    {
        SCOPED_CONSUME_MEM_TRACKER(&reference);
        detail::Roaring64Map map;
        map.addMany(values.size() - 1, values.data());
        map.add(values.back());
        EXPECT_GT(reference.peak_consumption(), reference.consumption());
    }
    check_bitmap_peak_limit(reference.peak_consumption(), [&] {
        detail::Roaring64Map map;
        map.addMany(values.size(), values.data());
        EXPECT_EQ(map.cardinality(), values.size());
    });
}

TEST(BitmapMemoryTest, FastUnionPeakBeforeMapNode) {
    using Map = detail::Roaring64Map;
    Map source;
    source.add(uint32_t {1});
    const Map* inputs[] = {&source};
    // The C wrapper is gone before the node is allocated. Only the queue's
    // iterator pair and one input pointer are still live beside the result.
    MemTracker reference("union-result");
    int64_t retained;
    {
        SCOPED_CONSUME_MEM_TRACKER(&reference);
        auto result = Map::fastunion(1, inputs);
        retained = reference.consumption();
    }
    ASSERT_GT(retained, 0);
    constexpr auto scratch = 2 * sizeof(Map::RoaringMap::const_iterator) + sizeof(void*);
    check_bitmap_peak_limit(retained + scratch, [&] {
        auto result = Map::fastunion(1, inputs);
        EXPECT_EQ(result.cardinality(), 1);
    });
}

TEST(BitmapMemoryTest, FlatDecodeRetainsCompactDirectory) {
    detail::Roaring64Map source;
    // One value per container selects the native flat encoding. The final
    // insertion grows the directory from 1022 to 2046 slots.
    for (uint32_t i = 0; i < 1023; ++i) {
        source.add(i << 16);
    }
    std::string bytes(source.getSizeInBytes(2), '\0');
    ASSERT_EQ(source.write(bytes.data(), 2), bytes.size());
    ASSERT_EQ(bytes[1], 1);
    auto decoded = detail::Roaring64Map::read(bytes.data());
    EXPECT_EQ(decoded.cardinality(), 1023);
    ASSERT_EQ(decoded.roarings.size(), 1);
    const auto& directory = decoded.roarings.begin()->second.roaring.high_low_container;
    EXPECT_EQ(directory.size, 1023);
    EXPECT_EQ(directory.allocation_size, directory.size);
}

TEST(BitmapMemoryTest, RunOptimizeReleasesLiveStorage) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-run");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    {
        detail::Roaring64Map map;
        for (uint32_t i = 0; i < 8192; ++i) {
            map.add(i);
        }
        memory.flush_untracked_mem();
        const auto before = tracker->consumption();
        EXPECT_TRUE(map.runOptimize());
        memory.flush_untracked_mem();
        EXPECT_GT(tracker->consumption(), 0);
        EXPECT_LT(tracker->consumption(), before);
        EXPECT_EQ(map.cardinality(), 8192);
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapMemoryTest, DecodePeakBeforeMapNode) {
    detail::Roaring64Map source;
    source.add(uint32_t {1});
    for (int version : {1, 2}) {
        SCOPED_TRACE(version);
        std::string bytes(source.getSizeInBytes(version), '\0');
        ASSERT_EQ(source.write(bytes.data(), version), bytes.size());
        if (version == 2) {
            ASSERT_EQ(bytes[1], 1); // Native flat array.
        }
        // A single value peaks at the retained node plus its container.
        MemTracker reference("decoded-result");
        int64_t retained;
        {
            SCOPED_CONSUME_MEM_TRACKER(&reference);
            auto result = detail::Roaring64Map::read(bytes.data());
            retained = reference.consumption();
        }
        ASSERT_GT(retained, 0);
        check_bitmap_peak_limit(retained, [&] {
            size_t consumed = 0;
            auto result = detail::Roaring64Map::read(bytes.data(), &consumed);
            EXPECT_EQ(consumed, bytes.size());
            EXPECT_EQ(result.cardinality(), 1);
        });
    }
}

TEST(BitmapMemoryTest, HardLimitWithOutstandingReservation) {
    detail::Roaring64Map source;
    for (uint64_t i = 0; i < 5000; ++i) {
        source.add(2 * i);
    }
    // Copy one map node and an 8 KiB bitset. Another task can turn hard checks
    // back on before this task returns the rest of its reservation.
    auto check = [&](int64_t reserved, int64_t headroom, bool fits) {
        SCOPED_TRACE(reserved);
        SCOPED_TRACE(headroom);
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "reserved");
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        tracker->set_enable_check_limit(false);
        tracker->set_limit(reserved + headroom);
        ASSERT_TRUE(memory.try_reserve(reserved, ThreadMemTrackerMgr::TryReserveChecker::CHECK_TASK)
                            .ok());
        tracker->set_enable_check_limit(true);
        ++enable_thread_catch_bad_alloc;
        Defer restore([&] { --enable_thread_catch_bad_alloc; });
        {
            detail::Roaring64Map result;
            if (fits) {
                EXPECT_NO_THROW(result ^= source);
                EXPECT_EQ(result.cardinality(), source.cardinality());
            } else {
                EXPECT_THROW(result ^= source, Exception);
            }
        }
        memory.shrink_reserved();
        memory.flush_untracked_mem();
        EXPECT_EQ(tracker->consumption(), 0);
        EXPECT_EQ(tracker->reserved_consumption(), 0);
    };
    check(64 * 1024, 0, true);
    check(64 * 1024, 4096, true);
    check(6 * 1024, 4096, true);
    check(2 * 1024, 4096, false);
}

TEST(BitmapMemoryTest, CopyOnWriteChecksEachKey) {
    BitmapValue original;
    for (uint64_t key = 0; key < 16; ++key) {
        for (uint64_t i = 0; i < 5000; ++i) {
            original.add((key << 32) + 2 * i);
        }
    }
    BitmapValue copy = original;
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-copy");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    tracker->set_limit(20 * 1024);
    tracker->set_enable_check_limit(true);
    MemTracker clone("bitmap-clone");
    SCOPED_CONSUME_MEM_TRACKER(&clone);
    ++enable_thread_catch_bad_alloc;
    Defer restore([&] { --enable_thread_catch_bad_alloc; });
    EXPECT_THROW(copy.add(1), Exception);
    // The third dense key crosses the limit. Allow its 8 KiB bitset and metadata,
    // but never materialize the entire 128 KiB copy.
    EXPECT_GT(clone.peak_consumption(), tracker->limit());
    EXPECT_LT(clone.peak_consumption(), 32 * 1024);
    EXPECT_EQ(clone.consumption(), 0);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_EQ(original.cardinality(), 80000);
    EXPECT_EQ(copy.cardinality(), original.cardinality());
    EXPECT_FALSE(original.contains(1));
    EXPECT_FALSE(copy.contains(1));
}

TEST(BitmapMemoryTest, CopyAssignmentKeepsDestinationOwner) {
    auto owner = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "destination");
    auto other = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "source");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
    detail::Roaring64Map dest;
    dest.add(uint32_t {7});
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    memory.flush_untracked_mem();
    const auto initial = owner->consumption();
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(other);
        detail::Roaring64Map source;
        for (uint64_t i = 0; i < 5000; ++i) {
            source.add(2 * i);
        }
        memory.flush_untracked_mem();
        const auto source_size = other->consumption();
        owner->set_limit(initial + 4096);
        owner->set_enable_check_limit(true);
        ++enable_thread_catch_bad_alloc;
        Defer restore([&] { --enable_thread_catch_bad_alloc; });
        EXPECT_THROW(dest = source, Exception);
        EXPECT_EQ(owner->consumption(), initial);
        EXPECT_EQ(dest.cardinality(), 1);
        EXPECT_TRUE(dest.contains(uint32_t {7}));
        owner->set_limit(-1);
        dest = source;
        EXPECT_EQ(dest.cardinality(), 5000);
        EXPECT_GT(owner->consumption(), initial);
        memory.flush_untracked_mem();
        EXPECT_EQ(other->consumption(), source_size);
    }
    dest.clear();
    memory.flush_untracked_mem();
    EXPECT_EQ(owner->consumption(), 0);
    EXPECT_EQ(other->consumption(), 0);
}

TEST(BitmapMemoryTest, MapNodesAndUnrelatedRoaring) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-nodes");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    Roaring unrelated;
    for (uint32_t i = 0; i < 1024; ++i) {
        unrelated.add(i << 16);
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
    detail::Roaring64Map map;
    for (uint64_t i = 0; i < 256; ++i) {
        map.add(i << 32);
    }
    memory.flush_untracked_mem();
    EXPECT_GT(tracker->consumption(), 256 * sizeof(Roaring));
    EXPECT_EQ(map.cardinality(), 256);
    map.clear();
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapMemoryTest, BulkUnionOptimizeAndRead) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-union");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    {
        std::vector<uint32_t> dense(8192);
        std::iota(dense.begin(), dense.end(), 0);
        BitmapValue left;
        left.add_many(dense.data(), dense.size());
        memory.flush_untracked_mem();
        // Crossing 4096 entries promotes the array to an aligned bitset.
        EXPECT_GE(tracker->consumption(), 8192);
        BitmapValue right;
        for (uint64_t i = 1; i <= 128; ++i) {
            right.add(i << 32);
        }
        memory.flush_untracked_mem();
        auto inputs = tracker->consumption();
        BitmapValue result;
        result.fastunion({&left, &right});
        EXPECT_EQ(result.cardinality(), dense.size() + 128);
        memory.flush_untracked_mem();
        EXPECT_GT(tracker->consumption(), inputs);
        std::vector<char> buffer(result.getSizeInBytes());
        result.write_to(buffer.data());
        result.reset();
        memory.flush_untracked_mem();
        EXPECT_EQ(tracker->consumption(), inputs);
        ASSERT_TRUE(result.deserialize(buffer.data()));
        memory.flush_untracked_mem();
        EXPECT_GT(tracker->consumption(), inputs);
        EXPECT_EQ(result.cardinality(), dense.size() + 128);
        result -= right;
        result ^= left;
        EXPECT_EQ(result.cardinality(), 0);
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapMemoryTest, RoaringReallocAlignmentAndNestedScope) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-hooks");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    detail::RoaringMemory allocations;
    void* ptr;
    {
        detail::RoaringMemory::Scope scope(allocations);
        ptr = roaring_calloc(4, 64);
        ASSERT_NE(ptr, nullptr);
        EXPECT_EQ(*static_cast<uint8_t*>(ptr), 0);
        {
            detail::RoaringMemory::Scope nested(allocations);
            void* aligned = roaring_aligned_malloc(64, 8192);
            ASSERT_NE(aligned, nullptr);
            EXPECT_EQ(reinterpret_cast<uintptr_t>(aligned) % 64, 0);
            roaring_aligned_free(aligned);
            nested.flush();
        }
        ptr = roaring_realloc(ptr, 16384);
        ASSERT_NE(ptr, nullptr);
        scope.flush();
    }
    memory.flush_untracked_mem();
    EXPECT_GE(tracker->consumption(), 16384);
    {
        detail::RoaringMemory::Scope scope(allocations);
        EXPECT_EQ(roaring_realloc(ptr, 0), nullptr);
        scope.flush();
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapMemoryTest, ConsumesAndReturnsReservation) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-reserved");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    constexpr int64_t budget = 256 * 1024;
    ASSERT_TRUE(
            memory.try_reserve(budget, ThreadMemTrackerMgr::TryReserveChecker::CHECK_TASK).ok());
    Defer release([&] { memory.shrink_reserved(); });
    BitmapValue value;
    for (uint64_t i = 0; i < 512; ++i) {
        value.add(i << 16);
    }
    EXPECT_LT(memory.reserved_mem(), budget - 1024);
    EXPECT_EQ(tracker->consumption(), budget);
    value.reset();
    EXPECT_EQ(memory.reserved_mem(), budget);
}

TEST(BitmapMemoryTest, LimitOnInnerGrowthUnwindsCleanly) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-limit");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    BitmapValue value;
    for (uint64_t i = 0; i < 64; ++i) {
        value.add(i);
    }
    memory.flush_untracked_mem();
    tracker->set_limit(tracker->consumption() + 1);
    tracker->set_enable_check_limit(true);
    {
        ++enable_thread_catch_bad_alloc;
        Defer restore([&] { --enable_thread_catch_bad_alloc; });
        // The high 32 bits already exist. addBulk is noexcept, so report the
        // query limit only after CRoaring has returned to the caller.
        uint64_t next = 1ULL << 16;
        EXPECT_THROW(value.add_many(&next, 1), Exception);

        // A pending release on a different tracker cannot fund the owner's next container.
        auto other = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "other");
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(other);
        memory.consume(-4096);
        next = 2ULL << 16;
        EXPECT_THROW(value.add_many(&next, 1), Exception);
        memory.consume(4096);
    }
    value.reset();
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST(BitmapValueTest, BitmapTypeCode_validate) {
    EXPECT_EQ(BitmapTypeCode::validate(BitmapTypeCode::TYPE_MAX + 1).code(), ErrorCode::CORRUPTION);
}

TEST(BitmapValueTest, Roaring64Map_ctors) {
    const std::vector<uint32_t> values({1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, 9});
    detail::Roaring64Map roaring64_map(values.size(), values.data());
    EXPECT_EQ(roaring64_map.cardinality(), 9);
    EXPECT_TRUE(roaring64_map.contains(uint32_t(1)));
    EXPECT_TRUE(roaring64_map.contains(uint32_t(2)));
    EXPECT_TRUE(roaring64_map.contains(uint32_t(9)));
    EXPECT_FALSE(roaring64_map.contains(uint32_t(0)));

    const std::vector<uint64_t> values_long(
            {1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, std::numeric_limits<uint64_t>::max()});
    detail::Roaring64Map roaring64_map2(values_long.size(), values_long.data());
    EXPECT_EQ(roaring64_map.cardinality(), 9);
    EXPECT_TRUE(roaring64_map2.contains(uint64_t(1)));
    EXPECT_TRUE(roaring64_map2.contains(uint64_t(2)));
    EXPECT_TRUE(roaring64_map2.contains(uint64_t(9)));
    EXPECT_TRUE(roaring64_map2.contains(std::numeric_limits<uint64_t>::max()));
    EXPECT_FALSE(roaring64_map2.contains(uint32_t(0)));

    auto roaring64_map_and = roaring64_map2 & roaring64_map;
    EXPECT_EQ(roaring64_map_and.cardinality(), 9);
    EXPECT_EQ(roaring64_map_and.cardinality(), roaring64_map2.andCardinality(roaring64_map));

    auto roaring64_map_xor = roaring64_map2 ^ roaring64_map;
    EXPECT_EQ(roaring64_map_xor.cardinality(), 1);
    EXPECT_TRUE(roaring64_map_xor.contains(std::numeric_limits<uint64_t>::max()));

    roaring64_map_and.swap(roaring64_map_xor);
    EXPECT_EQ(roaring64_map_and.cardinality(), 1);
    EXPECT_EQ(roaring64_map_xor.cardinality(), 9);

    roaring::Roaring roaring32(values.size(), values.data());
    detail::Roaring64Map roaring64_map3(roaring32);
    EXPECT_EQ(roaring64_map3.cardinality(), 9);
    EXPECT_TRUE(roaring64_map3.contains(uint32_t(1)));
    EXPECT_TRUE(roaring64_map3.contains(uint32_t(2)));
    EXPECT_TRUE(roaring64_map3.contains(uint32_t(9)));
    EXPECT_FALSE(roaring64_map3.contains(uint32_t(0)));
}

TEST(BitmapValueTest, Roaring64Map_intersect) {
    constexpr uint64_t high32 = uint64_t {1} << 32;
    const std::vector<uint64_t> one_map {1, 2};
    const std::vector<uint64_t> one_map_overlap {2, 3};
    const std::vector<uint64_t> one_map_disjoint {3, 4};
    const std::vector<uint64_t> other_map {high32 + 1, high32 + 2};
    const std::vector<uint64_t> two_maps {1, 2, high32 + 1, high32 + 2};

    detail::Roaring64Map bitmap_one_map(one_map.size(), one_map.data());
    detail::Roaring64Map bitmap_overlap(one_map_overlap.size(), one_map_overlap.data());
    detail::Roaring64Map bitmap_disjoint(one_map_disjoint.size(), one_map_disjoint.data());
    detail::Roaring64Map bitmap_other_map(other_map.size(), other_map.data());
    detail::Roaring64Map bitmap_two_maps(two_maps.size(), two_maps.data());

    EXPECT_TRUE(bitmap_one_map.intersect(bitmap_overlap));
    EXPECT_FALSE(bitmap_one_map.intersect(bitmap_disjoint));
    EXPECT_FALSE(bitmap_one_map.intersect(bitmap_other_map));
    EXPECT_TRUE(bitmap_two_maps.intersect(bitmap_one_map));
    EXPECT_TRUE(bitmap_one_map.intersect(bitmap_two_maps));
}

TEST(BitmapValueTest, Roaring64Map_add_remove) {
    detail::Roaring64Map roaring64_map;
    const std::vector<uint32_t> values({1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, 9});
    roaring64_map.addMany(values.size(), values.data());
    EXPECT_EQ(roaring64_map.cardinality(), 9);

    const std::vector<uint16_t> values_short({1, 3, 5, 7, 8, 9, 100});
    roaring64_map.addMany(values_short.size(), values_short.data());
    EXPECT_EQ(roaring64_map.cardinality(), 10);

    const std::vector<uint64_t> values_long(
            {1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, std::numeric_limits<uint64_t>::max()});
    roaring64_map.addMany(values_long.size(), values_long.data());
    EXPECT_EQ(roaring64_map.cardinality(), 11);

    roaring64_map.add(uint64_t(1000));
    EXPECT_TRUE(roaring64_map.contains(uint64_t(1000)));
    EXPECT_EQ(roaring64_map.cardinality(), 12);

    roaring64_map.remove(uint32_t(8));
    EXPECT_FALSE(roaring64_map.contains(uint32_t(8)));
    EXPECT_FALSE(roaring64_map.contains(uint64_t(8)));

    roaring64_map.remove(uint64_t(8));
    EXPECT_FALSE(roaring64_map.contains(uint64_t(8)));
}

TEST(BitmapValueTest, Roaring64Map_cardinality) {
    detail::Roaring64Map roaring64_map1, roaring64_map2;

    EXPECT_TRUE(roaring64_map1.isEmpty());
    EXPECT_FALSE(roaring64_map1.contains(std::numeric_limits<uint32_t>::max()));
    EXPECT_FALSE(roaring64_map2.contains(std::numeric_limits<uint64_t>::max()));
    EXPECT_EQ(roaring64_map1.minimum(), std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(roaring64_map1.maximum(), std::numeric_limits<uint64_t>::min());

    const std::vector<uint32_t> values1({0, 1, 2, 3, 4, 5, 6});
    const std::vector<uint32_t> values2({3, 4, 5, 6, 7, 8, 9});

    roaring64_map1.addMany(values1.size(), values1.data());
    roaring64_map2.addMany(values2.size(), values2.data());

    EXPECT_EQ(roaring64_map1.xorCardinality(roaring64_map2), 6);
    EXPECT_EQ(roaring64_map1.orCardinality(roaring64_map2), 10);
    EXPECT_EQ(roaring64_map1.andCardinality(roaring64_map2), 4);
}

TEST(BitmapValueTest, Roaring64Map_operator_eq) {
    detail::Roaring64Map roaring64_map1, roaring64_map2;
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);

    roaring64_map2.add(uint32_t(100));
    EXPECT_FALSE(roaring64_map1 == roaring64_map2);

    roaring64_map2.remove(uint32_t(100));
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);

    roaring64_map1.add(uint32_t(100));
    EXPECT_FALSE(roaring64_map1 == roaring64_map2);

    roaring64_map2.add(uint32_t(100));
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);

    roaring64_map2.remove(uint32_t(100));
    EXPECT_FALSE(roaring64_map1 == roaring64_map2);

    roaring64_map1.remove(uint32_t(100));
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);
}

TEST(BitmapValueTest, Roaring64Map_shrinkToFit) {
    detail::Roaring64Map roaring64_map;
    const std::vector<uint32_t> values({0, 1, 3, 4, 5, 7, 8});
    roaring64_map.addMany(values.size(), values.data());

    EXPECT_EQ(roaring64_map.shrinkToFit(), 12);

    roaring64_map.add(std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(roaring64_map.shrinkToFit(), 11);

    roaring64_map.remove(std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(roaring64_map.shrinkToFit(), 88);
}

TEST(BitmapValueTest, Roaring64Map_iterate) {
    detail::Roaring64Map roaring64_map;
    const std::vector<uint32_t> values({0, 1, 3, 4, 5, 7, 8});
    roaring64_map.addMany(values.size(), values.data());

    std::vector<uint64_t> values2;
    roaring64_map.iterate(
            [](uint64_t low_bits, void* inner_iter_data) -> bool {
                if (low_bits == 7) {
                    return false;
                }
                reinterpret_cast<std::vector<uint64_t>*>(inner_iter_data)->emplace_back(low_bits);
                return true;
            },
            &values2);

    EXPECT_EQ(std::find(values2.begin(), values2.end(), 7), values2.cend());
}

TEST(BitmapValueTest, Roaring64Map_write_read) {
    detail::Roaring64Map roaring64_map;

    // empty bitmap
    auto bytes = roaring64_map.getSizeInBytes(1);
    std::unique_ptr<char[]> buffer(new char[bytes]);

    roaring64_map.write(buffer.get(), 1);

    detail::Roaring64Map bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);

    bytes = roaring64_map.getSizeInBytes(2);
    buffer.reset(new char[bytes]);

    roaring64_map.write(buffer.get(), 2);
    bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);

    const std::vector<uint32_t> values({0, 1, 3, 4, 5, 7, 8});
    roaring64_map.addMany(values.size(), values.data());

    bytes = roaring64_map.getSizeInBytes(1);
    buffer.reset(new char[bytes]);

    roaring64_map.write(buffer.get(), 1);

    bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);

    bytes = roaring64_map.getSizeInBytes(2);
    buffer.reset(new char[bytes]);

    roaring64_map.write(buffer.get(), 2);
    bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);
}

TEST(BitmapValueTest, Roaring64Map_iterators) {
    detail::Roaring64Map roaring64_map;

    auto begin = roaring64_map.begin();
    auto end = roaring64_map.end();

    EXPECT_TRUE(begin == end);
    EXPECT_FALSE(begin != end);

    const std::vector<uint64_t> values({0, 1, 2, 3, 4, 5, 6, 4294967297, 4294967298});
    roaring64_map.addMany(values.size(), values.data());

    begin = roaring64_map.begin();
    end = roaring64_map.end();

    EXPECT_FALSE(begin == end);
    EXPECT_TRUE(begin != end);

    auto iter = roaring64_map.begin();
    while (iter != end) {
        EXPECT_TRUE(iter != end);
        ++iter;
    }

    iter = roaring64_map.begin();
    while (iter != end) {
        EXPECT_TRUE(iter != end);
        iter++;
    }
}

DORIS_TEST_CONFIG(BitmapValueTest, set) {
    config::enable_set_in_bitmap_value = false;
}

TEST(BitmapValueTest, set) {
    BitmapValue bitmap_value;

    bitmap_value.add(4294967297);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SINGLE64);
    bitmap_value.reset();

    bitmap_value.add(10);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SINGLE32);

    test::set_config(config::enable_set_in_bitmap_value, true);
    bitmap_value.add(11);

    BitmapValue bitmap_value2(bitmap_value);
    BitmapValue bitmap_value3(std::move(bitmap_value));

    EXPECT_EQ(bitmap_value2.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap_value3.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::EMPTY);

    bitmap_value2 &= bitmap_value3;
    EXPECT_EQ(bitmap_value2.cardinality(), bitmap_value3.cardinality());
    EXPECT_TRUE(bitmap_value.empty());

    auto bitmap_value4 = std::move(bitmap_value3);
    EXPECT_EQ(bitmap_value2.cardinality(), bitmap_value4.cardinality());

    std::vector<uint64_t> values(32);
    std::iota(values.begin(), values.end(), 0);

    BitmapValue bitmap_value5(values);
    EXPECT_EQ(bitmap_value5.get_type_code(), BitmapTypeCode::SET);

    values.clear();
    values.resize(64);
    std::iota(values.begin(), values.end(), 0);
    BitmapValue bitmap_value6(values);
    EXPECT_EQ(bitmap_value6.get_type_code(), BitmapTypeCode::BITMAP32);

    bitmap_value6.add(4294967297);
    EXPECT_EQ(bitmap_value6.get_type_code(), BitmapTypeCode::BITMAP64);
}

DORIS_TEST_CONFIG(BitmapValueTest, add) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, add) {
    std::vector<uint64_t> values(1);
    std::iota(values.begin(), values.end(), 0);
    BitmapValue bitmap_value(values);

    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SINGLE32);

    bitmap_value.add(2);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SET);

    bitmap_value.add(3);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap_value.cardinality(), 3);

    bitmap_value.remove(3);
    EXPECT_EQ(bitmap_value.cardinality(), 2);
    EXPECT_FALSE(bitmap_value.contains(3));

    values.clear();
    values.resize(32);
    std::iota(values.begin(), values.end(), 1);
    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::BITMAP32);

    values.clear();
    values.resize(32);
    std::iota(values.begin(), values.end(), 32);
    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::BITMAP32);

    bitmap_value.reset();
    values.clear();
    values.resize(31);
    std::iota(values.begin(), values.end(), 0);

    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SET);

    values.clear();
    values.resize(32);
    std::iota(values.begin(), values.end(), 32);
    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::BITMAP32);
}

TEST(BitmapValueTest, small_set_try_insert_many_over_capacity) {
    BitmapSmallSet set;
    const uint64_t initial_values[] = {1, 2, 3};
    const uint64_t duplicate_values[] = {1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3,
                                         1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3};
    const uint64_t new_values[] = {4,  5,  6,  7,  8,  9,  10, 11, 12, 13, 14, 15, 16, 17, 18,
                                   19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33};

    EXPECT_TRUE(set.try_insert_many(initial_values, std::size(initial_values)));
    EXPECT_TRUE(set.try_insert_many(duplicate_values, std::size(duplicate_values)));
    EXPECT_EQ(3, set.size());
    EXPECT_FALSE(set.try_insert_many(new_values, std::size(new_values)));
    EXPECT_EQ(3, set.size());
}

DORIS_TEST_CONFIG(BitmapValueTest, add_many_all_representations) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, add_many_all_representations) {
    const uint64_t one_value[] = {1};
    const uint64_t small_values[] = {1, 2, 2, 3};
    std::vector<uint64_t> bitmap_values(33);
    std::iota(bitmap_values.begin(), bitmap_values.end(), 1);

    BitmapValue empty;
    empty.add_many(one_value, 0);
    EXPECT_TRUE(empty.empty());
    empty.add_many(one_value, std::size(one_value));
    EXPECT_EQ(BitmapValue::SINGLE, empty._type);

    BitmapValue empty_to_set;
    empty_to_set.add_many(small_values, std::size(small_values));
    EXPECT_EQ(BitmapValue::SET, empty_to_set._type);
    EXPECT_EQ(3, empty_to_set.cardinality());

    BitmapValue empty_to_bitmap;
    empty_to_bitmap.add_many(bitmap_values.data(), bitmap_values.size());
    EXPECT_EQ(BitmapValue::BITMAP, empty_to_bitmap._type);

    BitmapValue single_to_set(1);
    single_to_set.add_many(small_values, std::size(small_values));
    EXPECT_EQ(BitmapValue::SET, single_to_set._type);
    EXPECT_EQ(3, single_to_set.cardinality());

    BitmapValue single_to_bitmap(uint64_t {0});
    single_to_bitmap.add_many(bitmap_values.data(), bitmap_values.size());
    EXPECT_EQ(BitmapValue::BITMAP, single_to_bitmap._type);
    EXPECT_EQ(34, single_to_bitmap.cardinality());

    empty_to_bitmap.add_many(one_value, std::size(one_value));
    EXPECT_EQ(33, empty_to_bitmap.cardinality());

    std::vector<uint64_t> set_values(31);
    std::iota(set_values.begin(), set_values.end(), 0);
    BitmapValue set_to_bitmap(set_values);
    const uint64_t duplicates[] = {0, 1};
    const uint64_t overflow_values[] = {31, 33};
    set_to_bitmap.add_many(duplicates, std::size(duplicates));
    EXPECT_EQ(BitmapValue::SET, set_to_bitmap._type);
    set_to_bitmap.add_many(overflow_values, std::size(overflow_values));
    EXPECT_EQ(BitmapValue::BITMAP, set_to_bitmap._type);
    EXPECT_EQ(33, set_to_bitmap.cardinality());

    test::set_config(config::enable_set_in_bitmap_value, false);
    BitmapValue no_set_empty;
    no_set_empty.add_many(small_values, std::size(small_values));
    EXPECT_EQ(BitmapValue::BITMAP, no_set_empty._type);
    BitmapValue no_set_single(uint64_t {0});
    no_set_single.add_many(one_value, std::size(one_value));
    EXPECT_EQ(BitmapValue::BITMAP, no_set_single._type);
}

void check_bitmap_value_operator(const BitmapValue& left, const BitmapValue& right) {
    auto left_cardinality = left.cardinality();
    auto right_cardinality = right.cardinality();
    auto and_cardinality = left.and_cardinality(right);
    auto and_not_cardinality = left.andnot_cardinality(right);
    auto xor_cardinality = left.xor_cardinality(right);

    std::cout << "left_cardinality: " << left_cardinality
              << ", right_cardinality: " << right_cardinality
              << ", and_cardinality: " << and_cardinality
              << ", and_not_cardinality: " << and_not_cardinality << std::endl;

    EXPECT_EQ(left_cardinality, and_cardinality + and_not_cardinality);

    EXPECT_LE(and_cardinality, left_cardinality);
    EXPECT_LE(and_cardinality, right_cardinality);
    EXPECT_EQ(and_not_cardinality, left_cardinality - and_cardinality);

    auto copy = left;
    copy -= right;
    EXPECT_EQ(copy.cardinality(), and_not_cardinality);

    copy = left;
    copy |= right;
    std::cout << "copy.cardinality(): " << copy.cardinality() << std::endl;
    EXPECT_EQ(copy.cardinality(), left_cardinality + right_cardinality - and_cardinality);

    copy = left;
    copy &= right;
    EXPECT_EQ(copy.cardinality(), and_cardinality);

    copy = left;
    copy ^= right;
    EXPECT_EQ(xor_cardinality, left_cardinality + right_cardinality - and_cardinality * 2);
    EXPECT_EQ(copy.cardinality(), xor_cardinality);
}

// '='
TEST(BitmapValueTest, copy_operator) {
    BitmapValue test_bitmap;

    std::vector<uint64_t> values1(31);
    BitmapValue bitmap;
    values1.resize(128);
    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values1.begin() + 64, values1.end(), 42949672970);
    bitmap.add_many(values1.data(), values1.size());

    test_bitmap = bitmap; //should be bitmap
    EXPECT_EQ(test_bitmap.cardinality(), bitmap.cardinality());
    EXPECT_EQ(test_bitmap.to_string(), bitmap.to_string());

    BitmapValue single(1);
    test_bitmap = single; //should be single
    EXPECT_EQ(test_bitmap.cardinality(), 1);
    EXPECT_EQ(test_bitmap.cardinality(), single.cardinality());
    EXPECT_EQ(test_bitmap.to_string(), single.to_string());

    BitmapValue empty;
    test_bitmap = empty; // should be empty
    EXPECT_TRUE(test_bitmap.empty());

    BitmapValue bitmap2(bitmap);
    EXPECT_EQ(bitmap2.to_string(), bitmap.to_string());
    bitmap2 = bitmap;
    EXPECT_EQ(bitmap2.to_string(), bitmap.to_string());
}

// '-=', '|=', '&=', '^='
DORIS_TEST_CONFIG(BitmapValueTest, operators) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, operators) {
    BitmapValue left_empty;
    BitmapValue right_emtpy;

    BitmapValue left_single(1);
    BitmapValue right_single(2);

    BitmapValue left_set;
    BitmapValue right_set;

    std::vector<uint64_t> values1(31);
    std::vector<uint64_t> values2(31);

    std::iota(values1.begin(), values1.end(), 0);
    std::iota(values2.begin(), values2.end(), 17);

    left_set.add_many(values1.data(), values1.size());
    right_set.add_many(values2.data(), values2.size());

    BitmapValue left_bitmap;
    BitmapValue right_bitmap;

    values1.resize(128);
    values2.resize(128);

    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values2.begin(), values2.begin() + 16, 8);

    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values2.begin() + 16, values2.begin() + 32, 4294967305);

    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values2.begin() + 32, values2.begin() + 64, 8589934626);

    std::iota(values1.begin() + 64, values1.end(), 42949672970);
    std::iota(values2.begin() + 64, values2.end(), 42949673002);

    left_bitmap.add_many(values1.data(), values1.size());
    right_bitmap.add_many(values2.data(), values2.size());

    check_bitmap_value_operator(left_empty, right_emtpy);
    check_bitmap_value_operator(left_empty, right_single);
    check_bitmap_value_operator(left_empty, right_set);
    check_bitmap_value_operator(left_empty, right_bitmap);

    check_bitmap_value_operator(left_single, right_emtpy);
    check_bitmap_value_operator(left_single, left_single);
    check_bitmap_value_operator(left_single, right_single);
    check_bitmap_value_operator(left_single, right_set);
    check_bitmap_value_operator(left_single, right_bitmap);

    check_bitmap_value_operator(left_set, right_emtpy);
    check_bitmap_value_operator(left_set, right_single);
    check_bitmap_value_operator(left_set, right_set);
    check_bitmap_value_operator(left_set, right_bitmap);

    check_bitmap_value_operator(left_bitmap, right_emtpy);
    check_bitmap_value_operator(left_bitmap, right_single);
    check_bitmap_value_operator(left_bitmap, right_set);
    check_bitmap_value_operator(left_bitmap, right_bitmap);
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_operator_cow_with_set_rhs) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_operator_cow_with_set_rhs) {
    std::vector<uint64_t> values(128);
    std::iota(values.begin(), values.end(), 0);

    BitmapValue bitmap;
    bitmap.add_many(values.data(), values.size());

    BitmapValue rhs_set({1, 2, 200});

    BitmapValue copied = bitmap;
    bitmap -= rhs_set;
    EXPECT_FALSE(bitmap.contains(1));
    EXPECT_FALSE(bitmap.contains(2));
    EXPECT_TRUE(copied.contains(1));
    EXPECT_TRUE(copied.contains(2));

    bitmap = copied;
    copied = bitmap;
    bitmap |= rhs_set;
    EXPECT_TRUE(copied.contains(1));
    EXPECT_TRUE(copied.contains(2));
    EXPECT_FALSE(copied.contains(200));

    bitmap = copied;
    copied = bitmap;
    bitmap ^= BitmapValue(1);
    EXPECT_FALSE(bitmap.contains(1));
    EXPECT_TRUE(copied.contains(1));
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_xor_single_and_set) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_xor_single_and_set) {
    BitmapValue lhs_single(1);
    lhs_single ^= BitmapValue(2);
    EXPECT_STREQ("1,2", lhs_single.to_string().c_str());

    lhs_single = BitmapValue(1);
    lhs_single ^= BitmapValue({2, 3});
    EXPECT_STREQ("1,2,3", lhs_single.to_string().c_str());

    lhs_single = BitmapValue(1);
    lhs_single ^= BitmapValue({1, 2});
    EXPECT_STREQ("2", lhs_single.to_string().c_str());
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_xor_same_set_returns_empty) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_xor_same_set_returns_empty) {
    BitmapValue lhs({1, 2});
    lhs ^= BitmapValue({1, 2});

    EXPECT_EQ(0, lhs.cardinality());
    EXPECT_EQ(BitmapTypeCode::EMPTY, lhs.get_type_code());
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_xor_set_bitmap_clear_stale_set) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_xor_set_bitmap_clear_stale_set) {
    BitmapValue lhs({1, 2});
    std::vector<uint64_t> rhs_values(33);
    std::iota(rhs_values.begin(), rhs_values.end(), 1);
    BitmapValue rhs(rhs_values);

    lhs ^= rhs;
    for (uint64_t v = 3; v <= 32; ++v) {
        lhs.remove(v);
    }

    EXPECT_STREQ("33", lhs.to_string().c_str());
}

void check_bitmap_equal(const BitmapValue& left, const BitmapValue& right) {
    EXPECT_EQ(left.cardinality(), right.cardinality());
    EXPECT_EQ(left.minimum(), right.minimum());
    EXPECT_EQ(left.maximum(), right.maximum());

    for (auto v : left) {
        EXPECT_TRUE(right.contains(v));
    }

    for (auto v : right) {
        EXPECT_TRUE(left.contains(v));
    }
}

std::vector<uint64_t> sorted_bitmap_values(const BitmapValue& bitmap) {
    std::vector<uint64_t> values;
    for (auto v : bitmap) {
        values.emplace_back(v);
    }
    std::sort(values.begin(), values.end());
    return values;
}

void check_bitmap_values(const BitmapValue& bitmap, std::vector<uint64_t> expected) {
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(sorted_bitmap_values(bitmap), expected);
}

DORIS_TEST_CONFIG(BitmapValueTest, write_read) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, write_read) {
    BitmapValue bitmap_empty;
    BitmapValue bitmap_single(1);
    BitmapValue bitmap_set;
    BitmapValue bitmap;

    std::vector<uint64_t> values1(31);

    std::iota(values1.begin(), values1.end(), 0);

    bitmap_set.add_many(values1.data(), values1.size());

    values1.resize(128);

    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values1.begin() + 64, values1.end(), 42949672970);

    bitmap.add_many(values1.data(), values1.size());

    auto size = bitmap_empty.getSizeInBytes();
    std::unique_ptr<char[]> buffer(new char[size]);

    bitmap_empty.write_to(buffer.get());
    BitmapValue deserialized(buffer.get());

    check_bitmap_equal(deserialized, bitmap_empty);

    size = bitmap_single.getSizeInBytes();
    buffer.reset(new char[size]);

    bitmap_single.write_to(buffer.get());
    deserialized.reset();
    deserialized.deserialize(buffer.get());

    check_bitmap_equal(deserialized, bitmap_single);

    size = bitmap_set.getSizeInBytes();
    buffer.reset(new char[size]);

    bitmap_set.write_to(buffer.get());
    deserialized.reset();
    deserialized.deserialize(buffer.get());

    check_bitmap_equal(deserialized, bitmap_set);

    size = bitmap.getSizeInBytes();
    buffer.reset(new char[size]);

    bitmap.write_to(buffer.get());
    deserialized.reset();
    deserialized.deserialize(buffer.get());

    check_bitmap_equal(deserialized, bitmap);
}

DORIS_TEST_CONFIG(BitmapValueTest, set_to_string) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, set_to_string) {
    BitmapValue bitmap;
    bitmap.add(1);
    bitmap.add(2);
    bitmap.add(3);

    EXPECT_EQ(bitmap.get_type_code(), BitmapTypeCode::SET);

    EXPECT_EQ(bitmap.to_string(), "1,2,3");
}

DORIS_TEST_CONFIG(BitmapValueTest, min_max) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, min_max) {
    BitmapValue bitmap;

    bool empty {false};
    auto min = bitmap.min(&empty);
    EXPECT_TRUE(empty);
    auto max = bitmap.max(&empty);
    EXPECT_TRUE(empty);
    EXPECT_EQ(min, 0);
    EXPECT_EQ(max, 0);

    bitmap.add(1);
    min = bitmap.min(&empty);
    EXPECT_FALSE(empty);
    max = bitmap.max(&empty);
    EXPECT_FALSE(empty);
    EXPECT_EQ(min, 1);
    EXPECT_EQ(max, 1);

    bitmap.add(2);
    bitmap.add(3);
    min = bitmap.min(&empty);
    EXPECT_FALSE(empty);
    max = bitmap.max(&empty);
    EXPECT_FALSE(empty);
    EXPECT_EQ(min, 1);
    EXPECT_EQ(max, 3);

    std::vector<uint64_t> values(128);

    std::iota(values.begin(), values.begin() + 16, 0);
    std::iota(values.begin() + 16, values.begin() + 32, 4294967297);
    std::iota(values.begin() + 32, values.begin() + 64, 8589934594);
    std::iota(values.begin() + 64, values.end(), 42949672970);

    bitmap.add_many(values.data(), values.size());
    min = bitmap.min(&empty);
    EXPECT_FALSE(empty);
    max = bitmap.max(&empty);
    EXPECT_FALSE(empty);
    EXPECT_EQ(min, 0);
    EXPECT_EQ(max, bitmap.maximum());
    EXPECT_EQ(max, 42949672970 + 63);
}

DORIS_TEST_CONFIG(BitmapValueTest, sub_range_limit) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, sub_range_limit) {
    BitmapValue bitmap;

    BitmapValue out;
    auto ret = bitmap.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 0);

    EXPECT_TRUE(out.empty());

    ret = bitmap.sub_limit(0, 1, &out);
    EXPECT_EQ(ret, 0);
    EXPECT_TRUE(out.empty());

    ret = bitmap.offset_limit(0, 1, &out);
    EXPECT_EQ(ret, 0);
    EXPECT_TRUE(out.empty());

    BitmapValue bitmap_single(1);
    ret = bitmap_single.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.sub_range(0, 1, &out);
    EXPECT_EQ(ret, 0);

    ret = bitmap_single.sub_limit(0, 100, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.sub_limit(0, 1, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.offset_limit(0, 100, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.offset_limit(1, 1, &out);
    EXPECT_EQ(ret, 0);

    bitmap.add(1);
    bitmap.add(2);
    ret = bitmap.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.sub_range(0, 2, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap.sub_limit(0, 100, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.sub_limit(0, 2, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.offset_limit(0, 100, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.offset_limit(1, 2, &out);
    EXPECT_EQ(ret, 1);

    std::vector<uint64_t> values(128);

    std::iota(values.begin(), values.begin() + 16, 0);
    std::iota(values.begin() + 16, values.begin() + 32, 4294967297);
    std::iota(values.begin() + 32, values.begin() + 64, 8589934594);
    std::iota(values.begin() + 64, values.end(), 42949672970);

    bitmap.add_many(values.data(), values.size());
    ret = bitmap.sub_range(0, 42949672970 + 64, &out);
    EXPECT_EQ(ret, bitmap.cardinality());

    ret = bitmap.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 16);

    ret = bitmap.offset_limit(0, 10, &out);
    EXPECT_EQ(ret, 10);
    ret = bitmap.offset_limit(20, 10, &out);
    EXPECT_EQ(ret, 10);
    ret = bitmap.offset_limit(100, 10, &out);
    EXPECT_EQ(ret, 10);
}

TEST(BitmapValueTest, offset_limit_singleton) {
    const BitmapValue bitmap(7);
    for (int64_t offset : {0, -1}) {
        BitmapValue out;
        EXPECT_EQ(bitmap.offset_limit(offset, 1, &out), 1);
        EXPECT_EQ(out.to_string(), "7");
    }

    for (int64_t offset : {1, -2}) {
        BitmapValue out;
        EXPECT_EQ(bitmap.offset_limit(offset, 1, &out), 0);
        EXPECT_TRUE(out.empty());
    }
}

DORIS_TEST_CONFIG(BitmapValueTest, offset_limit_negative_cardinality_for_set) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, offset_limit_negative_cardinality_for_set) {
    BitmapValue bitmap({1, 2, 3});
    BitmapValue out;
    auto ret = bitmap.offset_limit(-3, 2, &out);
    EXPECT_EQ(ret, 2);
    EXPECT_STREQ("1,2", out.to_string().c_str());
}

void bitmap_checker_for_all_type(const std::function<void(const BitmapValue&)>& checker) {
    BitmapValue bitmap_empty;
    BitmapValue bitmap_single(1);
    BitmapValue bitmap_set;
    BitmapValue bitmap;

    std::vector<uint64_t> values1(31);

    std::iota(values1.begin(), values1.end(), 0);

    bitmap_set.add_many(values1.data(), values1.size());

    values1.resize(128);

    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values1.begin() + 64, values1.end(), 42949672970);

    bitmap.add_many(values1.data(), values1.size());

    checker(bitmap_empty);
    checker(bitmap_single);
    checker(bitmap_set);
    checker(bitmap);
}

DORIS_TEST_CONFIG(BitmapValueTest, to_array) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, to_array) {
    auto checker = [](const BitmapValue& bitmap) {
        auto size = bitmap.cardinality();
        if (size == 0) {
            EXPECT_TRUE(bitmap.empty());
            return;
        }

        PaddedPODArray<int64_t> data;
        bitmap.to_array(data);

        for (size_t i = 0; i != size; ++i) {
            EXPECT_TRUE(bitmap.contains(data[i]));
        }
    };

    bitmap_checker_for_all_type(checker);
}

DORIS_TEST_CONFIG(BitmapValueTest, BitmapValueIterator) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, BitmapValueIterator) {
    auto checker = [](const BitmapValue& bitmap) {
        auto begin = bitmap.begin();
        const auto end = bitmap.end();

        auto iter = begin;
        while (iter != end) {
            EXPECT_TRUE(bitmap.contains(*iter));
            ++iter;
        }
        EXPECT_EQ(end, iter);

        auto iter2 = begin;
        while (iter2 != end) {
            EXPECT_TRUE(bitmap.contains(*iter2));
            iter2++;
        }
        EXPECT_EQ(end, iter2);
    };

    bitmap_checker_for_all_type(checker);
}

TEST(BitmapValueTest, copy) {
    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);

        BitmapValue empty;
        BitmapValue single(1024);
        BitmapValue bitmap({1024, 1025, 1026});
        EXPECT_EQ(enable_set ? BitmapValue::SET : BitmapValue::BITMAP, bitmap._type);

        BitmapValue copied = bitmap;
        EXPECT_TRUE(copied.contains(1024));
        EXPECT_TRUE(copied.contains(1025));
        EXPECT_TRUE(copied.contains(1026));
        copied &= single;

        // value of copied changed.
        EXPECT_TRUE(copied.contains(1024));
        EXPECT_FALSE(copied.contains(1025));
        EXPECT_FALSE(copied.contains(1026));

        // value of bitmap not changed.
        EXPECT_TRUE(bitmap.contains(1024));
        EXPECT_TRUE(bitmap.contains(1025));
        EXPECT_TRUE(bitmap.contains(1026));
    }
}

TEST(BitmapValueTest, bitmap_union) {
    BitmapValue empty;
    BitmapValue single(1024);
    BitmapValue bitmap({1024, 1025, 1026});

    EXPECT_EQ(0, empty.cardinality());
    EXPECT_EQ(1, single.cardinality());
    EXPECT_EQ(3, bitmap.cardinality());

    BitmapValue empty2;
    empty2 |= empty;
    EXPECT_EQ(0, empty2.cardinality());
    empty2 |= single;
    EXPECT_EQ(1, empty2.cardinality());
    BitmapValue empty3;
    empty3 |= bitmap;
    EXPECT_EQ(3, empty3.cardinality());

    BitmapValue empty4;
    empty4.fastunion({&empty});
    EXPECT_EQ(0, empty4.cardinality());
    empty4.fastunion({&single});
    EXPECT_EQ(1, empty4.cardinality());
    BitmapValue empty5;
    empty5.fastunion({&bitmap});
    EXPECT_EQ(3, empty3.cardinality());
    BitmapValue empty6;
    empty6.fastunion({&empty, &single, &bitmap});
    EXPECT_EQ(3, empty3.cardinality());

    BitmapValue single2(1025);
    single2 |= empty;
    EXPECT_EQ(1, single2.cardinality());
    single2 |= single;
    EXPECT_EQ(2, single2.cardinality());
    BitmapValue single3(1027);
    single3 |= bitmap;
    EXPECT_EQ(4, single3.cardinality());

    BitmapValue single4(1025);
    single4.fastunion({&empty});
    EXPECT_EQ(1, single4.cardinality());
    single4.fastunion({&single});
    EXPECT_EQ(2, single4.cardinality());
    BitmapValue single5(1027);
    single5.fastunion({&bitmap});
    EXPECT_EQ(4, single5.cardinality());
    BitmapValue single6(1027);
    single6.fastunion({&empty, &single, &bitmap});
    EXPECT_EQ(4, single6.cardinality());

    BitmapValue bitmap2;
    bitmap2.add(1024);
    bitmap2.add(2048);
    bitmap2.add(4096);
    bitmap2 |= empty;
    EXPECT_EQ(3, bitmap2.cardinality());
    bitmap2 |= single;
    EXPECT_EQ(3, bitmap2.cardinality());
    bitmap2 |= bitmap;
    EXPECT_EQ(5, bitmap2.cardinality());

    BitmapValue bitmap3;
    bitmap3.add(1024);
    bitmap3.add(2048);
    bitmap3.add(4096);
    bitmap3.fastunion({&empty});
    EXPECT_EQ(3, bitmap3.cardinality());
    bitmap3.fastunion({&single});
    EXPECT_EQ(3, bitmap3.cardinality());
    bitmap3.fastunion({&bitmap});
    EXPECT_EQ(5, bitmap3.cardinality());

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue bitmap4; // empty

    BitmapValue bitmap_set1;
    BitmapValue bitmap_set2;
    BitmapValue bitmap_set3;

    const int set_data1[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
    bitmap_set1.add_many(set_data1, 15);

    const int set_data2[] = {16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30};
    bitmap_set2.add_many(set_data2, 15);

    const int set_data3[] = {31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45};
    bitmap_set3.add_many(set_data3, 15);

    bitmap4.fastunion({&bitmap_set1, &bitmap_set2, &bitmap_set3});

    EXPECT_EQ(bitmap4.cardinality(), 45);
    EXPECT_EQ(bitmap4.get_type_code(), BitmapTypeCode::BITMAP32);
}

DORIS_TEST_CONFIG(BitmapValueTest, fastunion_set_with_bitmap) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, fastunion_set_with_bitmap) {
    std::vector<uint64_t> bitmap_values(33);
    std::iota(bitmap_values.begin(), bitmap_values.end(), 3);
    BitmapValue bitmap(bitmap_values);
    BitmapValue set({1, 2});

    set.fastunion({&bitmap});
    EXPECT_EQ(BitmapValue::BITMAP, set._type);
    EXPECT_EQ(35, set.cardinality());
    EXPECT_TRUE(set.contains(1));
    EXPECT_TRUE(set.contains(35));
}

TEST(BitmapValueTest, bitmap_intersect) {
    BitmapValue empty;
    BitmapValue single(1024);
    BitmapValue bitmap({1024, 1025, 1026});

    BitmapValue empty2;
    empty2 &= empty;
    EXPECT_EQ(0, empty2.cardinality());
    empty2 &= single;
    EXPECT_EQ(0, empty2.cardinality());
    empty2 &= bitmap;
    EXPECT_EQ(0, empty2.cardinality());

    BitmapValue single2(1025);
    single2 &= empty;
    EXPECT_EQ(0, single2.cardinality());

    BitmapValue single4(1025);
    single4 &= single;
    EXPECT_EQ(0, single4.cardinality());

    BitmapValue single3(1024);
    single3 &= single;
    EXPECT_EQ(1, single3.cardinality());

    single3 &= bitmap;
    EXPECT_EQ(1, single3.cardinality());

    BitmapValue single5(2048);
    single5 &= bitmap;
    EXPECT_EQ(0, single5.cardinality());

    BitmapValue bitmap2;
    bitmap2.add(1024);
    bitmap2.add(2048);
    bitmap2 &= empty;
    EXPECT_EQ(0, bitmap2.cardinality());

    BitmapValue bitmap3;
    bitmap3.add(1024);
    bitmap3.add(2048);
    bitmap3 &= single;
    EXPECT_EQ(1, bitmap3.cardinality());

    BitmapValue bitmap4;
    bitmap4.add(2049);
    bitmap4.add(2048);
    bitmap4 &= single;
    EXPECT_EQ(0, bitmap4.cardinality());

    BitmapValue bitmap5;
    bitmap5.add(2049);
    bitmap5.add(2048);
    bitmap5 &= bitmap;
    EXPECT_EQ(0, bitmap5.cardinality());

    BitmapValue bitmap6;
    bitmap6.add(1024);
    bitmap6.add(1025);
    bitmap6 &= bitmap;
    EXPECT_EQ(2, bitmap6.cardinality());
}

TEST(BitmapValueTest, bitmap_intersects_all_representations) {
    test::set_config(config::enable_set_in_bitmap_value, false);
    std::vector<uint64_t> bitmap_values(33);
    std::iota(bitmap_values.begin(), bitmap_values.end(), 0);
    std::vector<uint64_t> bitmap_overlap_values(33);
    std::iota(bitmap_overlap_values.begin(), bitmap_overlap_values.end(), 32);
    std::vector<uint64_t> bitmap_disjoint_values(33);
    std::iota(bitmap_disjoint_values.begin(), bitmap_disjoint_values.end(), 100);
    BitmapValue bitmap(bitmap_values);
    BitmapValue bitmap_overlap(bitmap_overlap_values);
    BitmapValue bitmap_disjoint(bitmap_disjoint_values);
    BitmapValue single(1);
    BitmapValue single_absent(200);
    BitmapValue empty;

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue set({1, 2, 3});
    BitmapValue set_disjoint({4, 5});

    EXPECT_FALSE(bitmap.intersects(empty));
    EXPECT_FALSE(empty.intersects(single));
    EXPECT_TRUE(bitmap.intersects(single));
    EXPECT_TRUE(set.intersects(single));

    EXPECT_FALSE(empty.intersects(bitmap));
    EXPECT_TRUE(single.intersects(bitmap));
    EXPECT_FALSE(single_absent.intersects(bitmap));
    EXPECT_TRUE(bitmap.intersects(bitmap_overlap));
    EXPECT_FALSE(bitmap.intersects(bitmap_disjoint));
    EXPECT_TRUE(set.intersects(bitmap));
    EXPECT_FALSE(set_disjoint.intersects(bitmap_disjoint));

    EXPECT_FALSE(empty.intersects(set));
    EXPECT_TRUE(single.intersects(set));
    EXPECT_FALSE(single_absent.intersects(set));
    EXPECT_TRUE(bitmap.intersects(set));
    EXPECT_FALSE(bitmap_disjoint.intersects(set));
    EXPECT_TRUE(set.intersects(BitmapValue({2, 4})));
    EXPECT_FALSE(set.intersects(set_disjoint));
}

std::string convert_bitmap_to_string(BitmapValue& bitmap) {
    std::string buf;
    buf.resize(bitmap.getSizeInBytes());
    bitmap.write_to((char*)buf.c_str());
    return buf;
}

std::string decode_base64_to_string(const std::string& base64) {
    std::string decoded;
    EXPECT_TRUE(base64_decode(base64, &decoded));
    return decoded;
}

BitmapValue deserialize_bitmap_from_string(const std::string& buffer) {
    BitmapValue bitmap;
    EXPECT_TRUE(bitmap.deserialize(buffer.data()));
    return bitmap;
}

DORIS_TEST_CONFIG(BitmapValueTest, deserialize_reused_bitmap_to_set_then_promote) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, deserialize_reused_bitmap_to_set_then_promote) {
    std::vector<uint64_t> stale_values(41);
    std::iota(stale_values.begin(), stale_values.end(), 0);
    BitmapValue reused(stale_values);
    EXPECT_EQ(BitmapValue::BITMAP, reused._type);

    std::vector<uint64_t> set_values {100, 101};
    BitmapValue set_bitmap(set_values);
    EXPECT_EQ(BitmapValue::SET, set_bitmap._type);
    std::string set_buffer = convert_bitmap_to_string(set_bitmap);

    EXPECT_TRUE(reused.deserialize(set_buffer.data()));
    EXPECT_EQ(BitmapValue::SET, reused._type);
    check_bitmap_values(reused, set_values);

    std::vector<uint64_t> promote_values(31);
    std::iota(promote_values.begin(), promote_values.end(), 102);
    reused.add_many(promote_values.data(), promote_values.size());

    std::vector<uint64_t> expected {100, 101};
    expected.insert(expected.end(), promote_values.begin(), promote_values.end());
    EXPECT_EQ(BitmapValue::BITMAP, reused._type);
    check_bitmap_values(reused, expected);
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_serde) {
    config::enable_set_in_bitmap_value = false;
    config::bitmap_serialize_version = 1;
}

TEST(BitmapValueTest, bitmap_serde) {
    { // EMPTY
        BitmapValue empty;
        std::string buffer = convert_bitmap_to_string(empty);
        std::string expect_buffer(1, BitmapTypeCode::EMPTY);
        EXPECT_EQ(expect_buffer, buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(0, out.cardinality());
    }
    { // SINGLE32
        uint32_t i = UINT32_MAX;
        BitmapValue single32(i);
        std::string buffer = convert_bitmap_to_string(single32);
        std::string expect_buffer(1, BitmapTypeCode::SINGLE32);
        put_fixed32_le(&expect_buffer, i);
        EXPECT_EQ(expect_buffer, buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(1, out.cardinality());
        EXPECT_TRUE(out.contains(i));
    }
    { // BITMAP32
        BitmapValue bitmap32({1, 9999999});
        std::string buffer = convert_bitmap_to_string(bitmap32);
        EXPECT_EQ(decode_base64_to_string("AjowAAACAAAAAAAAAJgAAAAYAAAAGgAAAAEAf5Y="), buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(2, out.cardinality());
        EXPECT_TRUE(out.contains(1));
        EXPECT_TRUE(out.contains(9999999));
    }
    { // SINGLE64
        uint64_t i = static_cast<uint64_t>(UINT32_MAX) + 1;
        BitmapValue single64(i);
        std::string buffer = convert_bitmap_to_string(single64);
        std::string expect_buffer(1, BitmapTypeCode::SINGLE64);
        put_fixed64_le(&expect_buffer, i);
        EXPECT_EQ(expect_buffer, buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(1, out.cardinality());
        EXPECT_TRUE(out.contains(i));
    }
    { // BITMAP64
        BitmapValue bitmap64({1, static_cast<uint64_t>(UINT32_MAX) + 1});
        std::string buffer = convert_bitmap_to_string(bitmap64);
        EXPECT_EQ(decode_base64_to_string(
                          "BAIAAAAAOjAAAAEAAAAAAAAAEAAAAAEAAQAAADowAAABAAAAAAAAABAAAAAAAA=="),
                  buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(2, out.cardinality());
        EXPECT_TRUE(out.contains(1));
        EXPECT_TRUE(out.contains(static_cast<uint64_t>(UINT32_MAX) + 1));
    }
    { // BITMAP32_V2
        test::set_config(config::bitmap_serialize_version, 2);
        std::vector<uint64_t> bits32 {0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
                                      11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
                                      22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32};
        BitmapValue bitmap32(bits32);
        std::string buffer = convert_bitmap_to_string(bitmap32);
        EXPECT_EQ(decode_base64_to_string("DAI7MAAAAQAAIAABAAAAIAA="), buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        check_bitmap_values(out, bits32);
    }
    { // BITMAP64_V2
        std::vector<uint64_t> bits64 {
                0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
                11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
                22, 23, 24, 25, 26, 27, 28, 29, 30, 31, static_cast<uint64_t>(UINT32_MAX) + 1};
        BitmapValue bitmap64(bits64);
        std::string buffer = convert_bitmap_to_string(bitmap64);
        EXPECT_EQ(decode_base64_to_string("DQIAAAAAAjswAAABAAAfAAEAAAAfAAEAAAABAQAAAAAAAAA="),
                  buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        check_bitmap_values(out, bits64);
    }
    { // SET serialization is semantic-only because hash-set iteration order is not stable.
        test::set_config(config::enable_set_in_bitmap_value, true);
        test::set_config(config::bitmap_serialize_version, 1);
        std::vector<uint64_t> values {UINT64_MAX, 0, static_cast<uint64_t>(UINT32_MAX) + 1, 7, 1};
        BitmapValue set_bitmap;
        for (auto value : values) {
            set_bitmap.add(value);
        }
        EXPECT_EQ(set_bitmap.get_type_code(), BitmapTypeCode::SET);

        std::string buffer = convert_bitmap_to_string(set_bitmap);
        BitmapValue out = deserialize_bitmap_from_string(buffer);
        check_bitmap_values(out, values);
    }
    { // Deserializing historical SET bytes must not depend on their serialized payload order.
        test::set_config(config::enable_set_in_bitmap_value, true);
        std::vector<uint64_t> values {1, 9999999};
        std::string set_v1_insert_order = decode_base64_to_string("BQIBAAAAAAAAAH+WmAAAAAAA");
        std::string set_v1_reverse_order = decode_base64_to_string("BQJ/lpgAAAAAAAEAAAAAAAAA");
        std::string set_v2_reverse_order = decode_base64_to_string("CgIAAAB/lpgAAAAAAAEAAAAAAAAA");

        BitmapValue set_in_insert_order = deserialize_bitmap_from_string(set_v1_insert_order);
        BitmapValue set_in_reverse_order = deserialize_bitmap_from_string(set_v1_reverse_order);
        BitmapValue set_v2_in_reverse_order = deserialize_bitmap_from_string(set_v2_reverse_order);

        check_bitmap_values(set_in_insert_order, values);
        check_bitmap_values(set_in_reverse_order, values);
        check_bitmap_values(set_v2_in_reverse_order, values);
    }
    { // Historical SET bytes with mixed 32-bit and 64-bit values must remain readable.
        test::set_config(config::enable_set_in_bitmap_value, true);
        std::vector<uint64_t> values {UINT64_MAX, 0, static_cast<uint64_t>(UINT32_MAX) + 1, 7, 1};
        std::string set_v1_mixed =
                decode_base64_to_string("BQX//////////wAAAAAAAAAAAAAAAAEAAAAHAAAAAAAAAAEAAAAAAAAA");

        BitmapValue out = deserialize_bitmap_from_string(set_v1_mixed);
        check_bitmap_values(out, values);
    }
}

// Forked from CRoaring's UT of Roaring64Map
TEST(BitmapValueTest, Roaring64Map) {
    using doris::detail::Roaring64Map;
    // create a new empty bitmap
    Roaring64Map r1;
    uint64_t r1_sum = 0;
    // then we can add values
    for (uint64_t i = 100; i < 1000; i++) {
        r1.add(i);
        r1_sum += i;
    }
    for (uint64_t i = 14000000000000000100ull; i < 14000000000000001000ull; i++) {
        r1.add(i);
        r1_sum += i;
    }
    EXPECT_TRUE(r1.contains((uint64_t)14000000000000000500ull));
    EXPECT_EQ(1800, r1.cardinality());
    size_t size_before = r1.getSizeInBytes(1);
    r1.runOptimize();
    size_t size_after = r1.getSizeInBytes(1);
    EXPECT_LT(size_after, size_before);

    Roaring64Map r2;
    r2.add((uint64_t)1);
    r2.add((uint64_t)2);
    r2.add((uint64_t)234294967296);
    r2.add((uint64_t)195839473298);
    r2.add((uint64_t)14000000000000000100ull);
    EXPECT_EQ(1ull, r2.minimum());
    EXPECT_EQ(14000000000000000100ull, r2.maximum());

    // we can also create a bitmap from a pointer to 32-bit integers
    const uint32_t values[] = {2, 3, 4};
    Roaring64Map r3(3, values);
    EXPECT_EQ(3, r3.cardinality());

    // we can copy and compare bitmaps
    Roaring64Map z(r3);
    EXPECT_TRUE(r3 == z);

    // we can compute union two-by-two
    Roaring64Map r1_2_3 = r1 | r2;
    r1_2_3 |= r3;

    // we can compute a big union
    const Roaring64Map* allmybitmaps[] = {&r1, &r2, &r3};
    Roaring64Map bigunion = Roaring64Map::fastunion(3, allmybitmaps);
    EXPECT_TRUE(r1_2_3 == bigunion);
    EXPECT_EQ(1806, r1_2_3.cardinality());

    // we can compute intersection two-by-two
    Roaring64Map i1_2 = r1 & r2;
    EXPECT_EQ(1, i1_2.cardinality());

    // we can write a bitmap to a pointer and recover it later
    uint32_t expectedsize = r1.getSizeInBytes(1);
    char* serializedbytes = new char[expectedsize];
    r1.write(serializedbytes, 1);
    Roaring64Map t = Roaring64Map::read(serializedbytes);
    EXPECT_TRUE(r1 == t);
    delete[] serializedbytes;

    // we can iterate over all values using custom functions
    uint64_t sum = 0;
    auto func = [](uint64_t value, void* param) {
        *(uint64_t*)param += value;
        return true; // we always process all values
    };
    r1.iterate(func, &sum);
    EXPECT_EQ(r1_sum, sum);

    // we can also iterate the C++ way
    sum = 0;
    for (Roaring64Map::const_iterator i = t.begin(); i != t.end(); i++) {
        sum += *i;
    }
    EXPECT_EQ(r1_sum, sum);
}

TEST(BitmapValueTest, bitmap_to_string) {
    BitmapValue empty;
    EXPECT_STREQ("", empty.to_string().c_str());
    empty.add(1);
    EXPECT_STREQ("1", empty.to_string().c_str());
    empty.add(2);
    EXPECT_STREQ("1,2", empty.to_string().c_str());
}

TEST(BitmapValueTest, sub_limit) {
    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);

        BitmapValue bitmap({1, 2, 3, 10, 11, 5, 6, 7, 8, 9});
        EXPECT_EQ(enable_set ? BitmapValue::SET : BitmapValue::BITMAP, bitmap._type);

        BitmapValue ret_bitmap1;
        EXPECT_EQ(5, bitmap.sub_limit(0, 5, &ret_bitmap1));
        EXPECT_STREQ("1,2,3,5,6", ret_bitmap1.to_string().c_str());

        BitmapValue ret_bitmap2;
        EXPECT_EQ(6, bitmap.sub_limit(6, 10, &ret_bitmap2));
        EXPECT_STREQ("6,7,8,9,10,11", ret_bitmap2.to_string().c_str());

        BitmapValue ret_bitmap3;
        EXPECT_EQ(3, bitmap.sub_limit(5, 3, &ret_bitmap3));
        EXPECT_STREQ("5,6,7", ret_bitmap3.to_string().c_str());

        BitmapValue ret_bitmap4;
        EXPECT_EQ(5, bitmap.sub_limit(2, 5, &ret_bitmap4));
        EXPECT_STREQ("2,3,5,6,7", ret_bitmap4.to_string().c_str());
    }
}

// The SINGLE -> BITMAP conversions it checks are those without the SET representation.
DORIS_TEST_CONFIG(BitmapValueTest, bitmap_single_convert) {
    config::enable_set_in_bitmap_value = false;
}

TEST(BitmapValueTest, bitmap_single_convert) {
    BitmapValue bitmap;
    EXPECT_STREQ("", bitmap.to_string().c_str());
    bitmap.add(1);
    EXPECT_STREQ("1", bitmap.to_string().c_str());
    bitmap.add(1);
    EXPECT_STREQ("1", bitmap.to_string().c_str());
    EXPECT_EQ(BitmapValue::SINGLE, bitmap._type);

    BitmapValue bitmap_u;
    bitmap_u.add(1);
    bitmap |= bitmap_u;
    EXPECT_EQ(BitmapValue::SINGLE, bitmap._type);

    bitmap_u.add(2);
    EXPECT_EQ(BitmapValue::BITMAP, bitmap_u._type);

    bitmap |= bitmap_u;
    EXPECT_EQ(BitmapValue::BITMAP, bitmap._type);
}

TEST(BitmapValueTest, bitmap_value_iterator_test) {
    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);

        BitmapValue empty;
        for (auto iter = empty.begin(); iter != empty.end(); ++iter) {
            // should not goes here
            EXPECT_TRUE(false);
        }

        BitmapValue single(1024);
        auto single_iter = single.begin();
        EXPECT_EQ(1024, *single_iter);
        EXPECT_TRUE(single_iter == BitmapValue {1024}.begin());
        EXPECT_TRUE(single_iter != single.end());

        ++single_iter;
        EXPECT_TRUE(single_iter == single.end());

        int i = 0;
        BitmapValue bitmap({0, 1025, 1026, UINT32_MAX, UINT64_MAX});
        EXPECT_EQ(enable_set ? BitmapValue::SET : BitmapValue::BITMAP, bitmap._type);
        for (auto iter = bitmap.begin(); iter != bitmap.end(); ++iter, ++i) {
            switch (i) {
            case 0:
                EXPECT_EQ(0, *iter);
                break;
            case 1:
                EXPECT_EQ(1025, *iter);
                break;
            case 2:
                EXPECT_EQ(1026, *iter);
                break;
            case 3:
                EXPECT_EQ(UINT32_MAX, *iter);
                break;
            case 4:
                EXPECT_EQ(UINT64_MAX, *iter);
                break;
            default:
                EXPECT_TRUE(false);
            }
        }
    }
}

TEST(BitmapValueTest, contains_all_ignore_internal_representation) {
    test::set_config(config::enable_set_in_bitmap_value, false);
    BitmapValue lhs_bitmap({1, 2, 3});
    BitmapValue rhs_bitmap({1, 2});
    EXPECT_EQ(BitmapValue::BITMAP, lhs_bitmap._type);
    EXPECT_EQ(BitmapValue::BITMAP, rhs_bitmap._type);

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue lhs_set({1, 2, 3});
    BitmapValue rhs_set({1, 2});
    EXPECT_EQ(BitmapValue::SET, lhs_set._type);
    EXPECT_EQ(BitmapValue::SET, rhs_set._type);

    EXPECT_TRUE(lhs_set.contains_all(rhs_bitmap));
    EXPECT_TRUE(lhs_bitmap.contains_all(rhs_set));
    EXPECT_TRUE(lhs_bitmap.contains_all(rhs_bitmap));
    EXPECT_FALSE(rhs_set.contains_all(lhs_bitmap));

    BitmapValue empty_set_rhs({1, 3});
    empty_set_rhs &= BitmapValue({2, 4});
    EXPECT_EQ(0, empty_set_rhs.cardinality());
    EXPECT_TRUE(lhs_set.contains_all(empty_set_rhs));
    EXPECT_TRUE(BitmapValue().contains_all(empty_set_rhs));
}

TEST(BitmapValueTest, contains_all_representation_branches) {
    test::set_config(config::enable_set_in_bitmap_value, false);
    BitmapValue bitmap({1, 2, 3});
    const uint64_t duplicated_one[] = {1, 1};
    BitmapValue bitmap_one;
    bitmap_one.add_many(duplicated_one, std::size(duplicated_one));
    BitmapValue bitmap_two({1, 2});
    BitmapValue bitmap_missing({1, 4});
    BitmapValue single(1);

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue set({1, 2, 3});
    BitmapValue set_one;
    set_one.add(1);
    BitmapValue set_missing({1, 4});

    EXPECT_FALSE(BitmapValue().contains_all(bitmap_two));
    EXPECT_TRUE(single.contains_all(BitmapValue(1)));
    EXPECT_FALSE(single.contains_all(BitmapValue(2)));
    EXPECT_TRUE(single.contains_all(bitmap_one));
    EXPECT_FALSE(single.contains_all(bitmap_two));
    EXPECT_TRUE(set.contains_all(bitmap_two));
    EXPECT_FALSE(set.contains_all(bitmap_missing));
    EXPECT_TRUE(bitmap.contains_all(set_one));
    EXPECT_FALSE(bitmap.contains_all(set_missing));
    EXPECT_TRUE(single.contains_all(set_one));
    EXPECT_FALSE(single.contains_all(set_missing));
}

DORIS_TEST_CONFIG(BitmapValueTest, deserialize_set_duplicate_values) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, deserialize_set_duplicate_values) {
    {
        char data[] = {static_cast<char>(BitmapTypeCode::SET),
                       2,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0};
        BitmapValue bitmap;
        EXPECT_THROW(bitmap.deserialize(data), Exception);
    }

    {
        char data[] = {static_cast<char>(BitmapTypeCode::SET_V2),
                       2,
                       0,
                       0,
                       0,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0};
        BitmapValue bitmap;
        EXPECT_TRUE(bitmap.deserialize(data));
        EXPECT_EQ(BitmapValue::SET, bitmap._type);
        EXPECT_EQ(1, bitmap.cardinality());
        EXPECT_TRUE(bitmap.contains(7));
    }
}

DORIS_TEST_CONFIG(BitmapValueTest, deserialize_set_v2_to_bitmap) {
    config::enable_set_in_bitmap_value = false;
}

TEST(BitmapValueTest, deserialize_set_v2_to_bitmap) {
    char data[] = {static_cast<char>(BitmapTypeCode::SET_V2),
                   2,
                   0,
                   0,
                   0,
                   7,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0,
                   9,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0};
    BitmapValue bitmap;
    EXPECT_TRUE(bitmap.deserialize(data));
    EXPECT_EQ(BitmapValue::BITMAP, bitmap._type);
    EXPECT_EQ(2, bitmap.cardinality());
    EXPECT_TRUE(bitmap.contains(7));
    EXPECT_TRUE(bitmap.contains(9));
}

TEST(BitmapValueTest, invalid_data) {
    BitmapValue bitmap;
    char data[] = {0x02, static_cast<char>(0xff), 0x03};
    EXPECT_FALSE(bitmap.deserialize(data));
    EXPECT_EQ(bitmap.deserialize_with_size(data), 0);
}

TEST(BitmapValueTest, deserialize_consumes_actual_input_size) {
    auto encode_header_bitmap = [](uint32_t cookie, uint32_t num_containers, bool has_runs) {
        // Construct a valid portable roaring buffer containing array containers of card=1
        // under either cookie 12346 or 12347 (even when has_runs is false).
        std::string out;
        const size_t run_bitset_bytes = has_runs ? ((num_containers + 7) / 8) : 0;
        const size_t offsets_bytes =
                (num_containers >= 4) ? (num_containers * sizeof(uint32_t)) : 0;
        const size_t header_bytes = sizeof(uint32_t) + run_bitset_bytes +
                                    num_containers * sizeof(uint32_t) + offsets_bytes;
        out.resize(header_bytes + num_containers * sizeof(uint16_t), '\0');
        char* p = out.data();
        encode_fixed32_le(reinterpret_cast<uint8_t*>(p), cookie | ((num_containers - 1) << 16));
        p += sizeof(uint32_t) + run_bitset_bytes;
        for (uint32_t c = 0; c < num_containers; ++c) {
            encode_fixed16_le(reinterpret_cast<uint8_t*>(p), static_cast<uint16_t>(c));
            encode_fixed16_le(reinterpret_cast<uint8_t*>(p + 2), uint16_t {0});
            p += sizeof(uint32_t);
        }
        if (num_containers >= 4) {
            for (uint32_t c = 0; c < num_containers; ++c) {
                encode_fixed32_le(reinterpret_cast<uint8_t*>(p),
                                  static_cast<uint32_t>(header_bytes + c * sizeof(uint16_t)));
                p += sizeof(uint32_t);
            }
        }
        for (uint32_t c = 0; c < num_containers; ++c) {
            encode_fixed16_le(reinterpret_cast<uint8_t*>(p), uint16_t {1});
            p += sizeof(uint16_t);
        }
        return out;
    };

    // Case 1 (v1): Unoptimized 12346 bitmap whose size grows after runOptimize() (+6 bytes).
    {
        Roaring raw;
        for (uint32_t c = 0; c < 79; ++c) {
            raw.add((c << 16) + 1);
        }
        raw.add((79U << 16) + 1);
        raw.add((79U << 16) + 2);
        raw.add((79U << 16) + 3);

        Roaring optimized(raw);
        optimized.runOptimize();
        const size_t raw_portable_size = raw.getSizeInBytes(true);
        const size_t opt_portable_size = optimized.getSizeInBytes(true);
        ASSERT_GT(opt_portable_size, raw_portable_size);

        // BITMAP32
        std::string bm32(1 + raw_portable_size, '\0');
        bm32[0] = BitmapTypeCode::BITMAP32;
        ASSERT_EQ(raw.write(bm32.data() + 1, true), raw_portable_size);
        BitmapValue decoded32;
        EXPECT_EQ(decoded32.deserialize_with_size(bm32.data()), bm32.size());
        EXPECT_EQ(decoded32.cardinality(), 82);

        // Multi-key BITMAP64: raw unoptimized first group followed by second group.
        Roaring second;
        second.add(42);
        std::string bm64;
        bm64.push_back(BitmapTypeCode::BITMAP64);
        uint8_t varint_buf[10];
        auto* varint_end = encode_varint64(varint_buf, 2);
        bm64.append(reinterpret_cast<const char*>(varint_buf), varint_end - varint_buf);
        const size_t g0_off = bm64.size();
        bm64.resize(g0_off + sizeof(uint32_t) + raw_portable_size);
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g0_off), 1);
        raw.write(bm64.data() + g0_off + sizeof(uint32_t), true);
        const size_t g1_off = bm64.size();
        bm64.resize(g1_off + sizeof(uint32_t) + second.getSizeInBytes(true));
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g1_off), 2);
        second.write(bm64.data() + g1_off + sizeof(uint32_t), true);

        BitmapValue decoded64;
        EXPECT_EQ(decoded64.deserialize_with_size(bm64.data()), bm64.size());
        EXPECT_EQ(decoded64.cardinality(), 83);
        EXPECT_TRUE(decoded64.contains((uint64_t {2} << 32) + 42));

        // Multi-key BitmapIntersect without length prefix.
        std::string intersect_buf;
        intersect_buf.resize(sizeof(int32_t));
        detail::Helper::write_to(int32_t {2}, intersect_buf.data());
        for (auto& [k, payload] : std::vector<std::pair<int32_t, std::string>> {
                     {11, bm32}, {22, std::string(1, BitmapTypeCode::EMPTY)}}) {
            const size_t off = intersect_buf.size();
            intersect_buf.resize(off + sizeof(int32_t) + payload.size());
            char* w = detail::Helper::write_to(k, intersect_buf.data() + off);
            memcpy(w, payload.data(), payload.size());
        }
        BitmapIntersect<int32_t> intersect(intersect_buf.data());
        EXPECT_TRUE(intersect.has_same_keys([&]() {
            BitmapIntersect<int32_t> expected;
            expected.add_key(11);
            expected.add_key(22);
            return expected;
        }()));
        EXPECT_EQ(intersect.intersect_count(), 0);
    }

    // Case 2 (v1): Fixed SERIAL_COOKIE 12347 buffer with zero run containers (n=1 shorter, n=80 longer).
    for (uint32_t n : {1U, 80U}) {
        const std::string payload = encode_header_bitmap(12347U, n, true);
        std::string bm64;
        bm64.push_back(BitmapTypeCode::BITMAP64);
        uint8_t varint_buf[10];
        auto* varint_end = encode_varint64(varint_buf, 2);
        bm64.append(reinterpret_cast<const char*>(varint_buf), varint_end - varint_buf);
        const size_t g0_off = bm64.size();
        bm64.resize(g0_off + sizeof(uint32_t) + payload.size());
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g0_off), 1);
        memcpy(bm64.data() + g0_off + sizeof(uint32_t), payload.data(), payload.size());

        Roaring tail;
        tail.add(77);
        const size_t g1_off = bm64.size();
        bm64.resize(g1_off + sizeof(uint32_t) + tail.getSizeInBytes(true));
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g1_off), 5);
        tail.write(bm64.data() + g1_off + sizeof(uint32_t), true);

        BitmapValue decoded;
        EXPECT_EQ(decoded.deserialize_with_size(bm64.data()), bm64.size());
        EXPECT_EQ(decoded.cardinality(), n + 1);
        EXPECT_TRUE(decoded.contains((uint64_t {5} << 32) + 77));
    }

    // Case 3 (v2): Native tag=1 flat uint32 array where decoded getSizeInBytes(false) shrinks to tag=2.
    {
        Roaring raw;
        for (uint32_t c = 0; c < 78; ++c) {
            for (uint32_t v = 0; v < 4; ++v) {
                raw.add((c << 16) + v * 10);
            }
        }
        for (uint32_t v = 0; v < 9; ++v) {
            raw.add((78U << 16) + v * 10);
        }
        raw.add((79U << 16) + 1);
        raw.add((79U << 16) + 2);
        raw.add((79U << 16) + 3);
        ASSERT_EQ(raw.cardinality(), 324);

        Roaring optimized(raw);
        optimized.runOptimize();
        const size_t opt_v2_size = optimized.getSizeInBytes(false);
        const size_t unopt_v2_size = raw.getSizeInBytes(false);
        ASSERT_LT(unopt_v2_size, opt_v2_size);
        std::string opt_v2_bytes(opt_v2_size, '\0');
        ASSERT_EQ(optimized.write(opt_v2_bytes.data(), false), opt_v2_size);
        ASSERT_EQ(static_cast<uint8_t>(opt_v2_bytes[0]), 1);

        // BITMAP32_V2
        std::string bm32_v2(1 + opt_v2_size, '\0');
        bm32_v2[0] = BitmapTypeCode::BITMAP32_V2;
        memcpy(bm32_v2.data() + 1, opt_v2_bytes.data(), opt_v2_size);
        BitmapValue decoded32;
        EXPECT_EQ(decoded32.deserialize_with_size(bm32_v2.data()), bm32_v2.size());
        EXPECT_EQ(decoded32.cardinality(), 324);

        // BITMAP64_V2 multi-group
        Roaring tail;
        tail.add(10);
        std::string bm64_v2;
        bm64_v2.push_back(BitmapTypeCode::BITMAP64_V2);
        uint8_t varint_buf[10];
        auto* varint_end = encode_varint64(varint_buf, 2);
        bm64_v2.append(reinterpret_cast<const char*>(varint_buf), varint_end - varint_buf);
        const size_t g0_off = bm64_v2.size();
        bm64_v2.resize(g0_off + sizeof(uint32_t) + opt_v2_size);
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64_v2.data() + g0_off), 1);
        memcpy(bm64_v2.data() + g0_off + sizeof(uint32_t), opt_v2_bytes.data(), opt_v2_size);
        const size_t g1_off = bm64_v2.size();
        bm64_v2.resize(g1_off + sizeof(uint32_t) + tail.getSizeInBytes(false));
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64_v2.data() + g1_off), 9);
        tail.write(bm64_v2.data() + g1_off + sizeof(uint32_t), false);

        BitmapValue decoded64;
        EXPECT_EQ(decoded64.deserialize_with_size(bm64_v2.data()), bm64_v2.size());
        EXPECT_EQ(decoded64.cardinality(), 325);
        EXPECT_TRUE(decoded64.contains((uint64_t {9} << 32) + 10));

        // Multi-key BitmapIntersect<std::string_view> (no length prefix)
        std::string sv_buf;
        sv_buf.resize(sizeof(int32_t));
        detail::Helper::write_to(int32_t {2}, sv_buf.data());
        for (const auto& [k, payload] : std::vector<std::pair<std::string, std::string>> {
                     {"first", bm32_v2}, {"second", [&]() {
                                              BitmapValue s(uint64_t {99});
                                              std::string b(s.getSizeInBytes(), '\0');
                                              s.write_to(b.data());
                                              return b;
                                          }()}}) {
            const size_t off = sv_buf.size();
            sv_buf.resize(off + detail::Helper::serialize_size(k) + payload.size());
            char* w = detail::Helper::write_to(k, sv_buf.data() + off);
            memcpy(w, payload.data(), payload.size());
        }
        BitmapIntersect<std::string_view> sv_intersect(sv_buf.data());
        BitmapIntersect<std::string_view> sv_expected;
        sv_expected.add_key("first");
        sv_expected.add_key("second");
        EXPECT_TRUE(sv_intersect.has_same_keys(sv_expected));
        EXPECT_EQ(sv_intersect.intersect_count(), 0);
    }

    // Case 4: Non-roaring BitmapTypeCode variants (EMPTY, SINGLE32, SINGLE64, SET, SET_V2).
    {
        test::set_config(config::enable_set_in_bitmap_value, true);

        std::vector<std::string> encoded_values;
        auto push_bm = [&](const BitmapValue& bm) {
            std::string b(bm.getSizeInBytes(), '\0');
            bm.write_to(b.data());
            encoded_values.push_back(std::move(b));
        };

        push_bm(BitmapValue());
        {
            BitmapValue s;
            s.add(123);
            std::string b(1 + sizeof(uint32_t), '\0');
            b[0] = BitmapTypeCode::SINGLE32;
            encode_fixed32_le(reinterpret_cast<uint8_t*>(b.data() + 1), 123U);
            encoded_values.push_back(b);
        }
        {
            std::string b(1 + sizeof(uint64_t), '\0');
            b[0] = BitmapTypeCode::SINGLE64;
            encode_fixed64_le(reinterpret_cast<uint8_t*>(b.data() + 1), (uint64_t {1} << 40) + 7);
            encoded_values.push_back(b);
        }
        {
            BitmapValue set_bm;
            set_bm.add(10);
            set_bm.add(20);
            push_bm(set_bm);
        }
        {
            std::string b(1 + sizeof(uint32_t) + 2 * sizeof(uint64_t), '\0');
            b[0] = BitmapTypeCode::SET_V2;
            encode_fixed32_le(reinterpret_cast<uint8_t*>(b.data() + 1), 2U);
            encode_fixed64_le(reinterpret_cast<uint8_t*>(b.data() + 5), 7ULL);
            encode_fixed64_le(reinterpret_cast<uint8_t*>(b.data() + 13), 9ULL);
            encoded_values.push_back(b);
        }

        std::string concatenated;
        for (const auto& part : encoded_values) {
            concatenated.append(part);
        }
        size_t cursor = 0;
        for (const auto& part : encoded_values) {
            BitmapValue bm;
            const size_t consumed = bm.deserialize_with_size(concatenated.data() + cursor);
            EXPECT_EQ(consumed, part.size());
            cursor += consumed;
        }
        EXPECT_EQ(cursor, concatenated.size());
    }
}
} // namespace doris
