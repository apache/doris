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

#include "io/cache/inflight_write_buffer_index.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <set>
#include <thread>
#include <vector>

#include "io/cache/block_file_cache.h"
#include "runtime/thread_context.h"
#include "util/time.h"

namespace doris::io {
namespace {

std::shared_ptr<InflightWriteBufferEntry> make_entry(size_t offset = 0, size_t size = 4096,
                                                     size_t buffer_capacity = 4096) {
    DORIS_CHECK(size <= buffer_capacity);
    static auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::CACHE,
                                                           "InflightWriteBufferIndexTest");
    AsyncCacheWriteBufferPtr buffer;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        buffer.reset(new AsyncCacheWriteBuffer(buffer_capacity, tracker));
    }
    return std::make_shared<InflightWriteBufferEntry>(std::move(buffer), offset, size,
                                                      MonotonicMicros());
}

TEST(InflightWriteBufferIndexTest, InsertLookupAndConditionalRemove) {
    InflightWriteBufferIndex index(8, "inflight_index_basic_test");
    const auto hash = BlockFileCache::hash("basic");
    auto entry = make_entry(0, 1024, 4096);
    const int64_t lock_wait_count = index._lock_wait_latency_metric->count();
    const int64_t lock_hold_count = index._lock_hold_latency_metric->count();

    EXPECT_EQ(index.insert_if_absent(hash, 0, entry), nullptr);
    EXPECT_EQ(index.count(), 1);
    EXPECT_EQ(index.buffer_bytes(), 4096);
    EXPECT_EQ(index._buffer_bytes_metric->get_value(), 4096);
    EXPECT_EQ(index.lookup(hash, 0), entry);

    auto unexpected = make_entry(0, 1024, 8192);
    EXPECT_FALSE(index.remove_if(hash, 0, unexpected));
    EXPECT_EQ(index.buffer_bytes(), 4096);
    EXPECT_EQ(index.lookup(hash, 0), entry);
    EXPECT_TRUE(index.remove_if(hash, 0, entry));
    EXPECT_EQ(index.count(), 0);
    EXPECT_EQ(index.buffer_bytes(), 0);
    EXPECT_EQ(index.lookup(hash, 0), nullptr);
    EXPECT_EQ(index._lock_wait_latency_metric->count() - lock_wait_count, 6);
    EXPECT_EQ(index._lock_hold_latency_metric->count() - lock_hold_count, 6);
}

TEST(InflightWriteBufferIndexTest, LookupAllSupportsPartialHit) {
    InflightWriteBufferIndex index(8, "inflight_index_lookup_all_test");
    const auto hash = BlockFileCache::hash("lookup_all");
    auto first = make_entry(0);
    auto third = make_entry(8192);
    ASSERT_EQ(index.insert_if_absent(hash, 0, first), nullptr);
    ASSERT_EQ(index.insert_if_absent(hash, 8192, third), nullptr);

    auto results = index.lookup_all(hash, {0, 4096, 8192});
    ASSERT_EQ(results.size(), 3);
    EXPECT_EQ(results[0].block_offset, 0);
    EXPECT_EQ(results[0].entry, first);
    EXPECT_EQ(results[1].block_offset, 4096);
    EXPECT_EQ(results[1].entry, nullptr);
    EXPECT_EQ(results[2].block_offset, 8192);
    EXPECT_EQ(results[2].entry, third);
}

TEST(InflightWriteBufferIndexTest, ExistingImmutableEntryIsRetained) {
    InflightWriteBufferIndex index(8, "inflight_index_existing_test");
    const auto hash = BlockFileCache::hash("existing");
    auto existing_entry = make_entry();
    auto candidate = make_entry(0, 4096, 8192);
    ASSERT_EQ(index.insert_if_absent(hash, 0, existing_entry), nullptr);
    EXPECT_EQ(index.buffer_bytes(), 4096);

    EXPECT_EQ(index.insert_if_absent(hash, 0, candidate), existing_entry);
    EXPECT_EQ(index.count(), 1);
    EXPECT_EQ(index.buffer_bytes(), 4096);
    EXPECT_EQ(index.lookup(hash, 0), existing_entry);
    EXPECT_FALSE(index.remove_if(hash, 0, candidate));
    EXPECT_TRUE(index.remove_if(hash, 0, existing_entry));
}

TEST(InflightWriteBufferIndexTest, ConcurrentInsertPublishesExactlyOneEntry) {
    InflightWriteBufferIndex index(64, "inflight_index_concurrent_test");
    const auto hash = BlockFileCache::hash("concurrent");
    constexpr size_t thread_count = 32;
    std::vector<std::shared_ptr<InflightWriteBufferEntry>> candidates;
    candidates.reserve(thread_count);
    for (size_t i = 0; i < thread_count; ++i) {
        candidates.emplace_back(make_entry());
    }

    std::atomic<size_t> inserted_count {0};
    std::vector<std::thread> threads;
    threads.reserve(thread_count);
    for (size_t i = 0; i < thread_count; ++i) {
        threads.emplace_back([&, i]() {
            if (index.insert_if_absent(hash, 0, candidates[i]) == nullptr) {
                inserted_count.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(inserted_count.load(std::memory_order_relaxed), 1);
    EXPECT_EQ(index.count(), 1);
    auto published = index.lookup(hash, 0);
    ASSERT_NE(published, nullptr);
    EXPECT_EQ(index.buffer_bytes(), published->buffer->size());
    EXPECT_TRUE(std::find(candidates.begin(), candidates.end(), published) != candidates.end());
}

TEST(InflightWriteBufferIndexTest, OldCallbackDoesNotDeleteLaterOwner) {
    InflightWriteBufferIndex index(8, "inflight_index_conditional_remove_test");
    const auto hash = BlockFileCache::hash("conditional_remove");
    auto old_entry = make_entry();
    auto new_entry = make_entry(0, 4096, 8192);
    ASSERT_EQ(index.insert_if_absent(hash, 0, old_entry), nullptr);
    ASSERT_TRUE(index.remove_if(hash, 0, old_entry));
    ASSERT_EQ(index.insert_if_absent(hash, 0, new_entry), nullptr);
    EXPECT_FALSE(index.remove_if(hash, 0, old_entry));
    EXPECT_EQ(index.count(), 1);
    EXPECT_EQ(index.buffer_bytes(), 8192);
    EXPECT_EQ(index.lookup(hash, 0), new_entry);
}

TEST(InflightWriteBufferIndexTest, HasEntriesForHashTracksMultiShardEntriesWithoutLookupMetrics) {
    InflightWriteBufferIndex index(8, "inflight_index_has_entries_test");
    const auto hash_a = BlockFileCache::hash("hash_a");
    const auto hash_b = BlockFileCache::hash("hash_b");
    const auto hash_c = BlockFileCache::hash("hash_c");

    EXPECT_FALSE(index.has_entries_for_hash(hash_a));
    EXPECT_FALSE(index.has_entries_for_hash(hash_b));

    std::vector<size_t> offsets_a;
    std::vector<std::shared_ptr<InflightWriteBufferEntry>> entries_a;
    std::set<size_t> shards_for_a;
    for (size_t i = 0; i < 16; ++i) {
        size_t off = i; // Exercise all low-bit shard choices for a single hash.
        offsets_a.push_back(off);
        shards_for_a.insert(index._shard_index(InflightWriteBufferIndex::Key {hash_a, off}));
        entries_a.push_back(make_entry(off));
        ASSERT_EQ(index.insert_if_absent(hash_a, off, entries_a.back()), nullptr);
    }
    ASSERT_GT(shards_for_a.size(), 1);
    ASSERT_NE(index._shard_index(InflightWriteBufferIndex::Key {hash_a, offsets_a.back()}),
              index._shard_index(InflightWriteBufferIndex::Key {hash_a, 0}));
    auto entry_b = make_entry(0);
    ASSERT_EQ(index.insert_if_absent(hash_b, 0, entry_b), nullptr);

    const uint64_t lookup_before = index._lookup_metric->get_value();
    const uint64_t hit_before = index._hit_metric->get_value();
    const uint64_t miss_before = index._miss_metric->get_value();

    EXPECT_TRUE(index.has_entries_for_hash(hash_a));
    EXPECT_TRUE(index.has_entries_for_hash(hash_b));
    EXPECT_FALSE(index.has_entries_for_hash(hash_c));
    EXPECT_EQ(index._lookup_metric->get_value(), lookup_before);
    EXPECT_EQ(index._hit_metric->get_value(), hit_before);
    EXPECT_EQ(index._miss_metric->get_value(), miss_before);

    for (size_t i = 0; i + 1 < offsets_a.size(); ++i) {
        ASSERT_TRUE(index.remove_if(hash_a, offsets_a[i], entries_a[i]));
        EXPECT_TRUE(index.has_entries_for_hash(hash_a));
    }
    ASSERT_TRUE(index.remove_if(hash_a, offsets_a.back(), entries_a.back()));
    EXPECT_FALSE(index.has_entries_for_hash(hash_a));
    EXPECT_TRUE(index.has_entries_for_hash(hash_b));

    ASSERT_TRUE(index.remove_if(hash_b, 0, entry_b));
    EXPECT_FALSE(index.has_entries_for_hash(hash_b));
    EXPECT_EQ(index.count(), 0);
}

} // namespace
} // namespace doris::io
