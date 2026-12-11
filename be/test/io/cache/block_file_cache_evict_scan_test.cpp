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

// Eviction scans under the cache lock: in-use entries an eviction skips must not be examined
// again by the next reservation, and a scan must stop at file_cache_evict_max_scan_entries.

#include <chrono>
#include <set>
#include <vector>

#include "io/cache/block_file_cache_test_common.h"
#include "io/cache/cache_context.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris::io {

namespace {

constexpr size_t kBlockSize = 10;
constexpr size_t kBlocks = 10;

FileCacheSettings normal_only_settings() {
    FileCacheSettings settings;
    settings.index_queue_elements = 0;
    settings.index_queue_size = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.ttl_queue_size = 0;
    settings.ttl_queue_elements = 0;
    settings.query_queue_size = kBlocks * kBlockSize;
    settings.query_queue_elements = kBlocks + 1;
    settings.max_file_block_size = kBlockSize;
    settings.max_query_cache_size = kBlocks * kBlockSize;
    settings.capacity = kBlocks * kBlockSize;
    return settings;
}

// Five blocks each for the disposable and normal queues; a normal reservation into the full cache
// first tries to take cold disposable blocks.
FileCacheSettings disposable_and_normal_settings() {
    FileCacheSettings settings = normal_only_settings();
    settings.disposable_queue_size = 5 * kBlockSize;
    settings.disposable_queue_elements = 6;
    settings.query_queue_size = 5 * kBlockSize;
    settings.query_queue_elements = 6;
    return settings;
}

// Inserts one block of `hash` at `offset`, downloads it and returns its holder.
FileBlocksHolder insert_block(BlockFileCache& cache, const UInt128Wrapper& hash, size_t offset,
                              FileCacheType type = FileCacheType::NORMAL) {
    CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = type;
    auto holder = cache.get_or_set(hash, offset, kBlockSize, context);
    for (auto& block : holder.file_blocks) {
        if (block->state() == FileBlock::State::EMPTY &&
            block->get_or_set_downloader() == FileBlock::get_caller_id()) {
            std::string data(block->range().size(), '0');
            EXPECT_TRUE(block->append(Slice(data.data(), data.size())).ok());
            EXPECT_TRUE(block->finalize().ok());
        }
    }
    return holder;
}

// Fills the cache: the first `held` blocks of `key` stay held (in use, at the LRU head), the
// rest are released.
std::vector<FileBlocksHolder> fill_with_held_head(BlockFileCache& cache, const UInt128Wrapper& key,
                                                  size_t held) {
    std::vector<FileBlocksHolder> holders;
    for (size_t i = 0; i < kBlocks; ++i) {
        auto holder = insert_block(cache, key, i * kBlockSize);
        if (i < held) {
            holders.push_back(std::move(holder));
        }
    }
    return holders;
}

// Fills the disposable queue with 5 blocks of `disposable_key`, the first `held` of them held, and
// the normal queue with 5 released blocks of `normal_key`; then ages the disposable blocks past
// their queue's hot interval so a time-interval scan may evict them.
std::vector<FileBlocksHolder> fill_disposable_and_normal(BlockFileCache& cache,
                                                         const UInt128Wrapper& disposable_key,
                                                         const UInt128Wrapper& normal_key,
                                                         size_t held) {
    std::vector<FileBlocksHolder> holders;
    for (size_t i = 0; i < 5; ++i) {
        auto holder =
                insert_block(cache, disposable_key, i * kBlockSize, FileCacheType::DISPOSABLE);
        if (i < held) {
            holders.push_back(std::move(holder));
        }
    }
    for (size_t i = 0; i < 5; ++i) {
        insert_block(cache, normal_key, i * kBlockSize);
    }
    std::lock_guard cache_lock(cache._mutex);
    const int64_t now = std::chrono::duration_cast<std::chrono::seconds>(
                                std::chrono::steady_clock::now().time_since_epoch())
                                .count();
    for (auto& [offset, cell] : cache._files.at(disposable_key)) {
        cell.atime = now - 2 * 60 * 60;
    }
    return holders;
}

// Offsets of `hash` that have a cell in the cache. Not get_blocks_by_key(): it marks every block
// it returns as owned by a cached reader, which makes a block held by a test holder releasable.
std::set<size_t> cached_offsets(BlockFileCache& cache, const UInt128Wrapper& hash) {
    std::lock_guard cache_lock(cache._mutex);
    std::set<size_t> offsets;
    if (auto it = cache._files.find(hash); it != cache._files.end()) {
        for (const auto& [offset, cell] : it->second) {
            offsets.insert(offset);
        }
    }
    return offsets;
}

// Counters of one cache, read through the per-cache bvars.
struct EvictScanCounters {
    uint64_t scanned;
    uint64_t rotated;
    uint64_t truncated;
};

EvictScanCounters counters(const BlockFileCache& cache) {
    return {cache._evict_scanned_entries_metrics->get_value(),
            cache._evict_rotated_in_use_metrics->get_value(),
            cache._evict_scan_truncated_metrics->get_value()};
}

int64_t steady_now_seconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
            .count();
}

} // namespace

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_rotates_in_use_entries) {
    config::file_cache_evict_max_scan_entries = 0;
}

TEST_F(BlockFileCacheTest, evict_scan_rotates_in_use_entries) {
    auto base = (caches_dir / "evict_scan_rotate" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_scan_rotate_key");
    auto held = fill_with_held_head(cache, key, /*held=*/5);

    // The first eviction skips the 5 held blocks and evicts block 5.
    auto before = counters(cache);
    auto other1 = insert_block(cache, BlockFileCache::hash("evict_scan_rotate_other1"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 6);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 5);
    auto blocks = cached_offsets(cache, key);
    EXPECT_FALSE(blocks.contains(5 * kBlockSize));
    for (size_t i = 0; i < 5; ++i) {
        EXPECT_TRUE(blocks.contains(i * kBlockSize)) << i;
    }

    // The held blocks were moved behind block 6, so the next eviction examines one entry.
    before = counters(cache);
    auto other2 = insert_block(cache, BlockFileCache::hash("evict_scan_rotate_other2"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 1);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 0);
    EXPECT_FALSE(cached_offsets(cache, key).contains(6 * kBlockSize));
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_stops_at_bound_and_skips_cache) {
    config::file_cache_evict_max_scan_entries = 3;
}

TEST_F(BlockFileCacheTest, evict_scan_stops_at_bound_and_skips_cache) {
    auto base = (caches_dir / "evict_scan_bound" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_scan_bound_key");
    auto held = fill_with_held_head(cache, key, /*held=*/5);

    // The scan stops after held blocks 0-2, so the reservation fails and the block is not cached.
    auto before = counters(cache);
    auto other1 = insert_block(cache, BlockFileCache::hash("evict_scan_bound_other1"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 3);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 1);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 3);
    ASSERT_EQ(other1.file_blocks.size(), 1);
    EXPECT_EQ(other1.file_blocks.front()->state(), FileBlock::State::SKIP_CACHE);
    EXPECT_EQ(cached_offsets(cache, key).size(), kBlocks);

    // Held blocks 0-2 were moved out of the way, so the next scan gets past held blocks 3-4 and
    // evicts block 5 within the bound.
    before = counters(cache);
    auto other2 = insert_block(cache, BlockFileCache::hash("evict_scan_bound_other2"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 3);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 0);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 2);
    ASSERT_EQ(other2.file_blocks.size(), 1);
    EXPECT_EQ(other2.file_blocks.front()->state(), FileBlock::State::DOWNLOADED);
    EXPECT_FALSE(cached_offsets(cache, key).contains(5 * kBlockSize));
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_by_time_rotates_in_use_entries) {
    config::file_cache_evict_max_scan_entries = 0;
}

TEST_F(BlockFileCacheTest, evict_scan_by_time_rotates_in_use_entries) {
    auto base = (caches_dir / "evict_scan_by_time" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, disposable_and_normal_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto disposable_key = BlockFileCache::hash("evict_scan_by_time_disposable");
    auto normal_key = BlockFileCache::hash("evict_scan_by_time_normal");
    auto held = fill_disposable_and_normal(cache, disposable_key, normal_key, /*held=*/3);

    // The time-interval scan of the disposable queue skips the 3 held blocks and evicts block 3.
    const int64_t before_scan = steady_now_seconds();
    auto before = counters(cache);
    auto other1 = insert_block(cache, BlockFileCache::hash("evict_scan_by_time_other1"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 4);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 3);
    auto blocks = cached_offsets(cache, disposable_key);
    EXPECT_FALSE(blocks.contains(3 * kBlockSize));
    EXPECT_EQ(cached_offsets(cache, normal_key).size(), 5);
    {
        // Rotation counts as an access, so the queue stays ordered by access time: the rotated
        // blocks are hot now and sit behind cold block 4.
        std::lock_guard cache_lock(cache._mutex);
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_GE(cache._files.at(disposable_key).at(i * kBlockSize).atime, before_scan) << i;
        }
    }

    // The next eviction examines one entry: cold block 4.
    before = counters(cache);
    auto other2 = insert_block(cache, BlockFileCache::hash("evict_scan_by_time_other2"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 1);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 0);
    blocks = cached_offsets(cache, disposable_key);
    EXPECT_FALSE(blocks.contains(4 * kBlockSize));
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_TRUE(blocks.contains(i * kBlockSize)) << i;
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_by_time_stops_at_bound) {
    config::file_cache_evict_max_scan_entries = 2;
}

TEST_F(BlockFileCacheTest, evict_scan_by_time_stops_at_bound) {
    auto base = (caches_dir / "evict_scan_by_time_bound" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, disposable_and_normal_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto disposable_key = BlockFileCache::hash("evict_scan_by_time_bound_disposable");
    auto normal_key = BlockFileCache::hash("evict_scan_by_time_bound_normal");
    auto held = fill_disposable_and_normal(cache, disposable_key, normal_key, /*held=*/3);

    // The disposable scan uses the reservation's whole budget on held blocks 0-1, so the own-queue
    // scan of the normal queue examines nothing and the reservation fails.
    auto before = counters(cache);
    auto other1 = insert_block(cache, BlockFileCache::hash("evict_scan_by_time_bound_other1"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 2);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 1);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 2);
    ASSERT_EQ(other1.file_blocks.size(), 1);
    EXPECT_EQ(other1.file_blocks.front()->state(), FileBlock::State::SKIP_CACHE);
    EXPECT_EQ(cached_offsets(cache, disposable_key).size(), 5);
    EXPECT_EQ(cached_offsets(cache, normal_key).size(), 5);

    // Held blocks 0-1 moved behind blocks 2-4, so the next scan gets past held block 2 and evicts
    // cold block 3 within the budget.
    before = counters(cache);
    auto other2 = insert_block(cache, BlockFileCache::hash("evict_scan_by_time_bound_other2"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 2);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 0);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 1);
    ASSERT_EQ(other2.file_blocks.size(), 1);
    EXPECT_EQ(other2.file_blocks.front()->state(), FileBlock::State::DOWNLOADED);
    EXPECT_FALSE(cached_offsets(cache, disposable_key).contains(3 * kBlockSize));
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_untouched_or_hot_donor_allows_self_eviction) {
    config::file_cache_evict_max_scan_entries = 3;
}

TEST_F(BlockFileCacheTest, evict_scan_untouched_or_hot_donor_allows_self_eviction) {
    auto settings = disposable_and_normal_settings();
    settings.storage = "memory";
    BlockFileCache cache((caches_dir / "untouched_donor").string(), settings);
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto disposable = BlockFileCache::hash("restored_disposable");
    auto normal = BlockFileCache::hash("normal");
    fill_disposable_and_normal(cache, disposable, normal, /*held=*/0);
    {
        std::lock_guard cache_lock(cache._mutex);
        // Restored blocks have no access time until first touched.
        for (auto& [offset, cell] : cache._files.at(disposable)) {
            cell.atime = 0;
        }
    }

    auto check_reservation = [&](size_t offset) {
        const auto before = counters(cache);
        auto holder = insert_block(cache, BlockFileCache::hash("new_normal"), offset);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        EXPECT_EQ(holder.file_blocks.front()->state(), FileBlock::State::DOWNLOADED);
        EXPECT_EQ(cached_offsets(cache, disposable).size(), 5);
        EXPECT_EQ(counters(cache).scanned - before.scanned, 2);
    };
    check_reservation(0);
    EXPECT_EQ(cached_offsets(cache, normal).size(), 4);

    // A full donor queue of recently touched blocks must also leave room for self-LRU.
    {
        std::lock_guard cache_lock(cache._mutex);
        for (auto& [offset, cell] : cache._files.at(disposable)) {
            cell.update_atime();
        }
    }
    check_reservation(kBlockSize);
    EXPECT_EQ(cached_offsets(cache, normal).size(), 3);
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_succeeds_at_exact_budget) {
    config::file_cache_evict_max_scan_entries = 6;
}

TEST_F(BlockFileCacheTest, evict_scan_succeeds_at_exact_budget) {
    auto base = (caches_dir / "evict_scan_exact_budget" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_scan_exact_budget_key");
    auto held = fill_with_held_head(cache, key, /*held=*/5);

    // The 6th and last entry the budget allows is evictable block 5, which is enough.
    auto before = counters(cache);
    auto other = insert_block(cache, BlockFileCache::hash("evict_scan_exact_budget_other"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 6);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 0);
    ASSERT_EQ(other.file_blocks.size(), 1);
    EXPECT_EQ(other.file_blocks.front()->state(), FileBlock::State::DOWNLOADED);
    EXPECT_FALSE(cached_offsets(cache, key).contains(5 * kBlockSize));
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_evicts_rotated_entries_after_release) {
    config::file_cache_evict_max_scan_entries = 0;
}

TEST_F(BlockFileCacheTest, evict_scan_evicts_rotated_entries_after_release) {
    auto base = (caches_dir / "evict_scan_release" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_scan_release_key");
    auto held = fill_with_held_head(cache, key, /*held=*/5);

    // Rotates held blocks 0-4 behind blocks 6-9 and evicts block 5.
    auto other0 = insert_block(cache, BlockFileCache::hash("evict_scan_release_other0"), 0);
    held.clear();

    // Blocks 6-9 go first, one entry each; then the released block 0 is evicted from where
    // rotation put it, again after examining one entry.
    std::vector<FileBlocksHolder> others;
    for (size_t i = 1; i <= 4; ++i) {
        auto name = "evict_scan_release_other" + std::to_string(i);
        others.push_back(insert_block(cache, BlockFileCache::hash(name), 0));
    }
    EXPECT_EQ(cached_offsets(cache, key), (std::set<size_t> {0, 10, 20, 30, 40}));
    auto before = counters(cache);
    auto other5 = insert_block(cache, BlockFileCache::hash("evict_scan_release_other5"), 0);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 1);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 0);
    EXPECT_FALSE(cached_offsets(cache, key).contains(0));
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_budget_is_per_block_of_a_request) {
    config::file_cache_evict_max_scan_entries = 3;
}

TEST_F(BlockFileCacheTest, evict_scan_budget_is_per_block_of_a_request) {
    auto base = (caches_dir / "evict_scan_multi_block" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_scan_multi_block_key");
    auto held = fill_with_held_head(cache, key, /*held=*/5);

    // One get_or_set over three blocks reserves each block with its own budget: the first runs
    // out on held blocks 0-2 and is not cached, the second gets past held blocks 3-4 and evicts
    // block 5, the third evicts block 6.
    auto before = counters(cache);
    const int64_t reservations_before = cache._evict_scan_entries_per_reserve->count();
    CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = FileCacheType::NORMAL;
    auto holder = cache.get_or_set(BlockFileCache::hash("evict_scan_multi_block_other"), 0,
                                   3 * kBlockSize, context);
    ASSERT_EQ(holder.file_blocks.size(), 3);
    auto it = holder.file_blocks.begin();
    EXPECT_EQ((*it++)->state(), FileBlock::State::SKIP_CACHE);
    EXPECT_EQ((*it++)->state(), FileBlock::State::EMPTY);
    EXPECT_EQ((*it++)->state(), FileBlock::State::EMPTY);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 7);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 1);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 5);
    EXPECT_EQ(cache._evict_scan_entries_per_reserve->count() - reservations_before, 3);
    auto offsets = cached_offsets(cache, key);
    EXPECT_FALSE(offsets.contains(5 * kBlockSize));
    EXPECT_FALSE(offsets.contains(6 * kBlockSize));
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_rotation_replays_into_lru_recorder) {
    config::file_cache_evict_max_scan_entries = 0;
    // The recorder logs queue events only while the LRU dump keeps a tail of records.
    config::file_cache_background_lru_dump_tail_record_num = 1000;
}

TEST_F(BlockFileCacheTest, evict_scan_rotation_replays_into_lru_recorder) {
    auto base = (caches_dir / "evict_scan_recorder" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_scan_recorder_key");
    auto held = fill_with_held_head(cache, key, /*held=*/5);
    auto other = insert_block(cache, BlockFileCache::hash("evict_scan_recorder_other"), 0);

    // The rotation was logged as MOVETOBACK events, so the shadow queue the LRU dump is written
    // from ends up in the same order as the real queue: [6, 7, 8, 9, 0, 1, 2, 3, 4, other].
    while (cache._lru_recorder->replay_queue_event(FileCacheType::NORMAL) > 0) {
    }
    std::string real;
    {
        std::lock_guard cache_lock(cache._mutex);
        real = cache._normal_queue.to_string(cache_lock);
    }
    std::string shadow;
    {
        std::lock_guard log_lock(cache._lru_recorder->_mutex_lru_log);
        shadow = cache._lru_recorder->get_shadow_queue(FileCacheType::NORMAL).to_string(log_lock);
    }
    EXPECT_EQ(shadow, real);
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_scan_query_limit_rotates_in_use_entries) {
    config::file_cache_evict_max_scan_entries = 3;
    config::enable_file_cache_query_limit = true;
}

TEST_F(BlockFileCacheTest, evict_scan_query_limit_rotates_in_use_entries) {
    auto base = (caches_dir / "evict_scan_query_limit" / "").string();
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings());
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    // The query may use the whole cache, so a full cache is also a query at its limit.
    auto query_context_holder = cache.get_query_context_holder(query_id, 100);
    auto insert_for_query = [&](const UInt128Wrapper& hash, size_t offset) {
        CacheContext context;
        ReadStatistics rstats;
        context.stats = &rstats;
        context.cache_type = FileCacheType::NORMAL;
        context.query_id = query_id;
        auto holder = cache.get_or_set(hash, offset, kBlockSize, context);
        for (auto& block : holder.file_blocks) {
            if (block->state() == FileBlock::State::EMPTY &&
                block->get_or_set_downloader() == FileBlock::get_caller_id()) {
                std::string data(block->range().size(), '0');
                EXPECT_TRUE(block->append(Slice(data.data(), data.size())).ok());
                EXPECT_TRUE(block->finalize().ok());
            }
        }
        return holder;
    };

    // Query blocks 0-2 stay held, 3-9 are released.
    auto key = BlockFileCache::hash("evict_scan_query_limit_key");
    std::vector<FileBlocksHolder> held;
    for (size_t i = 0; i < kBlocks; ++i) {
        auto holder = insert_for_query(key, i * kBlockSize);
        if (i < 3) {
            held.push_back(std::move(holder));
        }
    }
    {
        std::lock_guard cache_lock(cache._mutex);
        ASSERT_EQ(query_context_holder->context->get_cache_size(cache_lock), kBlocks * kBlockSize);
    }

    // The query-queue scan spends the budget on held blocks 0-2: not cached.
    auto before = counters(cache);
    auto other1 = insert_for_query(BlockFileCache::hash("evict_scan_query_limit_other1"), 0);
    ASSERT_EQ(other1.file_blocks.size(), 1);
    EXPECT_EQ(other1.file_blocks.front()->state(), FileBlock::State::SKIP_CACHE);
    EXPECT_EQ(counters(cache).scanned - before.scanned, 3);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 1);
    EXPECT_EQ(counters(cache).rotated - before.rotated, 3);

    // Held blocks 0-2 moved to the end of the query queue, so the next miss reaches block 3.
    before = counters(cache);
    auto other2 = insert_for_query(BlockFileCache::hash("evict_scan_query_limit_other2"), 0);
    ASSERT_EQ(other2.file_blocks.size(), 1);
    EXPECT_EQ(other2.file_blocks.front()->state(), FileBlock::State::DOWNLOADED);
    EXPECT_EQ(counters(cache).truncated - before.truncated, 0);
    auto offsets = cached_offsets(cache, key);
    EXPECT_FALSE(offsets.contains(3 * kBlockSize));
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_TRUE(offsets.contains(i * kBlockSize)) << i;
    }
}

} // namespace doris::io
