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

// Storage removal of evicted file cache blocks: it must run outside the cache lock, must never
// delete a block re-created at the same position, and must treat missing files as removed.

#include <atomic>
#include <future>

#include "io/cache/block_file_cache_test_common.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris::io {

// Named after the file: BE unit tests compile in unity batches, where an anonymous namespace is
// shared with the other test files of the directory.
namespace evict_io_test {

constexpr size_t kBlockSize = 10;

std::string evict_io_cache_path(const std::string& name) {
    return (caches_dir / ("evict_io_" + name) / "").string();
}

FileCacheSettings normal_only_settings(size_t capacity, size_t block_size) {
    FileCacheSettings settings;
    settings.index_queue_elements = 0;
    settings.index_queue_size = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.ttl_queue_size = 0;
    settings.ttl_queue_elements = 0;
    settings.query_queue_size = capacity;
    settings.query_queue_elements = capacity / block_size + 1;
    settings.max_file_block_size = block_size;
    settings.max_query_cache_size = capacity;
    settings.capacity = capacity;
    return settings;
}

std::string block_path(const std::string& base, const UInt128Wrapper& hash, size_t offset) {
    auto key_str = hash.to_string();
    return (fs::path(base) / key_str.substr(0, 3) / (key_str + "_0") / std::to_string(offset))
            .string();
}

// A fully initialized key of a NORMAL block without TTL: pending removals copy the whole key.
FileCacheKey normal_key(const UInt128Wrapper& hash, size_t offset) {
    FileCacheKey key {};
    key.hash = hash;
    key.offset = offset;
    key.meta.lru_queue_type = FileCacheType::NORMAL;
    key.meta.expiration_time = 0;
    return key;
}

// Inserts [offset, offset + size) of hash, downloads it with `fill` and releases the holder.
void insert_block(BlockFileCache& cache, const UInt128Wrapper& hash, size_t offset, size_t size,
                  char fill = '0') {
    CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = FileCacheType::NORMAL;
    auto holder = cache.get_or_set(hash, offset, size, context);
    for (auto& block : holder.file_blocks) {
        if (block->state() != FileBlock::State::EMPTY ||
            block->get_or_set_downloader() != FileBlock::get_caller_id()) {
            continue;
        }
        std::string data(block->range().size(), fill);
        ASSERT_TRUE(block->append(Slice(data.data(), data.size())).ok());
        ASSERT_TRUE(block->finalize().ok());
    }
}

// Whether `mutex` stays held for a whole 200 ms window, as it is when the thread calling this
// is parked in a sync point while holding it. The cache's monitor and GC threads take the same
// mutex too, but only briefly, so one failed try_lock would not prove the caller holds it.
// try_lock from the owning thread is undefined, so the probe runs on its own thread.
bool is_held_throughout(std::mutex& mutex) {
    bool acquired = false;
    std::thread probe([&] {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
        while (std::chrono::steady_clock::now() < deadline) {
            if (mutex.try_lock()) {
                mutex.unlock();
                acquired = true;
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    probe.join();
    return !acquired;
}

// Evicts one block and checks that its storage removal runs, with the cache lock not held.
void run_eviction_lock_probe() {
    auto base = evict_io_cache_path("lock_probe");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(3 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key1 = BlockFileCache::hash("evict_io_lock_key1");
    auto key2 = BlockFileCache::hash("evict_io_lock_key2");
    insert_block(cache, key1, 0, 3 * kBlockSize);
    ASSERT_TRUE(fs::exists(block_path(base, key1, 0)));

    std::atomic<int> removes {0};
    std::atomic<int> removes_under_lock {0};
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer disable_sp {[&] { sp->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "BlockFileCache::run_storage_remove",
            [&](auto&& args) {
                auto* key = try_any_cast<FileCacheKey*>(args[0]);
                if (key->hash != key1) {
                    return;
                }
                ++removes;
                if (is_held_throughout(cache._mutex)) {
                    ++removes_under_lock;
                }
            },
            &guard);

    // The cache is full: reserving the new block evicts key1's LRU head synchronously.
    insert_block(cache, key2, 0, kBlockSize);

    EXPECT_EQ(removes.load(), 1);
    EXPECT_EQ(removes_under_lock.load(), 0);
    // The removal still completes on the evicting thread: it is done when get_or_set returns.
    EXPECT_FALSE(fs::exists(block_path(base, key1, 0)));
    EXPECT_TRUE(fs::exists(block_path(base, key1, kBlockSize)));
    EXPECT_EQ(cache._pending_storage_removes.size(), 0U);
}

TEST_F(BlockFileCacheTest, evict_io_storage_remove_runs_after_cache_lock_released) {
    run_eviction_lock_probe();
}

// Negative control for is_held_throughout(), which the lock checks in these tests rely on.
TEST(BlockFileCacheEvictIoProbeTest, lock_probe_detects_held_lock) {
    std::mutex mutex;
    EXPECT_FALSE(is_held_throughout(mutex));
    std::lock_guard lock(mutex);
    EXPECT_TRUE(is_held_throughout(mutex));
}

TEST_F(BlockFileCacheTest, evict_io_remove_if_cached_removes_after_unlock) {
    auto base = evict_io_cache_path("remove_if_cached");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));
    auto key = BlockFileCache::hash("evict_io_remove_if_cached");
    insert_block(cache, key, 0, 3 * kBlockSize);

    std::atomic<int> removes_under_lock {0};
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer disable_sp {[&] { sp->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "BlockFileCache::run_storage_remove",
            [&](auto&&) {
                if (is_held_throughout(cache._mutex)) {
                    ++removes_under_lock;
                }
            },
            &guard);

    cache.remove_if_cached(key);
    EXPECT_EQ(removes_under_lock.load(), 0);
    for (size_t offset = 0; offset < 3 * kBlockSize; offset += kBlockSize) {
        EXPECT_FALSE(fs::exists(block_path(base, key, offset))) << offset;
    }
    auto key_str = key.to_string();
    EXPECT_FALSE(fs::exists(fs::path(base) / key_str.substr(0, 3) / (key_str + "_0")));
}

// While an evicted block's storage removal is stalled, unrelated cache lookups do not wait for
// it: the removal runs after the cache lock is released.
TEST_F(BlockFileCacheTest, evict_io_lookup_proceeds_while_remove_stalls) {
    auto base = evict_io_cache_path("stalled_remove");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(2 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto victim = BlockFileCache::hash("evict_io_stall_victim");
    auto other = BlockFileCache::hash("evict_io_stall_other");
    auto newcomer = BlockFileCache::hash("evict_io_stall_newcomer");
    insert_block(cache, victim, 0, kBlockSize);
    insert_block(cache, other, 0, kBlockSize);

    std::promise<void> remove_entered;
    std::promise<void> release_remove;
    auto release_future = release_remove.get_future().share();
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer disable_sp {[&] { sp->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "BlockFileCache::run_storage_remove",
            [&](auto&& args) {
                auto* key = try_any_cast<FileCacheKey*>(args[0]);
                if (key->hash != victim) {
                    return;
                }
                remove_entered.set_value();
                release_future.wait();
            },
            &guard);

    // Declared before the Defer that releases the evictor, so on a failure path the evictor is
    // released before this future's destructor waits for the lookup.
    std::future<bool> lookup;
    // Inserting into the full cache evicts the victim; its removal then stalls on this thread.
    std::thread evictor([&] { insert_block(cache, newcomer, 0, kBlockSize); });
    Defer join_evictor {[&] {
        release_remove.set_value();
        evictor.join();
    }};
    ASSERT_EQ(remove_entered.get_future().wait_for(std::chrono::seconds(10)),
              std::future_status::ready);

    lookup = std::async(std::launch::async, [&] {
        CacheContext context;
        ReadStatistics rstats;
        context.stats = &rstats;
        context.cache_type = FileCacheType::NORMAL;
        auto holder = cache.get_or_set(other, 0, kBlockSize, context);
        return holder.file_blocks.size() == 1 &&
               holder.file_blocks.front()->state() == FileBlock::State::DOWNLOADED;
    });
    ASSERT_EQ(lookup.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    EXPECT_TRUE(lookup.get());
    EXPECT_FALSE(is_held_throughout(cache._mutex));
}

// A block evicted while its removal is still pending is not brought back by loading the hash's
// blocks from storage (lazy load at startup, async load, LRU restore), which would leave a cached
// block whose file the pending removal then deletes.
TEST_F(BlockFileCacheTest, evict_io_load_skips_block_pending_removal) {
    auto base = evict_io_cache_path("load_pending");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_io_load_pending");
    FileCacheKey pending = normal_key(key, 0);
    cache._pending_storage_removes.mark(pending, cache._storage_sync_remove_latency_us.get());

    CacheContext context;
    context.cache_type = FileCacheType::NORMAL;
    std::lock_guard cache_lock(cache._mutex);
    EXPECT_EQ(cache.add_cell(key, context, 0, kBlockSize, FileBlock::State::DOWNLOADED, cache_lock),
              nullptr);
    EXPECT_FALSE(cache._files.contains(key));
    // Another offset of the same hash, and a new block at the pending position, are added: the
    // new block's downloader drains the pending removal before it writes.
    EXPECT_NE(cache.add_cell(key, context, kBlockSize, kBlockSize, FileBlock::State::DOWNLOADED,
                             cache_lock),
              nullptr);
    EXPECT_NE(cache.add_cell(key, context, 0, kBlockSize, FileBlock::State::EMPTY, cache_lock),
              nullptr);
}

// The startup batch loaders reconcile a record with the cell already cached at its position. The
// record of an evicted block must not resize the block a reader reserved at that position while
// the evicted file is still being removed.
TEST_F(BlockFileCacheTest, evict_io_batch_load_skips_record_pending_removal) {
    auto base = evict_io_cache_path("batch_load_pending");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_io_batch_load_pending");
    CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = FileCacheType::NORMAL;
    auto* storage = dynamic_cast<FSFileCacheStorage*>(cache._storage.get());
    ASSERT_NE(storage, nullptr);
    cache._pending_storage_removes.mark(normal_key(key, 0),
                                        cache._storage_sync_remove_latency_us.get());
    {
        // No cell at the position: the record is not handled here, so the loader still gets to
        // delete a leftover tmp file, and add_cell() drops the evicted block's record.
        SCOPED_CACHE_LOCK(cache._mutex, (&cache));
        EXPECT_FALSE(storage->handle_already_loaded_block(&cache, key, 0, kBlockSize / 2, context,
                                                          cache_lock));
    }

    // The replacement block: reserved and held, not downloaded yet.
    auto holder = cache.get_or_set(key, 0, kBlockSize, context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    auto block = holder.file_blocks.front();
    ASSERT_EQ(block->state(), FileBlock::State::EMPTY);
    {
        SCOPED_CACHE_LOCK(cache._mutex, (&cache));
        // The evicted block was half the size of the block reserved in its place.
        EXPECT_TRUE(storage->handle_already_loaded_block(&cache, key, 0, kBlockSize / 2, context,
                                                         cache_lock));
    }
    EXPECT_EQ(block->range().size(), kBlockSize);
}

// The startup filesystem loader at a position whose removal is pending, in a file that has
// another block cached: the evicted block is not cached again and its block file is left to the
// removal, while a tmp file and a file in an old layout there, which the removal does not delete,
// are deleted. Positions without a pending removal load as usual.
TEST_F(BlockFileCacheTest, evict_io_fs_load_cleans_position_pending_removal) {
    auto base = evict_io_cache_path("fs_load_pending");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    auto settings = normal_only_settings(10 * kBlockSize, kBlockSize);
    settings.index_queue_size = 10 * kBlockSize;
    settings.index_queue_elements = 10;
    BlockFileCache cache(base, settings);
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_io_fs_load_pending");
    insert_block(cache, key, kBlockSize, kBlockSize);
    auto key_dir = fs::path(block_path(base, key, 0)).parent_path();
    auto write_file = [&](const std::string& name) {
        std::ofstream out(key_dir / name);
        out << std::string(kBlockSize, 'x');
    };
    write_file("0");
    write_file("0_idx");
    write_file("0_tmp");
    write_file(std::to_string(2 * kBlockSize) + "_idx");

    auto* storage = dynamic_cast<FSFileCacheStorage*>(cache._storage.get());
    ASSERT_NE(storage, nullptr);
    cache._pending_storage_removes.mark(normal_key(key, 0),
                                        cache._storage_sync_remove_latency_us.get());
    storage->load_cache_info_into_memory_from_fs(&cache);

    EXPECT_TRUE(fs::exists(key_dir / "0"));
    EXPECT_FALSE(fs::exists(key_dir / "0_idx"));
    EXPECT_FALSE(fs::exists(key_dir / "0_tmp"));
    EXPECT_TRUE(fs::exists(key_dir / (std::to_string(2 * kBlockSize) + "_idx")));
    std::lock_guard cache_lock(cache._mutex);
    EXPECT_FALSE(cache._files[key].contains(0));
    EXPECT_TRUE(cache._files[key].contains(kBlockSize));
    EXPECT_TRUE(cache._files[key].contains(2 * kBlockSize));
}

// A synchronous removal whose position another thread (a replacement block's downloader, or GC)
// is already removing waits for that owner, so the file is gone when it returns. Driven through
// remove_if_cached, whose lock scope runs the removal after the cache lock is released.
TEST_F(BlockFileCacheTest, evict_io_sync_remove_waits_for_competing_owner) {
    auto base = evict_io_cache_path("competing_owner");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};
    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto key = BlockFileCache::hash("evict_io_competing_owner");
    insert_block(cache, key, 0, kBlockSize);
    auto path = block_path(base, key, 0);
    ASSERT_TRUE(fs::exists(path));

    // Another thread is mid-removal at (key, 0) and has not unlinked the file yet.
    FileCacheKey other = normal_key(key, 0);
    cache._pending_storage_removes.mark(other, cache._storage_async_remove_latency_us.get());
    PendingStorageRemoves::Removal claimed;
    ASSERT_TRUE(cache._pending_storage_removes.claim(key, 0, &claimed));

    auto sync_remove = std::async(std::launch::async, [&] { cache.remove_if_cached(key); });
    // Runs before the future's destructor on every exit: with the claim still held, that
    // destructor would wait forever for the remover.
    bool owner_finished = false;
    Defer release_owner {[&] {
        if (!owner_finished) {
            cache._pending_storage_removes.finish(key, 0);
        }
    }};
    // remove_if_cached marks the position again and erases the cell in one cache lock hold, and
    // only then waits for the owner. Wait for the cell to go rather than for a fixed time, so a
    // slow thread start cannot reach finish() below before the position was marked again.
    // try_lock, so a remover waiting for the owner under the cache lock fails the assertion
    // instead of blocking this loop.
    bool cell_gone = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!cell_gone && std::chrono::steady_clock::now() < deadline) {
        if (cache._mutex.try_lock()) {
            cell_gone = !cache._files.contains(key);
            cache._mutex.unlock();
        }
        if (!cell_gone) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    ASSERT_TRUE(cell_gone) << "remove_if_cached did not erase the cell with the cache lock free";
    EXPECT_EQ(sync_remove.wait_for(std::chrono::milliseconds(0)), std::future_status::timeout);
    EXPECT_TRUE(fs::exists(path));
    // GC does not wait: it leaves a removal someone else is running.
    cache.run_storage_remove(key, 0, /*wait_for_owner=*/false);

    // The other owner finishes without deleting. remove_if_cached marked the position again while
    // it ran, so the waiting caller claims it and deletes the file itself before returning.
    owner_finished = true;
    EXPECT_TRUE(cache._pending_storage_removes.finish(key, 0));
    ASSERT_EQ(sync_remove.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    EXPECT_FALSE(fs::exists(path));
    EXPECT_FALSE(cache._pending_storage_removes.contains(key, 0));
}

// A block is evicted and its removal stalls; meanwhile the same position is downloaded again.
// The new download must wait for the stale removal, so the new file survives.
TEST_F(BlockFileCacheTest, evict_io_recreated_block_survives_stale_remove) {
    auto base = evict_io_cache_path("recreate");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(2 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    auto victim = BlockFileCache::hash("evict_io_victim");
    auto other = BlockFileCache::hash("evict_io_other");
    auto newcomer = BlockFileCache::hash("evict_io_newcomer");
    insert_block(cache, victim, 0, kBlockSize, 'a');
    insert_block(cache, other, 0, kBlockSize, 'b');

    std::promise<void> remove_entered;
    std::promise<void> release_remove;
    auto release_future = release_remove.get_future().share();
    std::atomic<bool> entered_once {false};
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer disable_sp {[&] { sp->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "BlockFileCache::run_storage_remove",
            [&](auto&& args) {
                auto* key = try_any_cast<FileCacheKey*>(args[0]);
                if (key->hash != victim || entered_once.exchange(true)) {
                    return;
                }
                remove_entered.set_value();
                release_future.wait();
            },
            &guard);

    // Declared before the Defer, so the stalled removal is released before their destructors wait.
    std::future<void> evictor;
    std::future<void> recreator;
    bool released = false;
    auto release = [&] {
        if (!released) {
            released = true;
            release_remove.set_value();
        }
    };
    Defer release_on_exit {[&] { release(); }};

    // Evicts the victim; its storage removal blocks in the sync point after the lock is released.
    evictor = std::async(std::launch::async, [&] {
        SCOPED_INIT_THREAD_CONTEXT();
        insert_block(cache, newcomer, 0, kBlockSize, 'c');
    });
    ASSERT_EQ(remove_entered.get_future().wait_for(std::chrono::seconds(10)),
              std::future_status::ready);

    // Download the victim position again while the stale removal is in flight.
    std::atomic<bool> recreated {false};
    recreator = std::async(std::launch::async, [&] {
        SCOPED_INIT_THREAD_CONTEXT();
        insert_block(cache, victim, 0, kBlockSize, 'd');
        recreated = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(recreated.load()) << "the new download must wait for the stale removal";

    release();
    evictor.get();
    recreator.get();
    ASSERT_TRUE(recreated.load());

    auto path = block_path(base, victim, 0);
    ASSERT_TRUE(fs::exists(path));
    std::ifstream in(path);
    std::string content((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    EXPECT_EQ(content, std::string(kBlockSize, 'd'));
    EXPECT_EQ(cache._pending_storage_removes.size(), 0U);
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_io_queued_remove_drained_by_new_download) {
    // Keep the background GC thread from draining the queue during the test.
    config::file_cache_background_gc_interval_ms = 3600 * 1000;
}

// A removal that is queued but not yet claimed is run by the downloader of the replacement
// block before it writes, so the queued item later finds nothing to do.
TEST_F(BlockFileCacheTest, evict_io_queued_remove_drained_by_new_download) {
    auto base = evict_io_cache_path("queued");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));
    auto key = BlockFileCache::hash("evict_io_queued");
    insert_block(cache, key, 0, kBlockSize, 'a');

    cache.remove_if_cached_async(key);
    ASSERT_TRUE(cache._pending_storage_removes.contains(key, 0));
    ASSERT_TRUE(fs::exists(block_path(base, key, 0)));

    insert_block(cache, key, 0, kBlockSize, 'b');
    EXPECT_FALSE(cache._pending_storage_removes.contains(key, 0));

    // The queued item no longer owns the position.
    FileCacheKey queued;
    ASSERT_TRUE(cache._recycle_keys.try_dequeue(queued));
    cache.run_storage_remove(queued.hash, queued.offset, /*wait_for_owner=*/false);
    auto path = block_path(base, key, 0);
    ASSERT_TRUE(fs::exists(path));
    std::ifstream in(path);
    std::string content((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    EXPECT_EQ(content, std::string(kBlockSize, 'b'));
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_io_drained_remove_records_latency) {
    // Keep the background GC thread from draining the queue during the test.
    config::file_cache_background_gc_interval_ms = 3600 * 1000;
}

// A pending removal run by a replacement block's downloader still records its latency, into the
// recorder of the path that marked it: an async removal drained before GC reaches it is sampled
// by the async recorder exactly once, and GC later skips the key without a second sample.
TEST_F(BlockFileCacheTest, evict_io_drained_remove_records_latency) {
    auto base = evict_io_cache_path("drain_latency");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));
    auto key = BlockFileCache::hash("evict_io_drain_latency");
    insert_block(cache, key, 0, kBlockSize);
    auto path = block_path(base, key, 0);
    ASSERT_TRUE(fs::exists(path));

    const int64_t async_before = cache._storage_async_remove_latency_us->count();
    const int64_t sync_before = cache._storage_sync_remove_latency_us->count();
    cache.remove_if_cached_async(key);
    ASSERT_TRUE(cache._pending_storage_removes.contains(key, 0));

    cache.drain_pending_storage_remove(key, 0);
    EXPECT_FALSE(cache._pending_storage_removes.contains(key, 0));
    EXPECT_FALSE(fs::exists(path));
    EXPECT_EQ(cache._storage_async_remove_latency_us->count(), async_before + 1);

    FileCacheKey queued;
    ASSERT_TRUE(cache._recycle_keys.try_dequeue(queued));
    cache.run_storage_remove(queued.hash, queued.offset, /*wait_for_owner=*/false);
    EXPECT_EQ(cache._storage_async_remove_latency_us->count(), async_before + 1);
    EXPECT_EQ(cache._storage_sync_remove_latency_us->count(), sync_before);
}

// Many threads reserve, evict and re-insert a small set of hot positions. Every block the cache
// believes is downloaded must still have its file once all removals have drained.
TEST_F(BlockFileCacheTest, evict_io_concurrent_reserve_evict_reinsert) {
    auto base = evict_io_cache_path("concurrent");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    constexpr size_t kBlocksInCache = 8;
    BlockFileCache cache(base, normal_only_settings(kBlocksInCache * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    constexpr int kThreads = 16;
    constexpr int kIterations = 400;
    constexpr int kKeys = 6;
    constexpr int kOffsets = 4;
    std::vector<UInt128Wrapper> keys;
    for (int i = 0; i < kKeys; ++i) {
        keys.push_back(BlockFileCache::hash("evict_io_concurrent_" + std::to_string(i)));
    }
    // Reads populate the process-wide FDCache; later tests assert on its size.
    Defer clear_fd_cache {[&] {
        for (const auto& hash : keys) {
            for (int o = 0; o < kOffsets; ++o) {
                FDCache::instance()->remove_file_reader(std::make_pair(hash, o * kBlockSize));
            }
        }
    }};
    std::atomic<int> read_failures {0};
    // A block the cache admitted (EMPTY, not SKIP_CACHE) must be writable: a failure here means
    // a removal broke the writer, e.g. by removing its directory.
    std::atomic<int> write_failures {0};
    std::atomic<int> writes {0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            SCOPED_INIT_THREAD_CONTEXT();
            std::mt19937 rng(t);
            for (int i = 0; i < kIterations; ++i) {
                const auto& hash = keys[rng() % kKeys];
                size_t offset = (rng() % kOffsets) * kBlockSize;
                CacheContext context;
                ReadStatistics rstats;
                context.stats = &rstats;
                context.cache_type = FileCacheType::NORMAL;
                auto holder = cache.get_or_set(hash, offset, kBlockSize, context);
                for (auto& block : holder.file_blocks) {
                    if (block->state() == FileBlock::State::EMPTY &&
                        block->get_or_set_downloader() == FileBlock::get_caller_id()) {
                        std::string data(block->range().size(), 'x');
                        if (!block->append(Slice(data.data(), data.size())).ok() ||
                            !block->finalize().ok()) {
                            ++write_failures;
                            continue;
                        }
                        ++writes;
                    }
                    if (block->state() == FileBlock::State::DOWNLOADED) {
                        std::string buf(block->range().size(), '\0');
                        if (!block->read(Slice(buf.data(), buf.size()), 0).ok() ||
                            buf != std::string(buf.size(), 'x')) {
                            ++read_failures;
                        }
                    }
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(read_failures.load(), 0);
    EXPECT_EQ(write_failures.load(), 0);
    // The cache holds 8 blocks for 24 positions, so the run must have evicted and rewritten.
    EXPECT_GT(writes.load(), static_cast<int>(kBlocksInCache));

    // Drain whatever the background GC has not reached yet.
    FileCacheKey queued;
    while (cache._recycle_keys.try_dequeue(queued)) {
        cache.run_storage_remove(queued.hash, queued.offset, /*wait_for_owner=*/false);
    }
    EXPECT_EQ(cache._pending_storage_removes.size(), 0U);

    std::lock_guard lock(cache._mutex);
    size_t downloaded = 0;
    for (const auto& [hash, cells] : cache._files) {
        for (const auto& [offset, cell] : cells) {
            if (cell.file_block->state_unsafe() == FileBlock::State::DOWNLOADED) {
                ++downloaded;
                EXPECT_TRUE(fs::exists(block_path(base, hash, offset)))
                        << hash.to_string() << " " << offset;
            }
        }
    }
    EXPECT_GT(downloaded, 0U);
}

DORIS_TEST_CONFIG(BlockFileCacheTest, evict_io_throwing_storage_remove_is_contained) {
    // Keep the background GC thread from draining the queue during the test.
    config::file_cache_background_gc_interval_ms = 3600 * 1000;
}

// A storage removal that throws is a failed removal: it neither escapes the lock scope's
// destructor (which would terminate) nor leaves its position claimed forever.
TEST_F(BlockFileCacheTest, evict_io_throwing_storage_remove_is_contained) {
    auto base = evict_io_cache_path("throwing_remove");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));
    auto sync_key = BlockFileCache::hash("evict_io_throw_sync");
    auto async_key = BlockFileCache::hash("evict_io_throw_async");
    insert_block(cache, sync_key, 0, kBlockSize);
    insert_block(cache, async_key, 0, kBlockSize);

    std::atomic<int> throws {0};
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer disable_sp {[&] { sp->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "FSFileCacheStorage::remove",
            [&](auto&& args) {
                const auto* key = try_any_cast<const FileCacheKey*>(args[0]);
                if (key->hash != sync_key && key->hash != async_key) {
                    return;
                }
                ++throws;
                throw std::runtime_error("injected storage remove exception");
            },
            &guard);

    // Synchronous removal: runs in the destructor of remove_if_cached's lock scope.
    cache.remove_if_cached(sync_key);
    EXPECT_EQ(throws.load(), 1);
    EXPECT_FALSE(cache._pending_storage_removes.contains(sync_key, 0));

    // Queued removal run by a replacement block's downloader: the claim is still finished.
    cache.remove_if_cached_async(async_key);
    ASSERT_TRUE(cache._pending_storage_removes.contains(async_key, 0));
    cache.drain_pending_storage_remove(async_key, 0);
    EXPECT_EQ(throws.load(), 2);
    EXPECT_FALSE(cache._pending_storage_removes.contains(async_key, 0));
}

TEST_F(BlockFileCacheTest, evict_io_remove_missing_file_is_ok) {
    auto base = evict_io_cache_path("missing");
    fs::remove_all(base);
    fs::create_directories(base);
    Defer cleanup {[&] { fs::remove_all(base); }};

    BlockFileCache cache(base, normal_only_settings(10 * kBlockSize, kBlockSize));
    ASSERT_TRUE(cache.initialize());
    ASSERT_TRUE(wait_until_cache_ready(cache));

    // Never written: neither the file nor its directory exists.
    FileCacheKey key = normal_key(BlockFileCache::hash("evict_io_never_written"), 0);
    EXPECT_TRUE(cache._storage->remove(key).ok());

    // Written, then the file disappears behind the cache's back before eviction.
    auto hash = BlockFileCache::hash("evict_io_vanished");
    insert_block(cache, hash, 0, 2 * kBlockSize);
    ASSERT_TRUE(fs::remove(block_path(base, hash, 0)));
    cache.remove_if_cached(hash);
    EXPECT_FALSE(fs::exists(block_path(base, hash, kBlockSize)));
    EXPECT_EQ(cache._pending_storage_removes.size(), 0U);
    EXPECT_EQ(cache.get_used_cache_size(FileCacheType::NORMAL), 0U);

    // Removing it again finds nothing and still succeeds.
    key.hash = hash;
    EXPECT_TRUE(cache._storage->remove(key).ok());
    key.offset = kBlockSize;
    EXPECT_TRUE(cache._storage->remove(key).ok());
}

TEST(PendingStorageRemovesTest, mark_claim_finish) {
    PendingStorageRemoves pending;
    FileCacheKey key = normal_key(BlockFileCache::hash("pending"), 42);
    bvar::LatencyRecorder recorder;
    PendingStorageRemoves::Removal claimed;

    EXPECT_FALSE(pending.claim(key.hash, key.offset, &claimed));
    pending.mark(key, &recorder);
    EXPECT_TRUE(pending.contains(key.hash, key.offset));
    ASSERT_TRUE(pending.claim(key.hash, key.offset, &claimed));
    EXPECT_EQ(claimed.key.offset, 42U);
    EXPECT_EQ(claimed.latency_us, &recorder);
    // A running removal cannot be claimed twice.
    EXPECT_FALSE(pending.claim(key.hash, key.offset, &claimed));
    EXPECT_FALSE(pending.finish(key.hash, key.offset));
    EXPECT_EQ(pending.size(), 0U);

    // Marked again while running: finish hands the removal back to the caller.
    pending.mark(key, &recorder);
    ASSERT_TRUE(pending.claim(key.hash, key.offset, &claimed));
    pending.mark(key, &recorder);
    EXPECT_TRUE(pending.finish(key.hash, key.offset));
    ASSERT_TRUE(pending.claim(key.hash, key.offset, &claimed));
    EXPECT_FALSE(pending.finish(key.hash, key.offset));
    EXPECT_EQ(pending.size(), 0U);
}

TEST(PendingStorageRemovesTest, wait_and_claim_waits_for_running_remove) {
    PendingStorageRemoves pending;
    FileCacheKey key = normal_key(BlockFileCache::hash("pending_wait"), 0);
    bvar::LatencyRecorder recorder;
    PendingStorageRemoves::Removal claimed;
    pending.mark(key, &recorder);
    ASSERT_TRUE(pending.claim(key.hash, key.offset, &claimed));

    std::atomic<bool> returned {false};
    bool waiter_claimed = true;
    std::thread waiter([&] {
        PendingStorageRemoves::Removal k;
        waiter_claimed = pending.wait_and_claim(key.hash, key.offset, &k);
        returned = true;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_FALSE(returned.load());
    EXPECT_FALSE(pending.finish(key.hash, key.offset));
    waiter.join();
    EXPECT_TRUE(returned.load());
    // The running removal finished the job; nothing is left to claim.
    EXPECT_FALSE(waiter_claimed);
}

} // namespace evict_io_test

} // namespace doris::io
