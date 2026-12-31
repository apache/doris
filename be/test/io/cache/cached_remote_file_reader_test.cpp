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

#include <unistd.h>

#include <algorithm>
#include <array>
#if defined(__linux__)
#include <dlfcn.h>
#include <fcntl.h>
#include <sys/uio.h>
#endif

#include <cerrno>
#include <chrono>
#include <cstring>
#include <future>
#include <iostream>
#include <thread>

#include "block_file_cache_test_common.h"
#include "cloud/config.h"
#include "io/cache/async_cache_write_manager_metrics.h"
#include "io/cache/file_cache_io_adaptor.h"
#include "io/cache/inflight_write_buffer_index.h"
#include "io/cache/partial_block_writeback_manager.h"
#include "io/cache/range_cache_writeback.h"
#include "io/cache/remote_scan_cache_write_limiter.h"
#include "io/file_factory.h"
#include "io/fs/hdfs_file_reader.h"
#include "io/fs/local_file_reader.h"
#include "io/fs/read_ahead_io_resources.h"
#include "io/fs/read_ahead_metrics.h"
#include "io/fs/read_io_trace_test_util.h"
#include "runtime/query_context.h"
#include "storage/iterators.h"
#include "testutil/mock/mock_query_context.h"
#include "util/time.h"

namespace doris::io {
namespace {

FileCacheSettings async_reader_cache_settings() {
    FileCacheSettings settings;
    settings.query_queue_size = 8_mb;
    settings.query_queue_elements = 16;
    settings.index_queue_size = 2_mb;
    settings.index_queue_elements = 4;
    settings.disposable_queue_size = 2_mb;
    settings.disposable_queue_elements = 4;
    settings.capacity = 16_mb;
    settings.max_file_block_size = 1_mb;
    settings.max_query_cache_size = 0;
    return settings;
}

void reset_async_reader_cache_factory() {
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

class CountingFileReader final : public FileReader {
public:
    explicit CountingFileReader(FileReaderSPtr delegate) : _delegate(std::move(delegate)) {}

    Status close() override { return _delegate->close(); }
    const Path& path() const override { return _delegate->path(); }
    size_t size() const override { return _delegate->size(); }
    bool closed() const override { return _delegate->closed(); }
    int64_t mtime() const override { return _delegate->mtime(); }

    int64_t delay_us = 0;
    bool fail_reads = false;
    bool cancel_reads = false;
    size_t short_read_size = 0;
    size_t read_count() const { return _read_count; }
    size_t last_offset() const { return _last_offset; }
    size_t last_size() const { return _last_size; }
    const std::vector<std::pair<size_t, size_t>>& read_ranges() const { return _read_ranges; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const IOContext* io_ctx) override {
        ++_read_count;
        _last_offset = offset;
        _last_size = result.size;
        _read_ranges.emplace_back(offset, result.size);
        if (delay_us > 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(delay_us));
        }
        if (cancel_reads) {
            return Status::Cancelled("Injected remote cancellation");
        }
        if (fail_reads) {
            return Status::IOError("Injected remote read failure");
        }
        if (short_read_size != 0) {
            result = Slice(result.data, std::min(result.size, short_read_size));
        }
        return _delegate->read_at(offset, result, bytes_read, io_ctx);
    }

private:
    FileReaderSPtr _delegate;
    size_t _read_count {0};
    size_t _last_offset {0};
    size_t _last_size {0};
    std::vector<std::pair<size_t, size_t>> _read_ranges;
};

// Provides isolated cache paths with phase-one async-read settings for concise end-to-end
// reader tests. Every test gets a fresh FileCacheFactory entry and restores global knobs afterward.
class AsyncCachedRemoteFileReaderTest : public BlockFileCacheTest {
protected:
    void SetUp() override {
        _old_enable_async = config::enable_async_file_cache_write;
        _old_enable_inflight = config::enable_async_file_cache_write_inflight_write_buffer_index;
        _old_enable_direct = config::enable_read_cache_file_directly;
        _old_enable_peer = config::enable_cache_read_from_peer;
        _old_block_size = config::file_cache_each_block_size;
        _old_wait_timeout_ms = config::block_cache_wait_timeout_ms;

        config::enable_async_file_cache_write = true;
        config::enable_async_file_cache_write_inflight_write_buffer_index = true;
        config::enable_read_cache_file_directly = false;
        config::enable_cache_read_from_peer = false;
        config::file_cache_each_block_size = 1_mb;
    }

    void TearDown() override {
        reset_async_reader_cache_factory();
        // Stop every cache's background workers before removing any path used by this test.
        for (const auto& path : _cache_paths) {
            std::error_code error;
            fs::remove_all(path, error);
        }
        config::enable_async_file_cache_write = _old_enable_async;
        config::enable_async_file_cache_write_inflight_write_buffer_index = _old_enable_inflight;
        config::enable_read_cache_file_directly = _old_enable_direct;
        config::enable_cache_read_from_peer = _old_enable_peer;
        config::file_cache_each_block_size = _old_block_size;
        config::block_cache_wait_timeout_ms = _old_wait_timeout_ms;
    }

    // Create, initialize and select a cache path used by the current test.
    void create_cache(std::string_view name,
                      const FileCacheSettings& settings = async_reader_cache_settings()) {
        _cache_path = caches_dir / name;
        _cache_paths.push_back(_cache_path);
        std::error_code error;
        fs::remove_all(_cache_path, error);
        fs::create_directories(_cache_path);
        ASSERT_TRUE(FileCacheFactory::instance()
                            ->create_file_cache(_cache_path.string(), settings)
                            .ok());
        _cache = FileCacheFactory::instance()->_path_to_cache[_cache_path.string()];
        ASSERT_NE(_cache, nullptr);
        wait_until_cache_ready(*_cache);
    }

    // Open the deterministic 10MB fixture file used as the remote source in cache tests.
    FileReaderSPtr open_remote_file() {
        FileReaderSPtr reader;
        EXPECT_TRUE(global_local_filesystem()->open_file(tmp_file, &reader).ok());
        return reader;
    }

    // Wrap a supplied remote source with the normal file-block-cache reader options.
    std::shared_ptr<CachedRemoteFileReader> create_reader(FileReaderSPtr remote_reader) {
        FileReaderOptions options;
        options.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
        options.is_doris_table = true;
        options.tablet_id = 10086;
        return std::make_shared<CachedRemoteFileReader>(std::move(remote_reader), options);
    }

    // Wait until accepted writes and their inflight payload entries have both been finalized.
    void wait_for_async_writes() {
        ASSERT_NE(_cache, nullptr);
        for (int attempt = 0;
             attempt < 5000 && (_cache->async_write_manager()->pending_count() != 0 ||
                                _cache->inflight_write_buffer_index()->count() != 0 ||
                                _cache->inflight_write_buffer_index()->buffer_bytes() != 0);
             ++attempt) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(_cache->async_write_manager()->pending_count(), 0);
        EXPECT_EQ(_cache->inflight_write_buffer_index()->count(), 0);
        EXPECT_EQ(_cache->inflight_write_buffer_index()->buffer_bytes(), 0);
    }

    BlockFileCache* cache() const { return _cache; }

private:
    fs::path _cache_path;
    std::vector<fs::path> _cache_paths;
    BlockFileCache* _cache = nullptr;
    bool _old_enable_async = false;
    bool _old_enable_inflight = false;
    bool _old_enable_direct = false;
    bool _old_enable_peer = false;
    int64_t _old_block_size = 0;
    int64_t _old_wait_timeout_ms = 0;
};

} // namespace

TEST_F(AsyncCachedRemoteFileReaderTest, sync_write_path_preserves_tablet_id) {
    create_cache("cached_remote_reader_sync_write_tablet_id");
    auto reader = create_reader(open_remote_file());

    std::string result(64_kb, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    context.is_warmup = true;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result, std::string(result.size(), '0'));

    const auto blocks = cache()->get_blocks_by_key(reader->_cache_hash);
    ASSERT_EQ(blocks.size(), 1);
    EXPECT_EQ(blocks.begin()->second->tablet_id(), 10086);
}

TEST_F(AsyncCachedRemoteFileReaderTest, metadata_lookup_preserves_direct_reader_ownership) {
    create_cache("direct_reader_ownership");
    // Seed the cache before enabling the genuine persistent direct reader.
    auto seed = create_reader(open_remote_file());
    const auto hash = seed->_cache_hash;
    IOContext ctx;
    ctx.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    std::string buffer(4096, '\0');
    size_t count = 0;
    ASSERT_TRUE(seed->read_at(0, Slice(buffer), &count, &ctx).ok());
    seed.reset();

    config::enable_read_cache_file_directly = true;
    auto reader = create_reader(open_remote_file());
    const auto paths = FileCacheFactory::instance()->get_cache_file_by_path(hash);
    ASSERT_EQ(paths.size(), 1);
    ASSERT_TRUE(fs::exists(paths[0]));

    // The direct reader's persistent reference does not count as an active read.
    // A metadata lookup must not clear its genuine ownership marker.
    const auto summary = cache()->clear_file_cache_sync();
    EXPECT_NE(summary.find("num_cells_to_delete=1"), std::string::npos);
    EXPECT_FALSE(fs::exists(paths[0]));
}

TEST_F(AsyncCachedRemoteFileReaderTest, external_reader_normalizes_tablet_id_for_cache_writes) {
    create_cache("cached_external_reader_tablet_id");
    FileReaderOptions options;
    options.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    auto reader = std::make_shared<CachedRemoteFileReader>(open_remote_file(), options);

    std::string result(64_kb, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    context.is_warmup = true;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(bytes_read, result.size());

    context.is_warmup = false;
    bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(1_mb, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(bytes_read, result.size());
    wait_for_async_writes();

    const auto blocks = cache()->get_blocks_by_key(reader->_cache_hash);
    ASSERT_EQ(blocks.size(), 2);
    for (const auto& [offset, block] : blocks) {
        EXPECT_EQ(block->tablet_id(), 0) << "offset=" << offset;
    }
}

TEST_F(AsyncCachedRemoteFileReaderTest, preallocated_cache_block_can_cover_the_short_file_tail) {
    create_cache("cached_remote_reader_async_preallocated_file_tail");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);
    ASSERT_EQ(reader->size(), 10_mb + 1);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    const size_t file_tail_offset = reader->size() - 1;
    auto holder = cache()->get_or_set(reader->_cache_hash, file_tail_offset, 1_mb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& preallocated_tail = holder.file_blocks.front();
    ASSERT_EQ(preallocated_tail->range().left, file_tail_offset);
    ASSERT_EQ(preallocated_tail->range().right, file_tail_offset + 1_mb - 1);
    const uint64_t baseline_submitted_payload_bytes =
            cache()->async_write_manager()->_metrics->snapshot().submitted_bytes;

    std::string result(1, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(reader->read_at(file_tail_offset, Slice(result.data(), result.size()), &bytes_read,
                                &context)
                        .ok());
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result, "0");
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(counting_reader->last_offset(), 9_mb);
    EXPECT_EQ(counting_reader->last_size(), 1_mb + 1);
    EXPECT_EQ(stats.probe_miss, 2);
    EXPECT_EQ(stats.async_cache_write_submitted, 2);
    wait_for_async_writes();
    EXPECT_EQ(cache()->async_write_manager()->_task_buffer_size, 1_mb);
    EXPECT_EQ(cache()->async_write_manager()->_metrics->snapshot().submitted_bytes -
                      baseline_submitted_payload_bytes,
              2_mb);
    EXPECT_EQ(preallocated_tail->state(), FileBlock::State::DOWNLOADED);
    EXPECT_EQ(preallocated_tail->range().left, file_tail_offset);
    EXPECT_EQ(preallocated_tail->range().right, file_tail_offset);

    std::string cached_result(1, '\0');
    FileCacheStatistics cached_stats;
    IOContext cached_context;
    cached_context.file_cache_stats = &cached_stats;
    bytes_read = 0;
    ASSERT_TRUE(reader->read_at(file_tail_offset, Slice(cached_result.data(), cached_result.size()),
                                &bytes_read, &cached_context)
                        .ok());
    EXPECT_EQ(bytes_read, cached_result.size());
    EXPECT_EQ(cached_result, "0");
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(cached_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(cached_stats.probe_downloaded_hit, 2);
    EXPECT_EQ(cached_stats.probe_miss, 0);
    EXPECT_EQ(cached_stats.async_cache_write_submitted, 0);
}

TEST_F(AsyncCachedRemoteFileReaderTest, builds_consumed_range_writeback_context) {
    create_cache("cached_remote_reader_range_writeback_context");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);
    std::unique_ptr<PartialBlockWritebackManager> partial_manager;
    ASSERT_TRUE(PartialBlockWritebackManager::create(
                        {.block_size = 1_mb,
                         .worker_count = 1,
                         .max_pending_bytes = 2_mb,
                         .hole_fill_coalesce = {.max_gap_bytes = 32_kb,
                                                .max_range_bytes = 1_mb,
                                                .max_read_amplification_ratio = 2.0}},
                        &partial_manager)
                        .ok());
    TUniqueId query_id;
    query_id.hi = 123;
    query_id.lo = 456;
    IOContext io_context;
    io_context.query_id = &query_id;
    io_context.expiration_time = 789;
    io_context.is_warmup = true;

    auto writeback = reader->make_range_cache_writeback(io_context, partial_manager.get());

    ASSERT_NE(writeback, nullptr);
    EXPECT_EQ(writeback->_options.write_manager, cache()->async_write_manager());
    EXPECT_EQ(writeback->_options.partial_block_manager, partial_manager.get());
    EXPECT_EQ(writeback->_options.inflight_index, cache()->inflight_write_buffer_index());
    EXPECT_EQ(writeback->_options.source_reader, counting_reader);
    EXPECT_EQ(writeback->_options.cache_hash, reader->_cache_hash);
    EXPECT_EQ(writeback->_options.file_size, reader->size());
    EXPECT_EQ(writeback->_options.block_size, 1_mb);
    EXPECT_EQ(writeback->_options.admission_ctx.query_id, query_id);
    EXPECT_EQ(writeback->_options.admission_ctx.cache_type, FileCacheType::TTL);
    EXPECT_EQ(writeback->_options.admission_ctx.expiration_time, 789);
    EXPECT_EQ(writeback->_options.admission_ctx.tablet_id, 10086);
    EXPECT_TRUE(writeback->_options.admission_ctx.is_warmup);
    ASSERT_NE(writeback->_options.io_context.query_id, nullptr);
    EXPECT_EQ(*writeback->_options.io_context.query_id, query_id);
    EXPECT_NE(writeback->_options.io_context.io_context.query_id, &query_id);
    EXPECT_EQ(writeback->_options.io_context.io_context.cache_write_mode_override,
              CacheWriteMode::NO_WRITE);
}

TEST_F(AsyncCachedRemoteFileReaderTest, delayed_hole_fill_keeps_cached_reader_open) {
    create_cache("delayed_hole_fill_reader_lifetime");
    auto source = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(source);
    const auto hash = reader->_cache_hash;
    std::weak_ptr<CachedRemoteFileReader> weak_reader = reader;
    std::unique_ptr<PartialBlockWritebackManager> partial_manager;
    ASSERT_TRUE(PartialBlockWritebackManager::create(
                        {.block_size = 1_mb,
                         .worker_count = 1,
                         .merge_delay_ms = 60000,
                         .max_pending_bytes = 2_mb,
                         .hole_fill_coalesce = {.max_gap_bytes = 32_kb,
                                                .max_range_bytes = 1_mb,
                                                .max_read_amplification_ratio = 1.0}},
                        &partial_manager)
                        .ok());
    auto writeback = reader->make_range_cache_writeback(IOContext {}, partial_manager.get());
    auto epoch = writeback->capture_write_epoch();
    ASSERT_TRUE(epoch.has_value());
    std::string fragment(16, '0');
    static_cast<void>(writeback->submit_consumed_range({.offset = 0, .size = fragment.size()},
                                                       Slice(fragment), *epoch));
    ASSERT_EQ(partial_manager->queued_count(), 1);

    writeback.reset();
    reader.reset();
    ASSERT_FALSE(weak_reader.expired());
    ASSERT_FALSE(source->closed());

    partial_manager->set_merge_delay_ms(0);
    for (int attempt = 0; attempt < 5000 && !source->closed(); ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(weak_reader.expired());
    wait_for_async_writes();
    EXPECT_TRUE(source->closed());
    ReadStatistics stats;
    CacheContext context;
    context.stats = &stats;
    FileBlocks blocks;
    bool covered = false;
    ASSERT_TRUE(cache()->get_downloaded_blocks_if_fully_covered(hash, 0, 1_mb, context, &blocks,
                                                                &covered)
                        .ok());
    ASSERT_TRUE(covered);
    ASSERT_EQ(blocks.size(), 1);
    std::string data(1_mb, '\0');
    ASSERT_TRUE(blocks.front()->read(Slice(data), 0).ok());
    EXPECT_EQ(data, std::string(1_mb, '0'));
}

TEST_F(AsyncCachedRemoteFileReaderTest, read_ahead_requires_async_cache_writes) {
    const auto old_deploy_mode = config::deploy_mode;
    Defer restore {[&]() { config::deploy_mode = old_deploy_mode; }};
    config::deploy_mode = "cloud";
    config::enable_async_file_cache_write = false;
    create_cache("read_ahead_requires_async_cache_writes");
    ASSERT_FALSE(cache()->async_write_manager()->accepting());
    auto query_options = create_fake_query_options();
    query_options.__set_enable_query_read_ahead(true);
    auto query = MockQueryContext::create(TUniqueId {}, ExecEnv::GetInstance(), query_options);
    EXPECT_EQ(query->io_context().query_read_ahead, nullptr);

    auto source = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(source);
    std::string data(16, '\0');
    size_t bytes_read = 0;
    ASSERT_TRUE(reader->read_at(1024, Slice(data), &bytes_read).ok());
    EXPECT_EQ(data, std::string(16, '0'));
    ASSERT_EQ(source->read_count(), 1);
    ASSERT_TRUE(reader->read_at(1024, Slice(data), &bytes_read).ok());
    EXPECT_EQ(source->read_count(), 1);

    config::enable_async_file_cache_write = true;
}

TEST_F(AsyncCachedRemoteFileReaderTest, cached_read_ahead_does_not_submit_writeback) {
    create_cache("cached_read_ahead_no_writeback");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);
    std::string data(16, '\0');
    size_t bytes_read = 0;
    ASSERT_TRUE(reader->read_at(1024, Slice(data), &bytes_read).ok());
    wait_for_async_writes();
    const auto remote_reads = counting_reader->read_count();

    auto* env = ExecEnv::GetInstance();
    const auto old_deploy_mode = config::deploy_mode;
    auto old_scheduler = std::move(env->_file_range_read_scheduler);
    auto old_partial_manager = std::move(env->_partial_block_writeback_manager);
    std::unique_ptr<ThreadPool> executor;
    Defer restore {[&]() {
        env->_file_range_read_scheduler = std::move(old_scheduler);
        env->_partial_block_writeback_manager = std::move(old_partial_manager);
        config::deploy_mode = old_deploy_mode;
    }};
    config::deploy_mode = "cloud";
    ASSERT_TRUE(ThreadPoolBuilder("CachedReadAheadTest").set_max_threads(1).build(&executor).ok());
    ASSERT_TRUE(
            FileRangeReadScheduler::create({.max_bytes_per_query = 1_mb, .max_bytes_per_be = 1_mb},
                                           executor.get(), &env->_file_range_read_scheduler)
                    .ok());
    ASSERT_TRUE(PartialBlockWritebackManager::create(
                        {.block_size = 1_mb,
                         .worker_count = 1,
                         .max_pending_bytes = 2_mb,
                         .hole_fill_coalesce = {.max_gap_bytes = 32_kb,
                                                .max_range_bytes = 1_mb,
                                                .max_read_amplification_ratio = 1.0}},
                        &env->_partial_block_writeback_manager)
                        .ok());

    OlapReaderStatistics statistics;
    FileCacheStatistics cache_statistics;
    StorageReadOptions read_options;
    read_options.stats = &statistics;
    read_options.use_page_cache = false;
    read_options.io_ctx.reader_type = ReaderType::READER_QUERY;
    read_options.io_ctx.file_cache_stats = &cache_statistics;
    ASSERT_TRUE(QueryReadAheadResources::create(env->file_range_read_scheduler(),
                                                env->partial_block_writeback_manager(),
                                                &read_options.io_ctx.query_read_ahead)
                        .ok());
    statistics.read_ahead_stats = std::make_shared<ReadAheadStatistics>();
    auto read_ahead = FileReadAheadResources::create(reader, read_options.io_ctx,
                                                     statistics.read_ahead_stats, {});
    ASSERT_NE(read_ahead, nullptr);
    const FileRange range {.offset = 1024, .size = data.size()};
    auto submitted = read_ahead->query_resources().scheduler->try_submit(
            {range}, reader, read_ahead->io_context, read_ahead->query_resources().context);
    ASSERT_TRUE(submitted.accepted());
    ReadAheadRangeBuffer buffer(read_ahead->statistics);
    buffer.register_slice(
            range,
            std::make_shared<ReadAheadRangeBuffer::Range>(ReadAheadRangeBuffer::Range {
                    .read = submitted.reads[0],
                    .consumer = read_ahead->callbacks.range_consumer_factory()}),
            0);
    Status status;
    ASSERT_TRUE(buffer.try_read(range.offset, Slice(data), &status));
    ASSERT_TRUE(status.ok()) << status;

    EXPECT_EQ(cache_statistics.bytes_read_from_remote, 0);
    EXPECT_EQ(cache_statistics.bytes_read_from_local, data.size());
    EXPECT_EQ(counting_reader->read_count(), remote_reads);
    EXPECT_EQ(statistics.read_ahead_stats->partial_blocks_queued.value(), 0);
    EXPECT_EQ(statistics.read_ahead_stats->complete_blocks_submitted.value(), 0);
    EXPECT_EQ(statistics.read_ahead_stats->writeback_deduplicated_blocks.value(), 0);
    EXPECT_EQ(env->partial_block_writeback_manager()->pending_count(), 0);
}

TEST_F(AsyncCachedRemoteFileReaderTest, skips_consumed_range_writeback_for_no_write_reads) {
    create_cache("cached_remote_reader_no_range_writeback");
    auto reader = create_reader(open_remote_file());
    std::unique_ptr<PartialBlockWritebackManager> partial_manager;
    ASSERT_TRUE(PartialBlockWritebackManager::create(
                        {.block_size = 1_mb,
                         .worker_count = 1,
                         .max_pending_bytes = 2_mb,
                         .hole_fill_coalesce = {.max_gap_bytes = 32_kb,
                                                .max_range_bytes = 1_mb,
                                                .max_read_amplification_ratio = 2.0}},
                        &partial_manager)
                        .ok());

    IOContext io_context;
    io_context.file_cache_miss_policy = FileCacheMissPolicy::REMOTE_ONLY_ON_MISS;
    EXPECT_EQ(reader->make_range_cache_writeback(io_context, partial_manager.get()), nullptr);

    io_context.file_cache_miss_policy = FileCacheMissPolicy::READ_THROUGH_AND_WRITE_BACK;
    io_context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    EXPECT_EQ(reader->make_range_cache_writeback(io_context, partial_manager.get()), nullptr);
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       downloading_preallocated_tail_can_finalize_short_while_reader_waits) {
    create_cache("cached_remote_reader_async_downloading_preallocated_tail");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);
    ASSERT_EQ(reader->size(), 10_mb + 1);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    const size_t file_tail_offset = reader->size() - 1;
    auto holder = cache()->get_or_set(reader->_cache_hash, file_tail_offset, 1_mb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& downloading_tail = holder.file_blocks.front();
    ASSERT_EQ(downloading_tail->range().right, file_tail_offset + 1_mb - 1);
    ASSERT_EQ(downloading_tail->get_or_set_downloader(), FileBlock::get_caller_id());

    std::mutex wait_mutex;
    std::condition_variable wait_cv;
    bool reader_reached_wait = false;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "CachedRemoteFileReader::_materialize_async_block:before_wait",
            [&](auto&&) {
                {
                    std::lock_guard lock(wait_mutex);
                    reader_reached_wait = true;
                }
                wait_cv.notify_all();
            },
            &guard);
    sync_point->enable_processing();
    Defer clear_sync_point {[&]() {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    }};

    std::string result(1, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    size_t bytes_read = 0;
    auto read_future = std::async(std::launch::async, [&]() {
        SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
        return reader->read_at(file_tail_offset, Slice(result.data(), result.size()), &bytes_read,
                               &context);
    });
    {
        std::unique_lock lock(wait_mutex);
        ASSERT_TRUE(wait_cv.wait_for(lock, std::chrono::seconds(5),
                                     [&]() { return reader_reached_wait; }));
    }
    EXPECT_EQ(read_future.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);

    const std::string tail_payload(1, '0');
    ASSERT_TRUE(downloading_tail->append(Slice(tail_payload.data(), tail_payload.size())).ok());
    ASSERT_TRUE(downloading_tail->finalize().ok());
    ASSERT_EQ(read_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    ASSERT_TRUE(read_future.get().ok());

    EXPECT_EQ(downloading_tail->range().left, file_tail_offset);
    EXPECT_EQ(downloading_tail->range().right, file_tail_offset);
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result, tail_payload);
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(counting_reader->last_offset(), 9_mb);
    EXPECT_EQ(counting_reader->last_size(), 1_mb);
    EXPECT_EQ(stats.bytes_read_from_local, 1);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
    EXPECT_EQ(stats.probe_miss, 1);
    EXPECT_EQ(stats.probe_downloading_hit, 1);
    EXPECT_EQ(stats.block_wait_success, 1);
    EXPECT_EQ(stats.async_cache_write_submitted, 1);
    wait_for_async_writes();
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       partial_inflight_coverage_combines_with_existing_cache_block) {
    create_cache("cached_remote_reader_async_partial_inflight_and_cache");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto holder = cache()->get_or_set(reader->_cache_hash, 0, 1_mb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& cached_block = holder.file_blocks.front();
    ASSERT_EQ(cached_block->get_or_set_downloader(), FileBlock::get_caller_id());
    const std::string cached_payload(1_mb, '0');
    ASSERT_TRUE(cached_block->append(Slice(cached_payload.data(), cached_payload.size())).ok());
    ASSERT_TRUE(cached_block->finalize().ok());

    auto* manager = cache()->async_write_manager();
    auto* inflight_index = cache()->inflight_write_buffer_index();
    AsyncCacheWriteBufferPtr inflight_buffer;
    ASSERT_TRUE(manager->allocate_tracked_buffer(1_mb, &inflight_buffer).ok());
    const std::string inflight_payload(1_mb, '1');
    memcpy(inflight_buffer->data(), inflight_payload.data(), inflight_payload.size());
    auto inflight_entry = std::make_shared<InflightWriteBufferEntry>(inflight_buffer, 1_mb, 1_mb,
                                                                     MonotonicMicros());
    ASSERT_EQ(inflight_index->insert_if_absent(reader->_cache_hash, 1_mb, inflight_entry), nullptr);
    Defer remove_inflight {[&]() {
        static_cast<void>(inflight_index->remove_if(reader->_cache_hash, 1_mb, inflight_entry));
    }};

    std::string result(2_mb, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());

    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result.substr(0, 1_mb), cached_payload);
    EXPECT_EQ(result.substr(1_mb), inflight_payload);
    EXPECT_EQ(counting_reader->read_count(), 0);
    EXPECT_EQ(stats.bytes_read_from_local, 2_mb);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
    EXPECT_EQ(stats.inflight_write_buffer_index_hit, 1);
    EXPECT_EQ(stats.inflight_write_buffer_index_miss, 1);
    EXPECT_EQ(stats.probe_downloaded_hit, 1);
    EXPECT_EQ(stats.probe_miss, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       missing_cache_file_falls_back_and_removes_the_complete_cache_hash) {
    create_cache("cached_remote_reader_async_self_heal");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);

    std::string initial_result(2_mb, '\0');
    FileCacheStatistics initial_stats;
    IOContext initial_context;
    initial_context.file_cache_stats = &initial_stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(reader->read_at(0, Slice(initial_result.data(), initial_result.size()), &bytes_read,
                                &initial_context)
                        .ok());
    ASSERT_EQ(bytes_read, initial_result.size());
    wait_for_async_writes();

    std::vector<fs::path> cache_files;
    {
        ReadStatistics probe_stats;
        CacheContext probe_context;
        probe_context.stats = &probe_stats;
        auto probe_result = cache()->probe(reader->_cache_hash, 0, 2_mb, probe_context);
        ASSERT_EQ(probe_result.file_blocks.size(), 2);
        for (const auto& block : probe_result.file_blocks) {
            ASSERT_NE(block, nullptr);
            ASSERT_EQ(block->state(), FileBlock::State::DOWNLOADED);
            cache_files.emplace_back(block->get_cache_file());
        }
    }
    ASSERT_EQ(cache_files.size(), 2);
    ASSERT_NE(cache_files[0], cache_files[1]);
    std::error_code remove_error;
    ASSERT_TRUE(fs::remove(cache_files[0], remove_error));
    ASSERT_FALSE(remove_error);

    auto* manager = cache()->async_write_manager();
    const auto epoch_before_self_heal = manager->current_write_epoch(reader->_cache_hash);
    const uint64_t cache_epoch_before_self_heal = manager->current_cache_epoch();
    std::string fallback_result(4096, '\0');
    FileCacheStatistics fallback_stats;
    IOContext fallback_context;
    fallback_context.file_cache_stats = &fallback_stats;
    bytes_read = 0;
    ASSERT_TRUE(reader->read_at(0, Slice(fallback_result.data(), fallback_result.size()),
                                &bytes_read, &fallback_context)
                        .ok());
    EXPECT_EQ(bytes_read, fallback_result.size());
    EXPECT_EQ(fallback_result, std::string(fallback_result.size(), '0'));
    EXPECT_EQ(counting_reader->read_count(), 2);
    EXPECT_EQ(fallback_stats.bytes_read_from_remote, fallback_result.size());
    EXPECT_EQ(fallback_stats.async_cache_write_submitted, 0);
    EXPECT_EQ(manager->current_cache_epoch(), cache_epoch_before_self_heal);
    EXPECT_FALSE(manager->is_current_write_epoch(epoch_before_self_heal));
    const auto epoch_after_self_heal = manager->current_write_epoch(reader->_cache_hash);
    EXPECT_LT(epoch_before_self_heal.key_token->generation(),
              epoch_after_self_heal.key_token->generation());

    bool hash_removed = false;
    for (int attempt = 0; attempt < 5000; ++attempt) {
        ReadStatistics probe_stats;
        CacheContext probe_context;
        probe_context.stats = &probe_stats;
        bool metadata_removed = false;
        {
            auto probe_result = cache()->probe(reader->_cache_hash, 0, 2_mb, probe_context);
            metadata_removed =
                    probe_result.file_blocks.size() == 2 &&
                    std::all_of(probe_result.file_blocks.begin(), probe_result.file_blocks.end(),
                                [](const auto& block) { return block == nullptr; });
        }
        const bool files_removed =
                std::none_of(cache_files.begin(), cache_files.end(),
                             [](const fs::path& path) { return fs::exists(path); });
        if (metadata_removed && files_removed) {
            hash_removed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(hash_removed);
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       downloading_cache_block_timeout_falls_back_without_duplicate_submission) {
    create_cache("cached_remote_reader_async_wait_timeout");
    config::block_cache_wait_timeout_ms = 10;
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);

    std::mutex mutex;
    std::condition_variable cv;
    bool downloader_ready = false;
    bool release_downloader = false;
    std::thread downloader([&]() {
        ReadStatistics cache_stats;
        CacheContext cache_context;
        cache_context.stats = &cache_stats;
        auto holder = cache()->get_or_set(reader->_cache_hash, 0, 1_mb, cache_context);
        DORIS_CHECK(holder.file_blocks.size() == 1);
        DORIS_CHECK(holder.file_blocks.front()->get_or_set_downloader() ==
                    FileBlock::get_caller_id());
        {
            std::lock_guard lock(mutex);
            downloader_ready = true;
        }
        cv.notify_all();
        std::unique_lock lock(mutex);
        cv.wait(lock, [&]() { return release_downloader; });
    });
    Defer stop_downloader {[&]() {
        {
            std::lock_guard lock(mutex);
            release_downloader = true;
        }
        cv.notify_all();
        if (downloader.joinable()) {
            downloader.join();
        }
    }};
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&]() { return downloader_ready; }));
    }

    std::string result(4096, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(result, std::string(result.size(), '0'));
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(counting_reader->last_offset(), 0);
    EXPECT_EQ(counting_reader->last_size(), 1_mb);
    EXPECT_EQ(stats.probe_downloading_hit, 1);
    EXPECT_EQ(stats.block_wait_success, 0);
    EXPECT_EQ(stats.block_wait_timeout, 1);
    EXPECT_EQ(stats.bytes_read_from_remote, result.size());
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       direct_cache_prefix_is_preserved_while_async_path_fills_the_unread_suffix) {
    create_cache("cached_remote_reader_async_direct_prefix");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto holder = cache()->get_or_set(reader->_cache_hash, 0, 1_mb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& prefix_block = holder.file_blocks.front();
    ASSERT_EQ(prefix_block->get_or_set_downloader(), FileBlock::get_caller_id());
    const std::string cached_prefix(1_mb, 'x');
    ASSERT_TRUE(prefix_block->append(Slice(cached_prefix.data(), cached_prefix.size())).ok());
    ASSERT_TRUE(prefix_block->finalize().ok());
    config::enable_read_cache_file_directly = true;
    reader->_insert_file_reader(prefix_block);

    std::string result(1_mb + 4096, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result.substr(0, 1_mb), cached_prefix);
    EXPECT_EQ(result.substr(1_mb), std::string(4096, '1'));
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(counting_reader->last_offset(), 1_mb);
    EXPECT_EQ(counting_reader->last_size(), 1_mb);
    EXPECT_EQ(stats.bytes_read_from_local, 1_mb);
    EXPECT_EQ(stats.bytes_read_from_remote, 4096);
    EXPECT_EQ(stats.async_cache_write_submitted, 1);
    wait_for_async_writes();
}

TEST_F(AsyncCachedRemoteFileReaderTest, concurrent_cold_reads_publish_only_one_async_write_task) {
    create_cache("cached_remote_reader_async_concurrent_dedup");
    auto first_counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto second_counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto first_reader = create_reader(first_counting_reader);
    auto second_reader = create_reader(second_counting_reader);

    std::mutex insert_mutex;
    std::condition_variable insert_cv;
    size_t insert_arrivals = 0;
    bool release_inserters = false;
    std::mutex worker_mutex;
    std::condition_variable worker_cv;
    bool worker_entered = false;
    bool release_worker = false;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard insert_guard;
    SyncPoint::CallbackGuard worker_guard;
    sync_point->set_call_back(
            "CachedRemoteFileReader::_submit_async_write_tasks:before_inflight_insert",
            [&](auto&&) {
                std::unique_lock lock(insert_mutex);
                ++insert_arrivals;
                if (insert_arrivals == 2) {
                    release_inserters = true;
                    insert_cv.notify_all();
                }
                insert_cv.wait(lock, [&]() { return release_inserters; });
            },
            &insert_guard);
    sync_point->set_call_back(
            "AsyncCacheWriteManager::_persist_task:before_get_or_set",
            [&](auto&&) {
                std::unique_lock lock(worker_mutex);
                worker_entered = true;
                worker_cv.notify_all();
                worker_cv.wait(lock, [&]() { return release_worker; });
            },
            &worker_guard);
    sync_point->enable_processing();
    Defer clear_sync_point {[&]() {
        {
            std::lock_guard lock(insert_mutex);
            release_inserters = true;
        }
        insert_cv.notify_all();
        {
            std::lock_guard lock(worker_mutex);
            release_worker = true;
        }
        worker_cv.notify_all();
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    }};

    std::string first_result(4096, '\0');
    std::string second_result(4096, '\0');
    FileCacheStatistics first_stats;
    FileCacheStatistics second_stats;
    IOContext first_context;
    IOContext second_context;
    first_context.file_cache_stats = &first_stats;
    second_context.file_cache_stats = &second_stats;
    size_t first_bytes_read = 0;
    size_t second_bytes_read = 0;
    auto first_future = std::async(std::launch::async, [&]() {
        SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
        return first_reader->read_at(0, Slice(first_result.data(), first_result.size()),
                                     &first_bytes_read, &first_context);
    });
    auto second_future = std::async(std::launch::async, [&]() {
        SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
        return second_reader->read_at(0, Slice(second_result.data(), second_result.size()),
                                      &second_bytes_read, &second_context);
    });
    const auto first_status = first_future.wait_for(std::chrono::seconds(5));
    const auto second_status = second_future.wait_for(std::chrono::seconds(5));
    if (first_status != std::future_status::ready || second_status != std::future_status::ready) {
        {
            std::lock_guard lock(insert_mutex);
            release_inserters = true;
        }
        insert_cv.notify_all();
        {
            std::lock_guard lock(worker_mutex);
            release_worker = true;
        }
        worker_cv.notify_all();
    }
    ASSERT_EQ(first_status, std::future_status::ready);
    ASSERT_EQ(second_status, std::future_status::ready);
    ASSERT_TRUE(first_future.get().ok());
    ASSERT_TRUE(second_future.get().ok());
    EXPECT_EQ(first_result, std::string(first_result.size(), '0'));
    EXPECT_EQ(second_result, std::string(second_result.size(), '0'));
    EXPECT_EQ(first_counting_reader->read_count(), 1);
    EXPECT_EQ(second_counting_reader->read_count(), 1);
    EXPECT_EQ(first_stats.async_cache_write_submitted + second_stats.async_cache_write_submitted,
              1);
    EXPECT_EQ(cache()->async_write_manager()->pending_count(), 1);
    EXPECT_EQ(cache()->inflight_write_buffer_index()->count(), 1);
    {
        std::unique_lock lock(worker_mutex);
        ASSERT_TRUE(worker_cv.wait_for(lock, std::chrono::seconds(5),
                                       [&]() { return worker_entered; }));
        release_worker = true;
    }
    worker_cv.notify_all();
    wait_for_async_writes();
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       async_buffer_allocation_failure_returns_remote_data_without_publishing_state) {
    create_cache("cached_remote_reader_async_allocation_failure");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);

    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "AsyncCacheWriteManager::allocate_tracked_buffer:inject_failure",
            [&](auto&& values) {
                auto* status = try_any_cast<Status*>(values.back());
                *status = Status::MemoryAllocFailed("injected async write buffer failure");
            },
            &guard);
    sync_point->enable_processing();
    Defer clear_sync_point {[&]() {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    }};

    std::string result(4096, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(result, std::string(result.size(), '0'));
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(stats.async_cache_write_buffer_alloc_fail, 1);
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
    EXPECT_EQ(cache()->async_write_manager()->pending_count(), 0);
    EXPECT_EQ(cache()->inflight_write_buffer_index()->count(), 0);
    EXPECT_GE(cache()->async_write_manager()->_metrics->snapshot().buffer_alloc_fail, 1);
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       drop_oldest_keeps_new_block_for_adjacent_page_and_drops_old_victim) {
    create_cache("cached_remote_reader_drop_oldest");
    auto* manager = cache()->async_write_manager();
    auto* index = cache()->inflight_write_buffer_index();
    ASSERT_NE(manager, nullptr);
    ASSERT_NE(index, nullptr);
    auto options = manager->options();
    options.worker_count = 1;
    options.max_pending_bytes = 3_mb;
    ASSERT_TRUE(manager->update_options(options).ok());

    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);
    std::mutex mutex;
    std::condition_variable cv;
    bool worker_entered = false;
    bool release_worker = false;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "AsyncCacheWriteManager::_persist_task:before_get_or_set",
            [&](auto&&) {
                std::unique_lock lock(mutex);
                worker_entered = true;
                cv.notify_all();
                cv.wait(lock, [&]() { return release_worker; });
            },
            &guard);
    sync_point->enable_processing();
    Defer clear_sync_point {[&]() {
        {
            std::lock_guard lock(mutex);
            release_worker = true;
        }
        cv.notify_all();
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    }};

    const auto make_task = [&](const UInt128Wrapper& hash, size_t offset, char fill,
                               std::function<void(const AsyncCacheWriteTask&)> on_finalized =
                                       nullptr) {
        AsyncCacheWriteBufferPtr buffer;
        EXPECT_TRUE(manager->allocate_tracked_buffer(1_mb, &buffer).ok());
        DORIS_CHECK(buffer != nullptr);
        memset(buffer->data(), fill, buffer->size());
        return AsyncCacheWriteTask {
                .cache_hash = hash,
                .file_offset = offset,
                .write_size = buffer->size(),
                .buffer = std::move(buffer),
                .admission_ctx = {},
                .submit_ts_us = MonotonicMicros(),
                .write_epoch = manager->current_write_epoch(hash),
                .on_finalized = std::move(on_finalized),
        };
    };

    ASSERT_TRUE(manager->try_submit(
            make_task(BlockFileCache::hash("drop_oldest_reader_active"), 0, 'a')));
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&]() { return worker_entered; }));
    }

    AsyncCacheWriteBufferPtr victim_buffer;
    ASSERT_TRUE(manager->allocate_tracked_buffer(1_mb, &victim_buffer).ok());
    memset(victim_buffer->data(), '0', victim_buffer->size());
    const int64_t victim_submit_ts_us = MonotonicMicros();
    const auto victim_epoch = manager->current_write_epoch(reader->_cache_hash);
    auto victim_entry = std::make_shared<InflightWriteBufferEntry>(
            victim_buffer, 0, victim_buffer->size(), victim_submit_ts_us);
    ASSERT_EQ(index->insert_if_absent(reader->_cache_hash, 0, victim_entry), nullptr);
    AsyncCacheWriteTask victim_task {
            .cache_hash = reader->_cache_hash,
            .file_offset = 0,
            .write_size = victim_buffer->size(),
            .buffer = victim_buffer,
            .admission_ctx = {},
            .submit_ts_us = victim_submit_ts_us,
            .write_epoch = victim_epoch,
            .on_finalized =
                    [index, hash = reader->_cache_hash, victim_entry](const AsyncCacheWriteTask&) {
                        index->remove_if(hash, 0, victim_entry);
                    },
    };
    ASSERT_TRUE(manager->try_submit(std::move(victim_task)));
    ASSERT_TRUE(manager->try_submit(
            make_task(BlockFileCache::hash("drop_oldest_reader_queued"), 0, 'q')));
    ASSERT_EQ(manager->pending_count(), 3);
    ASSERT_EQ(manager->queued_count(), 2);

    const uint64_t baseline_evicted = manager->evicted_oldest_count();
    std::string first_page(4096, '\0');
    FileCacheStatistics first_stats;
    IOContext first_context;
    first_context.file_cache_stats = &first_stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(reader->read_at(1_mb, Slice(first_page.data(), first_page.size()), &bytes_read,
                                &first_context)
                        .ok());
    EXPECT_EQ(bytes_read, first_page.size());
    EXPECT_EQ(first_page, std::string(first_page.size(), '1'));
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(first_stats.bytes_read_from_remote, first_page.size());
    EXPECT_EQ(first_stats.async_cache_write_submitted, 1);
    EXPECT_EQ(manager->evicted_oldest_count() - baseline_evicted, 1);
    EXPECT_EQ(index->lookup(reader->_cache_hash, 0), nullptr);
    EXPECT_NE(index->lookup(reader->_cache_hash, 1_mb), nullptr);

    std::string adjacent_page(4096, '\0');
    FileCacheStatistics adjacent_stats;
    IOContext adjacent_context;
    adjacent_context.file_cache_stats = &adjacent_stats;
    bytes_read = 0;
    ASSERT_TRUE(reader->read_at(1_mb + 4096, Slice(adjacent_page.data(), adjacent_page.size()),
                                &bytes_read, &adjacent_context)
                        .ok());
    EXPECT_EQ(bytes_read, adjacent_page.size());
    EXPECT_EQ(adjacent_page, std::string(adjacent_page.size(), '1'));
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(adjacent_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(adjacent_stats.inflight_write_buffer_index_hit, 1);
    EXPECT_EQ(adjacent_stats.async_cache_write_submitted, 0);

    std::string old_victim_page(4096, '\0');
    FileCacheStatistics old_victim_stats;
    IOContext old_victim_context;
    old_victim_context.file_cache_stats = &old_victim_stats;
    bytes_read = 0;
    ASSERT_TRUE(reader->read_at(0, Slice(old_victim_page.data(), old_victim_page.size()),
                                &bytes_read, &old_victim_context)
                        .ok());
    EXPECT_EQ(bytes_read, old_victim_page.size());
    EXPECT_EQ(old_victim_page, std::string(old_victim_page.size(), '0'));
    EXPECT_EQ(counting_reader->read_count(), 2);
    EXPECT_EQ(old_victim_stats.bytes_read_from_remote, old_victim_page.size());
    EXPECT_EQ(old_victim_stats.async_cache_write_submitted, 1);

    {
        std::lock_guard lock(mutex);
        release_worker = true;
    }
    cv.notify_all();
    wait_for_async_writes();
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       external_table_reader_uses_async_write_and_reuses_downloaded_cache) {
    create_cache("cached_remote_reader_async_external_table");
    // Disabling the optional inflight index must only remove memory reuse/deduplication; accepted
    // tasks still persist through AsyncCacheWriteManager and become readable cache blocks.
    config::enable_async_file_cache_write_inflight_write_buffer_index = false;
    auto first_remote = std::make_shared<CountingFileReader>(open_remote_file());
    FileReaderOptions options;
    options.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    options.cache_base_path = cache()->get_base_path();
    options.mtime = 123;
    auto first_reader = std::make_shared<CachedRemoteFileReader>(first_remote, options);

    std::string first_result(4096, '\0');
    FileCacheStatistics first_stats;
    IOContext first_context;
    first_context.file_cache_stats = &first_stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(first_reader
                        ->read_at(0, Slice(first_result.data(), first_result.size()), &bytes_read,
                                  &first_context)
                        .ok());
    EXPECT_EQ(first_result, std::string(first_result.size(), '0'));
    EXPECT_EQ(first_remote->read_count(), 1);
    EXPECT_EQ(first_stats.async_cache_write_submitted, 1);
    EXPECT_EQ(first_stats.inflight_write_buffer_index_hit, 0);
    EXPECT_EQ(first_stats.inflight_write_buffer_index_miss, 0);
    wait_for_async_writes();

    auto second_remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto second_reader = std::make_shared<CachedRemoteFileReader>(second_remote, options);
    std::string second_result(4096, '\0');
    FileCacheStatistics second_stats;
    IOContext second_context;
    second_context.file_cache_stats = &second_stats;
    bytes_read = 0;
    ASSERT_TRUE(second_reader
                        ->read_at(4096, Slice(second_result.data(), second_result.size()),
                                  &bytes_read, &second_context)
                        .ok());
    EXPECT_EQ(second_result, std::string(second_result.size(), '0'));
    EXPECT_EQ(second_remote->read_count(), 0);
    EXPECT_EQ(second_stats.probe_downloaded_hit, 1);
    EXPECT_EQ(second_stats.async_cache_write_submitted, 0);
}

TEST_F(AsyncCachedRemoteFileReaderTest, exact_no_write_cold_miss_reads_only_the_requested_bytes) {
    create_cache("cached_remote_reader_exact_cold_miss");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);

    constexpr size_t read_offset = 12345;
    constexpr size_t read_size = 64_kb;
    std::string result(read_size, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(read_offset, Slice(result.data(), result.size()), &bytes_read, &context)
                    .ok());

    EXPECT_EQ(bytes_read, read_size);
    EXPECT_EQ(result, std::string(read_size, '0'));
    ASSERT_EQ(counting_reader->read_ranges().size(), 1);
    EXPECT_EQ(counting_reader->read_ranges().front(), std::make_pair(read_offset, read_size));
    EXPECT_EQ(stats.bytes_read_from_remote, read_size);
    EXPECT_EQ(stats.bytes_read_from_local, 0);
    EXPECT_EQ(stats.bytes_read_from_peer, 0);
    EXPECT_EQ(stats.bytes_write_into_cache, 0);
    EXPECT_EQ(stats.num_skip_cache_io_total, 1);
    EXPECT_EQ(cache()->async_write_manager()->pending_count(), 0);

    ReadStatistics probe_stats;
    CacheContext probe_context;
    probe_context.stats = &probe_stats;
    auto probe_result = cache()->probe(reader->_cache_hash, 0, 1_mb, probe_context);
    ASSERT_EQ(probe_result.file_blocks.size(), 1);
    EXPECT_EQ(probe_result.file_blocks.front(), nullptr);
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       exact_no_write_reuses_only_complete_multiblock_inflight_coverage) {
    ReadIOTraceCapture trace;
    create_cache("cached_remote_reader_exact_inflight_coverage");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);
    auto* manager = cache()->async_write_manager();
    auto* index = cache()->inflight_write_buffer_index();

    AsyncCacheWriteBufferPtr first_buffer;
    ASSERT_TRUE(manager->allocate_tracked_buffer(1_mb, &first_buffer).ok());
    std::memset(first_buffer->data(), 'a', first_buffer->size());
    auto first_entry =
            std::make_shared<InflightWriteBufferEntry>(first_buffer, 0, 1_mb, MonotonicMicros());
    ASSERT_EQ(index->insert_if_absent(reader->_cache_hash, 0, first_entry), nullptr);
    Defer remove_first {
            [&]() { static_cast<void>(index->remove_if(reader->_cache_hash, 0, first_entry)); }};

    AsyncCacheWriteBufferPtr second_buffer;
    ASSERT_TRUE(manager->allocate_tracked_buffer(1_mb, &second_buffer).ok());
    std::memset(second_buffer->data(), 'b', second_buffer->size());
    auto second_entry = std::make_shared<InflightWriteBufferEntry>(second_buffer, 1_mb, 1_mb,
                                                                   MonotonicMicros());
    ASSERT_EQ(index->insert_if_absent(reader->_cache_hash, 1_mb, second_entry), nullptr);

    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    constexpr size_t covered_offset = 1_mb - 64_kb;
    constexpr size_t covered_size = 128_kb;
    std::string fully_covered_result(covered_size, '\0');
    FileCacheStatistics fully_covered_stats;
    context.file_cache_stats = &fully_covered_stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(reader->read_at(covered_offset,
                                Slice(fully_covered_result.data(), fully_covered_result.size()),
                                &bytes_read, &context)
                        .ok());

    EXPECT_EQ(bytes_read, covered_size);
    EXPECT_EQ(fully_covered_result, std::string(64_kb, 'a') + std::string(64_kb, 'b'));
    EXPECT_EQ(counting_reader->read_count(), 0);
    EXPECT_EQ(fully_covered_stats.bytes_read_from_local, covered_size);
    EXPECT_EQ(fully_covered_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(fully_covered_stats.inflight_write_buffer_index_hit, 2);
    EXPECT_EQ(fully_covered_stats.inflight_write_buffer_index_miss, 0);

    ASSERT_TRUE(index->remove_if(reader->_cache_hash, 1_mb, second_entry));
    constexpr size_t partial_offset = covered_offset;
    constexpr size_t partial_size = covered_size;
    std::string partially_covered_result(partial_size, '\0');
    FileCacheStatistics partially_covered_stats;
    context.file_cache_stats = &partially_covered_stats;
    bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(partial_offset,
                            Slice(partially_covered_result.data(), partially_covered_result.size()),
                            &bytes_read, &context)
                    .ok());

    EXPECT_EQ(bytes_read, partial_size);
    EXPECT_EQ(partially_covered_result, std::string(64_kb, '0') + std::string(64_kb, '1'));
    ASSERT_EQ(counting_reader->read_ranges().size(), 1);
    EXPECT_EQ(counting_reader->read_ranges().front(), std::make_pair(partial_offset, partial_size));
    EXPECT_EQ(partially_covered_stats.bytes_read_from_local, 0);
    EXPECT_EQ(partially_covered_stats.bytes_read_from_remote, partial_size);
    EXPECT_EQ(partially_covered_stats.inflight_write_buffer_index_hit, 1);
    EXPECT_EQ(partially_covered_stats.inflight_write_buffer_index_miss, 1);
    const auto coverage = trace.events("remote_miss_coverage");
    ASSERT_EQ(coverage.size(), 1);
    EXPECT_EQ(coverage[0]["inflight_bytes"].GetUint64(), 64_kb);
    EXPECT_EQ(coverage[0]["disk_bytes"].GetUint64(), 0);
    EXPECT_EQ(coverage[0]["available_bytes"].GetUint64(), 64_kb);
}

TEST_F(AsyncCachedRemoteFileReaderTest,
       exact_no_write_partial_cache_coverage_uses_one_remote_read) {
    ReadIOTraceCapture trace;
    create_cache("cached_remote_reader_exact_partial_hit");
    auto counting_reader = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = create_reader(counting_reader);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto holder = cache()->get_or_set(reader->_cache_hash, 1_mb, 1_mb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& cached_block = holder.file_blocks.front();
    ASSERT_EQ(cached_block->get_or_set_downloader(), FileBlock::get_caller_id());
    const std::string cached_payload(1_mb, 'x');
    ASSERT_TRUE(cached_block->append(Slice(cached_payload.data(), cached_payload.size())).ok());
    ASSERT_TRUE(cached_block->finalize().ok());

    constexpr size_t gap_size = 64_kb;
    constexpr size_t read_offset = 1_mb - gap_size;
    constexpr size_t read_size = 1_mb + 2 * gap_size;
    std::string result(read_size, '\0');
    FileCacheStatistics stats;
    IOContext context;
    context.file_cache_stats = &stats;
    context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(read_offset, Slice(result.data(), result.size()), &bytes_read, &context)
                    .ok());

    EXPECT_EQ(bytes_read, read_size);
    EXPECT_EQ(result.substr(0, gap_size), std::string(gap_size, '0'));
    EXPECT_EQ(result.substr(gap_size, 1_mb), std::string(1_mb, '1'));
    EXPECT_EQ(result.substr(gap_size + 1_mb), std::string(gap_size, '2'));
    ASSERT_EQ(counting_reader->read_ranges().size(), 1);
    EXPECT_EQ(counting_reader->read_ranges().front(), std::make_pair(read_offset, read_size));
    EXPECT_EQ(stats.bytes_read_from_local, 0);
    EXPECT_EQ(stats.bytes_read_from_remote, read_size);
    EXPECT_EQ(stats.bytes_write_into_cache, 0);
    EXPECT_EQ(cache()->async_write_manager()->pending_count(), 0);

    ReadStatistics probe_stats;
    CacheContext probe_context;
    probe_context.stats = &probe_stats;
    auto probe_result = cache()->probe(reader->_cache_hash, 0, 3_mb, probe_context);
    ASSERT_EQ(probe_result.file_blocks.size(), 3);
    EXPECT_EQ(probe_result.file_blocks[0], nullptr);
    EXPECT_EQ(probe_result.file_blocks[1], cached_block);
    EXPECT_EQ(probe_result.file_blocks[2], nullptr);
    const auto coverage = trace.events("remote_miss_coverage");
    ASSERT_EQ(coverage.size(), 1);
    EXPECT_EQ(coverage[0]["disk_bytes"].GetUint64(), 1_mb);
    EXPECT_EQ(coverage[0]["available_bytes"].GetUint64(), 1_mb);
}

TEST_F(AsyncCachedRemoteFileReaderTest, trace_coverage_unions_irregular_cache_and_inflight_ranges) {
    ReadIOTraceCapture trace;
    create_cache("cached_remote_reader_trace_irregular_coverage");
    auto reader = create_reader(open_remote_file());
    ReadStatistics stats;
    CacheContext cache_context;
    cache_context.stats = &stats;
    auto holder = cache()->get_or_set(reader->_cache_hash, 64_kb, 128_kb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& block = holder.file_blocks.front();
    ASSERT_EQ(block->get_or_set_downloader(), FileBlock::get_caller_id());
    std::string content(128_kb, 'x');
    ASSERT_TRUE(block->append(Slice(content)).ok());
    ASSERT_TRUE(block->finalize().ok());

    auto* index = cache()->inflight_write_buffer_index();
    AsyncCacheWriteBufferPtr buffer;
    ASSERT_TRUE(cache()->async_write_manager()->allocate_tracked_buffer(1_mb, &buffer).ok());
    auto entry = std::make_shared<InflightWriteBufferEntry>(buffer, 0, 1_mb, MonotonicMicros());
    ASSERT_EQ(index->insert_if_absent(reader->_cache_hash, 0, entry), nullptr);
    Defer remove {[&]() { index->remove_if(reader->_cache_hash, 0, entry); }};
    IOContext context;
    reader->_trace_remote_miss(128_kb, 1_mb, &context);
    const auto coverage = trace.events("remote_miss_coverage");
    ASSERT_EQ(coverage.size(), 1);
    EXPECT_EQ(coverage[0]["disk_bytes"].GetUint64(), 64_kb);
    EXPECT_EQ(coverage[0]["inflight_bytes"].GetUint64(), 1_mb - 128_kb);
    EXPECT_EQ(coverage[0]["available_bytes"].GetUint64(), 1_mb - 128_kb);
    EXPECT_TRUE(cache()->downloaded_ranges(reader->_cache_hash, 2_mb, 1_mb).empty());
    EXPECT_EQ(cache()->downloaded_ranges(reader->_cache_hash, 0, 3_mb).size(), 1);
}

TEST_F(BlockFileCacheTest,
       direct_partial_hit_with_downloaded_remainder_should_not_read_remote_again) {
    std::string local_cache_base_path =
            caches_dir / "cache_direct_partial_downloaded_no_remote_read" / "";
    config::enable_read_cache_file_directly = true;
    if (fs::exists(local_cache_base_path)) {
        fs::remove_all(local_cache_base_path);
    }
    fs::create_directories(local_cache_base_path);

    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;

    io::FileCacheSettings settings;
    settings.query_queue_size = 6291456;
    settings.query_queue_elements = 6;
    settings.index_queue_size = 1048576;
    settings.index_queue_elements = 1;
    settings.disposable_queue_size = 1048576;
    settings.disposable_queue_elements = 1;
    settings.capacity = 8388608;
    settings.max_file_block_size = 1048576;
    settings.max_query_cache_size = 0;

    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    ASSERT_TRUE(
            FileCacheFactory::instance()->create_file_cache(local_cache_base_path, settings).ok());

    auto* cache = FileCacheFactory::instance()->get_by_path(local_cache_base_path);
    ASSERT_NE(cache, nullptr);
    ASSERT_NO_FATAL_FAILURE(wait_until_cache_ready(*cache));

    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;

    {
        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
        auto seed_reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
        std::string buffer(64_kb, '\0');
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(
                seed_reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                        .ok());
        EXPECT_EQ(bytes_read, 64_kb);
        EXPECT_EQ(std::string(64_kb, '0'), buffer);
    }

    FileReaderSPtr stale_local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &stale_local_reader));
    auto stale_reader = std::make_shared<CachedRemoteFileReader>(stale_local_reader, opts);
    EXPECT_EQ(stale_reader->_cache_file_readers.size(), 1);

    {
        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
        auto updater_reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
        std::string buffer(64_kb, '\0');
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(updater_reader
                            ->read_at(1_mb + 100, Slice(buffer.data(), buffer.size()), &bytes_read,
                                      &io_ctx)
                            .ok());
        EXPECT_EQ(bytes_read, 64_kb);
        EXPECT_EQ(std::string(64_kb, '1'), buffer);
    }

    EXPECT_EQ(stale_reader->_cache_file_readers.size(), 1);

    std::string cross_block_buffer(64_kb, '\0');
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    size_t bytes_read {0};
    ASSERT_TRUE(stale_reader
                        ->read_at(1_mb - 100,
                                  Slice(cross_block_buffer.data(), cross_block_buffer.size()),
                                  &bytes_read, &io_ctx)
                        .ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(std::string(100, '0') + std::string(64_kb - 100, '1'), cross_block_buffer);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);

    EXPECT_TRUE(stale_reader->close().ok());
    EXPECT_TRUE(stale_reader->closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(local_cache_base_path)) {
        fs::remove_all(local_cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
    config::enable_read_cache_file_directly = false;
}

TEST_F(BlockFileCacheTest, async_write_reuses_inflight_buffer_then_reads_downloaded_block) {
    const bool old_enable_async = config::enable_async_file_cache_write;
    const bool old_enable_inflight =
            config::enable_async_file_cache_write_inflight_write_buffer_index;
    const bool old_enable_direct = config::enable_read_cache_file_directly;
    const bool old_enable_peer = config::enable_cache_read_from_peer;
    config::enable_async_file_cache_write = true;
    config::enable_async_file_cache_write_inflight_write_buffer_index = true;
    config::enable_read_cache_file_directly = false;
    config::enable_cache_read_from_peer = false;
    Defer restore_config {[&]() {
        config::enable_async_file_cache_write = old_enable_async;
        config::enable_async_file_cache_write_inflight_write_buffer_index = old_enable_inflight;
        config::enable_read_cache_file_directly = old_enable_direct;
        config::enable_cache_read_from_peer = old_enable_peer;
    }};

    reset_async_reader_cache_factory();
    const auto cache_path = caches_dir / "cached_remote_reader_async_write";
    std::error_code error;
    fs::remove_all(cache_path, error);
    fs::create_directories(cache_path);
    Defer cleanup_cache {[&]() {
        reset_async_reader_cache_factory();
        std::error_code cleanup_error;
        fs::remove_all(cache_path, cleanup_error);
    }};
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(cache_path.string(), async_reader_cache_settings())
                        .ok());
    auto* cache = FileCacheFactory::instance()->_path_to_cache[cache_path.string()];
    ASSERT_NE(cache, nullptr);
    wait_until_cache_ready(*cache);

    std::mutex mutex;
    std::condition_variable cv;
    bool worker_entered = false;
    bool release_worker = false;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "AsyncCacheWriteManager::_persist_task:before_get_or_set",
            [&](auto&&) {
                std::unique_lock lock(mutex);
                worker_entered = true;
                cv.notify_all();
                cv.wait(lock, [&]() { return release_worker; });
            },
            &guard);
    sync_point->enable_processing();
    Defer clear_sync_point {[&]() {
        {
            std::lock_guard lock(mutex);
            release_worker = true;
        }
        cv.notify_all();
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    }};

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string first_page(4096, '\0');
    FileCacheStatistics first_stats;
    IOContext first_ctx;
    first_ctx.file_cache_stats = &first_stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(first_page.data(), first_page.size()), &bytes_read, &first_ctx)
                    .ok());
    EXPECT_EQ(bytes_read, first_page.size());
    EXPECT_EQ(first_page, std::string(first_page.size(), '0'));
    EXPECT_EQ(first_stats.async_cache_write_submitted, 1);
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&]() { return worker_entered; }));
    }

    std::string second_page(4096, '\0');
    FileCacheStatistics second_stats;
    IOContext second_ctx;
    second_ctx.file_cache_stats = &second_stats;
    bytes_read = 0;
    std::future<Status> second_read;
    {
        // Full inflight coverage must complete while the BlockFileCache mutex is unavailable,
        // proving that this fast path does not call BlockFileCache::probe.
        std::lock_guard cache_lock(cache->_mutex);
        second_read = std::async(std::launch::async, [&]() {
            SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
            return reader->read_at(4096, Slice(second_page.data(), second_page.size()), &bytes_read,
                                   &second_ctx);
        });
        EXPECT_EQ(second_read.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    }
    ASSERT_TRUE(second_read.get().ok());
    EXPECT_EQ(bytes_read, second_page.size());
    EXPECT_EQ(second_page, std::string(second_page.size(), '0'));
    EXPECT_EQ(second_stats.inflight_write_buffer_index_hit, 1);
    EXPECT_EQ(second_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(second_stats.async_cache_write_submitted, 0);

    {
        std::lock_guard lock(mutex);
        release_worker = true;
    }
    cv.notify_all();
    for (int attempt = 0; attempt < 500 && cache->async_write_manager()->pending_count() != 0;
         ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(cache->async_write_manager()->pending_count(), 0);
    for (int attempt = 0; attempt < 500 && cache->inflight_write_buffer_index()->count() != 0;
         ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(cache->inflight_write_buffer_index()->count(), 0);
    EXPECT_EQ(cache->inflight_write_buffer_index()->buffer_bytes(), 0);

    std::string third_page(4096, '\0');
    FileCacheStatistics third_stats;
    IOContext third_ctx;
    third_ctx.file_cache_stats = &third_stats;
    bytes_read = 0;
    ASSERT_TRUE(reader->read_at(8192, Slice(third_page.data(), third_page.size()), &bytes_read,
                                &third_ctx)
                        .ok());
    EXPECT_EQ(bytes_read, third_page.size());
    EXPECT_EQ(third_page, std::string(third_page.size(), '0'));
    EXPECT_EQ(third_stats.probe_downloaded_hit, 1);
    EXPECT_EQ(third_stats.bytes_read_from_remote, 0);
}

TEST_F(BlockFileCacheTest, async_write_waits_for_downloading_block_outside_remote_span) {
    const bool old_enable_async = config::enable_async_file_cache_write;
    const bool old_enable_inflight =
            config::enable_async_file_cache_write_inflight_write_buffer_index;
    const bool old_enable_direct = config::enable_read_cache_file_directly;
    const bool old_enable_peer = config::enable_cache_read_from_peer;
    const int64_t old_block_size = config::file_cache_each_block_size;
    config::enable_async_file_cache_write = true;
    config::enable_async_file_cache_write_inflight_write_buffer_index = true;
    config::enable_read_cache_file_directly = false;
    config::enable_cache_read_from_peer = false;
    config::file_cache_each_block_size = 1_mb;
    Defer restore_config {[&]() {
        config::enable_async_file_cache_write = old_enable_async;
        config::enable_async_file_cache_write_inflight_write_buffer_index = old_enable_inflight;
        config::enable_read_cache_file_directly = old_enable_direct;
        config::enable_cache_read_from_peer = old_enable_peer;
        config::file_cache_each_block_size = old_block_size;
    }};

    reset_async_reader_cache_factory();
    const auto cache_path = caches_dir / "cached_remote_reader_wait_downloading";
    std::error_code error;
    fs::remove_all(cache_path, error);
    fs::create_directories(cache_path);
    Defer cleanup_cache {[&]() {
        reset_async_reader_cache_factory();
        std::error_code cleanup_error;
        fs::remove_all(cache_path, cleanup_error);
    }};
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(cache_path.string(), async_reader_cache_settings())
                        .ok());
    auto* cache = FileCacheFactory::instance()->_path_to_cache[cache_path.string()];
    ASSERT_NE(cache, nullptr);
    wait_until_cache_ready(*cache);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
    auto counting_reader = std::make_shared<CountingFileReader>(local_reader);
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(counting_reader, opts);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto holder = cache->get_or_set(reader->_cache_hash, 0, 1_mb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& downloading_block = holder.file_blocks.front();
    ASSERT_EQ(downloading_block->get_or_set_downloader(), FileBlock::get_caller_id());

    std::string result(4096, '\0');
    FileCacheStatistics read_stats;
    IOContext context;
    context.file_cache_stats = &read_stats;
    size_t bytes_read = 0;
    auto read_future = std::async(std::launch::async, [&]() {
        SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
        return reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context);
    });
    EXPECT_EQ(read_future.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);

    const std::string payload(1_mb, '0');
    ASSERT_TRUE(downloading_block->append(Slice(payload.data(), payload.size())).ok());
    ASSERT_TRUE(downloading_block->finalize().ok());
    ASSERT_TRUE(read_future.get().ok());

    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result, std::string(result.size(), '0'));
    EXPECT_EQ(counting_reader->read_count(), 0);
    EXPECT_EQ(read_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(read_stats.probe_downloading_hit, 1);
    EXPECT_EQ(read_stats.block_wait_success, 1);
    EXPECT_EQ(read_stats.block_wait_timeout, 0);
    EXPECT_EQ(read_stats.async_cache_write_submitted, 0);
}

TEST_F(BlockFileCacheTest, async_write_reads_only_middle_span_between_cached_sides) {
    const bool old_enable_async = config::enable_async_file_cache_write;
    const bool old_enable_inflight =
            config::enable_async_file_cache_write_inflight_write_buffer_index;
    const bool old_enable_direct = config::enable_read_cache_file_directly;
    const bool old_enable_peer = config::enable_cache_read_from_peer;
    const int64_t old_block_size = config::file_cache_each_block_size;
    config::enable_async_file_cache_write = true;
    config::enable_async_file_cache_write_inflight_write_buffer_index = true;
    config::enable_read_cache_file_directly = false;
    config::enable_cache_read_from_peer = false;
    config::file_cache_each_block_size = 1_mb;
    Defer restore_config {[&]() {
        config::enable_async_file_cache_write = old_enable_async;
        config::enable_async_file_cache_write_inflight_write_buffer_index = old_enable_inflight;
        config::enable_read_cache_file_directly = old_enable_direct;
        config::enable_cache_read_from_peer = old_enable_peer;
        config::file_cache_each_block_size = old_block_size;
    }};

    reset_async_reader_cache_factory();
    const auto cache_path = caches_dir / "cached_remote_reader_middle_span";
    std::error_code error;
    fs::remove_all(cache_path, error);
    fs::create_directories(cache_path);
    Defer cleanup_cache {[&]() {
        reset_async_reader_cache_factory();
        std::error_code cleanup_error;
        fs::remove_all(cache_path, cleanup_error);
    }};
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(cache_path.string(), async_reader_cache_settings())
                        .ok());
    auto* cache = FileCacheFactory::instance()->_path_to_cache[cache_path.string()];
    ASSERT_NE(cache, nullptr);
    wait_until_cache_ready(*cache);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto populate_block = [&](size_t offset, char value) {
        auto holder = cache->get_or_set(reader->_cache_hash, offset, 1_mb, cache_context);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        const auto& block = holder.file_blocks.front();
        ASSERT_EQ(block->get_or_set_downloader(), FileBlock::get_caller_id());
        const std::string payload(1_mb, value);
        ASSERT_TRUE(block->append(Slice(payload.data(), payload.size())).ok());
        ASSERT_TRUE(block->finalize().ok());
    };
    populate_block(0, '0');
    populate_block(2_mb, '2');

    std::string result(3_mb, '\0');
    FileCacheStatistics read_stats;
    IOContext context;
    context.file_cache_stats = &read_stats;
    const auto hits = cache->_num_hit_blocks->get_value();
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(cache->_num_hit_blocks->get_value(), hits + 2);
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result.substr(0, 1_mb), std::string(1_mb, '0'));
    EXPECT_EQ(result.substr(1_mb, 1_mb), std::string(1_mb, '1'));
    EXPECT_EQ(result.substr(2_mb, 1_mb), std::string(1_mb, '2'));
    EXPECT_EQ(read_stats.bytes_read_from_local, 2_mb);
    EXPECT_EQ(read_stats.bytes_read_from_remote, 1_mb);
    EXPECT_EQ(read_stats.probe_downloaded_hit, 2);
    EXPECT_EQ(read_stats.probe_miss, 1);
    EXPECT_EQ(read_stats.async_cache_write_submitted, 1);

    for (int attempt = 0; attempt < 5000 && (cache->async_write_manager()->pending_count() != 0 ||
                                             cache->inflight_write_buffer_index()->count() != 0);
         ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(cache->async_write_manager()->pending_count(), 0);
    EXPECT_EQ(cache->inflight_write_buffer_index()->count(), 0);
}

TEST_F(BlockFileCacheTest, async_write_middle_hit_uses_one_remote_span_and_submits_only_misses) {
    const bool old_enable_async = config::enable_async_file_cache_write;
    const bool old_enable_inflight =
            config::enable_async_file_cache_write_inflight_write_buffer_index;
    const bool old_enable_direct = config::enable_read_cache_file_directly;
    const bool old_enable_peer = config::enable_cache_read_from_peer;
    const int64_t old_block_size = config::file_cache_each_block_size;
    config::enable_async_file_cache_write = true;
    config::enable_async_file_cache_write_inflight_write_buffer_index = true;
    config::enable_read_cache_file_directly = false;
    config::enable_cache_read_from_peer = false;
    config::file_cache_each_block_size = 1_mb;
    Defer restore_config {[&]() {
        config::enable_async_file_cache_write = old_enable_async;
        config::enable_async_file_cache_write_inflight_write_buffer_index = old_enable_inflight;
        config::enable_read_cache_file_directly = old_enable_direct;
        config::enable_cache_read_from_peer = old_enable_peer;
        config::file_cache_each_block_size = old_block_size;
    }};

    reset_async_reader_cache_factory();
    const auto cache_path = caches_dir / "cached_remote_reader_middle_hit";
    std::error_code error;
    fs::remove_all(cache_path, error);
    fs::create_directories(cache_path);
    Defer cleanup_cache {[&]() {
        reset_async_reader_cache_factory();
        std::error_code cleanup_error;
        fs::remove_all(cache_path, cleanup_error);
    }};
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(cache_path.string(), async_reader_cache_settings())
                        .ok());
    auto* cache = FileCacheFactory::instance()->_path_to_cache[cache_path.string()];
    ASSERT_NE(cache, nullptr);
    wait_until_cache_ready(*cache);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
    auto counting_reader = std::make_shared<CountingFileReader>(local_reader);
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(counting_reader, opts);

    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto holder = cache->get_or_set(reader->_cache_hash, 1_mb, 1_mb, cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    const auto& middle_block = holder.file_blocks.front();
    ASSERT_EQ(middle_block->get_or_set_downloader(), FileBlock::get_caller_id());
    const std::string payload(1_mb, '1');
    ASSERT_TRUE(middle_block->append(Slice(payload.data(), payload.size())).ok());
    ASSERT_TRUE(middle_block->finalize().ok());
    {
        std::lock_guard cache_lock(cache->_mutex);
        cache->_files.at(reader->_cache_hash).at(1_mb).atime = 123;
    }

    std::string result(3_mb, '\0');
    FileCacheStatistics read_stats;
    IOContext context;
    context.file_cache_stats = &read_stats;
    const auto hits = cache->_num_hit_blocks->get_value();
    size_t bytes_read = 0;
    ASSERT_TRUE(
            reader->read_at(0, Slice(result.data(), result.size()), &bytes_read, &context).ok());
    EXPECT_EQ(cache->_num_hit_blocks->get_value(), hits);
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result.substr(0, 1_mb), std::string(1_mb, '0'));
    EXPECT_EQ(result.substr(1_mb, 1_mb), std::string(1_mb, '1'));
    EXPECT_EQ(result.substr(2_mb, 1_mb), std::string(1_mb, '2'));
    EXPECT_EQ(counting_reader->read_count(), 1);
    EXPECT_EQ(counting_reader->last_offset(), 0);
    EXPECT_EQ(counting_reader->last_size(), 3_mb);
    EXPECT_EQ(read_stats.bytes_read_from_local, 0);
    EXPECT_EQ(read_stats.bytes_read_from_remote, 3_mb);
    EXPECT_EQ(read_stats.probe_downloaded_hit, 1);
    EXPECT_EQ(read_stats.probe_miss, 2);
    EXPECT_EQ(read_stats.async_cache_write_submitted, 2);
    {
        std::lock_guard cache_lock(cache->_mutex);
        EXPECT_EQ(cache->_files.at(reader->_cache_hash).at(1_mb).atime, 123);
    }

    for (int attempt = 0; attempt < 5000 && (cache->async_write_manager()->pending_count() != 0 ||
                                             cache->inflight_write_buffer_index()->count() != 0);
         ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(cache->async_write_manager()->pending_count(), 0);
    EXPECT_EQ(cache->inflight_write_buffer_index()->count(), 0);
}

TEST_F(BlockFileCacheTest, async_write_backpressure_rolls_back_inflight_entry) {
    const bool old_enable_async = config::enable_async_file_cache_write;
    const bool old_enable_inflight =
            config::enable_async_file_cache_write_inflight_write_buffer_index;
    const bool old_enable_direct = config::enable_read_cache_file_directly;
    const bool old_enable_peer = config::enable_cache_read_from_peer;
    const int64_t old_block_size = config::file_cache_each_block_size;
    config::enable_async_file_cache_write = true;
    config::enable_async_file_cache_write_inflight_write_buffer_index = true;
    config::enable_read_cache_file_directly = false;
    config::enable_cache_read_from_peer = false;
    config::file_cache_each_block_size = 1_mb;
    Defer restore_config {[&]() {
        config::enable_async_file_cache_write = old_enable_async;
        config::enable_async_file_cache_write_inflight_write_buffer_index = old_enable_inflight;
        config::enable_read_cache_file_directly = old_enable_direct;
        config::enable_cache_read_from_peer = old_enable_peer;
        config::file_cache_each_block_size = old_block_size;
    }};

    reset_async_reader_cache_factory();
    const auto cache_path = caches_dir / "cached_remote_reader_backpressure";
    std::error_code error;
    fs::remove_all(cache_path, error);
    fs::create_directories(cache_path);
    Defer cleanup_cache {[&]() {
        reset_async_reader_cache_factory();
        std::error_code cleanup_error;
        fs::remove_all(cache_path, cleanup_error);
    }};
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(cache_path.string(), async_reader_cache_settings())
                        .ok());
    auto* cache = FileCacheFactory::instance()->_path_to_cache[cache_path.string()];
    ASSERT_NE(cache, nullptr);
    wait_until_cache_ready(*cache);
    auto async_write_options = cache->async_write_manager()->options();
    async_write_options.max_pending_bytes = 1_mb;
    ASSERT_TRUE(cache->async_write_manager()->update_options(async_write_options).ok());

    std::mutex mutex;
    std::condition_variable cv;
    bool worker_entered = false;
    bool release_worker = false;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "AsyncCacheWriteManager::_persist_task:before_get_or_set",
            [&](auto&&) {
                std::unique_lock lock(mutex);
                worker_entered = true;
                cv.notify_all();
                cv.wait(lock, [&]() { return release_worker; });
            },
            &guard);
    sync_point->enable_processing();
    Defer clear_sync_point {[&]() {
        {
            std::lock_guard lock(mutex);
            release_worker = true;
        }
        cv.notify_all();
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    }};

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string first_page(4096, '\0');
    FileCacheStatistics first_stats;
    IOContext first_context;
    first_context.file_cache_stats = &first_stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(reader->read_at(0, Slice(first_page.data(), first_page.size()), &bytes_read,
                                &first_context)
                        .ok());
    EXPECT_EQ(first_page, std::string(first_page.size(), '0'));
    EXPECT_EQ(first_stats.async_cache_write_submitted, 1);
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(5), [&]() { return worker_entered; }));
    }

    std::string second_page(4096, '\0');
    FileCacheStatistics second_stats;
    IOContext second_context;
    second_context.file_cache_stats = &second_stats;
    bytes_read = 0;
    ASSERT_TRUE(reader->read_at(1_mb, Slice(second_page.data(), second_page.size()), &bytes_read,
                                &second_context)
                        .ok());
    EXPECT_EQ(second_page, std::string(second_page.size(), '1'));
    EXPECT_EQ(second_stats.async_cache_write_rejected, 1);
    EXPECT_EQ(second_stats.bytes_read_from_remote, 4096);
    EXPECT_EQ(cache->async_write_manager()->pending_count(), 1);
    EXPECT_EQ(cache->inflight_write_buffer_index()->lookup(reader->_cache_hash, 1_mb), nullptr);
    EXPECT_EQ(cache->inflight_write_buffer_index()->count(), 1);

    {
        std::lock_guard lock(mutex);
        release_worker = true;
    }
    cv.notify_all();
    for (int attempt = 0; attempt < 5000 && (cache->async_write_manager()->pending_count() != 0 ||
                                             cache->inflight_write_buffer_index()->count() != 0);
         ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(cache->async_write_manager()->pending_count(), 0);
    EXPECT_EQ(cache->inflight_write_buffer_index()->count(), 0);
}

TEST_F(BlockFileCacheTest, cache_write_mode_is_resolved_for_each_read_context) {
    const bool old_enable_async = config::enable_async_file_cache_write;
    const bool old_enable_peer = config::enable_cache_read_from_peer;
    const std::string old_deploy_mode = config::deploy_mode;
    config::enable_cache_read_from_peer = false;
    Defer restore_config {[&]() {
        config::enable_async_file_cache_write = old_enable_async;
        config::enable_cache_read_from_peer = old_enable_peer;
        config::deploy_mode = old_deploy_mode;
    }};

    reset_async_reader_cache_factory();
    const auto cache_path = caches_dir / "cached_remote_reader_mode_resolution";
    std::error_code error;
    fs::remove_all(cache_path, error);
    fs::create_directories(cache_path);
    Defer cleanup_cache {[&]() {
        reset_async_reader_cache_factory();
        std::error_code cleanup_error;
        fs::remove_all(cache_path, cleanup_error);
    }};
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(cache_path.string(), async_reader_cache_settings())
                        .ok());

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
    IOContext context;

    config::enable_async_file_cache_write = false;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::SYNC_WRITE);
    config::enable_async_file_cache_write = true;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::ASYNC_WRITE);

    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::SYNC_WRITE);
    context.cache_write_mode_override = CacheWriteMode::ASYNC_WRITE;
    context.is_dryrun = true;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::SYNC_WRITE);
    context.is_dryrun = false;
    context.is_warmup = true;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::SYNC_WRITE);

    context.is_warmup = false;
    config::deploy_mode = "cloud";
    config::enable_cache_read_from_peer = true;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::ASYNC_WRITE);
    context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::NO_WRITE);
    context.cache_write_mode_override = CacheWriteMode::ASYNC_WRITE;
    context.bypass_peer_read = true;
    EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::ASYNC_WRITE);

    context.bypass_peer_read = false;
    config::enable_cache_read_from_peer = false;
    context.cache_write_mode_override.reset();
    opts.cache_write_mode = CacheWriteMode::SYNC_WRITE;
    auto sync_reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
    EXPECT_EQ(sync_reader->_resolve_cache_write_mode(&context), CacheWriteMode::SYNC_WRITE);
    context.cache_write_mode_override = CacheWriteMode::ASYNC_WRITE;
    EXPECT_EQ(sync_reader->_resolve_cache_write_mode(&context), CacheWriteMode::ASYNC_WRITE);
}

// All-hit adaptation is shared by sync/async readers. Cold and mixed requests retain their
// original downloader/inflight/writeback semantics rather than pretending a cache hit is EMPTY.
class AdaptiveCachedRemoteFileReaderTest : public AsyncCachedRemoteFileReaderTest {
protected:
    struct NonresidentReads {
        SyncPoint::CallbackGuard guard;
        NonresidentReads() {
            auto* sync = SyncPoint::get_instance();
            sync->set_call_back(
                    "LocalFileReader::pread_nowait",
                    [](auto&& args) {
                        auto* ret = try_any_cast_ret<ssize_t>(args);
                        ret->first = -EAGAIN;
                        ret->second = true;
                    },
                    &guard);
            sync->enable_processing();
        }
        ~NonresidentReads() { SyncPoint::get_instance()->disable_processing(); }
    };

    void mock_nowait_support(bool supported, SyncPoint::CallbackGuard* guard) {
        SyncPoint::get_instance()->set_call_back(
                "LocalFileReader::supports_read_cached",
                [supported](auto&& args) {
                    auto* ret = try_any_cast_ret<bool>(args);
                    ret->first = supported;
                    ret->second = true;
                },
                guard);
    }

    void reset_adaptor() {
        auto& adaptor = cache()->io_adaptor();
        std::lock_guard lock(adaptor._mutex);
        adaptor._buckets = {};
        adaptor._requests_since_probe = 0;
        adaptor._next_probe_bucket = 0;
        adaptor._next_probe_us = 0;
        adaptor._probe_inflight = false;
    }
    std::shared_ptr<CachedRemoteFileReader> external_reader(FileReaderSPtr remote) {
        FileReaderOptions options;
        options.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
        options.cache_base_path = cache()->get_base_path();
        return std::make_shared<CachedRemoteFileReader>(std::move(remote), options);
    }
    void verify_single_block_hit(CachedRemoteFileReader& reader, const std::string& expected,
                                 const IOContext& context) {
        size_t count = 0;
        const auto reads = cache()->_num_read_blocks->get_value();
        const auto hits = cache()->_num_hit_blocks->get_value();
        std::string actual(expected.size(), '\0');
        ASSERT_TRUE(reader.read_at(0, Slice(actual), &count, &context).ok());
        EXPECT_EQ(cache()->_num_read_blocks->get_value(), reads + 1);
        EXPECT_EQ(cache()->_num_hit_blocks->get_value(), hits + 1);
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(count, actual.size());
    }
    void seed_slow_disk() {
        auto& adaptor = cache()->io_adaptor();
        for (size_t bucket = 0; bucket < FileCacheIOAdaptor::BUCKET_COUNT; ++bucket) {
            const size_t bytes = size_t(4096) << (bucket * 2);
            for (int i = 0; i < 50; ++i) {
                adaptor.record_local(bytes, 20000);
                adaptor.record_remote(bytes, 1000);
            }
        }
    }
    void verify_inflight_hit_without_disk(const std::shared_ptr<CachedRemoteFileReader>& reader,
                                          const std::shared_ptr<CountingFileReader>& remote,
                                          IOContext context, const std::string& expected) {
        FileCacheStatistics stats;
        context.enable_file_cache_io_adaptor = true;
        context.file_cache_stats = &stats;
        std::string actual(expected.size(), '\xff');
        size_t count = 0;
        std::future<Status> read;
        {
            // A complete memory hit must finish even while unrelated disk work holds this lock.
            std::lock_guard cache_lock(cache()->_mutex);
            read = std::async(std::launch::async, [&] {
                SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
                return reader->read_at(0, Slice(actual), &count, &context);
            });
            EXPECT_EQ(read.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        }
        ASSERT_TRUE(read.get().ok());
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(count, actual.size());
        EXPECT_EQ(remote->read_count(), 0);
        EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
        EXPECT_EQ(stats.io_adaptor_lookup_count, 0);
        EXPECT_EQ(stats.inflight_write_buffer_index_hit, 1);
        EXPECT_EQ(stats.async_cache_write_submitted, 0);
    }
    void verify_remote_probe_cleanup(int failure) {
        create_cache("adaptive_probe_cleanup");
        auto seed = external_reader(open_remote_file());
        std::string expected(4096, '\0');
        size_t count = 0;
        IOContext context;
        context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
        ASSERT_TRUE(seed->read_at(0, Slice(expected), &count, &context).ok());
        context.enable_file_cache_io_adaptor = true;
        reset_adaptor();
        auto& adaptor = cache()->io_adaptor();
        // Keep local preferred but above the floor so these failure exits own a probe permit.
        for (int i = 0; i < 50; ++i) {
            adaptor.record_local(expected.size(), 6000);
            adaptor.record_remote(expected.size(), 10000);
        }
        adaptor._requests_since_probe = 63;
        auto remote = std::make_shared<CountingFileReader>(open_remote_file());
        remote->fail_reads = failure == 0;
        remote->short_read_size = failure == 1 ? 17 : 0;
        remote->cancel_reads = failure == 2;
        auto reader = external_reader(remote);
        std::string actual(expected.size(), '\xff');
        const auto status = reader->read_at(0, Slice(actual), &count, &context);
        EXPECT_EQ(remote->read_count(), 1);
        // Admission consumes the quota even on cancellation before statistics are merged.
        EXPECT_EQ(adaptor._requests_since_probe, 0);
        EXPECT_FALSE(adaptor._probe_inflight);
        EXPECT_EQ(reader->_io_adaptor_remote_failed.load(), failure != 2);
        if (failure == 2) {
            EXPECT_TRUE(status.is<ErrorCode::CANCELLED>());
        } else {
            ASSERT_TRUE(status.ok());
            EXPECT_EQ(actual, expected);
            EXPECT_EQ(count, expected.size());
        }
    }
    void warm_adaptor_with_real_reads(const std::shared_ptr<CachedRemoteFileReader>& reader,
                                      const std::shared_ptr<CountingFileReader>& remote,
                                      size_t bytes) {
        // Each benchmark group starts with measured service times in the shared controller.
        // Calibration is excluded from the timed steady-state phase in both configurations.
        reset_adaptor();
        IOContext context;
        context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
        context.enable_file_cache_io_adaptor = true;
        std::string buffer(bytes, '\0');
        size_t count = 0;
        for (int sample = 0; sample < 50; ++sample) {
            const auto start = MonotonicNanos();
            ASSERT_TRUE(remote->read_at(0, Slice(buffer), &count, &context).ok());
            ASSERT_EQ(count, bytes);
            cache()->io_adaptor().record_remote(bytes, (MonotonicNanos() - start) / 1000);
        }
        for (int sample = 0; sample < 50; ++sample) {
            ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
            ASSERT_EQ(count, bytes);
        }
    }
};

TEST_F(AdaptiveCachedRemoteFileReaderTest, remote_calls_are_sampled_individually_at_actual_sizes) {
    create_cache("adaptive_remote_call_samples");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    IOContext context;
    context.enable_file_cache_io_adaptor = true;
    ReadStatistics stats;
    std::string small(4096, '\0');
    std::string large(1_mb, '\0');
    size_t count = 0;
    ASSERT_TRUE(reader->_read_remote_at(0, Slice(small), &count, &context, stats).ok());
    ASSERT_TRUE(reader->_read_remote_at(1_mb, Slice(large), &count, &context, stats).ok());
    ASSERT_TRUE(reader->_read_remote_at(2_mb, Slice(small), &count, &context, stats).ok());
    auto& adaptor = cache()->io_adaptor();
    EXPECT_EQ(adaptor._buckets[FileCacheIOAdaptor::bucket_index(small.size())].remote.count, 2);
    EXPECT_EQ(adaptor._buckets[FileCacheIOAdaptor::bucket_index(large.size())].remote.count, 1);
    EXPECT_EQ(remote->read_count(), 3);
    EXPECT_EQ(stats.remote_physical_read_bytes, large.size() + 2 * small.size());
    EXPECT_EQ(stats.local_write_timer, 0);
    EXPECT_EQ(stats.bytes_write_into_file_cache, 0);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, failed_remote_probe_releases_permit) {
    verify_remote_probe_cleanup(0);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, short_remote_probe_releases_permit) {
    verify_remote_probe_cleanup(1);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, cancelled_remote_probe_releases_permit) {
    verify_remote_probe_cleanup(2);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, congested_path_does_not_bypass_healthy_path) {
    NonresidentReads nonresident;
    create_cache("adaptive_healthy_path");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto healthy = external_reader(remote);
    std::string buffer(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(healthy->read_at(0, Slice(buffer), &count, &context).ok());
    create_cache("adaptive_congested_path");
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    const auto previous_reads = remote->read_count();
    ASSERT_TRUE(healthy->read_at(0, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(remote->read_count(), previous_reads);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, recovery_without_fast_history_uses_real_local_reads) {
    NonresidentReads nonresident;
    create_cache("adaptive_recovery_probe");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    seed_slow_disk();
    int64_t now_us = 0;
    auto* sync = SyncPoint::get_instance();
    sync->set_call_back("FileCacheIOAdaptor::select:now_us", [&](auto&& values) {
        now_us += 2'000'000;
        *try_any_cast<int64_t*>(values.back()) = now_us;
    });
    sync->enable_processing();
    Defer cleanup {[&] {
        sync->disable_processing();
        sync->clear_all_call_backs();
    }};
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    context.enable_file_cache_io_adaptor = true;
    std::string actual(expected.size(), '\0');
    for (int i = 0; i < 4096; ++i) {
        ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
        ASSERT_EQ(actual, expected);
    }
    EXPECT_GT(stats.io_adaptor_bypass_count, 0);
    EXPECT_GT(stats.io_adaptor_local_reads, 50);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, hdfs_full_hits_never_attempt_optional_remote_reads) {
    create_cache("adaptive_hdfs");
    auto source = open_remote_file();
    auto seed = external_reader(source);
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(seed->read_at(0, Slice(expected), &count, &context).ok());

    // Known-size handles need no live HDFS connection. A bypass would try to open this handle;
    // excluding it must preserve both the cached bytes and its metadata for subsequent ranges.
    FileHandleCache handles(8, 1, 0);
    FileHandleCache::Accessor accessor;
    bool cache_hit = false;
    ASSERT_TRUE(handles.get_file_handle(nullptr, source->path().native(), 0, source->size(), false,
                                        &accessor, &cache_hit)
                        .ok());
    auto hdfs = std::make_shared<HdfsFileReader>(source->path(), "", std::move(accessor));
    auto reader = external_reader(hdfs);
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    ASSERT_FALSE(reader->_io_adaptor_eligible(expected.size(), &context));
    for (auto mode : {CacheWriteMode::SYNC_WRITE, CacheWriteMode::ASYNC_WRITE}) {
        context.cache_write_mode_override = mode;
        ASSERT_NO_FATAL_FAILURE(verify_single_block_hit(*reader, expected, context));
        ASSERT_NE(hdfs->_handle, nullptr);
        EXPECT_EQ(hdfs->size(), source->size());
        EXPECT_EQ(hdfs->_handle->file(), nullptr);
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, local_full_hits_update_disk_cache_metrics_once) {
    NonresidentReads nonresident;
    create_cache("adaptive_hit_metrics");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string buffer(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    const auto reads = cache()->_num_read_blocks->get_value();
    const auto hits = cache()->_num_hit_blocks->get_value();
    const auto read_bytes = cache()->_total_read_size_metrics->get_value();
    const auto hit_bytes = cache()->_total_hit_size_metrics->get_value();
    const auto no_warmup_reads = cache()->_no_warmup_num_read_blocks->get_value();
    const auto no_warmup_hits = cache()->_no_warmup_num_hit_blocks->get_value();
    context.enable_file_cache_io_adaptor = true;
    for (auto mode : {CacheWriteMode::SYNC_WRITE, CacheWriteMode::ASYNC_WRITE}) {
        context.cache_write_mode_override = mode;
        ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    }
    EXPECT_EQ(cache()->_num_read_blocks->get_value(), reads + 2);
    EXPECT_EQ(cache()->_num_hit_blocks->get_value(), hits + 2);
    EXPECT_EQ(cache()->_total_read_size_metrics->get_value(), read_bytes + 2 * 1_mb);
    EXPECT_EQ(cache()->_total_hit_size_metrics->get_value(), hit_bytes + 2 * 1_mb);
    EXPECT_EQ(cache()->_no_warmup_num_read_blocks->get_value(), no_warmup_reads + 2);
    EXPECT_EQ(cache()->_no_warmup_num_hit_blocks->get_value(), no_warmup_hits + 2);
    EXPECT_EQ(remote->read_count(), 1);

    seed_slow_disk();
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(cache()->_num_read_blocks->get_value(), reads + 2);
    EXPECT_EQ(cache()->_num_hit_blocks->get_value(), hits + 2);
    EXPECT_EQ(remote->read_count(), 2);

    // An incomplete adaptor lookup falls through to get_or_set, which owns miss accounting.
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(1_mb, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(cache()->_num_read_blocks->get_value(), reads + 3);
    EXPECT_EQ(cache()->_num_hit_blocks->get_value(), hits + 2);
    EXPECT_EQ(remote->read_count(), 3);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, full_hit_bypass_preserves_cache_in_both_write_modes) {
    NonresidentReads nonresident;
    create_cache("adaptive_full_hit");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(17, Slice(expected), &count, &context).ok());
    ASSERT_EQ(count, expected.size());
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    const auto cached_blocks = cache()->get_blocks_by_key(reader->_cache_hash).size();
    for (auto mode : {CacheWriteMode::SYNC_WRITE, CacheWriteMode::ASYNC_WRITE}) {
        FileCacheStatistics stats;
        context.file_cache_stats = &stats;
        context.cache_write_mode_override = mode;
        const auto previous_reads = remote->read_count();
        std::string actual(expected.size(), '\0');
        ASSERT_TRUE(reader->read_at(17, Slice(actual), &count, &context).ok());
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(remote->read_count(), previous_reads + 1);
        EXPECT_EQ(remote->last_offset(), 17);
        EXPECT_EQ(remote->last_size(), actual.size());
        EXPECT_EQ(stats.io_adaptor_bypass_count, 1);
        EXPECT_EQ(stats.io_adaptor_bypass_bytes, actual.size());
        EXPECT_EQ(stats.io_adaptor_remote_bytes, actual.size());
        EXPECT_EQ(stats.bytes_read_from_remote, actual.size());
        EXPECT_EQ(stats.bytes_write_into_cache, 0);
        EXPECT_EQ(stats.async_cache_write_submitted, 0);
        EXPECT_EQ(cache()->get_blocks_by_key(reader->_cache_hash).size(), cached_blocks);
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, no_write_full_hit_keeps_cached_data_before_adaptor) {
    create_cache("adaptive_no_write_full_hit");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(17, Slice(expected), &count, &context).ok());
    ASSERT_EQ(count, expected.size());
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    const auto previous_reads = remote->read_count();
    const auto cached_blocks = cache()->get_blocks_by_key(reader->_cache_hash).size();
    std::string actual(expected.size(), '\0');
    ASSERT_TRUE(reader->read_at(17, Slice(actual), &count, &context).ok());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(count, actual.size());
    EXPECT_EQ(remote->read_count(), previous_reads);
    EXPECT_EQ(stats.io_adaptor_lookup_count, 0);
    EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
    EXPECT_EQ(stats.bytes_write_into_cache, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
    EXPECT_EQ(cache()->get_blocks_by_key(reader->_cache_hash).size(), cached_blocks);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, no_write_cold_miss_stays_exact_with_adaptor_enabled) {
    create_cache("adaptive_no_write_cold_miss");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    seed_slow_disk();
    FileCacheStatistics stats;
    IOContext context;
    context.enable_file_cache_io_adaptor = true;
    context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    context.file_cache_stats = &stats;
    std::string actual(64 * 1024, '\0');
    size_t count = 0;
    ASSERT_TRUE(reader->read_at(17, Slice(actual), &count, &context).ok());
    EXPECT_EQ(count, actual.size());
    EXPECT_EQ(actual, std::string(actual.size(), '0'));
    EXPECT_EQ(remote->read_count(), 1);
    EXPECT_EQ(remote->last_offset(), 17);
    EXPECT_EQ(remote->last_size(), actual.size());
    EXPECT_EQ(stats.io_adaptor_lookup_count, 0);
    EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
    EXPECT_EQ(stats.bytes_read_from_remote, actual.size());
    EXPECT_EQ(stats.bytes_write_into_cache, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
    EXPECT_TRUE(cache()->get_blocks_by_key(reader->_cache_hash).empty());
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, recovery_completed_after_coverage_skips_resident_read) {
    create_cache("adaptive_recovery_coverage");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(128 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    ASSERT_EQ(count, expected.size());
    auto block = cache()->get_blocks_by_key(reader->_cache_hash).at(0);
    const size_t old_size = block->range().size();
    ASSERT_GE(old_size, expected.size());
    reset_adaptor();
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;

    // The loader can reconcile a recovered block after the all-hit lookup has pinned it.
    // Simulate this ordering on the existing route-decision seam.
    cache()->_async_open_done = false;
    Defer restore_ready {[&] { cache()->_async_open_done = true; }};
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard recovery_guard;
    SyncPoint::CallbackGuard capability_guard;
    SyncPoint::CallbackGuard read_guard;
    size_t recoveries = 0;
    size_t resident_reads = 0;
    sync->set_call_back(
            "FileCacheIOAdaptor::select:now_us",
            [&](auto&&) {
                ++recoveries;
                std::lock_guard lock(cache()->_mutex);
                cache()->reset_range(reader->_cache_hash, 0, old_size, 64 * 1024, lock);
                cache()->_async_open_done = true;
            },
            &recovery_guard);
    mock_nowait_support(true, &capability_guard);
    sync->set_call_back(
            "LocalFileReader::pread_nowait",
            [&](auto&& args) {
                ++resident_reads;
                auto fd = try_any_cast<int>(args[0]);
                auto* data = try_any_cast<char*>(args[1]);
                auto size = try_any_cast<size_t>(args[2]);
                auto offset = try_any_cast<size_t>(args[3]);
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = ::pread(fd, data, size, static_cast<off_t>(offset));
                ret->second = true;
            },
            &read_guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    const auto before = remote->read_count();
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    std::string actual(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
    EXPECT_EQ(recoveries, 1);
    EXPECT_EQ(block->range().size(), 64 * 1024);
    EXPECT_EQ(resident_reads, 0);
    EXPECT_EQ(remote->read_count(), before + 1);
    EXPECT_EQ(count, expected.size());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(stats.bytes_read_from_remote, expected.size());
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, fd_cache_disabled_or_full_skips_speculative_open) {
    create_cache("adaptive_fd_disabled");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    ASSERT_EQ(count, expected.size());
    std::string sibling(expected.size(), 0);
    ASSERT_TRUE(reader->read_at(1_mb, Slice(sibling), &count, &context).ok());
    ASSERT_TRUE(reader->read_at(1_mb, Slice(sibling), &count, &context).ok());
    ASSERT_TRUE(FDCache::instance()->contains_file_reader({reader->_cache_hash, 1_mb}));
    const auto target_key = std::make_pair(reader->_cache_hash, size_t(0));
    FDCache::instance()->remove_file_reader(target_key);
    ASSERT_FALSE(FDCache::instance()->contains_file_reader(target_key));
    const auto full_limit = static_cast<int64_t>(FDCache::instance()->file_reader_cache_size());
    ASSERT_GT(full_limit, 0);
    reset_adaptor();
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard capability_guard;
    SyncPoint::CallbackGuard open_guard;
    mock_nowait_support(true, &capability_guard);
    size_t opens = 0;
    sync->set_call_back(
            "LocalFileSystem::open_file_impl",
            [&](auto&& args) {
                ++opens;
                auto* ret = try_any_cast_ret<Status>(args);
                ret->second = true;
            },
            &open_guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    const auto before = remote->read_count();
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    for (int64_t limit : {int64_t(0), full_limit}) {
        ASSERT_TRUE(set_fd_limit(limit).ok());
        std::string actual(expected.size(), '\xff');
        ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
        EXPECT_EQ(count, expected.size());
        EXPECT_EQ(actual, expected);
    }
    EXPECT_EQ(opens, 0);
    EXPECT_EQ(remote->read_count(), before + 2);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, speculative_fd_respects_resize_and_unlink) {
    create_cache("adaptive_fd_resize");
    auto reader = external_reader(open_remote_file());
    const auto hash = reader->_cache_hash;
    auto* fds = FDCache::instance();
    std::string buffer(4096, 0);
    size_t count = 0;
    IOContext ctx;
    ctx.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(set_fd_limit(2).ok());
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &ctx).ok());
    ASSERT_TRUE(reader->read_at(1_mb, Slice(buffer), &count, &ctx).ok());
    ASSERT_TRUE(reader->read_at(1_mb, Slice(buffer), &count, &ctx).ok());
    fds->remove_file_reader({hash, 0});
    ASSERT_TRUE(fds->contains_file_reader({hash, 1_mb}));
    ASSERT_EQ(fds->file_reader_cache_size(), 1);

    reset_adaptor();
    seed_slow_disk();
    ctx.enable_file_cache_io_adaptor = true;
    NonresidentReads miss;
    SyncPoint::CallbackGuard capability;
    mock_nowait_support(true, &capability);
    {
        // Shrink after the optimistic room check, while the actual open is in progress.
        SyncPoint::CallbackGuard shrink;
        SyncPoint::get_instance()->set_call_back(
                "LocalFileSystem::open_file_impl",
                [&](auto&&) { EXPECT_TRUE(set_fd_limit(1).ok()); }, &shrink);
        ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &ctx).ok());
        EXPECT_TRUE(fds->contains_file_reader({hash, 1_mb}));
        EXPECT_FALSE(fds->contains_file_reader({hash, 0}));
    }

    ASSERT_TRUE(set_fd_limit(2).ok());
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &ctx).ok());
    std::weak_ptr<FileReader> opened = fds->get_file_reader({hash, 0});
    ASSERT_FALSE(opened.expired());
    const auto path = cache()->get_blocks_by_key(hash).at(0)->get_cache_file();
    ASSERT_TRUE(fs::exists(path));
    ASSERT_TRUE(set_fd_limit(0).ok());
    cache()->remove_if_cached(hash);
    EXPECT_FALSE(fs::exists(path));
    EXPECT_TRUE(opened.expired());
    ASSERT_TRUE(set_fd_limit(2).ok());
    EXPECT_EQ(fds->get_file_reader({hash, 0}), nullptr);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, metadata_lookup_does_not_unpin_speculative_open) {
    create_cache("adaptive_metadata_lookup");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    const auto hash = reader->_cache_hash;
    const AccessKeyAndOffset fd_key {hash, 0};
    auto* fds = FDCache::instance();
    ASSERT_TRUE(set_fd_limit(2).ok());
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext ctx;
    ctx.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &ctx).ok());
    ASSERT_EQ(count, expected.size());
    fds->remove_file_reader(fd_key);

    // The real metadata caller retains only paths, not FileBlockSPtrs that would
    // artificially pin the request's block during the clear.
    const auto paths = FileCacheFactory::instance()->get_cache_file_by_path(hash);
    ASSERT_EQ(paths.size(), 1);
    ASSERT_TRUE(fs::exists(paths[0]));
    reset_adaptor();
    seed_slow_disk();
    ctx.enable_file_cache_io_adaptor = true;

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard capability;
    mock_nowait_support(true, &capability);
    SyncPoint::CallbackGuard open_guard;
    SyncPoint::CallbackGuard read_guard;
    size_t opens = 0;
    size_t attempts = 0;
    std::weak_ptr<FileReader> opened;
    sync->set_call_back(
            "LocalFileSystem::open_file_impl",
            [&](auto&&) {
                if (++opens == 1) {
                    // The active covered read must be pinned even after the clear
                    // drops queued LRU references, and before its descriptor is admitted.
                    const auto summary = cache()->clear_file_cache_sync();
                    EXPECT_NE(summary.find("num_cells_wait_recycle=1"), std::string::npos);
                    EXPECT_TRUE(fs::exists(paths[0]));
                }
            },
            &open_guard);
    sync->set_call_back(
            "LocalFileReader::pread_nowait",
            [&](auto&& args) {
                ++attempts;
                opened = fds->get_file_reader(fd_key);
                EXPECT_FALSE(opened.expired());
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = -EAGAIN;
                ret->second = true;
            },
            &read_guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    const auto before = remote->read_count();
    std::string actual(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &ctx).ok());
    EXPECT_EQ(count, expected.size());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(opens, 1);
    EXPECT_EQ(attempts, 1);
    EXPECT_EQ(remote->read_count(), before + 1);
    EXPECT_EQ(remote->last_offset(), 0);
    EXPECT_EQ(remote->last_size(), expected.size());

    // The clear can finish after the covered request releases its reference.
    // The background recycler may have already queued or completed this removal.
    cache()->clear_file_cache_sync();
    for (int i = 0; i < 5000 && (fs::exists(paths[0]) || !opened.expired()); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_FALSE(fs::exists(paths[0]));
    EXPECT_TRUE(opened.expired());
    EXPECT_FALSE(fds->contains_file_reader(fd_key));
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, unsupported_nowait_skips_local_open) {
    create_cache("adaptive_unsupported_nowait");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    ASSERT_EQ(count, expected.size());
    reset_adaptor();
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    const auto fd_key = std::make_pair(reader->_cache_hash, size_t(0));
    FDCache::instance()->remove_file_reader(fd_key);
    ASSERT_FALSE(FDCache::instance()->contains_file_reader(fd_key));

    size_t open_attempts = 0;
    size_t nowait_attempts = 0;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard capability_guard;
    SyncPoint::CallbackGuard open_guard;
    SyncPoint::CallbackGuard read_guard;
    mock_nowait_support(false, &capability_guard);
    sync->set_call_back(
            "LocalFileSystem::open_file_impl",
            [&](auto&& args) {
                ++open_attempts;
                auto* ret = try_any_cast_ret<Status>(args);
                ret->second = true;
            },
            &open_guard);
    sync->set_call_back(
            "LocalFileReader::pread_nowait",
            [&](auto&& args) {
                ++nowait_attempts;
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = -1;
                ret->second = true;
            },
            &read_guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    const auto before = remote->read_count();
    std::string actual(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(count, expected.size());
    EXPECT_EQ(remote->read_count(), before + 1);
    EXPECT_EQ(open_attempts, 0);
    EXPECT_EQ(nowait_attempts, 0);
    EXPECT_FALSE(FDCache::instance()->contains_file_reader(fd_key));
    EXPECT_EQ(stats.io_adaptor_bypass_count, 1);
    EXPECT_EQ(stats.bytes_read_from_remote, count);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest,
       missing_nowait_cache_file_skips_repeated_optional_opens) {
    create_cache("adaptive_missing_nowait_file");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    std::string warm(1_mb + expected.size(), '\0');
    ASSERT_TRUE(reader->read_at(0, Slice(warm), &count, &context).ok());
    ASSERT_EQ(count, warm.size());
    expected = warm.substr(0, expected.size());
    auto blocks = cache()->get_blocks_by_key(reader->_cache_hash);
    ASSERT_EQ(blocks.size(), 2);
    auto block = blocks.at(0);
    auto healthy = blocks.at(1_mb);
    FDCache::instance()->remove_file_reader(std::make_pair(reader->_cache_hash, size_t(0)));
    std::error_code error;
    ASSERT_TRUE(fs::remove(block->get_cache_file(), error));
    ASSERT_FALSE(error);
    reset_adaptor();
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard capability_guard;
    mock_nowait_support(true, &capability_guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    size_t open_attempts = 0;
    const auto before = remote->read_count();
    {
        SyncPoint::CallbackGuard open_guard;
        sync->set_call_back(
                "LocalFileSystem::open_file_impl",
                [&](auto&& args) {
                    ++open_attempts;
                    auto* ret = try_any_cast_ret<Status>(args);
                    ret->first = Status::NotFound("missing cache block");
                    ret->second = true;
                },
                &open_guard);
        for (size_t i = 0; i < 2; ++i) {
            FileCacheStatistics stats;
            context.file_cache_stats = &stats;
            std::string actual(expected.size(), '\xff');
            ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
            EXPECT_EQ(actual, expected);
            EXPECT_EQ(count, expected.size());
            EXPECT_EQ(remote->read_count(), before + i + 1);
            EXPECT_EQ(stats.io_adaptor_bypass_count, 1);
            EXPECT_EQ(open_attempts, 5);
            EXPECT_FALSE(cache()->is_block_deleting(block));
        }
    }
    // The hint belongs only to the missing block, not the hash or normal cache policy.
    EXPECT_FALSE(cache()->is_block_deleting(healthy));
    EXPECT_TRUE(fs::exists(healthy->get_cache_file()));
    EXPECT_EQ(cache()->get_blocks_by_key(reader->_cache_hash).at(0), block);
    SyncPoint::CallbackGuard read_guard;
    sync->set_call_back(
            "LocalFileReader::pread_nowait",
            [](auto&& args) {
                auto fd = try_any_cast<int>(args[0]);
                auto* data = try_any_cast<char*>(args[1]);
                auto size = try_any_cast<size_t>(args[2]);
                auto offset = try_any_cast<size_t>(args[3]);
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = ::pread(fd, data, size, static_cast<off_t>(offset));
                ret->second = true;
            },
            &read_guard);
    FileCacheStatistics healthy_stats;
    context.file_cache_stats = &healthy_stats;
    std::string actual(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(1_mb, Slice(actual), &count, &context).ok());
    EXPECT_EQ(actual, warm.substr(1_mb, expected.size()));
    EXPECT_EQ(count, expected.size());
    EXPECT_EQ(remote->read_count(), before + 2);
    EXPECT_EQ(healthy_stats.io_adaptor_local_reads, 1);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, nowait_legacy_open_error_does_not_invalidate_cache) {
    create_cache("adaptive_nowait_legacy_error");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    auto blocks = cache()->get_blocks_by_key(reader->_cache_hash);
    ASSERT_EQ(blocks.size(), 1);
    auto block = blocks.begin()->second;
    FDCache::instance()->remove_file_reader(std::make_pair(reader->_cache_hash, size_t(0)));
    reset_adaptor();
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    size_t open_attempts = 0;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard capability_guard;
    SyncPoint::CallbackGuard open_guard;
    mock_nowait_support(true, &capability_guard);
    sync->set_call_back(
            "LocalFileSystem::open_file_impl",
            [&](auto&& args) {
                auto* ret = try_any_cast_ret<Status>(args);
                ++open_attempts;
                ret->first = open_attempts % 5 == 2 ? Status::IOError("legacy alias unreadable")
                                                    : Status::NotFound("alias missing");
                ret->second = true;
            },
            &open_guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    const auto before = remote->read_count();
    for (size_t i = 0; i < 2; ++i) {
        FileCacheStatistics stats;
        context.file_cache_stats = &stats;
        std::string actual(expected.size(), '\xff');
        ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(count, expected.size());
        EXPECT_EQ(remote->read_count(), before + i + 1);
        EXPECT_EQ(open_attempts, 5 * (i + 1));
        EXPECT_EQ(stats.io_adaptor_bypass_count, 1);
        EXPECT_FALSE(cache()->is_block_deleting(block));
        EXPECT_TRUE(fs::exists(block->get_cache_file()));
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, resident_switch_toggles_cross_block_hit_on_same_reader) {
    create_cache("adaptive_resident_hit");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    constexpr size_t offset = 1_mb - 17;
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(offset, Slice(expected), &count, &context).ok());
    ASSERT_EQ(count, expected.size());
    reset_adaptor();
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;

    // Supply the actual bytes from each cached file, without making the test depend on
    // Linux page residency or NOWAIT support on the test host.
    size_t resident_reads = 0;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard capability_guard;
    SyncPoint::CallbackGuard guard;
    mock_nowait_support(true, &capability_guard);
    sync_point->set_call_back(
            "LocalFileReader::pread_nowait",
            [&](auto&& args) {
                ++resident_reads;
                auto fd = try_any_cast<int>(args[0]);
                auto* data = try_any_cast<char*>(args[1]);
                auto size = try_any_cast<size_t>(args[2]);
                auto file_offset = try_any_cast<size_t>(args[3]);
                EXPECT_EQ(file_offset, resident_reads == 1 ? 1_mb - 17 : 0);
                EXPECT_EQ(size, resident_reads == 1 ? 17 : expected.size() - 17);
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = ::pread(fd, data, size, static_cast<off_t>(file_offset));
                ret->second = true;
            },
            &guard);
    sync_point->enable_processing();
    Defer cleanup {[&] { sync_point->disable_processing(); }};
    // With only resident reads disabled, the same adaptor/reader must issue the original GET.
    const char* key = "enable_file_cache_io_adaptor_resident_read";
    const bool previous_setting = config::get_enable_file_cache_io_adaptor_resident_read();
    Defer restore {[&] {
        EXPECT_TRUE(config::set_config(key, previous_setting ? "true" : "false", false).ok());
    }};
    ASSERT_TRUE(config::set_config(key, "false", false).ok());
    const auto before_disabled = remote->read_count();
    FileCacheStatistics disabled;
    context.file_cache_stats = &disabled;
    std::string disabled_result(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(offset, Slice(disabled_result), &count, &context).ok());
    EXPECT_EQ(disabled_result, expected);
    EXPECT_EQ(count, expected.size());
    EXPECT_EQ(remote->read_count(), before_disabled + 1);
    EXPECT_EQ(remote->last_offset(), offset);
    EXPECT_EQ(remote->last_size(), expected.size());
    EXPECT_EQ(resident_reads, 0);
    EXPECT_EQ(disabled.io_adaptor_bypass_count, 1);
    EXPECT_EQ(disabled.io_adaptor_resident_read_attempts, 0);
    EXPECT_EQ(disabled.io_adaptor_resident_read_full_hits, 0);
    EXPECT_EQ(disabled.io_adaptor_resident_read_discarded_bytes, 0);
    EXPECT_EQ(disabled.io_adaptor_resident_read_time_ns, 0);

    ASSERT_TRUE(config::set_config(key, "true", false).ok());
    const auto previous_reads = remote->read_count();
    const auto disk_reads = cache()->_num_read_blocks->get_value();
    const auto disk_hits = cache()->_num_hit_blocks->get_value();
    const auto bucket = FileCacheIOAdaptor::bucket_index(expected.size());
    auto& adaptor = cache()->io_adaptor();
    const auto local_average = adaptor._buckets[bucket].local.average();
    const auto remote_average = adaptor._buckets[bucket].remote.average();
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    std::string actual(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(offset, Slice(actual), &count, &context).ok());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(count, expected.size());
    EXPECT_EQ(resident_reads, 2);
    EXPECT_EQ(stats.io_adaptor_resident_read_attempts, 1);
    EXPECT_EQ(stats.io_adaptor_resident_read_full_hits, 1);
    EXPECT_EQ(stats.io_adaptor_resident_read_discarded_bytes, 0);
    EXPECT_GT(stats.io_adaptor_resident_read_time_ns, 0);
    EXPECT_EQ(stats.local_io_timer, stats.io_adaptor_resident_read_time_ns);
    EXPECT_EQ(remote->read_count(), previous_reads);
    EXPECT_EQ(cache()->_num_read_blocks->get_value(), disk_reads + 2);
    EXPECT_EQ(cache()->_num_hit_blocks->get_value(), disk_hits + 2);
    EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
    EXPECT_EQ(stats.io_adaptor_local_reads, 1);
    EXPECT_EQ(stats.bytes_read_from_local, expected.size());
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
    EXPECT_EQ(stats.bytes_write_into_cache, 0);
    EXPECT_EQ(adaptor._buckets[bucket].local.average(), local_average);
    EXPECT_EQ(adaptor._buckets[bucket].remote.average(), remote_average);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, incomplete_resident_read_retries_entire_remote_range) {
    create_cache("adaptive_resident_fallback");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    constexpr size_t offset = 1_mb - 17;
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(offset, Slice(expected), &count, &context).ok());
    ASSERT_EQ(count, expected.size());
    context.enable_file_cache_io_adaptor = true;
    for (ssize_t short_result : {ssize_t(-EAGAIN), ssize_t(0), ssize_t(3)}) {
        reset_adaptor();
        seed_slow_disk();
        size_t resident_reads = 0;
        auto* sync = SyncPoint::get_instance();
        SyncPoint::CallbackGuard capability_guard;
        SyncPoint::CallbackGuard guard;
        mock_nowait_support(true, &capability_guard);
        sync->set_call_back(
                "LocalFileReader::pread_nowait",
                [&](auto&& args) {
                    // Poison even the first (successful) block to prove the remote request
                    // overwrites the entire buffer, not just the failed suffix.
                    ++resident_reads;
                    auto* data = try_any_cast<char*>(args[1]);
                    auto size = try_any_cast<size_t>(args[2]);
                    memset(data, 'X', size);
                    auto* ret = try_any_cast_ret<ssize_t>(args);
                    ret->first = resident_reads == 1 ? static_cast<ssize_t>(size) : short_result;
                    ret->second = true;
                },
                &guard);
        sync->enable_processing();
        Defer cleanup {[&] { sync->disable_processing(); }};
        FileCacheStatistics stats;
        context.file_cache_stats = &stats;
        std::string actual(expected.size(), '\xff');
        const auto before = remote->read_count();
        const auto disk_reads = cache()->_num_read_blocks->get_value();
        const auto disk_hits = cache()->_num_hit_blocks->get_value();
        ASSERT_TRUE(reader->read_at(offset, Slice(actual), &count, &context).ok());
        EXPECT_EQ(resident_reads, 2);
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(count, expected.size());
        EXPECT_EQ(remote->read_count(), before + 1);
        EXPECT_EQ(cache()->_num_read_blocks->get_value(), disk_reads);
        EXPECT_EQ(cache()->_num_hit_blocks->get_value(), disk_hits);
        EXPECT_EQ(remote->last_offset(), offset);
        EXPECT_EQ(remote->last_size(), count);
        EXPECT_EQ(stats.io_adaptor_bypass_count, 1);
        EXPECT_EQ(stats.io_adaptor_local_reads, 0);
        EXPECT_EQ(stats.io_adaptor_local_time_ns, 0);
        EXPECT_EQ(stats.io_adaptor_resident_read_attempts, 1);
        EXPECT_EQ(stats.io_adaptor_resident_read_full_hits, 0);
        EXPECT_EQ(stats.io_adaptor_resident_read_discarded_bytes, short_result > 0 ? 20 : 17);
        EXPECT_GT(stats.io_adaptor_resident_read_time_ns, 0);
        EXPECT_EQ(stats.local_io_timer, stats.io_adaptor_resident_read_time_ns);
        EXPECT_EQ(stats.bytes_read_from_local, 0);
        EXPECT_EQ(stats.bytes_read_from_remote, count);
        EXPECT_EQ(stats.bytes_write_into_cache, 0);
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, nowait_unsupported_is_remembered_only_by_that_reader) {
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    ssize_t next_result = 0;
    size_t calls = 0;
    sync->set_call_back(
            "LocalFileReader::pread_nowait",
            [&](auto&& args) {
                ++calls;
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = next_result;
                ret->second = true;
            },
            &guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    std::string data(8, '\0');
    for (ssize_t unsupported : {-EOPNOTSUPP, -ENOSYS}) {
        auto first = open_remote_file();
        auto second = open_remote_file();
        ASSERT_TRUE(first && second);
        const auto before = calls;
        next_result = unsupported;
        EXPECT_EQ(first->try_read_cached(0, Slice(data)), 0);
        EXPECT_EQ(calls, before + 1);
        next_result = data.size();
        EXPECT_EQ(first->try_read_cached(0, Slice(data)), 0);
        EXPECT_EQ(calls, before + 1);
        // A separate open of the same file stays eligible, even after transient failures.
        for (ssize_t transient : {-EAGAIN, -EINTR, -EINVAL, 0, 3}) {
            next_result = transient;
            EXPECT_EQ(second->try_read_cached(0, Slice(data)), transient > 0 ? 3 : 0);
        }
        next_result = data.size();
        EXPECT_EQ(second->try_read_cached(0, Slice(data)), data.size());
        EXPECT_EQ(calls, before + 7);
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, real_nowait_reads_warmed_file_when_supported) {
#if defined(__linux__) && defined(RWF_NOWAIT)
    auto reader = open_remote_file();
    // An ASAN interceptor can exist even when the actual libc symbol does not.
    void* libc = ::dlopen("libc.so.6", RTLD_LAZY | RTLD_NOLOAD);
    Defer close_libc {[&] {
        if (libc) {
            ::dlclose(libc);
        }
    }};
    const auto preadv2_fn =
            reinterpret_cast<decltype(&::preadv2)>(libc ? ::dlsym(libc, "preadv2") : nullptr);
    ASSERT_EQ(LocalFileReader::supports_read_cached(), preadv2_fn != nullptr);
    if (!preadv2_fn) {
        std::string actual(64, '\xff');
        EXPECT_EQ(reader->try_read_cached(0, Slice(actual)), 0);
        EXPECT_EQ(actual, std::string(64, '\xff'));
        return;
    }
    const int fd = ::open(tmp_file.c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    Defer close_fd {[&] { ::close(fd); }};
    constexpr size_t offset = 1_mb - 17;
    std::string expected(64, '\0');
    ASSERT_EQ(::pread(fd, expected.data(), expected.size(), offset), expected.size());
    ASSERT_EQ(expected, std::string(17, '0') + std::string(47, '1'));
    std::string independent(expected.size(), '\0');
    struct iovec iov {
        independent.data(), independent.size()
    };
    const auto control = preadv2_fn(fd, &iov, 1, offset, RWF_NOWAIT);
    if (control != static_cast<ssize_t>(expected.size())) {
        GTEST_SKIP() << "Independent NOWAIT read did not return a complete resident range";
    }
    ASSERT_EQ(independent, expected);
    ASSERT_TRUE(LocalFileReader::supports_read_cached());
    std::string actual(expected.size(), '\xff');
    ASSERT_EQ(reader->try_read_cached(offset, Slice(actual)), actual.size());
    EXPECT_EQ(actual, expected);
#else
    GTEST_SKIP() << "RWF_NOWAIT is unavailable on this build";
#endif
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, resident_range_does_not_consume_remote_probe) {
    create_cache("adaptive_resident_probe");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(4096, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    context.enable_file_cache_io_adaptor = true;
    reset_adaptor();
    auto& adaptor = cache()->io_adaptor();
    for (int i = 0; i < 50; ++i) {
        adaptor.record_local(expected.size(), 6000);
        adaptor.record_remote(expected.size(), 10000);
    }
    adaptor._requests_since_probe = 63;
    size_t resident_reads = 0;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard capability_guard;
    SyncPoint::CallbackGuard guard;
    mock_nowait_support(true, &capability_guard);
    sync->set_call_back(
            "LocalFileReader::pread_nowait",
            [&](auto&& args) {
                ++resident_reads;
                auto fd = try_any_cast<int>(args[0]);
                auto* data = try_any_cast<char*>(args[1]);
                auto size = try_any_cast<size_t>(args[2]);
                auto offset = try_any_cast<size_t>(args[3]);
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = ::pread(fd, data, size, static_cast<off_t>(offset));
                ret->second = true;
            },
            &guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    const auto before = remote->read_count();
    std::string actual(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(count, expected.size());
    EXPECT_EQ(resident_reads, 0);
    EXPECT_EQ(remote->read_count(), before + 1);
    EXPECT_EQ(stats.io_adaptor_remote_probes, 1);
    EXPECT_EQ(stats.io_adaptor_resident_read_attempts, 0);
    EXPECT_EQ(stats.bytes_read_from_remote, count);
    EXPECT_FALSE(adaptor._probe_inflight);
    EXPECT_EQ(adaptor._requests_since_probe, 0);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, cross_block_and_eof_ranges_match_on_both_routes) {
    NonresidentReads nonresident;
    create_cache("adaptive_read_ranges");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    for (size_t offset : {size_t(1_mb - 17), reader->size() - 31}) {
        reset_adaptor();
        IOContext context;
        context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
        std::string expected(64 * 1024, '\0');
        size_t count = 0;
        ASSERT_TRUE(reader->read_at(offset, Slice(expected), &count, &context).ok());
        expected.resize(count);
        context.enable_file_cache_io_adaptor = true;
        for (bool bypass : {false, true}) {
            if (bypass) {
                seed_slow_disk();
            }
            const auto previous_reads = remote->read_count();
            FileCacheStatistics stats;
            context.file_cache_stats = &stats;
            std::string actual(64 * 1024, '\xff');
            ASSERT_TRUE(reader->read_at(offset, Slice(actual), &count, &context).ok());
            EXPECT_EQ(count, expected.size());
            EXPECT_EQ(actual.substr(0, count), expected);
            EXPECT_EQ(actual.substr(count), std::string(actual.size() - count, '\xff'));
            EXPECT_EQ(remote->read_count(), previous_reads + size_t(bypass));
            EXPECT_EQ(stats.io_adaptor_bypass_count, int64_t(bypass));
            EXPECT_EQ(stats.io_adaptor_local_reads, int64_t(!bypass));
            EXPECT_EQ(stats.bytes_write_into_cache, 0);
        }
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, disabled_and_metadata_reads_preserve_local_path) {
    create_cache("adaptive_disabled");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string buffer(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    seed_slow_disk();
    const auto previous_reads = remote->read_count();
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(remote->read_count(), previous_reads);
    context.enable_file_cache_io_adaptor = true;
    context.is_index_data = true;
    EXPECT_FALSE(reader->_io_adaptor_eligible(buffer.size(), &context));
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(remote->read_count(), previous_reads);
    context.is_index_data = false;
    context.is_warmup = true;
    EXPECT_FALSE(reader->_io_adaptor_eligible(buffer.size(), &context));
    context.is_warmup = false;
    context.is_dryrun = true;
    EXPECT_FALSE(reader->_io_adaptor_eligible(buffer.size(), &context));
    context.is_dryrun = false;
    context.should_stop = true;
    EXPECT_FALSE(reader->_io_adaptor_eligible(buffer.size(), &context));
    context.should_stop = false;
    context.read_file_cache = false;
    EXPECT_FALSE(reader->_io_adaptor_eligible(buffer.size(), &context));
    context.read_file_cache = true;
    context.is_inverted_index = true;
    EXPECT_FALSE(reader->_io_adaptor_eligible(buffer.size(), &context));
    context.is_inverted_index = false;
    EXPECT_FALSE(reader->_io_adaptor_eligible(0, &context));
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, query_override_does_not_change_other_readers) {
    NonresidentReads nonresident;
    create_cache("adaptive_query_override");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string buffer(64 * 1024, '\0');
    size_t count = 0;
    IOContext enabled;
    enabled.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &enabled).ok());
    seed_slow_disk();
    enabled.enable_file_cache_io_adaptor = true;
    IOContext disabled;
    disabled.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    const auto before = remote->read_count();
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &enabled).ok());
    EXPECT_EQ(remote->read_count(), before + 1);
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &disabled).ok());
    EXPECT_EQ(remote->read_count(), before + 1);
    // An internal-table reader cannot opt into the external-query policy accidentally.
    FileReaderOptions options;
    options.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    options.is_doris_table = true;
    // A valid tablet identity is required before reaching the policy exclusion check.
    options.tablet_id = 1;
    auto internal = std::make_shared<CachedRemoteFileReader>(remote, options);
    EXPECT_FALSE(internal->_io_adaptor_eligible(buffer.size(), &enabled));
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, real_remote_misses_train_only_enabled_queries) {
    create_cache("adaptive_remote_history");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string buffer(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    auto& adaptor = cache()->io_adaptor();
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(adaptor._buckets[FileCacheIOAdaptor::bucket_index(1_mb)].remote.count, 0);
    context.enable_file_cache_io_adaptor = true;
    size_t offset = 0;
    for (auto mode : {CacheWriteMode::SYNC_WRITE, CacheWriteMode::ASYNC_WRITE}) {
        offset += 1_mb;
        reset_adaptor();
        context.cache_write_mode_override = mode;
        ASSERT_TRUE(reader->read_at(offset, Slice(buffer), &count, &context).ok());
        EXPECT_EQ(adaptor._buckets[FileCacheIOAdaptor::bucket_index(1_mb)].remote.count, 1);
        EXPECT_EQ(adaptor._buckets[FileCacheIOAdaptor::bucket_index(buffer.size())].local.count, 0);
        wait_for_async_writes();
        const auto reads = remote->read_count();
        ASSERT_TRUE(reader->read_at(offset, Slice(buffer), &count, &context).ok());
        EXPECT_EQ(remote->read_count(), reads);
        EXPECT_EQ(adaptor._buckets[FileCacheIOAdaptor::bucket_index(1_mb)].remote.count, 1);
        EXPECT_EQ(adaptor._buckets[FileCacheIOAdaptor::bucket_index(buffer.size())].local.count, 1);
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest,
       remote_failure_disables_only_optional_reads_on_that_reader) {
    NonresidentReads nonresident;
    create_cache("adaptive_remote_failure");
    auto seed_reader = external_reader(open_remote_file());
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(seed_reader->read_at(7, Slice(expected), &count, &context).ok());
    context.enable_file_cache_io_adaptor = true;
    for (bool short_read : {false, true}) {
        auto remote = std::make_shared<CountingFileReader>(open_remote_file());
        reset_adaptor();
        seed_slow_disk();
        auto reader = external_reader(remote);
        FileCacheStatistics stats;
        context.file_cache_stats = &stats;
        remote->short_read_size = short_read ? 7 : 0;
        remote->fail_reads = !short_read;
        std::string actual(expected.size(), '\xff');
        const auto previous_reads = remote->read_count();
        ASSERT_TRUE(reader->read_at(7, Slice(actual), &count, &context).ok());
        EXPECT_EQ(actual, expected);
        EXPECT_EQ(count, expected.size());
        EXPECT_EQ(remote->read_count(), previous_reads + 1);
        EXPECT_EQ(stats.io_adaptor_fallback_local, 1);
        EXPECT_EQ(stats.io_adaptor_remote_bytes, short_read ? 7 : 0);
        EXPECT_EQ(stats.bytes_read_from_local, expected.size());
        EXPECT_EQ(stats.bytes_write_into_cache, 0);
        EXPECT_EQ(stats.io_adaptor_remote_failures, 1);
        for (auto mode : {CacheWriteMode::SYNC_WRITE, CacheWriteMode::ASYNC_WRITE}) {
            context.cache_write_mode_override = mode;
            ASSERT_TRUE(reader->read_at(7, Slice(actual), &count, &context).ok());
            EXPECT_EQ(actual, expected);
            EXPECT_EQ(remote->read_count(), previous_reads + 1);
        }
        EXPECT_EQ(stats.io_adaptor_fallback_local, 1);
        EXPECT_EQ(stats.io_adaptor_remote_failures, 1);
        // Optional bypass failures must not suppress the remote reads needed for cold ranges.
        context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
        remote->short_read_size = 0;
        remote->fail_reads = false;
        ASSERT_TRUE(
                reader->read_at(short_read ? 2_mb : 1_mb, Slice(actual), &count, &context).ok());
        EXPECT_EQ(remote->read_count(), previous_reads + 2);
        EXPECT_EQ(actual, std::string(actual.size(), short_read ? '2' : '1'));
        // File-specific errors do not poison the shared controller or a fresh reader.
        auto healthy = external_reader(remote);
        ASSERT_TRUE(healthy->read_at(7, Slice(actual), &count, &context).ok());
        EXPECT_EQ(remote->read_count(), previous_reads + 3);
        EXPECT_EQ(actual, expected);
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, full_hits_keep_hot_blocks_recent_with_async_lru_touch) {
    const auto old_async_touch = config::enable_file_cache_async_touch_on_get_or_set;
    const auto old_qps = config::file_cache_background_block_lru_update_qps_limit;
    config::enable_file_cache_async_touch_on_get_or_set = true;
    // Drain explicitly so eviction order does not depend on a background-thread wakeup.
    config::file_cache_background_block_lru_update_qps_limit = 0;
    Defer restore_config {[&] {
        config::enable_file_cache_async_touch_on_get_or_set = old_async_touch;
        config::file_cache_background_block_lru_update_qps_limit = old_qps;
    }};
    auto settings = async_reader_cache_settings();
    settings.capacity = settings.query_queue_size = 2_mb;
    settings.index_queue_size = settings.disposable_queue_size = 0;
    create_cache("adaptive_lru_touch", settings);
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    std::string buffer(1_mb, '\0');
    size_t count = 0;
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    ASSERT_TRUE(reader->read_at(1_mb, Slice(buffer), &count, &context).ok());
    cache()->clear_need_update_lru_blocks();
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    context.enable_file_cache_io_adaptor = true;
    for (auto mode : {CacheWriteMode::SYNC_WRITE, CacheWriteMode::ASYNC_WRITE}) {
        context.cache_write_mode_override = mode;
        ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
        EXPECT_EQ(buffer, std::string(buffer.size(), '0'));
    }
    EXPECT_EQ(stats.io_adaptor_local_reads, 2);
    EXPECT_EQ(remote->read_count(), 2);
    std::vector<FileBlockSPtr> touched;
    ASSERT_EQ(cache()->_need_update_lru_blocks.drain(10, &touched), 1);
    {
        std::lock_guard lock(cache()->_mutex);
        for (auto& block : touched) {
            cache()->update_block_lru(block, lock);
        }
    }
    // Release the queue's references before checking eviction, so a hot block is not pinned.
    touched.clear();
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(2_mb, Slice(buffer), &count, &context).ok());
    const auto blocks = cache()->get_blocks_by_key(reader->_cache_hash);
    ASSERT_EQ(blocks.size(), 2);
    EXPECT_TRUE(blocks.contains(0));
    EXPECT_FALSE(blocks.contains(1_mb));
    EXPECT_TRUE(blocks.contains(2_mb));
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, cancellation_does_not_fall_back_or_rewrite_cache) {
    NonresidentReads nonresident;
    create_cache("adaptive_cancelled");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string buffer(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    remote->cancel_reads = true;
    const auto previous_reads = remote->read_count();
    auto status = reader->read_at(0, Slice(buffer), &count, &context);
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>());
    EXPECT_EQ(remote->read_count(), previous_reads + 1);
    // Cancellation is propagated, while a subsequent query can still use the intact cache.
    remote->cancel_reads = false;
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(remote->read_count(), previous_reads + 2);
    context.enable_file_cache_io_adaptor = false;
    const auto reads_after_cancel = remote->read_count();
    ASSERT_TRUE(reader->read_at(0, Slice(buffer), &count, &context).ok());
    EXPECT_EQ(remote->read_count(), reads_after_cancel);
    EXPECT_EQ(count, buffer.size());
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, mixed_hit_miss_and_eof_keep_existing_async_semantics) {
    create_cache("adaptive_mixed_range");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string first(1_mb, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(first), &count, &context).ok());
    seed_slow_disk();
    context.enable_file_cache_io_adaptor = true;
    context.cache_write_mode_override = CacheWriteMode::ASYNC_WRITE;
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    std::string actual(2_mb, '\0');
    ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
    EXPECT_EQ(count, actual.size());
    EXPECT_EQ(actual.substr(0, first.size()), first);
    EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
    EXPECT_GT(stats.async_cache_write_submitted, 0);
    wait_for_async_writes();
    ASSERT_TRUE(reader->read_at(reader->size(), Slice(actual), &count, &context).ok());
    EXPECT_EQ(count, 0);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, missing_cache_file_retries_the_complete_range) {
    create_cache("adaptive_missing_file");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    auto blocks = cache()->get_blocks_by_key(reader->_cache_hash);
    ASSERT_FALSE(blocks.empty());
    std::error_code error;
    ASSERT_TRUE(fs::remove(blocks.begin()->second->get_cache_file(), error));
    ASSERT_FALSE(error);
    blocks.clear();
    context.enable_file_cache_io_adaptor = true;
    FileCacheStatistics stats;
    context.file_cache_stats = &stats;
    const auto previous_reads = remote->read_count();
    const auto disk_reads = cache()->_num_read_blocks->get_value();
    std::string actual(expected.size(), '\xff');
    ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(count, actual.size());
    EXPECT_EQ(remote->read_count(), previous_reads + 1);
    EXPECT_EQ(stats.io_adaptor_local_reads, 1);
    EXPECT_GT(stats.io_adaptor_local_time_ns, 0);
    EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
    EXPECT_EQ(cache()->_num_read_blocks->get_value(), disk_reads + 1);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, inflight_payload_still_avoids_remote_reads) {
    create_cache("adaptive_inflight");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    auto* index = cache()->inflight_write_buffer_index();
    AsyncCacheWriteBufferPtr payload;
    ASSERT_TRUE(cache()->async_write_manager()->allocate_tracked_buffer(1_mb, &payload).ok());
    const std::string expected(1_mb, '0');
    memcpy(payload->data(), expected.data(), expected.size());
    auto entry = std::make_shared<InflightWriteBufferEntry>(payload, 0, expected.size(),
                                                            MonotonicMicros());
    ASSERT_EQ(index->insert_if_absent(reader->_cache_hash, 0, entry), nullptr);
    Defer remove_entry {
            [&] { static_cast<void>(index->remove_if(reader->_cache_hash, 0, entry)); }};
    seed_slow_disk();
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::ASYNC_WRITE;
    verify_inflight_hit_without_disk(reader, remote, context, expected);
}

TEST_F(AdaptiveCachedRemoteFileReaderTest,
       read_only_inflight_hit_avoids_disk_after_disabling_async) {
    create_cache("adaptive_read_only_inflight");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    auto* index = cache()->inflight_write_buffer_index();
    AsyncCacheWriteBufferPtr payload;
    ASSERT_TRUE(cache()->async_write_manager()->allocate_tracked_buffer(1_mb, &payload).ok());
    const std::string expected(1_mb, '0');
    memcpy(payload->data(), expected.data(), expected.size());
    auto entry = std::make_shared<InflightWriteBufferEntry>(payload, 0, expected.size(),
                                                            MonotonicMicros());
    ASSERT_EQ(index->insert_if_absent(reader->_cache_hash, 0, entry), nullptr);
    Defer remove_entry {
            [&] { static_cast<void>(index->remove_if(reader->_cache_hash, 0, entry)); }};
    // Disabling new async writes does not invalidate already accepted payloads. A zero query
    // write budget still selects the memory-first remote-only-on-miss planner in this state.
    config::enable_async_file_cache_write = false;
    auto limiter = std::make_shared<RemoteScanCacheWriteLimiter>(TUniqueId(), 0);
    for (const auto mode : {CacheWriteMode::SYNC_WRITE, CacheWriteMode::DEFAULT}) {
        IOContext context;
        if (mode == CacheWriteMode::DEFAULT) {
            context.remote_scan_cache_write_limiter = limiter;
            EXPECT_EQ(reader->_resolve_cache_write_mode(&context), CacheWriteMode::SYNC_WRITE);
        } else {
            context.cache_write_mode_override = mode;
            context.file_cache_miss_policy = FileCacheMissPolicy::REMOTE_ONLY_ON_MISS;
        }
        ASSERT_NO_FATAL_FAILURE(
                verify_inflight_hit_without_disk(reader, remote, context, expected));
    }
}

TEST_F(AdaptiveCachedRemoteFileReaderTest,
       read_only_partial_inflight_hit_reads_complete_remote_range) {
    create_cache("adaptive_read_only_partial_inflight");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    auto* index = cache()->inflight_write_buffer_index();
    AsyncCacheWriteBufferPtr payload;
    ASSERT_TRUE(cache()->async_write_manager()->allocate_tracked_buffer(1_mb, &payload).ok());
    memset(payload->data(), '0', 1_mb);
    auto entry = std::make_shared<InflightWriteBufferEntry>(payload, 0, 1_mb, MonotonicMicros());
    ASSERT_EQ(index->insert_if_absent(reader->_cache_hash, 0, entry), nullptr);
    Defer remove_entry {
            [&] { static_cast<void>(index->remove_if(reader->_cache_hash, 0, entry)); }};
    config::enable_async_file_cache_write = false;
    auto limiter = std::make_shared<RemoteScanCacheWriteLimiter>(TUniqueId(), 0);
    FileCacheStatistics stats;
    IOContext context;
    context.enable_file_cache_io_adaptor = true;
    context.remote_scan_cache_write_limiter = limiter;
    context.file_cache_stats = &stats;
    std::string actual(2_mb, '\xff');
    ReadStatistics partial_stats;
    EXPECT_FALSE(reader->_try_read_from_inflight_buffers(0, Slice(actual), actual.size(), false,
                                                         partial_stats));
    EXPECT_EQ(actual, std::string(actual.size(), '\xff'));
    size_t count = 0;
    ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
    EXPECT_EQ(actual, std::string(1_mb, '0') + std::string(1_mb, '1'));
    EXPECT_EQ(count, actual.size());
    const std::array<size_t, 3> remote_read {remote->read_count(), remote->last_offset(),
                                             remote->last_size()};
    const std::array<size_t, 3> expected_read {1, 0, actual.size()};
    EXPECT_EQ(remote_read, expected_read);
    EXPECT_EQ(stats.inflight_write_buffer_index_hit, 1);
    EXPECT_EQ(stats.inflight_write_buffer_index_miss, 1);
    EXPECT_EQ(stats.bytes_write_into_cache, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
}

// Opt-in end-to-end cache-path benchmark. Injected service times model a congested cache disk;
// the measured wall times are a controlled local experiment, not a production query forecast.
TEST_F(AdaptiveCachedRemoteFileReaderTest, DISABLED_latency_controlled_benchmark) {
    NonresidentReads nonresident;
    create_cache("adaptive_latency_benchmark");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    remote->delay_us = 1000;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "FileBlock::adaptor_benchmark_read",
            [](auto&&) { std::this_thread::sleep_for(std::chrono::microseconds(8000)); }, &guard);
    sync_point->enable_processing();
    Defer cleanup {[&] { sync_point->disable_processing(); }};
    std::vector<int64_t> off_times;
    std::vector<int64_t> on_times;
    for (int round = 0; round < 5; ++round) {
        for (int phase = 0; phase < 2; ++phase) {
            const bool enabled = (round + phase) % 2 == 1;
            ASSERT_NO_FATAL_FAILURE(warm_adaptor_with_real_reads(reader, remote, expected.size()));
            context.enable_file_cache_io_adaptor = enabled;
            FileCacheStatistics stats;
            context.file_cache_stats = &stats;
            std::string actual(expected.size(), '\0');
            const auto start = MonotonicNanos();
            for (int request = 0; request < 200; ++request) {
                ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
                ASSERT_EQ(actual, expected);
                ASSERT_EQ(count, expected.size());
            }
            const auto elapsed = MonotonicNanos() - start;
            (enabled ? on_times : off_times).push_back(elapsed);
            std::cout << "IO_ADAPTOR_BENCH round=" << round << " enabled=" << enabled
                      << " requests=200 request_bytes=" << expected.size()
                      << " local_service_us=8000 remote_service_us=1000 wall_ns=" << elapsed
                      << " bypass_count=" << stats.io_adaptor_bypass_count
                      << " bypass_bytes=" << stats.io_adaptor_bypass_bytes
                      << " local_probe_count=" << stats.io_adaptor_local_probes << std::endl;
            EXPECT_EQ(stats.bytes_write_into_cache, 0);
            if (enabled) {
                EXPECT_GT(stats.io_adaptor_bypass_count, 180);
            } else {
                EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
            }
        }
    }
    std::sort(off_times.begin(), off_times.end());
    std::sort(on_times.begin(), on_times.end());
    std::cout << "IO_ADAPTOR_BENCH_MEDIAN off_ns=" << off_times[2] << " on_ns=" << on_times[2]
              << std::endl;
}

TEST_F(AdaptiveCachedRemoteFileReaderTest, DISABLED_fast_local_latency_controlled_benchmark) {
    create_cache("adaptive_fast_local_benchmark");
    auto remote = std::make_shared<CountingFileReader>(open_remote_file());
    auto reader = external_reader(remote);
    std::string expected(64 * 1024, '\0');
    size_t count = 0;
    IOContext context;
    context.cache_write_mode_override = CacheWriteMode::SYNC_WRITE;
    ASSERT_TRUE(reader->read_at(0, Slice(expected), &count, &context).ok());
    remote->delay_us = 8000;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "FileBlock::adaptor_benchmark_read",
            [](auto&&) { std::this_thread::sleep_for(std::chrono::microseconds(1000)); }, &guard);
    sync_point->enable_processing();
    Defer cleanup {[&] { sync_point->disable_processing(); }};
    std::vector<int64_t> off_times;
    std::vector<int64_t> on_times;
    for (int round = 0; round < 5; ++round) {
        for (int phase = 0; phase < 2; ++phase) {
            const bool enabled = (round + phase) % 2 == 1;
            ASSERT_NO_FATAL_FAILURE(warm_adaptor_with_real_reads(reader, remote, expected.size()));
            context.enable_file_cache_io_adaptor = enabled;
            FileCacheStatistics stats;
            context.file_cache_stats = &stats;
            std::string actual(expected.size(), '\0');
            const auto previous_reads = remote->read_count();
            const auto start = MonotonicNanos();
            for (int request = 0; request < 200; ++request) {
                ASSERT_TRUE(reader->read_at(0, Slice(actual), &count, &context).ok());
                ASSERT_EQ(actual, expected);
                ASSERT_EQ(count, expected.size());
            }
            const auto elapsed = MonotonicNanos() - start;
            (enabled ? on_times : off_times).push_back(elapsed);
            std::cout << "IO_ADAPTOR_FAST_LOCAL_BENCH round=" << round << " enabled=" << enabled
                      << " requests=200 request_bytes=" << expected.size()
                      << " local_service_us=1000 remote_service_us=8000 wall_ns=" << elapsed
                      << " bypass_count=" << stats.io_adaptor_bypass_count << std::endl;
            // Local service stays below 5 ms, so sampling the slower remote path cannot
            // enable bypass and must not add latency to these healthy-cache reads.
            EXPECT_EQ(remote->read_count(), previous_reads);
            EXPECT_EQ(stats.io_adaptor_bypass_count, 0);
            EXPECT_EQ(stats.io_adaptor_local_probes, 0);
            EXPECT_EQ(stats.io_adaptor_remote_probes, 0);
            EXPECT_EQ(stats.bytes_write_into_cache, 0);
        }
    }
    std::sort(off_times.begin(), off_times.end());
    std::sort(on_times.begin(), on_times.end());
    std::cout << "IO_ADAPTOR_FAST_LOCAL_BENCH_MEDIAN off_ns=" << off_times[2]
              << " on_ns=" << on_times[2] << std::endl;
}

} // namespace doris::io
