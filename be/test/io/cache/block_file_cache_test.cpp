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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Interpreters/tests/gtest_lru_file_cache.cpp
// and modified by Doris

#include <butil/iobuf.h>

#include <atomic>
#include <condition_variable>
#include <future>
#include <mutex>

#include "io/cache/block_file_cache_test_common.h"
#include "io/cache/remote_scan_cache_write_limiter.h"
#include "io/cache/shard_mem_cache.h"
#include "io/fs/buffered_reader.h"
#include "storage/olap_define.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
namespace doris::io {

class FileBlockTestAccessor {
    static void set_state(FileBlock& block, FileBlock::State state) {
        block._download_state = state;
    }
    static void set_downloader_id(FileBlock& block, uint64_t id) { block._downloader_id = id; }
    static void set_downloaded_size(FileBlock& block, size_t size) {
        block._downloaded_size = size;
    }
    static Status call_set_downloaded(FileBlock& block) {
        std::lock_guard<std::mutex> lock(block._mutex);
        return block.set_downloaded(lock);
    }
};

namespace {

constexpr size_t kCachedRemoteReaderTinyBlockSize = 4;

io::FileCacheSettings create_cached_remote_reader_tiny_settings(size_t block_size,
                                                                std::string storage = "disk") {
    io::FileCacheSettings settings;
    settings.query_queue_size = 64;
    settings.query_queue_elements = 16;
    settings.index_queue_size = 64;
    settings.index_queue_elements = 16;
    settings.disposable_queue_size = 64;
    settings.disposable_queue_elements = 16;
    settings.capacity = 64;
    settings.max_file_block_size = block_size;
    settings.max_query_cache_size = 0;
    settings.storage = std::move(storage);
    return settings;
}

void clear_cached_remote_reader_factory() {
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

io::BlockFileCache* create_cached_remote_reader_test_cache(const fs::path& cache_path,
                                                           size_t block_size,
                                                           std::string storage = "disk") {
    std::error_code ec;
    fs::remove_all(cache_path, ec);
    if (storage != "memory") {
        fs::create_directories(cache_path);
    }
    const std::string cache_base_path = storage == "memory" ? "memory" : cache_path.string();
    auto st = FileCacheFactory::instance()->create_file_cache(
            cache_base_path,
            create_cached_remote_reader_tiny_settings(block_size, std::move(storage)));
    CHECK(st.ok()) << st;
    auto* cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    CHECK(cache != nullptr) << cache_base_path;
    wait_until_cache_ready(*cache);
    return cache;
}

fs::path create_cached_remote_reader_test_file(const std::string& name, std::string_view content) {
    fs::path file_path = caches_dir / name;
    std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
    CHECK(out.is_open()) << file_path;
    out.write(content.data(), static_cast<std::streamsize>(content.size()));
    out.close();
    return file_path;
}

io::CacheContext create_cached_remote_reader_context(ReadStatistics* stats) {
    io::CacheContext context;
    context.stats = stats;
    context.cache_type = io::FileCacheType::NORMAL;
    return context;
}

void append_cached_remote_reader_block(io::FileBlockSPtr file_block, std::string_view content) {
    ASSERT_EQ(file_block->get_or_set_downloader(), io::FileBlock::get_caller_id());
    const size_t left = file_block->range().left;
    const size_t size = file_block->range().size();
    ASSERT_LE(left + size, content.size());
    // content stores the whole file payload, so this block appends only its own byte range.
    ASSERT_TRUE(file_block->append(Slice(content.data() + left, size)).ok());
    ASSERT_TRUE(file_block->finalize().ok());
}

void append_cached_remote_reader_blockv(io::FileBlockSPtr file_block,
                                        const std::vector<std::string_view>& parts) {
    ASSERT_EQ(file_block->get_or_set_downloader(), io::FileBlock::get_caller_id());
    std::vector<Slice> slices;
    slices.reserve(parts.size());
    size_t total_size = 0;
    for (const auto& part : parts) {
        slices.emplace_back(part.data(), part.size());
        total_size += part.size();
    }
    ASSERT_EQ(total_size, file_block->range().size());
    ASSERT_TRUE(file_block->appendv(slices.data(), slices.size()).ok());
    ASSERT_TRUE(file_block->finalize().ok());
}

void append_cached_remote_reader_block_iobuf(io::FileBlockSPtr file_block,
                                             const std::vector<std::string_view>& parts) {
    ASSERT_EQ(file_block->get_or_set_downloader(), io::FileBlock::get_caller_id());
    butil::IOBuf payload;
    size_t total_size = 0;
    for (const auto& part : parts) {
        payload.append(part.data(), part.size());
        total_size += part.size();
    }
    ASSERT_EQ(total_size, file_block->range().size());
    ASSERT_TRUE(file_block->append_iobuf(payload).ok());
    ASSERT_TRUE(file_block->finalize().ok());
}

size_t count_cached_remote_reader_tmp_files(const fs::path& cache_path) {
    std::error_code ec;
    if (!fs::exists(cache_path, ec)) {
        return 0;
    }

    size_t tmp_file_count = 0;
    for (fs::recursive_directory_iterator it(cache_path, ec), end; it != end && !ec;
         it.increment(ec)) {
        if (!it->is_regular_file()) {
            continue;
        }
        const auto file_name = it->path().filename().string();
        if (file_name.size() >= 4 && file_name.compare(file_name.size() - 4, 4, "_tmp") == 0) {
            ++tmp_file_count;
        }
    }
    return tmp_file_count;
}

FileCacheKey make_test_file_cache_key(std::string_view key_name, size_t offset = 0) {
    return FileCacheKey {.hash = io::BlockFileCache::hash(std::string(key_name)),
                         .offset = offset,
                         .meta = {.expiration_time = 0, .type = FileCacheType::NORMAL}};
}

struct MockFallbackAppendvWriterState {
    int appendv_call_count = 0;
    size_t appendv_slice_count = 0;
    std::string captured;
    size_t bytes_appended = 0;
    FileWriter::State state = FileWriter::State::OPENED;
    bool destroyed = false;
};

class MockFallbackAppendvWriter final : public FileWriter {
public:
    explicit MockFallbackAppendvWriter(
            Status appendv_status = Status::OK(),
            std::shared_ptr<MockFallbackAppendvWriterState> observed_state =
                    std::make_shared<MockFallbackAppendvWriterState>())
            : _appendv_status(std::move(appendv_status)),
              _observed_state(std::move(observed_state)) {}

    ~MockFallbackAppendvWriter() override { _observed_state->destroyed = true; }

    Status close(bool non_block = false) override {
        (void)non_block;
        _observed_state->state = State::CLOSED;
        return Status::OK();
    }

    Status appendv(const Slice* data, size_t data_cnt) override {
        ++_observed_state->appendv_call_count;
        _observed_state->appendv_slice_count = data_cnt;
        if (!_appendv_status.ok()) {
            return _appendv_status;
        }
        for (size_t idx = 0; idx < data_cnt; ++idx) {
            _observed_state->captured.append(data[idx].data, data[idx].size);
            _observed_state->bytes_appended += data[idx].size;
        }
        return Status::OK();
    }

    const Path& path() const override { return _path; }
    size_t bytes_appended() const override { return _observed_state->bytes_appended; }
    State state() const override { return _observed_state->state; }

private:
    Path _path {"mock_fallback_appendv_writer"};
    Status _appendv_status;
    std::shared_ptr<MockFallbackAppendvWriterState> _observed_state;
};

} // namespace

fs::path caches_dir = fs::current_path() / "lru_cache_test";
std::string cache_base_path = caches_dir / "cache1" / "";
std::string tmp_file = caches_dir / "tmp_file";

DORIS_TEST_SUITE_CONFIG(BlockFileCacheTest) {
    declare_block_file_cache_test_config();
}

io::FileCacheSettings cached_remote_reader_cache_settings() {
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
    return settings;
}

void reset_file_cache_factory_for_test() {
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

Status create_cached_remote_reader_cache(const std::string& cache_path, BlockFileCache** cache) {
    reset_file_cache_factory_for_test();
    if (fs::exists(cache_path)) {
        fs::remove_all(cache_path);
    }
    fs::create_directories(cache_path);

    RETURN_IF_ERROR(FileCacheFactory::instance()->create_file_cache(
            cache_path, cached_remote_reader_cache_settings()));
    *cache = FileCacheFactory::instance()->_path_to_cache[cache_path];
    DORIS_CHECK(*cache != nullptr);
    for (int i = 0; i < 100; i++) {
        if ((*cache)->get_async_open_success()) {
            return Status::OK();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return Status::TimedOut("file cache async open timeout for path {}", cache_path);
}

void cleanup_cached_remote_reader_cache(const std::string& cache_path) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_path)) {
        fs::remove_all(cache_path);
    }
    reset_file_cache_factory_for_test();
}

struct FileCacheMetricSnapshot {
    int64_t total = 0;
    int64_t local = 0;
    int64_t remote = 0;
    int64_t peer = 0;
};

FileCacheMetricSnapshot get_file_cache_metric_snapshot() {
    FileCacheStatistics empty_stats;
    FileCacheMetrics::instance().update(&empty_stats);
    std::shared_ptr<AtomicStatistics> stats = FileCacheMetrics::instance().report();
    auto local = stats->num_io_bytes_read_from_cache.load();
    auto remote = stats->num_io_bytes_read_from_remote.load();
    auto peer = stats->num_io_bytes_read_from_peer.load();
    return {.total = local + remote + peer, .local = local, .remote = remote, .peer = peer};
}

void expect_file_cache_metric_delta(const FileCacheMetricSnapshot& before,
                                    const FileCacheMetricSnapshot& after, int64_t local,
                                    int64_t remote, int64_t peer) {
    EXPECT_EQ(after.local - before.local, local);
    EXPECT_EQ(after.remote - before.remote, remote);
    EXPECT_EQ(after.peer - before.peer, peer);
    EXPECT_EQ(after.total - before.total, local + remote + peer);
}

class FailAfterOffsetFileReader : public FileReader {
public:
    FailAfterOffsetFileReader(FileReaderSPtr reader, size_t fail_offset)
            : _reader(std::move(reader)), _fail_offset(fail_offset) {}
    ~FailAfterOffsetFileReader() override = default;

    void set_fail(bool fail) { _fail = fail; }

    Status close() override { return _reader->close(); }

    const Path& path() const override { return _reader->path(); }

    size_t size() const override { return _reader->size(); }

    bool closed() const override { return _reader->closed(); }

    int64_t mtime() const override { return _reader->mtime(); }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const IOContext* io_ctx) override {
        if (_fail && offset >= _fail_offset) {
            *bytes_read = 0;
            return Status::IOError("inject remote read failure at offset {}", offset);
        }
        return _reader->read_at(offset, result, bytes_read, io_ctx);
    }

private:
    FileReaderSPtr _reader;
    size_t _fail_offset;
    bool _fail = false;
};

void assert_range([[maybe_unused]] size_t assert_n, io::FileBlockSPtr file_block,
                  const io::FileBlock::Range& expected_range, io::FileBlock::State expected_state) {
    auto range = file_block->range();
    std::cout << "assert_range num: " << assert_n << std::endl;
    ASSERT_EQ(range.left, expected_range.left);
    ASSERT_EQ(range.right, expected_range.right);
    ASSERT_EQ(file_block->state(), expected_state);
}

std::vector<io::FileBlockSPtr> fromHolder(const io::FileBlocksHolder& holder) {
    return std::vector<io::FileBlockSPtr>(holder.file_blocks.begin(), holder.file_blocks.end());
}

void download(io::FileBlockSPtr file_block, size_t size) {
    const auto& hash = file_block->get_hash_value();
    if (size == 0) {
        size = file_block->range().size();
    }

    std::string data(size, '0');
    Slice result(data.data(), size);
    EXPECT_TRUE(file_block->append(result).ok());
    EXPECT_TRUE(file_block->finalize().ok());
    auto key_str = hash.to_string();
    auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) / (key_str + "_0");
    ASSERT_TRUE(fs::exists(subdir));
}

void download_into_memory(io::FileBlockSPtr file_block, size_t size) {
    if (size == 0) {
        size = file_block->range().size();
    }

    std::string data(size, '0');
    Slice result(data.data(), size);
    EXPECT_TRUE(file_block->append(result).ok());
    EXPECT_TRUE(file_block->finalize().ok());
}

void complete(const io::FileBlocksHolder& holder) {
    for (const auto& file_block : holder.file_blocks) {
        ASSERT_TRUE(file_block->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(file_block);
    }
}

void complete_into_memory(const io::FileBlocksHolder& holder) {
    for (const auto& file_block : holder.file_blocks) {
        ASSERT_TRUE(file_block->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download_into_memory(file_block);
    }
}

io::FileCacheSettings remote_only_on_miss_test_settings() {
    io::FileCacheSettings settings;
    settings.query_queue_size = 8_mb;
    settings.query_queue_elements = 128;
    settings.index_queue_size = 1_mb;
    settings.index_queue_elements = 16;
    settings.disposable_queue_size = 1_mb;
    settings.disposable_queue_elements = 16;
    settings.capacity = 10_mb;
    settings.max_file_block_size = 1_mb;
    settings.max_query_cache_size = 8_mb;
    return settings;
}

TEST_F(BlockFileCacheTest, file_cache_profile_remote_only_on_miss_state_counters) {
    RuntimeProfile profile("file_cache_profile_test");
    FileCacheProfileReporter reporter(&profile);

    FileCacheStatistics stats;
    stats.remote_only_on_miss_triggered = 1;
    stats.remote_only_on_miss_threshold_bytes = 128;
    reporter.update(&stats);
    reporter.update(&stats);

    auto* triggered = profile.get_counter("RemoteOnlyOnMissTriggered");
    auto* threshold_bytes = profile.get_counter("RemoteOnlyOnMissThresholdBytes");
    ASSERT_NE(triggered, nullptr);
    ASSERT_NE(threshold_bytes, nullptr);
    ASSERT_NE(dynamic_cast<RuntimeProfile::HighWaterMarkCounter*>(triggered), nullptr);
    ASSERT_NE(dynamic_cast<RuntimeProfile::HighWaterMarkCounter*>(threshold_bytes), nullptr);
    EXPECT_EQ(triggered->value(), 1);
    EXPECT_EQ(threshold_bytes->value(), 128);

    FileCacheStatistics later_stats;
    later_stats.remote_only_on_miss_threshold_bytes = 64;
    reporter.update(&later_stats);
    EXPECT_EQ(triggered->value(), 1);
    EXPECT_EQ(threshold_bytes->value(), 128);

    later_stats.remote_only_on_miss_threshold_bytes = 256;
    reporter.update(&later_stats);
    EXPECT_EQ(threshold_bytes->value(), 256);
}

TEST_F(BlockFileCacheTest, file_cache_profile_specialized_write_cache_counters) {
    RuntimeProfile profile("file_cache_profile_specialized_write_test");
    FileCacheProfileReporter reporter(&profile);

    FileCacheStatistics stats;
    stats.inverted_index_write_cache_io_timer = 11;
    stats.inverted_index_bytes_write_into_cache = 17;
    stats.segment_footer_index_write_cache_io_timer = 23;
    stats.segment_footer_index_bytes_write_into_cache = 29;
    reporter.update(&stats);

    auto* inverted_index_write_timer = profile.get_counter("InvertedIndexWriteCacheIOUseTimer");
    auto* inverted_index_write_bytes = profile.get_counter("InvertedIndexBytesWriteIntoCache");
    auto* segment_footer_write_timer =
            profile.get_counter("SegmentFooterIndexWriteCacheIOUseTimer");
    auto* segment_footer_write_bytes = profile.get_counter("SegmentFooterIndexBytesWriteIntoCache");
    ASSERT_NE(inverted_index_write_timer, nullptr);
    ASSERT_NE(inverted_index_write_bytes, nullptr);
    ASSERT_NE(segment_footer_write_timer, nullptr);
    ASSERT_NE(segment_footer_write_bytes, nullptr);
    EXPECT_EQ(inverted_index_write_timer->value(), 11);
    EXPECT_EQ(inverted_index_write_bytes->value(), 17);
    EXPECT_EQ(segment_footer_write_timer->value(), 23);
    EXPECT_EQ(segment_footer_write_bytes->value(), 29);
}

TEST_F(BlockFileCacheTest, get_downloaded_blocks_if_fully_covered_is_read_only) {
    const std::string local_cache_path =
            (caches_dir / "remote_only_on_miss_helper_cache" / "").string();
    if (fs::exists(local_cache_path)) {
        fs::remove_all(local_cache_path);
    }
    fs::create_directories(local_cache_path);

    io::BlockFileCache mgr(local_cache_path, cached_remote_reader_cache_settings());
    ASSERT_TRUE(mgr.initialize().ok());
    ASSERT_NO_FATAL_FAILURE(wait_until_cache_ready(mgr));

    ReadStatistics read_stats;
    io::CacheContext context;
    context.stats = &read_stats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("remote_only_on_miss_helper_key");
    const size_t block_size = cached_remote_reader_cache_settings().max_file_block_size;

    auto assert_not_fully_covered = [&](size_t offset, size_t size, size_t expected_blocks_num) {
        io::FileBlocks blocks;
        bool fully_covered = true;
        ASSERT_TRUE(mgr.get_downloaded_blocks_if_fully_covered(key, offset, size, context, &blocks,
                                                               &fully_covered)
                            .ok());
        EXPECT_FALSE(fully_covered);
        EXPECT_TRUE(blocks.empty());
        EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), expected_blocks_num);
    };

    auto assert_fully_covered = [&](size_t offset, size_t size, size_t expected_blocks_size) {
        io::FileBlocks blocks;
        bool fully_covered = false;
        ASSERT_TRUE(mgr.get_downloaded_blocks_if_fully_covered(key, offset, size, context, &blocks,
                                                               &fully_covered)
                            .ok());
        EXPECT_TRUE(fully_covered);
        EXPECT_EQ(blocks.size(), expected_blocks_size);
    };

    assert_not_fully_covered(0, 10, 0);

    complete_into_memory(mgr.get_or_set(key, 0, block_size, context));
    ASSERT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), 1);
    assert_fully_covered(2, 5, 1);
    assert_not_fully_covered(block_size - 4, 8, 1);

    complete_into_memory(mgr.get_or_set(key, block_size, block_size, context));
    ASSERT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), 2);
    assert_fully_covered(block_size - 4, 8, 2);

    complete_into_memory(mgr.get_or_set(key, 2 * block_size, block_size, context));
    ASSERT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), 3);
    assert_fully_covered(block_size - 4, block_size + 8, 3);

    const size_t partial_block_size = 123 * 1024 + 17;
    complete_into_memory(mgr.get_or_set(key, 3 * block_size, partial_block_size, context));
    ASSERT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), 4);
    assert_fully_covered(3 * block_size + 7, 31, 1);
    assert_fully_covered(3 * block_size - 4, 16, 2);
    assert_fully_covered(0, 3 * block_size + partial_block_size, 4);
    assert_not_fully_covered(3 * block_size + partial_block_size - 4, 8, 4);
    assert_not_fully_covered(0, 3 * block_size + partial_block_size + 1, 4);
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_remote_only_on_miss) {
    const std::string local_cache_path =
            (caches_dir / "remote_only_on_miss_reader_cache" / "").string();
    BlockFileCache* cache = nullptr;
    ASSERT_TRUE(create_cached_remote_reader_cache(local_cache_path, &cache).ok());

    {
        const auto remote_file = caches_dir / "remote_only_on_miss_reader_file";
        {
            std::ofstream ofs(remote_file, std::ios::binary | std::ios::trunc);
            ASSERT_TRUE(ofs.is_open());
            for (int i = 0; i < 2; ++i) {
                std::string data(1_mb, static_cast<char>('a' + i));
                ofs.write(data.data(), data.size());
            }
        }

        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(remote_file, &local_reader).ok());
        io::FileReaderOptions opts;
        opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
        opts.is_doris_table = true;
        opts.tablet_id = 10086;
        auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

        auto key = io::BlockFileCache::hash(remote_file.filename().string());
        Defer fd_cache_cleanup {
                [key] { io::FDCache::instance()->remove_file_reader(std::make_pair(key, 0)); }};
        cache->remove_if_cached(key);

        std::string buffer(4_kb, '\0');
        size_t bytes_read = 0;
        io::IOContext io_ctx;
        io::FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        io_ctx.file_cache_miss_policy = io::FileCacheMissPolicy::REMOTE_ONLY_ON_MISS;

        ASSERT_TRUE(reader->read_at(123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(bytes_read, buffer.size());
        EXPECT_EQ(stats.num_remote_io_total, 1);
        EXPECT_EQ(stats.bytes_read_from_remote, buffer.size());
        EXPECT_EQ(stats.num_skip_cache_io_total, 1);
        EXPECT_EQ(stats.bytes_write_into_cache, 0);
        EXPECT_TRUE(cache->get_blocks_by_key(key).empty());

        io::FileCacheStatistics write_back_stats;
        io_ctx.file_cache_stats = &write_back_stats;
        io_ctx.file_cache_miss_policy = io::FileCacheMissPolicy::READ_THROUGH_AND_WRITE_BACK;
        ASSERT_TRUE(reader->read_at(123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(bytes_read, buffer.size());
        EXPECT_GT(write_back_stats.bytes_write_into_cache, 0);
        EXPECT_FALSE(cache->get_blocks_by_key(key).empty());

        io::FileCacheStatistics full_hit_stats;
        io_ctx.file_cache_stats = &full_hit_stats;
        io_ctx.file_cache_miss_policy = io::FileCacheMissPolicy::REMOTE_ONLY_ON_MISS;
        ASSERT_TRUE(reader->read_at(123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(bytes_read, buffer.size());
        EXPECT_EQ(full_hit_stats.num_local_io_total, 1);
        EXPECT_EQ(full_hit_stats.bytes_read_from_local, buffer.size());
        EXPECT_EQ(full_hit_stats.num_remote_io_total, 0);
        EXPECT_EQ(full_hit_stats.bytes_write_into_cache, 0);
    }

    cleanup_cached_remote_reader_cache(local_cache_path);
}

TEST_F(BlockFileCacheTest, remote_scan_cache_write_limiter_strict_budget) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    RemoteScanCacheWriteLimiter state(query_id, 100);

    EXPECT_TRUE(state.enabled());
    EXPECT_TRUE(state.try_admit_cache_write(60));
    EXPECT_EQ(state.admitted_data_bytes(), 60);
    EXPECT_FALSE(state.remote_only_on_miss());
    EXPECT_TRUE(state.try_admit_cache_write(40));
    EXPECT_EQ(state.admitted_data_bytes(), 100);
    EXPECT_FALSE(state.remote_only_on_miss());

    EXPECT_FALSE(state.try_admit_cache_write(1));
    EXPECT_TRUE(state.remote_only_on_miss());
    EXPECT_EQ(state.admitted_data_bytes(), 100);
    EXPECT_FALSE(state.try_admit_cache_write(1));
}

TEST_F(BlockFileCacheTest, remote_scan_cache_write_limiter_threshold_zero_and_negative) {
    TUniqueId query_id;
    query_id.hi = 11;
    query_id.lo = 12;

    RemoteScanCacheWriteLimiter disabled(query_id, -1);
    EXPECT_FALSE(disabled.enabled());
    EXPECT_TRUE(disabled.try_admit_cache_write(1_mb));
    EXPECT_FALSE(disabled.remote_only_on_miss());
    EXPECT_EQ(disabled.admitted_data_bytes(), 0);

    RemoteScanCacheWriteLimiter no_write(query_id, 0);
    EXPECT_TRUE(no_write.enabled());
    EXPECT_TRUE(no_write.remote_only_on_miss());
    EXPECT_FALSE(no_write.try_admit_cache_write(1));
    EXPECT_EQ(no_write.admitted_data_bytes(), 0);
}

TEST_F(BlockFileCacheTest, remote_scan_cache_write_limiter_concurrent_budget) {
    TUniqueId query_id;
    query_id.hi = 3;
    query_id.lo = 4;
    RemoteScanCacheWriteLimiter state(query_id, 100);

    std::atomic<int> admitted_count {0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 32; ++i) {
        threads.emplace_back([&] {
            if (state.try_admit_cache_write(10)) {
                admitted_count.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_LE(admitted_count.load(), 10);
    EXPECT_TRUE(state.remote_only_on_miss());
    EXPECT_LE(state.admitted_data_bytes(), 100);
}

TEST_F(BlockFileCacheTest, get_or_set_remote_scan_cache_write_limiter_admission) {
    const std::string local_cache_path =
            (caches_dir / "remote_only_on_miss_threshold_cache" / "").string();
    if (fs::exists(local_cache_path)) {
        fs::remove_all(local_cache_path);
    }
    fs::create_directories(local_cache_path);

    io::BlockFileCache mgr(local_cache_path, remote_only_on_miss_test_settings());
    ASSERT_TRUE(mgr.initialize().ok());
    // Let the loader see an empty cache before writing blocks. A nonempty cache without a
    // version file can make the loader walk the host filesystem to estimate its file count.
    ASSERT_NO_FATAL_FAILURE(wait_until_cache_ready(mgr));

    TUniqueId query_id;
    query_id.hi = 5;
    query_id.lo = 6;
    RemoteScanCacheWriteLimiter state(query_id, 1_mb);

    ReadStatistics read_stats;
    io::CacheContext context;
    context.stats = &read_stats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.remote_scan_cache_write_limiter = &state;
    context.admit_cache_write_by_remote_scan_limiter = true;

    auto key = io::BlockFileCache::hash("remote_only_on_miss_threshold_key");
    auto first = mgr.get_or_set(key, 0, 1_mb, context);
    ASSERT_EQ(first.file_blocks.size(), 1);
    EXPECT_EQ(first.file_blocks.front()->state(), FileBlock::State::EMPTY);
    complete_into_memory(first);
    EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), 1);
    EXPECT_FALSE(state.remote_only_on_miss());

    auto second = mgr.get_or_set(key, 1_mb, 1_mb, context);
    ASSERT_EQ(second.file_blocks.size(), 1);
    EXPECT_EQ(second.file_blocks.front()->state(), FileBlock::State::SKIP_CACHE);
    EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), 1);
    EXPECT_TRUE(state.remote_only_on_miss());

    auto hit_after_threshold = mgr.get_or_set(key, 0, 1_mb, context);
    ASSERT_EQ(hit_after_threshold.file_blocks.size(), 1);
    EXPECT_EQ(hit_after_threshold.file_blocks.front()->state(), FileBlock::State::DOWNLOADED);
}

TEST_F(BlockFileCacheTest, get_or_set_remote_scan_cache_write_limiter_is_query_wide_for_index) {
    const std::string local_cache_path =
            (caches_dir / "remote_only_on_miss_query_wide_index_cache" / "").string();
    if (fs::exists(local_cache_path)) {
        fs::remove_all(local_cache_path);
    }
    fs::create_directories(local_cache_path);

    io::BlockFileCache mgr(local_cache_path, remote_only_on_miss_test_settings());
    ASSERT_TRUE(mgr.initialize().ok());
    ASSERT_NO_FATAL_FAILURE(wait_until_cache_ready(mgr));

    TUniqueId query_id;
    query_id.hi = 15;
    query_id.lo = 16;
    RemoteScanCacheWriteLimiter state(query_id, 1_mb);

    io::IOContext data_io_ctx;
    data_io_ctx.reader_type = ReaderType::READER_QUERY;
    data_io_ctx.query_id = &query_id;
    data_io_ctx.remote_scan_cache_write_limiter = &state;
    io::CacheContext data_context(&data_io_ctx);
    ReadStatistics data_read_stats;
    data_context.stats = &data_read_stats;
    EXPECT_TRUE(data_context.admit_cache_write_by_remote_scan_limiter);
    EXPECT_EQ(data_context.cache_type, io::FileCacheType::NORMAL);

    auto data_key = io::BlockFileCache::hash("remote_only_on_miss_query_wide_data_key");
    auto data_holder = mgr.get_or_set(data_key, 0, 1_mb, data_context);
    ASSERT_EQ(data_holder.file_blocks.size(), 1);
    EXPECT_EQ(data_holder.file_blocks.front()->state(), FileBlock::State::EMPTY);
    complete_into_memory(data_holder);
    EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::NORMAL), 1);
    EXPECT_FALSE(state.remote_only_on_miss());
    EXPECT_EQ(state.admitted_data_bytes(), 1_mb);

    io::IOContext index_io_ctx;
    index_io_ctx.reader_type = ReaderType::READER_QUERY;
    index_io_ctx.query_id = &query_id;
    index_io_ctx.is_index_data = true;
    index_io_ctx.is_inverted_index = true;
    index_io_ctx.remote_scan_cache_write_limiter = &state;
    io::CacheContext index_context(&index_io_ctx);
    ReadStatistics index_read_stats;
    index_context.stats = &index_read_stats;
    EXPECT_TRUE(index_context.admit_cache_write_by_remote_scan_limiter);
    EXPECT_EQ(index_context.cache_type, io::FileCacheType::INDEX);

    auto index_key = io::BlockFileCache::hash("remote_only_on_miss_query_wide_index_key");
    auto index_holder = mgr.get_or_set(index_key, 0, 1_mb, index_context);
    ASSERT_EQ(index_holder.file_blocks.size(), 1);
    EXPECT_EQ(index_holder.file_blocks.front()->state(), FileBlock::State::SKIP_CACHE);
    EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::INDEX), 0);
    EXPECT_TRUE(state.remote_only_on_miss());
    EXPECT_EQ(state.admitted_data_bytes(), 1_mb);
}

TEST_F(BlockFileCacheTest, get_or_set_remote_scan_cache_write_limiter_segment_meta_config) {
    const std::string local_cache_path =
            (caches_dir / "remote_only_on_miss_query_segment_meta_cache" / "").string();
    if (fs::exists(local_cache_path)) {
        fs::remove_all(local_cache_path);
    }
    fs::create_directories(local_cache_path);

    io::BlockFileCache mgr(local_cache_path, remote_only_on_miss_test_settings());
    ASSERT_TRUE(mgr.initialize().ok());
    ASSERT_NO_FATAL_FAILURE(wait_until_cache_ready(mgr));

    TUniqueId query_id;
    query_id.hi = 25;
    query_id.lo = 26;

    io::IOContext segment_footer_io_ctx;
    segment_footer_io_ctx.reader_type = ReaderType::READER_QUERY;
    segment_footer_io_ctx.query_id = &query_id;
    segment_footer_io_ctx.is_index_data = true;
    segment_footer_io_ctx.is_inverted_index = false;

    test::set_config(config::enable_file_cache_query_limit_segment_meta, false);
    RemoteScanCacheWriteLimiter default_state(query_id, 1_mb);
    segment_footer_io_ctx.remote_scan_cache_write_limiter = &default_state;
    io::CacheContext default_context(&segment_footer_io_ctx);
    ReadStatistics default_read_stats;
    default_context.stats = &default_read_stats;
    EXPECT_FALSE(default_context.admit_cache_write_by_remote_scan_limiter);
    EXPECT_EQ(default_context.cache_type, io::FileCacheType::INDEX);

    auto default_key = io::BlockFileCache::hash("remote_only_on_miss_default_segment_meta_key");
    auto default_holder = mgr.get_or_set(default_key, 0, 1_mb, default_context);
    ASSERT_EQ(default_holder.file_blocks.size(), 1);
    EXPECT_EQ(default_holder.file_blocks.front()->state(), FileBlock::State::EMPTY);
    complete_into_memory(default_holder);
    EXPECT_FALSE(default_state.remote_only_on_miss());
    EXPECT_EQ(default_state.admitted_data_bytes(), 0);
    EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::INDEX), 1);

    test::set_config(config::enable_file_cache_query_limit_segment_meta, true);
    RemoteScanCacheWriteLimiter enabled_state(query_id, 1_mb);
    segment_footer_io_ctx.remote_scan_cache_write_limiter = &enabled_state;
    io::CacheContext enabled_context(&segment_footer_io_ctx);
    ReadStatistics enabled_read_stats;
    enabled_context.stats = &enabled_read_stats;
    EXPECT_TRUE(enabled_context.admit_cache_write_by_remote_scan_limiter);
    EXPECT_EQ(enabled_context.cache_type, io::FileCacheType::INDEX);

    auto enabled_key = io::BlockFileCache::hash("remote_only_on_miss_enabled_segment_meta_key");
    auto first = mgr.get_or_set(enabled_key, 0, 1_mb, enabled_context);
    ASSERT_EQ(first.file_blocks.size(), 1);
    EXPECT_EQ(first.file_blocks.front()->state(), FileBlock::State::EMPTY);
    complete_into_memory(first);
    EXPECT_FALSE(enabled_state.remote_only_on_miss());
    EXPECT_EQ(enabled_state.admitted_data_bytes(), 1_mb);
    EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::INDEX), 2);

    auto second = mgr.get_or_set(enabled_key, 1_mb, 1, enabled_context);
    ASSERT_EQ(second.file_blocks.size(), 1);
    EXPECT_EQ(second.file_blocks.front()->state(), FileBlock::State::SKIP_CACHE);
    EXPECT_TRUE(enabled_state.remote_only_on_miss());
    EXPECT_EQ(enabled_state.admitted_data_bytes(), 1_mb);
    EXPECT_EQ(mgr.get_file_blocks_num(io::FileCacheType::INDEX), 2);
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_specialized_write_cache_stats) {
    const fs::path cache_path = caches_dir / "specialized_write_cache_stats_cache";
    BlockFileCache* cache = nullptr;
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        cleanup_cached_remote_reader_cache(cache_path.string());
    }};

    ASSERT_TRUE(create_cached_remote_reader_cache(cache_path.string(), &cache).ok());

    auto read_and_check = [&](const std::string& name, bool is_inverted_index, int64_t mtime) {
        const auto remote_file = caches_dir / name;
        {
            std::ofstream ofs(remote_file, std::ios::binary | std::ios::trunc);
            ASSERT_TRUE(ofs.is_open());
            ofs << "abcdefghijklmnop";
        }
        Defer cleanup_file {[&]() {
            std::error_code ec;
            fs::remove(remote_file, ec);
        }};

        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(remote_file.string(), &local_reader).ok());
        io::FileReaderOptions opts;
        opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
        opts.is_doris_table = false;
        opts.cache_base_path = cache_path.string();
        opts.mtime = mtime;
        auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

        std::string buffer(4, '#');
        size_t bytes_read = 0;
        io::IOContext io_ctx;
        io::FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        io_ctx.is_index_data = true;
        io_ctx.is_inverted_index = is_inverted_index;

        ASSERT_TRUE(
                reader->read_at(2, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(bytes_read, buffer.size());
        EXPECT_EQ(buffer, "cdef");
        EXPECT_GT(stats.bytes_write_into_cache, 0);

        if (is_inverted_index) {
            EXPECT_EQ(stats.inverted_index_bytes_write_into_cache, stats.bytes_write_into_cache);
            EXPECT_EQ(stats.inverted_index_write_cache_io_timer, stats.write_cache_io_timer);
            EXPECT_EQ(stats.segment_footer_index_bytes_write_into_cache, 0);
            EXPECT_EQ(stats.segment_footer_index_write_cache_io_timer, 0);
        } else {
            EXPECT_EQ(stats.segment_footer_index_bytes_write_into_cache,
                      stats.bytes_write_into_cache);
            EXPECT_EQ(stats.segment_footer_index_write_cache_io_timer, stats.write_cache_io_timer);
            EXPECT_EQ(stats.inverted_index_bytes_write_into_cache, 0);
            EXPECT_EQ(stats.inverted_index_write_cache_io_timer, 0);
        }
    };

    read_and_check("specialized_write_cache_stats_inverted_index", true, 1);
    read_and_check("specialized_write_cache_stats_segment_footer_index", false, 2);
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_policy_remote_only_with_scan_limiter) {
    const std::string local_cache_path =
            (caches_dir / "remote_only_on_miss_policy_with_threshold_reader_cache" / "").string();
    if (fs::exists(local_cache_path)) {
        fs::remove_all(local_cache_path);
    }
    fs::create_directories(local_cache_path);
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(local_cache_path, remote_only_on_miss_test_settings())
                        .ok());
    Defer cleanup_cache {[&] { cleanup_cached_remote_reader_cache(local_cache_path); }};

    const auto remote_file = caches_dir / "remote_only_on_miss_policy_with_threshold_reader_file";
    {
        std::ofstream ofs(remote_file, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(ofs.is_open());
        std::string data(1_mb, 'a');
        ofs.write(data.data(), data.size());
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(remote_file, &local_reader).ok());
    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    auto key = io::BlockFileCache::hash(remote_file.filename().string());
    auto* cache = FileCacheFactory::instance()->get_by_path(key);
    ASSERT_NE(cache, nullptr);
    cache->remove_if_cached(key);

    TUniqueId query_id;
    query_id.hi = 9;
    query_id.lo = 10;
    RemoteScanCacheWriteLimiter state(query_id, 1_mb);

    std::string buffer(4_kb, '\0');
    size_t bytes_read = 0;
    io::IOContext io_ctx;
    io::FileCacheStatistics stats;
    io_ctx.reader_type = ReaderType::READER_QUERY;
    io_ctx.file_cache_stats = &stats;
    io_ctx.file_cache_miss_policy = FileCacheMissPolicy::REMOTE_ONLY_ON_MISS;
    io_ctx.remote_scan_cache_write_limiter = &state;

    ASSERT_TRUE(
            reader->read_at(123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(bytes_read, buffer.size());
    EXPECT_EQ(stats.num_remote_io_total, 1);
    EXPECT_EQ(stats.num_skip_cache_io_total, 1);
    EXPECT_EQ(stats.bytes_write_into_cache, 0);
    EXPECT_FALSE(state.remote_only_on_miss());
    EXPECT_EQ(state.admitted_data_bytes(), 0);
    EXPECT_TRUE(cache->get_blocks_by_key(key).empty());
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_remote_scan_cache_write_limiter) {
    const std::string local_cache_path =
            (caches_dir / "remote_only_on_miss_threshold_reader_cache" / "").string();
    if (fs::exists(local_cache_path)) {
        fs::remove_all(local_cache_path);
    }
    fs::create_directories(local_cache_path);
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(local_cache_path, remote_only_on_miss_test_settings())
                        .ok());
    Defer cleanup_cache {[&] { cleanup_cached_remote_reader_cache(local_cache_path); }};

    const auto remote_file = caches_dir / "remote_only_on_miss_threshold_reader_file";
    {
        std::ofstream ofs(remote_file, std::ios::binary | std::ios::trunc);
        ASSERT_TRUE(ofs.is_open());
        for (int i = 0; i < 3; ++i) {
            std::string data(1_mb, static_cast<char>('a' + i));
            ofs.write(data.data(), data.size());
        }
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(remote_file, &local_reader).ok());
    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    auto key = io::BlockFileCache::hash(remote_file.filename().string());
    Defer fd_cache_cleanup {
            [key] { io::FDCache::instance()->remove_file_reader(std::make_pair(key, 0)); }};
    auto* cache = FileCacheFactory::instance()->get_by_path(key);
    ASSERT_NE(cache, nullptr);
    ASSERT_NO_FATAL_FAILURE(wait_until_cache_ready(*cache));
    cache->remove_if_cached(key);

    TUniqueId query_id;
    query_id.hi = 7;
    query_id.lo = 8;
    RemoteScanCacheWriteLimiter state(query_id, 1_mb);

    std::string buffer(4_kb, '\0');
    size_t bytes_read = 0;
    io::IOContext io_ctx;
    io::FileCacheStatistics stats;
    io_ctx.reader_type = ReaderType::READER_QUERY;
    io_ctx.file_cache_stats = &stats;
    io_ctx.remote_scan_cache_write_limiter = &state;

    ASSERT_TRUE(
            reader->read_at(123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(bytes_read, buffer.size());
    EXPECT_GT(stats.bytes_write_into_cache, 0);
    EXPECT_FALSE(state.remote_only_on_miss());
    EXPECT_EQ(cache->get_blocks_by_key(key).size(), 1);

    io::FileCacheStatistics threshold_stats;
    io_ctx.file_cache_stats = &threshold_stats;
    ASSERT_TRUE(
            reader->read_at(1_mb + 123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                    .ok());
    EXPECT_EQ(bytes_read, buffer.size());
    EXPECT_TRUE(state.remote_only_on_miss());
    EXPECT_EQ(threshold_stats.bytes_write_into_cache, 0);
    EXPECT_EQ(threshold_stats.num_skip_cache_io_total, 1);
    EXPECT_EQ(threshold_stats.remote_only_on_miss_triggered, 1);
    EXPECT_EQ(threshold_stats.remote_only_on_miss_threshold_bytes, 1_mb);
    EXPECT_EQ(cache->get_blocks_by_key(key).size(), 1);

    io::FileCacheStatistics full_hit_stats;
    io_ctx.file_cache_stats = &full_hit_stats;
    ASSERT_TRUE(
            reader->read_at(123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(bytes_read, buffer.size());
    EXPECT_EQ(full_hit_stats.num_local_io_total, 1);
    EXPECT_EQ(full_hit_stats.num_remote_io_total, 0);
    EXPECT_EQ(full_hit_stats.bytes_write_into_cache, 0);

    io::FileCacheStatistics remote_only_stats;
    io_ctx.file_cache_stats = &remote_only_stats;
    ASSERT_TRUE(
            reader->read_at(2_mb + 123, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                    .ok());
    EXPECT_EQ(bytes_read, buffer.size());
    EXPECT_EQ(remote_only_stats.num_remote_io_total, 1);
    EXPECT_EQ(remote_only_stats.num_skip_cache_io_total, 1);
    EXPECT_EQ(remote_only_stats.bytes_write_into_cache, 0);
    EXPECT_EQ(cache->get_blocks_by_key(key).size(), 1);
}

void test_file_cache(io::FileCacheType cache_type) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;

    TUniqueId other_query_id;
    other_query_id.hi = 2;
    other_query_id.lo = 2;

    io::FileCacheSettings settings;
    switch (cache_type) {
    case io::FileCacheType::INDEX:
        settings.index_queue_elements = 5;
        settings.index_queue_size = 30;
        break;
    case io::FileCacheType::NORMAL:
        settings.query_queue_size = 30;
        settings.query_queue_elements = 5;
        break;
    case io::FileCacheType::DISPOSABLE:
        settings.disposable_queue_size = 30;
        settings.disposable_queue_elements = 5;
        break;
    default:
        break;
    }
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context, other_context;
    ReadStatistics rstats;
    context.stats = &rstats;
    other_context.stats = &rstats;
    context.cache_type = other_context.cache_type = cache_type;
    context.query_id = query_id;
    other_context.query_id = other_query_id;
    auto key = io::BlockFileCache::hash("key1");
    {
        io::BlockFileCache mgr(cache_base_path, settings);
        ASSERT_TRUE(mgr.initialize().ok());

        for (int i = 0; i < 100; i++) {
            if (mgr.get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        {
            auto holder = mgr.get_or_set(key, 0, 10, context); /// Add range [0, 9]
            auto blocks = fromHolder(holder);
            /// Range was not present in mgr. It should be added in mgr as one while file block.
            ASSERT_EQ(blocks.size(), 1);
            assert_range(1, blocks[0], io::FileBlock::Range(0, 9), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            assert_range(2, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADING);
            download(blocks[0]);
            assert_range(3, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
        }
        /// Current mgr:    [__________]
        ///                   ^          ^
        ///                   0          9
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 1);
        ASSERT_EQ(mgr.get_used_cache_size(cache_type), 10);
        {
            /// Want range [5, 14], but [0, 9] already in mgr, so only [10, 14] will be put in mgr.
            auto holder = mgr.get_or_set(key, 5, 10, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 2);

            assert_range(4, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(5, blocks[1], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(blocks[1]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[1]);
            assert_range(6, blocks[1], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
        }

        /// Current mgr:    [__________][_____]
        ///                   ^          ^^     ^
        ///                   0          910    14
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 2);
        ASSERT_EQ(mgr.get_used_cache_size(cache_type), 15);

        {
            auto holder = mgr.get_or_set(key, 9, 1, context); /// Get [9, 9]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(7, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
        }
        {
            auto holder = mgr.get_or_set(key, 9, 2, context); /// Get [9, 10]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 2);
            assert_range(8, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(9, blocks[1], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
        }
        {
            auto holder = mgr.get_or_set(key, 10, 1, context); /// Get [10, 10]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(10, blocks[0], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
        }
        complete(mgr.get_or_set(key, 17, 4, context)); /// Get [17, 20]
        complete(mgr.get_or_set(key, 24, 3, context)); /// Get [24, 26]

        /// Current mgr:    [__________][_____]   [____]    [___]
        ///                   ^          ^^     ^   ^    ^    ^   ^
        ///                   0          910    14  17   20   24  26
        ///
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 4);
        ASSERT_EQ(mgr.get_used_cache_size(cache_type), 22);
        {
            auto holder = mgr.get_or_set(key, 0, 31, context); /// Get [0, 25]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 7);
            assert_range(11, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(12, blocks[1], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
            /// Missing [15, 16] should be added in mgr.
            assert_range(13, blocks[2], io::FileBlock::Range(15, 16), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[2]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[2]);

            assert_range(14, blocks[3], io::FileBlock::Range(17, 20),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(15, blocks[4], io::FileBlock::Range(21, 23), io::FileBlock::State::EMPTY);

            assert_range(16, blocks[5], io::FileBlock::Range(24, 26),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(16, blocks[6], io::FileBlock::Range(27, 30),
                         io::FileBlock::State::SKIP_CACHE);
            /// Current mgr:    [__________][_____][   ][____________]
            ///                   ^                       ^            ^
            ///                   0                        20          26
            ///

            /// Range [27, 30] must be evicted in previous getOrSet [0, 25].
            /// Let's not invalidate pointers to returned blocks from range [0, 25] and
            /// as max elements size is reached, next attempt to put something in mgr should fail.
            /// This will also check that [27, 27] was indeed evicted.

            auto holder1 = mgr.get_or_set(key, 27, 4, context);
            auto blocks_1 = fromHolder(holder1); /// Get [27, 30]
            ASSERT_EQ(blocks_1.size(), 1);
            assert_range(17, blocks_1[0], io::FileBlock::Range(27, 30),
                         io::FileBlock::State::SKIP_CACHE);
        }
        /// Current mgr:    [__________][_____][_][____]    [___]
        ///                   ^          ^^     ^   ^    ^    ^   ^
        ///                   0          910    14  17   20   24  26
        ///
        {
            auto holder = mgr.get_or_set(key, 12, 10, context); /// Get [12, 21]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 4);

            assert_range(18, blocks[0], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(19, blocks[1], io::FileBlock::Range(15, 16),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(20, blocks[2], io::FileBlock::Range(17, 20),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(21, blocks[3], io::FileBlock::Range(21, 21), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(blocks[3]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[3]);
            ASSERT_TRUE(blocks[3]->state() == io::FileBlock::State::DOWNLOADED);
        }
        /// Current mgr:    [__________][_____][_][____][_]    [___]
        ///                   ^          ^^     ^   ^    ^       ^   ^
        ///                   0          910    14  17   20      24  26

        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 6);
        {
            auto holder = mgr.get_or_set(key, 23, 5, context); /// Get [23, 28]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 3);

            assert_range(22, blocks[0], io::FileBlock::Range(23, 23), io::FileBlock::State::EMPTY);
            assert_range(23, blocks[1], io::FileBlock::Range(24, 26),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(24, blocks[2], io::FileBlock::Range(27, 27), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            ASSERT_TRUE(blocks[2]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            download(blocks[2]);
        }
        /// Current mgr:    [__________][_____][_][____][_]  [_][___][_]
        ///                   ^          ^^     ^   ^    ^        ^   ^
        ///                   0          910    14  17   20       24  26

        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 8);
        {
            auto holder5 = mgr.get_or_set(key, 2, 3, context); /// Get [2, 4]
            auto s5 = fromHolder(holder5);
            ASSERT_EQ(s5.size(), 1);
            assert_range(25, s5[0], io::FileBlock::Range(0, 9), io::FileBlock::State::DOWNLOADED);

            auto holder1 = mgr.get_or_set(key, 30, 2, context); /// Get [30, 31]
            auto s1 = fromHolder(holder1);
            ASSERT_EQ(s1.size(), 1);
            assert_range(26, s1[0], io::FileBlock::Range(30, 31), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(s1[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(s1[0]);

            /// Current mgr:    [__________][_____][_][____][_]  [_][___][_]    [__]
            ///                   ^          ^^     ^   ^    ^        ^   ^  ^    ^  ^
            ///                   0          910    14  17   20       24  26 27   30 31

            auto holder2 = mgr.get_or_set(key, 23, 1, context); /// Get [23, 23]
            auto s2 = fromHolder(holder2);
            ASSERT_EQ(s2.size(), 1);

            auto holder3 = mgr.get_or_set(key, 24, 3, context); /// Get [24, 26]
            auto s3 = fromHolder(holder3);
            ASSERT_EQ(s3.size(), 1);

            auto holder4 = mgr.get_or_set(key, 27, 1, context); /// Get [27, 27]
            auto s4 = fromHolder(holder4);
            ASSERT_EQ(s4.size(), 1);

            /// All mgr is now unreleasable because pointers are still hold
            auto holder6 = mgr.get_or_set(key, 0, 40, context);
            auto f = fromHolder(holder6);
            ASSERT_EQ(f.size(), 12);

            assert_range(29, f[9], io::FileBlock::Range(28, 29), io::FileBlock::State::SKIP_CACHE);
            assert_range(30, f[11], io::FileBlock::Range(32, 39), io::FileBlock::State::SKIP_CACHE);
        }
        {
            auto holder = mgr.get_or_set(key, 2, 3, context); /// Get [2, 4]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(31, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
        }
        // Current cache:    [__________][_____][_][____][_]  [_][___][_]    [__]
        //                   ^          ^^     ^   ^    ^        ^   ^  ^    ^  ^
        //                   0          910    14  17   20       24  26 27   30 31

        {
            auto holder = mgr.get_or_set(key, 25, 5, context); /// Get [25, 29]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 3);

            assert_range(32, blocks[0], io::FileBlock::Range(24, 26),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(33, blocks[1], io::FileBlock::Range(27, 27),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(34, blocks[2], io::FileBlock::Range(28, 29), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[2]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            ASSERT_TRUE(blocks[2]->state() == io::FileBlock::State::DOWNLOADING);

            bool lets_start_download = false;
            std::mutex mutex;
            std::condition_variable cv;

            std::thread other_1([&] {
                SCOPED_INIT_THREAD_CONTEXT();
                auto holder_2 =
                        mgr.get_or_set(key, 25, 5, other_context); /// Get [25, 29] once again.
                auto blocks_2 = fromHolder(holder_2);
                ASSERT_EQ(blocks.size(), 3);

                assert_range(35, blocks_2[0], io::FileBlock::Range(24, 26),
                             io::FileBlock::State::DOWNLOADED);
                assert_range(36, blocks_2[1], io::FileBlock::Range(27, 27),
                             io::FileBlock::State::DOWNLOADED);
                assert_range(37, blocks_2[2], io::FileBlock::Range(28, 29),
                             io::FileBlock::State::DOWNLOADING);

                ASSERT_TRUE(blocks[2]->get_or_set_downloader() != io::FileBlock::get_caller_id());
                ASSERT_TRUE(blocks[2]->state() == io::FileBlock::State::DOWNLOADING);

                {
                    std::lock_guard lock(mutex);
                    lets_start_download = true;
                }
                cv.notify_one();

                while (blocks_2[2]->wait() == io::FileBlock::State::DOWNLOADING) {
                }
                ASSERT_TRUE(blocks_2[2]->state() == io::FileBlock::State::DOWNLOADED);
            });

            {
                std::unique_lock lock(mutex);
                cv.wait(lock, [&] { return lets_start_download; });
            }

            download(blocks[2]);
            ASSERT_TRUE(blocks[2]->state() == io::FileBlock::State::DOWNLOADED);

            other_1.join();
        }
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 9);
        // Current cache:    [__________][_____][_][____][_]  [_][___][_]    [__]
        //                   ^          ^^     ^   ^    ^        ^   ^  ^    ^  ^
        //                   0          910    14  17   20       24  26 27   30 31

        {
            /// Now let's check the similar case but getting ERROR state after block->wait(), when
            /// state is changed not manually via block->complete(state) but from destructor of holder
            /// and notify_all() is also called from destructor of holder.

            std::optional<io::FileBlocksHolder> holder;
            holder.emplace(mgr.get_or_set(key, 3, 23, context)); /// Get [3, 25]

            auto blocks = fromHolder(*holder);
            ASSERT_EQ(blocks.size(), 8);

            assert_range(38, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(39, blocks[5], io::FileBlock::Range(22, 22), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[5]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            ASSERT_TRUE(blocks[5]->state() == io::FileBlock::State::DOWNLOADING);

            bool lets_start_download = false;
            std::mutex mutex;
            std::condition_variable cv;

            std::thread other_1([&] {
                SCOPED_INIT_THREAD_CONTEXT();
                auto holder_2 =
                        mgr.get_or_set(key, 3, 23, other_context); /// Get [3, 25] once again
                auto blocks_2 = fromHolder(*holder);
                ASSERT_EQ(blocks_2.size(), 8);

                assert_range(41, blocks_2[0], io::FileBlock::Range(0, 9),
                             io::FileBlock::State::DOWNLOADED);
                assert_range(42, blocks_2[5], io::FileBlock::Range(22, 22),
                             io::FileBlock::State::DOWNLOADING);

                ASSERT_TRUE(blocks_2[5]->get_downloader() != io::FileBlock::get_caller_id());
                ASSERT_TRUE(blocks_2[5]->state() == io::FileBlock::State::DOWNLOADING);

                {
                    std::lock_guard lock(mutex);
                    lets_start_download = true;
                }
                cv.notify_one();

                while (blocks_2[5]->wait() == io::FileBlock::State::DOWNLOADING) {
                }
                ASSERT_TRUE(blocks_2[5]->state() == io::FileBlock::State::EMPTY);
                ASSERT_TRUE(blocks_2[5]->get_or_set_downloader() == io::FileBlock::get_caller_id());
                download(blocks_2[5]);
            });

            {
                std::unique_lock lock(mutex);
                cv.wait(lock, [&] { return lets_start_download; });
            }
            holder.reset();
            other_1.join();
            ASSERT_TRUE(blocks[5]->state() == io::FileBlock::State::DOWNLOADED);
        }
    }
    // Current cache:    [__________][_][____][_]  [_][___][_]    [__]
    //                   ^          ^   ^    ^        ^   ^  ^    ^  ^
    //                   0          9  17   20       24  26 27   30 31
    {
        /// Test LRUCache::restore().

        io::BlockFileCache cache2(cache_base_path, settings);
        ASSERT_TRUE(cache2.initialize().ok());
        for (int i = 0; i < 100; i++) {
            if (cache2.get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        auto holder1 = cache2.get_or_set(key, 2, 28, context); /// Get [2, 29]

        auto blocks1 = fromHolder(holder1);
        ASSERT_EQ(blocks1.size(), 10);

        assert_range(44, blocks1[0], io::FileBlock::Range(0, 9), io::FileBlock::State::DOWNLOADED);
        assert_range(45, blocks1[1], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);
        assert_range(45, blocks1[2], io::FileBlock::Range(15, 16),
                     io::FileBlock::State::DOWNLOADED);
        assert_range(46, blocks1[3], io::FileBlock::Range(17, 20),
                     io::FileBlock::State::DOWNLOADED);
        assert_range(47, blocks1[4], io::FileBlock::Range(21, 21),
                     io::FileBlock::State::DOWNLOADED);
    }

    {
        /// Test max file block size
        std::string cache_path2 = caches_dir / "cache2";
        if (fs::exists(cache_path2)) {
            fs::remove_all(cache_path2);
        }
        fs::create_directories(cache_path2);
        auto settings2 = settings;
        settings2.index_queue_elements = 5;
        settings2.index_queue_size = 30;
        settings2.disposable_queue_size = 0;
        settings2.disposable_queue_elements = 0;
        settings2.query_queue_size = 0;
        settings2.query_queue_elements = 0;
        settings2.max_file_block_size = 10;
        io::BlockFileCache cache2(cache_path2, settings2);
        ASSERT_TRUE(cache2.initialize().ok());
        for (int i = 0; i < 100; i++) {
            if (cache2.get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        auto holder1 = cache2.get_or_set(key, 0, 25, context); /// Get [0, 24]
        auto blocks1 = fromHolder(holder1);

        ASSERT_EQ(blocks1.size(), 3);
        assert_range(48, blocks1[0], io::FileBlock::Range(0, 9), io::FileBlock::State::EMPTY);
        assert_range(49, blocks1[1], io::FileBlock::Range(10, 19), io::FileBlock::State::EMPTY);
        assert_range(50, blocks1[2], io::FileBlock::Range(20, 24), io::FileBlock::State::EMPTY);
    }
}

void test_file_cache_memory_storage(io::FileCacheType cache_type) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;

    TUniqueId other_query_id;
    other_query_id.hi = 2;
    other_query_id.lo = 2;

    io::FileCacheSettings settings;
    switch (cache_type) {
    case io::FileCacheType::INDEX:
        settings.index_queue_elements = 5;
        settings.index_queue_size = 30;
        break;
    case io::FileCacheType::NORMAL:
        settings.query_queue_size = 30;
        settings.query_queue_elements = 5;
        break;
    case io::FileCacheType::DISPOSABLE:
        settings.disposable_queue_size = 30;
        settings.disposable_queue_elements = 5;
        break;
    default:
        break;
    }
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    settings.storage = "memory";
    io::CacheContext context, other_context;
    ReadStatistics rstats;
    context.stats = &rstats;
    other_context.stats = &rstats;
    context.cache_type = other_context.cache_type = cache_type;
    context.query_id = query_id;
    other_context.query_id = other_query_id;
    auto key = io::BlockFileCache::hash("key1");
    {
        io::BlockFileCache mgr(cache_base_path, settings);
        ASSERT_TRUE(mgr.initialize().ok());

        for (int i = 0; i < 100; i++) {
            if (mgr.get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        {
            auto holder = mgr.get_or_set(key, 0, 10, context); /// Add range [0, 9]
            auto blocks = fromHolder(holder);
            /// Range was not present in mgr. It should be added in mgr as one while file block.
            ASSERT_EQ(blocks.size(), 1);
            assert_range(1, blocks[0], io::FileBlock::Range(0, 9), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            assert_range(2, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADING);
            download_into_memory(blocks[0]);
            assert_range(3, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
        }
        /// Current mgr:    [__________]
        ///                   ^          ^
        ///                   0          9
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 1);
        ASSERT_EQ(mgr.get_used_cache_size(cache_type), 10);
        {
            /// Want range [5, 14], but [0, 9] already in mgr, so only [10, 14] will be put in mgr.
            auto holder = mgr.get_or_set(key, 5, 10, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 2);

            assert_range(4, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(5, blocks[1], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(blocks[1]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download_into_memory(blocks[1]);
            assert_range(6, blocks[1], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
        }

        /// Current mgr:    [__________][_____]
        ///                   ^          ^^     ^
        ///                   0          910    14
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 2);
        ASSERT_EQ(mgr.get_used_cache_size(cache_type), 15);

        {
            auto holder = mgr.get_or_set(key, 9, 1, context); /// Get [9, 9]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(7, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
        }
        {
            auto holder = mgr.get_or_set(key, 9, 2, context); /// Get [9, 10]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 2);
            assert_range(8, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(9, blocks[1], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
        }
        {
            auto holder = mgr.get_or_set(key, 10, 1, context); /// Get [10, 10]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(10, blocks[0], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
        }
        complete_into_memory(mgr.get_or_set(key, 17, 4, context)); /// Get [17, 20]
        complete_into_memory(mgr.get_or_set(key, 24, 3, context)); /// Get [24, 26]

        /// Current mgr:    [__________][_____]   [____]    [___]
        ///                   ^          ^^     ^   ^    ^    ^   ^
        ///                   0          910    14  17   20   24  26
        ///
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 4);
        ASSERT_EQ(mgr.get_used_cache_size(cache_type), 22);
        {
            auto holder = mgr.get_or_set(key, 0, 31, context); /// Get [0, 25]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 7);
            assert_range(11, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(12, blocks[1], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
            /// Missing [15, 16] should be added in mgr.
            assert_range(13, blocks[2], io::FileBlock::Range(15, 16), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[2]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download_into_memory(blocks[2]);

            assert_range(14, blocks[3], io::FileBlock::Range(17, 20),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(15, blocks[4], io::FileBlock::Range(21, 23), io::FileBlock::State::EMPTY);

            assert_range(16, blocks[5], io::FileBlock::Range(24, 26),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(16, blocks[6], io::FileBlock::Range(27, 30),
                         io::FileBlock::State::SKIP_CACHE);
            /// Current mgr:    [__________][_____][   ][____________]
            ///                   ^                       ^            ^
            ///                   0                        20          26
            ///

            /// Range [27, 30] must be evicted in previous getOrSet [0, 25].
            /// Let's not invalidate pointers to returned blocks from range [0, 25] and
            /// as max elements size is reached, next attempt to put something in mgr should fail.
            /// This will also check that [27, 27] was indeed evicted.

            auto holder1 = mgr.get_or_set(key, 27, 4, context);
            auto blocks_1 = fromHolder(holder1); /// Get [27, 30]
            ASSERT_EQ(blocks_1.size(), 1);
            assert_range(17, blocks_1[0], io::FileBlock::Range(27, 30),
                         io::FileBlock::State::SKIP_CACHE);
        }
        /// Current mgr:    [__________][_____][_][____]    [___]
        ///                   ^          ^^     ^   ^    ^    ^   ^
        ///                   0          910    14  17   20   24  26
        ///
        {
            auto holder = mgr.get_or_set(key, 12, 10, context); /// Get [12, 21]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 4);

            assert_range(18, blocks[0], io::FileBlock::Range(10, 14),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(19, blocks[1], io::FileBlock::Range(15, 16),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(20, blocks[2], io::FileBlock::Range(17, 20),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(21, blocks[3], io::FileBlock::Range(21, 21), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(blocks[3]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download_into_memory(blocks[3]);
            ASSERT_TRUE(blocks[3]->state() == io::FileBlock::State::DOWNLOADED);
        }
        /// Current mgr:    [__________][_____][_][____][_]    [___]
        ///                   ^          ^^     ^   ^    ^       ^   ^
        ///                   0          910    14  17   20      24  26

        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 6);
        {
            auto holder = mgr.get_or_set(key, 23, 5, context); /// Get [23, 28]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 3);

            assert_range(22, blocks[0], io::FileBlock::Range(23, 23), io::FileBlock::State::EMPTY);
            assert_range(23, blocks[1], io::FileBlock::Range(24, 26),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(24, blocks[2], io::FileBlock::Range(27, 27), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            ASSERT_TRUE(blocks[2]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download_into_memory(blocks[0]);
            download_into_memory(blocks[2]);
        }
        /// Current mgr:    [__________][_____][_][____][_]  [_][___][_]
        ///                   ^          ^^     ^   ^    ^        ^   ^
        ///                   0          910    14  17   20       24  26

        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 8);
        {
            auto holder5 = mgr.get_or_set(key, 2, 3, context); /// Get [2, 4]
            auto s5 = fromHolder(holder5);
            ASSERT_EQ(s5.size(), 1);
            assert_range(25, s5[0], io::FileBlock::Range(0, 9), io::FileBlock::State::DOWNLOADED);

            auto holder1 = mgr.get_or_set(key, 30, 2, context); /// Get [30, 31]
            auto s1 = fromHolder(holder1);
            ASSERT_EQ(s1.size(), 1);
            assert_range(26, s1[0], io::FileBlock::Range(30, 31), io::FileBlock::State::EMPTY);

            ASSERT_TRUE(s1[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download_into_memory(s1[0]);

            /// Current mgr:    [__________][_____][_][____][_]  [_][___][_]    [__]
            ///                   ^          ^^     ^   ^    ^        ^   ^  ^    ^  ^
            ///                   0          910    14  17   20       24  26 27   30 31

            auto holder2 = mgr.get_or_set(key, 23, 1, context); /// Get [23, 23]
            auto s2 = fromHolder(holder2);
            ASSERT_EQ(s2.size(), 1);

            auto holder3 = mgr.get_or_set(key, 24, 3, context); /// Get [24, 26]
            auto s3 = fromHolder(holder3);
            ASSERT_EQ(s3.size(), 1);

            auto holder4 = mgr.get_or_set(key, 27, 1, context); /// Get [27, 27]
            auto s4 = fromHolder(holder4);
            ASSERT_EQ(s4.size(), 1);

            /// All mgr is now unreleasable because pointers are still hold
            auto holder6 = mgr.get_or_set(key, 0, 40, context);
            auto f = fromHolder(holder6);
            ASSERT_EQ(f.size(), 12);

            assert_range(29, f[9], io::FileBlock::Range(28, 29), io::FileBlock::State::SKIP_CACHE);
            assert_range(30, f[11], io::FileBlock::Range(32, 39), io::FileBlock::State::SKIP_CACHE);
        }
        {
            auto holder = mgr.get_or_set(key, 2, 3, context); /// Get [2, 4]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(31, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);
        }
        // Current cache:    [__________][_____][_][____][_]  [_][___][_]    [__]
        //                   ^          ^^     ^   ^    ^        ^   ^  ^    ^  ^
        //                   0          910    14  17   20       24  26 27   30 31

        {
            auto holder = mgr.get_or_set(key, 25, 5, context); /// Get [25, 29]
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 3);

            assert_range(32, blocks[0], io::FileBlock::Range(24, 26),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(33, blocks[1], io::FileBlock::Range(27, 27),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(34, blocks[2], io::FileBlock::Range(28, 29), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[2]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            ASSERT_TRUE(blocks[2]->state() == io::FileBlock::State::DOWNLOADING);

            bool lets_start_download = false;
            std::mutex mutex;
            std::condition_variable cv;

            std::thread other_1([&] {
                SCOPED_INIT_THREAD_CONTEXT();
                auto holder_2 =
                        mgr.get_or_set(key, 25, 5, other_context); /// Get [25, 29] once again.
                auto blocks_2 = fromHolder(holder_2);
                ASSERT_EQ(blocks.size(), 3);

                assert_range(35, blocks_2[0], io::FileBlock::Range(24, 26),
                             io::FileBlock::State::DOWNLOADED);
                assert_range(36, blocks_2[1], io::FileBlock::Range(27, 27),
                             io::FileBlock::State::DOWNLOADED);
                assert_range(37, blocks_2[2], io::FileBlock::Range(28, 29),
                             io::FileBlock::State::DOWNLOADING);

                ASSERT_TRUE(blocks[2]->get_or_set_downloader() != io::FileBlock::get_caller_id());
                ASSERT_TRUE(blocks[2]->state() == io::FileBlock::State::DOWNLOADING);

                {
                    std::lock_guard lock(mutex);
                    lets_start_download = true;
                }
                cv.notify_one();

                while (blocks_2[2]->wait() == io::FileBlock::State::DOWNLOADING) {
                }
                ASSERT_TRUE(blocks_2[2]->state() == io::FileBlock::State::DOWNLOADED);
            });

            {
                std::unique_lock lock(mutex);
                cv.wait(lock, [&] { return lets_start_download; });
            }

            download_into_memory(blocks[2]);
            ASSERT_TRUE(blocks[2]->state() == io::FileBlock::State::DOWNLOADED);

            other_1.join();
        }
        ASSERT_EQ(mgr.get_file_blocks_num(cache_type), 9);
        // Current cache:    [__________][_____][_][____][_]  [_][___][_]    [__]
        //                   ^          ^^     ^   ^    ^        ^   ^  ^    ^  ^
        //                   0          910    14  17   20       24  26 27   30 31

        {
            /// Now let's check the similar case but getting ERROR state after block->wait(), when
            /// state is changed not manually via block->complete(state) but from destructor of holder
            /// and notify_all() is also called from destructor of holder.

            std::optional<io::FileBlocksHolder> holder;
            holder.emplace(mgr.get_or_set(key, 3, 23, context)); /// Get [3, 25]

            auto blocks = fromHolder(*holder);
            ASSERT_EQ(blocks.size(), 8);

            assert_range(38, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);

            assert_range(39, blocks[5], io::FileBlock::Range(22, 22), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[5]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            ASSERT_TRUE(blocks[5]->state() == io::FileBlock::State::DOWNLOADING);

            bool lets_start_download = false;
            std::mutex mutex;
            std::condition_variable cv;

            std::thread other_1([&] {
                SCOPED_INIT_THREAD_CONTEXT();
                auto holder_2 =
                        mgr.get_or_set(key, 3, 23, other_context); /// Get [3, 25] once again
                auto blocks_2 = fromHolder(*holder);
                ASSERT_EQ(blocks_2.size(), 8);

                assert_range(41, blocks_2[0], io::FileBlock::Range(0, 9),
                             io::FileBlock::State::DOWNLOADED);
                assert_range(42, blocks_2[5], io::FileBlock::Range(22, 22),
                             io::FileBlock::State::DOWNLOADING);

                ASSERT_TRUE(blocks_2[5]->get_downloader() != io::FileBlock::get_caller_id());
                ASSERT_TRUE(blocks_2[5]->state() == io::FileBlock::State::DOWNLOADING);

                {
                    std::lock_guard lock(mutex);
                    lets_start_download = true;
                }
                cv.notify_one();

                while (blocks_2[5]->wait() == io::FileBlock::State::DOWNLOADING) {
                }
                ASSERT_TRUE(blocks_2[5]->state() == io::FileBlock::State::EMPTY);
                ASSERT_TRUE(blocks_2[5]->get_or_set_downloader() == io::FileBlock::get_caller_id());
                download_into_memory(blocks_2[5]);
            });

            {
                std::unique_lock lock(mutex);
                cv.wait(lock, [&] { return lets_start_download; });
            }
            holder.reset();
            other_1.join();
            ASSERT_TRUE(blocks[5]->state() == io::FileBlock::State::DOWNLOADED);
        }
    }
    // Current cache:    [__________][_][____][_]  [_][___][_]    [__]
    //                   ^          ^   ^    ^        ^   ^  ^    ^  ^
    //                   0          9  17   20       24  26 27   30 31
    {
        /// Test LRUCache::restore().
        // storage will restore nothing

        io::BlockFileCache cache2(cache_base_path, settings);
        ASSERT_TRUE(cache2.initialize().ok());
        for (int i = 0; i < 100; i++) {
            if (cache2.get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        auto holder1 = cache2.get_or_set(key, 2, 28, context); /// Get [2, 29]

        auto blocks1 = fromHolder(holder1);
        ASSERT_EQ(blocks1.size(), 1);
    }
}

TEST_F(BlockFileCacheTest, init) {
    std::string string = std::string(R"(
        [
        {
            "path" : "/mnt/ssd01/clickbench/hot/be/file_cache",
            "total_size" : 193273528320,
            "query_limit" : 38654705664
        },
        {
            "path" : "/mnt/ssd01/clickbench/hot/be/file_cache",
            "total_size" : 193273528320,
            "query_limit" : 38654705664
        }
        ]
        )");
    test::set_config(config::enable_file_cache_query_limit, true);
    std::vector<CachePath> cache_paths;
    EXPECT_TRUE(parse_conf_cache_paths(string, cache_paths));
    EXPECT_EQ(cache_paths.size(), 2);
    for (const auto& cache_path : cache_paths) {
        io::FileCacheSettings settings = cache_path.init_settings();
        EXPECT_EQ(settings.capacity, 193273528320);
        EXPECT_EQ(settings.max_query_cache_size, 38654705664);
    }

    // err normal
    std::string err_string = std::string(R"(
        [
        {
            "path" : "/mnt/ssd01/clickbench/hot/be/file_cache",
            "total_size" : "193273528320",
            "query_limit" : -1
        }
        ]
        )");
    cache_paths.clear();
    EXPECT_FALSE(parse_conf_cache_paths(err_string, cache_paths));

    // err query_limit
    err_string = std::string(R"(
        [
        {
            "path" : "/mnt/ssd01/clickbench/hot/be/file_cache",
            "total_size" : -1
        }
        ]
        )");
    cache_paths.clear();
    EXPECT_FALSE(parse_conf_cache_paths(err_string, cache_paths));

    err_string = std::string(R"(
        [
        ]
        )");
    cache_paths.clear();
    EXPECT_FALSE(parse_conf_cache_paths(err_string, cache_paths));
}

TEST_F(BlockFileCacheTest, normal) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }

    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::INDEX);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }

    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, normal_memory_storage) {
    test_file_cache_memory_storage(io::FileCacheType::INDEX);
    test_file_cache_memory_storage(io::FileCacheType::NORMAL);
}

TEST_F(BlockFileCacheTest, resize) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::INDEX);
    /// Current cache:    [__________][___][___][_][__]
    ///                   ^          ^      ^    ^  ^ ^
    ///                   0          9      24  26 27  29
    io::FileCacheSettings settings;
    settings.index_queue_elements = 5;
    settings.index_queue_size = 10;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 0;
    settings.query_queue_elements = 0;
    settings.max_file_block_size = 100;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, max_ttl_size) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 50000000;
    settings.query_queue_elements = 50000;
    settings.ttl_queue_size = 50000000;
    settings.ttl_queue_elements = 50000;
    settings.capacity = 100000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::TTL;
    context.query_id = query_id;
    context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key5");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());
    int64_t offset = 0;
    for (; offset < 100000000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        if (offset < 50000000) {
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
        } else {
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
        }
        blocks.clear();
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, max_ttl_size_with_other_cache_exist) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 50000000;
    settings.query_queue_elements = 50000;
    settings.ttl_queue_size = 50000000;
    settings.ttl_queue_elements = 50000;
    settings.capacity = 100000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    auto key1 = io::BlockFileCache::hash("key5");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());

    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    // populate the cache with other cache type
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    int64_t offset = 100000000;
    for (; offset < 180000000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        blocks.clear();
    }

    // then get started with TTL
    context.cache_type = io::FileCacheType::TTL;
    context.query_id = query_id;
    context.expiration_time = 120;
    offset = 0;
    for (; offset < 100000000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        if (offset < 50000000) {
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
        } else {
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
        }
        blocks.clear();
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, max_ttl_size_memory_storage) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 100000000;
    settings.query_queue_elements = 100000;
    settings.capacity = 100000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;
    settings.storage = "memory";
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::TTL;
    context.query_id = query_id;
    context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key5");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());
    int64_t offset = 0;
    for (; offset < 100000000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        if (offset < 90000000) {
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download_into_memory(blocks[0]);
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
        } else {
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
        }
        blocks.clear();
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, query_limit_heap_use_after_free) {
    config::enable_file_cache_query_limit = true;
}

TEST_F(BlockFileCacheTest, query_limit_heap_use_after_free) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.index_queue_elements = 0;
    settings.index_queue_size = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 15;
    settings.query_queue_elements = 5;
    settings.max_file_block_size = 10;
    settings.max_query_cache_size = 15;
    settings.capacity = 15;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("key1");
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    context.query_id = query_id;
    auto query_context_holder = cache.get_query_context_holder(query_id, 100);
    {
        auto holder = cache.get_or_set(key, 9, 1, context); /// Add range [9, 9]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 10, 5, context); /// Add range [10, 14]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(3, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(4, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(5, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADED);
    }
    {
        auto holder = cache.get_or_set(key, 15, 1, context); /// Add range [15, 15]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(6, blocks[0], io::FileBlock::Range(15, 15), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(7, blocks[0], io::FileBlock::Range(15, 15), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 16, 9, context); /// Add range [16, 24]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(8, blocks[0], io::FileBlock::Range(16, 24), io::FileBlock::State::SKIP_CACHE);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, query_limit_dcheck) {
    config::enable_file_cache_query_limit = true;
}

TEST_F(BlockFileCacheTest, query_limit_dcheck) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.index_queue_elements = 0;
    settings.index_queue_size = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 15;
    settings.query_queue_elements = 5;
    settings.max_file_block_size = 10;
    settings.max_query_cache_size = 15;
    settings.capacity = 15;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("key1");
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    context.query_id = query_id;
    auto query_context_holder = cache.get_query_context_holder(query_id, 100);
    {
        auto holder = cache.get_or_set(key, 9, 1, context); /// Add range [9, 9]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 10, 5, context); /// Add range [10, 14]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(3, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(4, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(5, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADED);
    }
    {
        auto holder = cache.get_or_set(key, 15, 1, context); /// Add range [15, 15]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(6, blocks[0], io::FileBlock::Range(15, 15), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(7, blocks[0], io::FileBlock::Range(15, 15), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    // double add
    {
        auto holder = cache.get_or_set(key, 9, 1, context); /// Add range [9, 9]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 30, 5, context); /// Add range [30, 34]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(30, 34), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(30, 34), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 40, 5, context); /// Add range [40, 44]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(40, 44), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(40, 44), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    {
        auto holder = cache.get_or_set(key, 50, 5, context); /// Add range [50, 54]
        auto blocks = fromHolder(holder);
        ASSERT_GE(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 54), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(50, 54), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, reset_range) {
    config::file_cache_enter_disk_resource_limit_mode_percent = 99;
    config::file_cache_exit_disk_resource_limit_mode_percent = 99;
}

TEST_F(BlockFileCacheTest, reset_range) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.index_queue_elements = 0;
    settings.index_queue_size = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 15;
    settings.query_queue_elements = 5;
    settings.max_file_block_size = 10;
    settings.max_query_cache_size = 15;
    settings.capacity = 15;
    io::BlockFileCache cache(cache_base_path, settings);
    EXPECT_EQ(cache.capacity(), 15);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("key1");
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        ASSERT_TRUE(blocks[0]->is_downloader());
        assert_range(2, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADING);
        download(blocks[0], 6);
    }
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 2);
        assert_range(3, blocks[0], io::FileBlock::Range(0, 5), io::FileBlock::State::DOWNLOADED);
        assert_range(4, blocks[1], io::FileBlock::Range(6, 8), io::FileBlock::State::EMPTY);
    }
    std::cout << cache.dump_structure(key) << std::endl;
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, change_cache_type) {
    config::enable_file_cache_query_limit = true;
}

TEST_F(BlockFileCacheTest, change_cache_type) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.index_queue_elements = 5;
    settings.index_queue_size = 15;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 15;
    settings.query_queue_elements = 5;
    settings.max_file_block_size = 10;
    settings.max_query_cache_size = 15;
    settings.capacity = 30;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("key1");
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADING);
        size_t size = blocks[0]->range().size();
        std::string data(size, '0');
        Slice result(data.data(), size);
        ASSERT_TRUE(blocks[0]->append(result).ok());
        ASSERT_TRUE(blocks[0]->change_cache_type(io::FileCacheType::INDEX));
        ASSERT_TRUE(blocks[0]->finalize().ok());
        auto key_str = key.to_string();
        auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) /
                      (key_str + "_" + std::to_string(blocks[0]->expiration_time()));
        ASSERT_TRUE(fs::exists(subdir / "0"));
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, change_cache_type_memory_storage) {
    config::enable_file_cache_query_limit = true;
}

TEST_F(BlockFileCacheTest, change_cache_type_memory_storage) {
    io::FileCacheSettings settings;
    settings.index_queue_elements = 5;
    settings.index_queue_size = 15;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 15;
    settings.query_queue_elements = 5;
    settings.max_file_block_size = 10;
    settings.max_query_cache_size = 15;
    settings.capacity = 30;
    settings.storage = "memory";
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("key1");
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADING);
        size_t size = blocks[0]->range().size();
        std::string data(size, '0');
        Slice result(data.data(), size);
        ASSERT_TRUE(blocks[0]->append(result).ok());
        ASSERT_TRUE(blocks[0]->change_cache_type(io::FileCacheType::INDEX));
        ASSERT_TRUE(blocks[0]->finalize().ok());
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, fd_cache_remove) {
    config::enable_file_cache_query_limit = true;
}

TEST_F(BlockFileCacheTest, fd_cache_remove) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.index_queue_elements = 0;
    settings.index_queue_size = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 15;
    settings.query_queue_elements = 5;
    settings.max_file_block_size = 10;
    settings.max_query_cache_size = 15;
    settings.capacity = 15;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("key1");
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
        std::unique_ptr<char[]> buffer = std::make_unique<char[]>(9);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.get(), 9), 0).ok());
        EXPECT_TRUE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 0)));
    }
    {
        auto holder = cache.get_or_set(key, 9, 1, context); /// Add range [9, 9]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
        std::unique_ptr<char[]> buffer = std::make_unique<char[]>(1);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.get(), 1), 0).ok());
        EXPECT_TRUE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 9)));
    }
    {
        auto holder = cache.get_or_set(key, 10, 5, context); /// Add range [10, 14]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(3, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(4, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
        std::unique_ptr<char[]> buffer = std::make_unique<char[]>(5);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.get(), 5), 0).ok());
        EXPECT_TRUE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 10)));
    }
    {
        auto holder = cache.get_or_set(key, 15, 10, context); /// Add range [15, 24]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(3, blocks[0], io::FileBlock::Range(15, 24), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(4, blocks[0], io::FileBlock::Range(15, 24), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
        std::unique_ptr<char[]> buffer = std::make_unique<char[]>(10);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.get(), 10), 0).ok());
        EXPECT_TRUE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 15)));
    }
    EXPECT_FALSE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 0)));
    EXPECT_EQ(io::FDCache::instance()->file_reader_cache_size(), 2);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, fd_cache_evict) {
    config::enable_file_cache_query_limit = true;
}

TEST_F(BlockFileCacheTest, fd_cache_evict) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.index_queue_elements = 0;
    settings.index_queue_size = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.query_queue_size = 15;
    settings.query_queue_elements = 5;
    settings.max_file_block_size = 10;
    settings.max_query_cache_size = 15;
    settings.capacity = 15;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("key1");
    test::set_config(config::file_cache_max_file_reader_cache_size, 2);
    {
        auto holder = cache.get_or_set(key, 0, 9, context); /// Add range [0, 8]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(0, 8), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
        std::unique_ptr<char[]> buffer = std::make_unique<char[]>(9);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.get(), 9), 0).ok());
        EXPECT_TRUE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 0)));
    }
    {
        auto holder = cache.get_or_set(key, 9, 1, context); /// Add range [9, 9]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(2, blocks[0], io::FileBlock::Range(9, 9), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
        std::unique_ptr<char[]> buffer = std::make_unique<char[]>(1);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.get(), 1), 0).ok());
        EXPECT_TRUE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 9)));
    }
    {
        auto holder = cache.get_or_set(key, 10, 5, context); /// Add range [10, 14]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(3, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        assert_range(4, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::DOWNLOADING);
        download(blocks[0]);
        std::unique_ptr<char[]> buffer = std::make_unique<char[]>(5);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.get(), 5), 0).ok());
        EXPECT_TRUE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 10)));
    }
    EXPECT_FALSE(io::FDCache::instance()->contains_file_reader(std::make_pair(key, 0)));
    EXPECT_EQ(io::FDCache::instance()->file_reader_cache_size(), 2);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

// The capacity of the FD cache is a mutable config. A cache that holds more readers than a
// lowered capacity has to shrink to it, not keep growing.
DORIS_TEST_CONFIG(FDCacheTest, evicts_down_to_a_lowered_capacity) {
    config::file_cache_max_file_reader_cache_size = 4;
}

TEST(FDCacheTest, evicts_down_to_a_lowered_capacity) {
    io::FDCache fd_cache;
    const auto key = io::BlockFileCache::hash("fd_cache_lowered_capacity");
    for (size_t offset = 0; offset < 4; ++offset) {
        fd_cache.insert_file_reader(std::make_pair(key, offset), nullptr);
    }
    ASSERT_EQ(fd_cache.file_reader_cache_size(), 4);

    test::set_config(config::file_cache_max_file_reader_cache_size, 2);
    fd_cache.insert_file_reader(std::make_pair(key, 4), nullptr);
    EXPECT_EQ(fd_cache.file_reader_cache_size(), 2);
    // The readers inserted last stay.
    EXPECT_TRUE(fd_cache.contains_file_reader(std::make_pair(key, 4)));
    EXPECT_TRUE(fd_cache.contains_file_reader(std::make_pair(key, 3)));

    fd_cache.insert_file_reader(std::make_pair(key, 5), nullptr);
    EXPECT_EQ(fd_cache.file_reader_cache_size(), 2);
}

// The FD cache evicts while it holds at least `capacity` readers, comparing with the capacity cast
// to size_t. A negative capacity is never reached: the cache would keep every reader and its open
// file. The config rejects it, at startup and at runtime; 0 still disables the cache.
TEST(FDCacheTest, rejects_a_negative_capacity) {
    test::expect_config_change(config::file_cache_max_file_reader_cache_size);
    const int64_t saved_capacity = config::file_cache_max_file_reader_cache_size;
    auto* saved_config_map = config::full_conf_map;
    Defer restore_config_map {[&] { config::full_conf_map = saved_config_map; }};
    // Exercise the runtime update without changing the config dump used by other tests.
    config::full_conf_map = nullptr;

    const auto status = config::set_config("file_cache_max_file_reader_cache_size", "-1");
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    EXPECT_EQ(config::file_cache_max_file_reader_cache_size, saved_capacity);
    EXPECT_TRUE(config::set_config("file_cache_max_file_reader_cache_size", "0").ok());
    EXPECT_EQ(config::file_cache_max_file_reader_cache_size, 0);

    // The same check runs on the values BE reads from be.conf at startup.
    const fs::path conf_file =
            fs::temp_directory_path() / fmt::format("fd_cache_capacity_{}.conf", getpid());
    Defer remove_conf {[&] { fs::remove(conf_file); }};
    {
        std::ofstream conf(conf_file);
        conf << "file_cache_max_file_reader_cache_size = -1\n";
        conf.close();
        ASSERT_TRUE(conf);
    }
    EXPECT_FALSE(config::init(conf_file.c_str(), false, true, false));
    EXPECT_EQ(config::file_cache_max_file_reader_cache_size, 0);
}

template <std::size_t N>
int get_disk_info(const char* const (&argv)[N], int* percent) {
    assert((N > 0) && (argv[N - 1] == nullptr));
    std::vector<std::string> rets;
    int pipefds[2];
    if (::pipe(pipefds) == -1) {
        std::cerr << "Error creating pipe" << std::endl;
        return -1;
    }
    pid_t pid = ::fork();
    if (pid == -1) {
        std::cerr << "Error forking process" << std::endl;
        return -1;
    } else if (pid == 0) {
        ::close(pipefds[0]);
        ::dup2(pipefds[1], STDOUT_FILENO);
        ::execvp("df", const_cast<char* const*>(argv));
        std::cerr << "Error executing command" << std::endl;
        _Exit(-1);
    } else {
        waitpid(pid, nullptr, 0);
        close(pipefds[1]);
        char buffer[PATH_MAX];
        ssize_t nbytes;
        while ((nbytes = read(pipefds[0], buffer, PATH_MAX)) > 0) {
            buffer[nbytes - 1] = '\0';
            rets.push_back(buffer);
        }
        ::close(pipefds[0]);
    }
    // df return
    // 已用%
    // 73%
    // str save 73
    std::string str = rets[0].substr(rets[0].rfind('\n'), rets[0].rfind('%') - rets[0].rfind('\n'));
    *percent = std::stoi(str);
    return 0;
}

// TEST_F(BlockFileCacheTest, disk_used_percentage_test) {
//     std::string dir = "/dev";
//     std::pair<int, int> percent;
//     disk_used_percentage(dir, &percent);
//     int disk_used, inode_used;
//     auto ret = get_disk_info({(char*)"df", (char*)"--output=pcent", (char*)"/dev", (char*)nullptr},
//                              &disk_used);
//     ASSERT_TRUE(!ret);
//     ret = get_disk_info({(char*)"df", (char*)"--output=ipcent", (char*)"/dev", (char*)nullptr},
//                         &inode_used);
//     ASSERT_TRUE(!ret);
//     ASSERT_EQ(percent.first, disk_used);
//     ASSERT_EQ(percent.second, inode_used);
// }

void test_file_cache_run_in_resource_limit(io::FileCacheType cache_type) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;

    TUniqueId other_query_id;
    other_query_id.hi = 2;
    other_query_id.lo = 2;

    io::FileCacheSettings settings;
    switch (cache_type) {
    case io::FileCacheType::INDEX:
        settings.index_queue_elements = 5;
        settings.index_queue_size = 60;
        break;
    case io::FileCacheType::NORMAL:
        settings.query_queue_size = 30;
        settings.query_queue_elements = 5;
        break;
    case io::FileCacheType::DISPOSABLE:
        settings.disposable_queue_size = 30;
        settings.disposable_queue_elements = 5;
        break;
    default:
        break;
    }
    settings.capacity = 100;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context, other_context, index_context;
    ReadStatistics rstats;
    context.stats = &rstats;
    other_context.stats = &rstats;
    index_context.stats = &rstats;
    context.cache_type = other_context.cache_type = cache_type;
    context.query_id = query_id;
    other_context.query_id = other_query_id;
    auto key_1 = io::BlockFileCache::hash("key1");
    index_context.cache_type = io::FileCacheType::INDEX;
    {
        io::BlockFileCache cache(cache_base_path, settings);
        cache._index_queue.hot_data_interval = 0;
        ASSERT_TRUE(cache.initialize());
        for (int i = 0; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        {
            auto key_index = io::BlockFileCache::hash("key_index");
            auto holder_index =
                    cache.get_or_set(key_index, 0, 50, index_context); // Add index range [0, 49]
            auto blocks_index = fromHolder(holder_index);
            blocks_index[0]->get_or_set_downloader();
            download(blocks_index[0]);
            assert_range(0, blocks_index[0], io::FileBlock::Range(0, 29),
                         io::FileBlock::State::DOWNLOADED);
            assert_range(1, blocks_index[1], io::FileBlock::Range(30, 49),
                         io::FileBlock::State::EMPTY);
            blocks_index[1]->get_or_set_downloader();
            download(blocks_index[1]);
            assert_range(2, blocks_index[1], io::FileBlock::Range(30, 49),
                         io::FileBlock::State::DOWNLOADED);

            auto holder_index_1 =
                    cache.get_or_set(key_index, 50, 10, index_context); // Add index range [50, 59]
            auto blocks_index_1 = fromHolder(holder_index_1);
            blocks_index_1[0]->get_or_set_downloader();
            download(blocks_index_1[0]);
            assert_range(0, blocks_index_1[0], io::FileBlock::Range(50, 59),
                         io::FileBlock::State::DOWNLOADED);
        }
        ASSERT_EQ(cache.get_file_blocks_num(io::FileCacheType::INDEX), 3);
        ASSERT_EQ(cache.get_used_cache_size(io::FileCacheType::INDEX), 60);
        {
            cache._disk_resource_limit_mode = true;
            auto holder = cache.get_or_set(key_1, 0, 10, context); /// Add range [0, 9]
            auto blocks = fromHolder(holder);
            /// Range was not present in cache. It should be added in cache as one while file block.
            ASSERT_EQ(blocks.size(), 1);
            assert_range(3, blocks[0], io::FileBlock::Range(0, 9), io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            assert_range(4, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADING);
            download(blocks[0]);
            assert_range(5, blocks[0], io::FileBlock::Range(0, 9),
                         io::FileBlock::State::DOWNLOADED);

            // ATTN: in disk limit mode, will remove 5*size
            /// Current index cache:    [__________][_______][_____]
            ///                         ^          ^^       ^^     ^
            ///                         0         29 30    4950    59
            // get size 10, in disk limit mode, will remove size 5 * 10 by other lru queue
            // so will remove index queue range 0~49
            ASSERT_EQ(cache.get_file_blocks_num(io::FileCacheType::INDEX), 1);
            ASSERT_EQ(cache.get_used_cache_size(io::FileCacheType::INDEX), 10);
        }
    }
}

// run in disk space or disk inode not enough mode
TEST_F(BlockFileCacheTest, run_in_resource_limit_mode) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    {
        test_file_cache_run_in_resource_limit(io::FileCacheType::NORMAL);

        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
        fs::create_directories(cache_base_path);
        test_file_cache(io::FileCacheType::NORMAL);
    }
}

#if 0 // load from meta store won't trigger this test
TEST_F(BlockFileCacheTest, fix_tmp_file) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context, other_context;
    ReadStatistics rstats;
    context.stats = &rstats;
    other_context.stats = &rstats;
    context.cache_type = other_context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    std::atomic_bool flag1 {false}, flag2 {false};
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::TmpFile1",
            [&](auto&&) {
                while (!flag1) {
                }
            },
            &guard1);
    SyncPoint::CallbackGuard guard2;
    sp->set_call_back(
            "BlockFileCache::TmpFile2", [&](auto&&) { flag2 = true; }, &guard2);
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    auto holder = cache.get_or_set(key, 100, 1, context); /// Add range [9, 9]
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    assert_range(1, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::EMPTY);
    ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
    assert_range(2, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::DOWNLOADING);
    auto key_str = key.to_string();
    auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) /
                  (key_str + "_" + std::to_string(blocks[0]->expiration_time()));
    ASSERT_TRUE(fs::exists(subdir));
    size_t size = blocks[0]->range().size();
    std::string data(size, '0');
    Slice result(data.data(), size);
    ASSERT_TRUE(blocks[0]->append(result));
    flag1 = true;
    while (!flag2) {
    }
    ASSERT_TRUE(blocks[0]->finalize());
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}
#endif

TEST_F(BlockFileCacheTest, test_async_load) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context, other_context;
    ReadStatistics rstats;
    context.stats = &rstats;
    other_context.stats = &rstats;
    context.cache_type = other_context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    std::atomic_bool flag1 {false};
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::TmpFile2",
            [&](auto&&) {
                while (!flag1) {
                }
            },
            &guard1);
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    std::this_thread::sleep_for(std::chrono::milliseconds(10)); // wait to load disk
    auto holder = cache.get_or_set(key, 100, 1, context);       /// Add range [9, 9]
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    assert_range(1, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::EMPTY);
    ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
    assert_range(2, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::DOWNLOADING);
    auto key_str = key.to_string();
    auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) /
                  (key_str + "_" + std::to_string(blocks[0]->expiration_time()));
    ASSERT_TRUE(fs::exists(subdir));
    size_t size = blocks[0]->range().size();
    std::string data(size, '0');
    Slice result(data.data(), size);
    ASSERT_TRUE(blocks[0]->append(result));
    ASSERT_TRUE(blocks[0]->finalize());
    flag1 = true;
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(cache.get_file_blocks_num(io::FileCacheType::NORMAL), 10);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, test_async_load_with_limit) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context, other_context;
    ReadStatistics rstats;
    context.stats = &rstats;
    other_context.stats = &rstats;
    context.cache_type = other_context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    std::atomic_bool flag1 {false};
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::TmpFile2",
            [&](auto&&) {
                while (!flag1) {
                }
            },
            &guard1);
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    std::this_thread::sleep_for(std::chrono::milliseconds(10)); // wait to load disk
    cache._disk_resource_limit_mode = true;
    auto holder = cache.get_or_set(key, 100, 1, context); /// Add range [9, 9]
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    assert_range(1, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::EMPTY);
    ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
    assert_range(2, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::DOWNLOADING);
    auto key_str = key.to_string();
    auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) /
                  (key_str + "_" + std::to_string(blocks[0]->expiration_time()));
    ASSERT_TRUE(fs::exists(subdir));
    size_t size = blocks[0]->range().size();
    std::string data(size, '0');
    Slice result(data.data(), size);
    ASSERT_TRUE(blocks[0]->append(result));
    ASSERT_TRUE(blocks[0]->finalize());
    flag1 = true;
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(cache.get_file_blocks_num(io::FileCacheType::NORMAL), 9);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, ttl_normal) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::set_sleep_time",
            [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 1000; }, &guard1);
    sp->enable_processing();
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 50;
    settings.query_queue_elements = 5;
    settings.ttl_queue_size = 50;
    settings.ttl_queue_elements = 5;
    settings.capacity = 100;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::TTL;
    context.query_id = query_id;
    context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key5");
    auto key2 = io::BlockFileCache::hash("key6");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    {
        auto holder = cache.get_or_set(key1, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->cache_type(), io::FileCacheType::TTL);
    }
    {
        auto holder = cache.get_or_set(key2, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->cache_type(), io::FileCacheType::TTL);
    }
    {
        context.cache_type = io::FileCacheType::INDEX;
        context.expiration_time = 100;
        auto holder = cache.get_or_set(key2, 60, 10, context); /// Add range [60, 69]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(60, 69), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(60, 69), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->cache_type(), io::FileCacheType::TTL);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, ttl_modify) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::set_sleep_time",
            [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 1000; }, &guard1);
    sp->enable_processing();
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.ttl_queue_size = 30;
    settings.ttl_queue_elements = 5;
    settings.capacity = 60;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::TTL;
    context.query_id = query_id;
    context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key5");
    auto key2 = io::BlockFileCache::hash("key6");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    {
        auto holder = cache.get_or_set(key1, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->cache_type(), io::FileCacheType::TTL);
    }
    {
        auto holder = cache.get_or_set(key2, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->cache_type(), io::FileCacheType::TTL);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, ttl_modify_memory_storage) {
    test_file_cache_memory_storage(io::FileCacheType::NORMAL);
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::set_sleep_time",
            [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 1000; }, &guard1);
    sp->enable_processing();
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    settings.storage = "memory";
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::TTL;
    context.query_id = query_id;
    context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key5");
    auto key2 = io::BlockFileCache::hash("key6");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    {
        auto holder = cache.get_or_set(key1, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download_into_memory(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->cache_type(), io::FileCacheType::TTL);
    }
    {
        auto holder = cache.get_or_set(key2, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download_into_memory(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->cache_type(), io::FileCacheType::TTL);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, io_error) {
    config::file_cache_max_file_reader_cache_size = 0;
}

TEST_F(BlockFileCacheTest, io_error) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context, other_context;
    ReadStatistics rstats;
    context.stats = &rstats;
    other_context.stats = &rstats;
    context.cache_type = other_context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    {
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileSystem::open_file_impl",
                [&](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        auto holder = cache.get_or_set(key, 0, 10, context); /// Add range [0, 9]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 9), io::FileBlock::State::DOWNLOADED);
        auto buffer = std::make_unique<char[]>(10);
        EXPECT_FALSE(blocks[0]->read(Slice(buffer.get(), 10), 0).ok());
    }
    {
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileReader::read_at_impl",
                [&](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        auto holder = cache.get_or_set(key, 0, 10, context); /// Add range [0, 9]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 9), io::FileBlock::State::DOWNLOADED);
        auto buffer = std::make_unique<char[]>(10);
        EXPECT_FALSE(blocks[0]->read(Slice(buffer.get(), 10), 0).ok());
    }
    {
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileSystem::create_file_impl",
                [&](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        auto holder = cache.get_or_set(key, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        std::string data(10, '0');
        Slice result(data.data(), 10);
        EXPECT_FALSE(blocks[0]->append(result).ok());
    }
    {
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileWriter::appendv",
                [&](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        auto holder = cache.get_or_set(key, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        std::string data(10, '0');
        Slice result(data.data(), 10);
        EXPECT_FALSE(blocks[0]->append(result).ok());
    }
    {
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileSystem::rename",
                [](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        auto holder = cache.get_or_set(key, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        std::string data(10, '0');
        Slice result(data.data(), 10);
        EXPECT_TRUE(blocks[0]->append(result).ok());
        EXPECT_FALSE(blocks[0]->finalize().ok());
    }
    {
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileWriter::close",
                [&](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        auto holder = cache.get_or_set(key, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        std::string data(10, '0');
        Slice result(data.data(), 10);
        EXPECT_TRUE(blocks[0]->append(result).ok());
        EXPECT_FALSE(blocks[0]->finalize().ok());
    }
    {
        auto holder = cache.get_or_set(key, 50, 10, context); /// Add range [50, 59]
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(50, 59), io::FileBlock::State::DOWNLOADED);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, remove_directly_when_normal_change_to_ttl) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    context.expiration_time = 0;
    context.cache_type = io::FileCacheType::NORMAL;
    {
        auto holder = cache.get_or_set(key1, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }

    context.cache_type = io::FileCacheType::TTL;
    context.expiration_time = 3600;
    {
        auto holder = cache.get_or_set(key1, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }
    cache.remove_if_cached(key1);

    EXPECT_EQ(cache._cur_cache_size, 0);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, recyle_cache_async) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    auto sp = SyncPoint::get_instance();
    FileBlocksHolder* holder;
    SyncPoint::CallbackGuard guard1;
    // use first block before clean cache
    sp->set_call_back(
            "BlockFileCache::clear_file_cache_async",
            [&](auto&&) {
                context.cache_type = io::FileCacheType::NORMAL;
                FileBlocksHolder h = cache.get_or_set(key, 0, 5, context);
                holder = new FileBlocksHolder(std::move(h));
            },
            &guard1);

    sp->enable_processing();
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (int64_t offset = 0; offset < 60; offset += 5) {
        context.cache_type = static_cast<io::FileCacheType>((offset / 5) % 3);
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    cache.clear_file_cache_async();

    EXPECT_EQ(cache._cur_cache_size, 5); // only one block is used, other is cleared
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    delete holder;
}

TEST_F(BlockFileCacheTest, recyle_cache_async_ttl) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 120;
    settings.query_queue_elements = 20;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 1800;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    auto key2 = io::BlockFileCache::hash("key2");
    io::BlockFileCache cache(cache_base_path, settings);
    context.cache_type = io::FileCacheType::TTL;
    context.expiration_time = 3600;
    FileBlocksHolder* holder;
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::set_sleep_time",
            [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 1000; }, &guard1);
    SyncPoint::CallbackGuard guard2;
    sp->set_call_back(
            "BlockFileCache::set_remove_batch",
            [](auto&& args) { *try_any_cast<int*>(args[0]) = 2; }, &guard2);
    SyncPoint::CallbackGuard guard3;
    sp->set_call_back(
            "BlockFileCache::clear_file_cache_async",
            [&](auto&&) {
                context.cache_type = io::FileCacheType::NORMAL;
                FileBlocksHolder h = cache.get_or_set(key, 0, 5, context);
                holder = new FileBlocksHolder(std::move(h));
            },
            &guard3);
    sp->enable_processing();
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (int64_t offset = 0; offset < 60; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    for (int64_t offset = 0; offset < 60; offset += 5) {
        auto holder = cache.get_or_set(key2, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    cache.clear_file_cache_async();

    EXPECT_EQ(cache._cur_cache_size, 5);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    delete holder;
}

TEST_F(BlockFileCacheTest, clear_file_cache_sync_removes_releasable_blocks_synchronously) {
    std::string my_cache_path = caches_dir / "clear_file_cache_sync_mixed_states" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr int num_blocks = 100000;
    constexpr size_t block_size = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = num_blocks * block_size * 2;
    settings.query_queue_elements = num_blocks + 1024;
    settings.index_queue_size = num_blocks * block_size * 2;
    settings.index_queue_elements = num_blocks + 1024;
    settings.disposable_queue_size = num_blocks * block_size * 2;
    settings.disposable_queue_elements = num_blocks + 1024;
    settings.capacity = num_blocks * block_size * 2;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = num_blocks * block_size * 2;

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("clear_file_cache_sync_mixed_states");
    int expected_sync_removes = 0;
    int expected_remaining = 0;
    std::vector<size_t> expected_remaining_offsets;
    std::vector<io::FileBlockSPtr> busy_refs;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        for (int i = 0; i < num_blocks; ++i) {
            // Keep the scan large, but make non-releasable states sparse so the test does not
            // spend most of its time writing one log line per busy block.
            const bool busy = i % 997 == 0;
            const bool downloading = i % 991 == 0;
            const bool empty = !downloading && i % 983 == 0;
            const auto state =
                    empty ? io::FileBlock::State::EMPTY : io::FileBlock::State::DOWNLOADED;
            auto* cell =
                    cache.add_cell(key, context, i * block_size, block_size, state, cache_lock);
            ASSERT_NE(cell, nullptr);
            if (downloading) {
                FileBlockTestAccessor::set_state(*cell->file_block,
                                                 io::FileBlock::State::DOWNLOADING);
                FileBlockTestAccessor::set_downloader_id(*cell->file_block, 1000 + i);
            }
            if (busy) {
                busy_refs.push_back(cell->file_block);
            }

            if (busy || downloading) {
                ++expected_remaining;
                expected_remaining_offsets.push_back(i * block_size);
            } else if (!empty) {
                ++expected_sync_removes;
            }
        }
    }

    std::atomic<int> storage_remove_calls {0};
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "FSFileCacheStorage::remove",
            [&storage_remove_calls](auto&& args) {
                storage_remove_calls.fetch_add(1);
                try_any_cast_ret<Status>(args)->second = true;
            },
            &guard);
    sp->enable_processing();
    Defer defer {[sp] {
        sp->disable_processing();
        sp->clear_all_call_backs();
    }};

    auto msg = cache.clear_file_cache_sync();
    EXPECT_NE(msg.find("clear_file_cache_sync"), std::string::npos);
    EXPECT_NE(msg.find("sync_remove=1"), std::string::npos);
    EXPECT_EQ(storage_remove_calls.load(), expected_sync_removes);
    EXPECT_EQ(cache._cur_cache_size, expected_remaining * block_size);

    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        for (auto offset : expected_remaining_offsets) {
            auto* cell = cache.get_cell(key, offset, cache_lock);
            ASSERT_NE(cell, nullptr);
            EXPECT_TRUE(cell->file_block->is_deleting());
        }
    }

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, remove_downloading_block_forgets_its_queue_iterator) {
    std::string my_cache_path = caches_dir / "remove_downloading_block" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr size_t block_size = 4;
    io::FileCacheSettings settings;
    settings.query_queue_size = 64;
    settings.query_queue_elements = 16;
    settings.index_queue_size = 64;
    settings.index_queue_elements = 16;
    settings.disposable_queue_size = 64;
    settings.disposable_queue_elements = 16;
    settings.capacity = 192;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = 64;

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("remove_downloading_block");

    io::FileBlockSPtr block;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.add_cell(key, context, 0, block_size, io::FileBlock::State::DOWNLOADED,
                                    cache_lock);
        ASSERT_NE(cell, nullptr);
        FileBlockTestAccessor::set_state(*cell->file_block, io::FileBlock::State::DOWNLOADING);
        FileBlockTestAccessor::set_downloader_id(*cell->file_block, 1234);
        block = cell->file_block;
    }
    auto& queue = cache.get_queue(io::FileCacheType::NORMAL);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        ASSERT_EQ(queue.get_elements_num(cache_lock), 1);
    }

    // A block that is still downloading is taken out of its LRU queue, but its cell stays in
    // _files, so the iterator it holds points at a freed queue entry from here on.
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        std::lock_guard<std::mutex> block_lock(block->_mutex);
        cache.remove(block, cache_lock, block_lock, false);
    }
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.get_cell(key, 0, cache_lock);
        ASSERT_NE(cell, nullptr);
        EXPECT_TRUE(cell->file_block->is_deleting());
        EXPECT_EQ(cache._deleting_blocks.count(io::AccessKeyAndOffset(key, 0)), 1);
        EXPECT_FALSE(cell->queue_iterator.has_value());
        EXPECT_EQ(queue.get_elements_num(cache_lock), 0);
        EXPECT_EQ(queue.get_capacity(cache_lock), 0);
    }

    // The download finishes and the last holder releases the block: this second remove() is the
    // one that erases the cell, and it must not touch the queue entry again.
    FileBlockTestAccessor::set_state(*block, io::FileBlock::State::DOWNLOADED);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        std::lock_guard<std::mutex> block_lock(block->_mutex);
        cache.remove(block, cache_lock, block_lock, false);
    }
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_EQ(cache.get_cell(key, 0, cache_lock), nullptr);
        EXPECT_TRUE(cache._deleting_blocks.empty());
        EXPECT_EQ(queue.get_elements_num(cache_lock), 0);
        EXPECT_EQ(queue.get_capacity(cache_lock), 0);
    }
    EXPECT_EQ(cache._cur_cache_size, 0);

    block.reset();
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, change_cache_type_keeps_removed_downloading_block_out_of_queues) {
    std::string my_cache_path = caches_dir / "change_cache_type_removed_downloading_block" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr size_t block_size = 4;
    io::FileCacheSettings settings;
    settings.query_queue_size = 64;
    settings.query_queue_elements = 16;
    settings.index_queue_size = 64;
    settings.index_queue_elements = 16;
    settings.disposable_queue_size = 64;
    settings.disposable_queue_elements = 16;
    settings.capacity = 192;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = 64;

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("change_cache_type_removed_downloading_block");

    io::FileBlockSPtr block;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.add_cell(key, context, 0, block_size, io::FileBlock::State::DOWNLOADED,
                                    cache_lock);
        ASSERT_NE(cell, nullptr);
        FileBlockTestAccessor::set_state(*cell->file_block, io::FileBlock::State::DOWNLOADING);
        FileBlockTestAccessor::set_downloader_id(*cell->file_block, 1234);
        block = cell->file_block;
    }
    // remove() takes a downloading block out of its LRU queue but leaves the cell in _files.
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        std::lock_guard<std::mutex> block_lock(block->_mutex);
        cache.remove(block, cache_lock, block_lock, false);
    }

    // The download finishes, and the block is converted to another cache type before its holder
    // lets go of it, as BlockFileCacheTtlMgr does. It must stay out of every queue.
    FileBlockTestAccessor::set_state(*block, io::FileBlock::State::DOWNLOADED);
    auto& normal_queue = cache.get_queue(io::FileCacheType::NORMAL);
    auto& ttl_queue = cache.get_queue(io::FileCacheType::TTL);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        cache.change_cache_type(key, 0, io::FileCacheType::TTL, cache_lock);
        auto* cell = cache.get_cell(key, 0, cache_lock);
        ASSERT_NE(cell, nullptr);
        EXPECT_FALSE(cell->queue_iterator.has_value());
        EXPECT_EQ(normal_queue.get_elements_num(cache_lock), 0);
        EXPECT_EQ(ttl_queue.get_elements_num(cache_lock), 0);
    }

    // The holder releases the block: erasing the cell must not touch any queue either.
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        std::lock_guard<std::mutex> block_lock(block->_mutex);
        cache.remove(block, cache_lock, block_lock, false);
    }
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_EQ(cache.get_cell(key, 0, cache_lock), nullptr);
        EXPECT_EQ(normal_queue.get_elements_num(cache_lock), 0);
        EXPECT_EQ(normal_queue.get_capacity(cache_lock), 0);
        EXPECT_EQ(ttl_queue.get_elements_num(cache_lock), 0);
        EXPECT_EQ(ttl_queue.get_capacity(cache_lock), 0);
    }
    EXPECT_EQ(cache._cur_cache_size, 0);

    block.reset();
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, recycle_deleting_blocks_reclaims_stranded_busy_blocks) {
    std::string my_cache_path = caches_dir / "recycle_deleting_blocks" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr int num_blocks = 8;
    constexpr size_t block_size = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = num_blocks * block_size * 2;
    settings.query_queue_elements = num_blocks + 16;
    settings.index_queue_size = num_blocks * block_size * 2;
    settings.index_queue_elements = num_blocks + 16;
    settings.disposable_queue_size = num_blocks * block_size * 2;
    settings.disposable_queue_elements = num_blocks + 16;
    settings.capacity = num_blocks * block_size * 2;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = num_blocks * block_size * 2;

    // Give the background GC thread no removal budget: the explicit recycle_deleting_blocks()
    // calls below must be the only thing reclaiming blocks, otherwise the assertions race with
    // it. The GC interval stays short, so ~BlockFileCache() never waits long for that thread.
    test::set_config(config::file_cache_remove_block_qps_limit, 0);

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("recycle_deleting_blocks");

    // A plain shared_ptr, standing in for the reference holders that do not release through
    // FileBlock::release_cache_reference(): the background LRU update queue, the direct read of
    // CachedRemoteFileReader, the block vector of BlockFileCacheTtlMgr.
    std::vector<io::FileBlockSPtr> busy_refs;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        for (int i = 0; i < num_blocks; ++i) {
            auto* cell = cache.add_cell(key, context, i * block_size, block_size,
                                        io::FileBlock::State::DOWNLOADED, cache_lock);
            ASSERT_NE(cell, nullptr);
            busy_refs.push_back(cell->file_block);
        }
    }

    std::atomic<int> storage_remove_calls {0};
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "FSFileCacheStorage::remove",
            [&storage_remove_calls](auto&& args) {
                storage_remove_calls.fetch_add(1);
                try_any_cast_ret<Status>(args)->second = true;
            },
            &guard);
    sp->enable_processing();
    Defer defer {[sp] {
        sp->disable_processing();
        sp->clear_all_call_backs();
    }};

    // Every block is busy, so clear() can only mark them and wait.
    auto msg = cache.clear_file_cache_sync();
    EXPECT_NE(msg.find("num_cells_wait_recycle=" + std::to_string(num_blocks)), std::string::npos);
    EXPECT_EQ(storage_remove_calls.load(), 0);
    EXPECT_EQ(cache._cur_cache_size, num_blocks * block_size);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_EQ(cache._deleting_blocks.size(), num_blocks);
        for (int i = 0; i < num_blocks; ++i) {
            auto* cell = cache.get_cell(key, i * block_size, cache_lock);
            ASSERT_NE(cell, nullptr);
            EXPECT_TRUE(cell->file_block->is_deleting());
        }
    }

    // Blocks that are still referenced must survive the sweep.
    EXPECT_EQ(cache.recycle_deleting_blocks(num_blocks), 0);
    EXPECT_EQ(cache._cur_cache_size, num_blocks * block_size);

    // Dropping the references this way never reaches FileBlock::release_cache_reference(), so
    // without the sweep below the blocks would stay in _files and on disk forever.
    busy_refs.clear();

    EXPECT_EQ(cache.recycle_deleting_blocks(num_blocks), num_blocks);
    EXPECT_EQ(cache._cur_cache_size, 0);
    // The sweep runs under the cache lock, so it hands the files to the async recycle queue
    // that run_background_gc() drains right after.
    EXPECT_EQ(cache._recycle_keys.size_approx(), num_blocks);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_TRUE(cache._deleting_blocks.empty());
        for (int i = 0; i < num_blocks; ++i) {
            EXPECT_EQ(cache.get_cell(key, i * block_size, cache_lock), nullptr);
        }
    }

    // Nothing left to do, and no block is looked at twice.
    EXPECT_EQ(cache.recycle_deleting_blocks(num_blocks), 0);

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, recycle_deleting_blocks_honours_batch_limit) {
    std::string my_cache_path = caches_dir / "recycle_deleting_blocks_batch" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr int num_blocks = 10;
    constexpr size_t block_size = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = num_blocks * block_size * 2;
    settings.query_queue_elements = num_blocks + 16;
    settings.index_queue_size = num_blocks * block_size * 2;
    settings.index_queue_elements = num_blocks + 16;
    settings.disposable_queue_size = num_blocks * block_size * 2;
    settings.disposable_queue_elements = num_blocks + 16;
    settings.capacity = num_blocks * block_size * 2;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = num_blocks * block_size * 2;

    // Give the background GC thread no removal budget: the explicit recycle_deleting_blocks()
    // calls below must be the only thing reclaiming blocks, otherwise the assertions race with
    // it. The GC interval stays short, so ~BlockFileCache() never waits long for that thread.
    test::set_config(config::file_cache_remove_block_qps_limit, 0);

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("recycle_deleting_blocks_batch");

    std::vector<io::FileBlockSPtr> busy_refs;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        for (int i = 0; i < num_blocks; ++i) {
            auto* cell = cache.add_cell(key, context, i * block_size, block_size,
                                        io::FileBlock::State::DOWNLOADED, cache_lock);
            ASSERT_NE(cell, nullptr);
            busy_refs.push_back(cell->file_block);
        }
    }

    cache.clear_file_cache_sync();
    busy_refs.clear();

    EXPECT_EQ(cache.recycle_deleting_blocks(0), 0);
    EXPECT_EQ(cache.recycle_deleting_blocks(4), 4);
    EXPECT_EQ(cache.recycle_deleting_blocks(4), 4);
    EXPECT_EQ(cache.recycle_deleting_blocks(4), 2);
    EXPECT_EQ(cache.recycle_deleting_blocks(4), 0);
    EXPECT_EQ(cache._cur_cache_size, 0);

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, recycle_deleting_blocks_ignores_block_recreated_at_same_offset) {
    std::string my_cache_path = caches_dir / "recycle_deleting_blocks_recreated" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr size_t block_size = 4;
    io::FileCacheSettings settings;
    settings.query_queue_size = 64;
    settings.query_queue_elements = 16;
    settings.index_queue_size = 64;
    settings.index_queue_elements = 16;
    settings.disposable_queue_size = 64;
    settings.disposable_queue_elements = 16;
    settings.capacity = 192;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = 64;

    // Give the background GC thread no removal budget: the explicit recycle_deleting_blocks()
    // calls below must be the only thing reclaiming blocks, otherwise the assertions race with
    // it. The GC interval stays short, so ~BlockFileCache() never waits long for that thread.
    test::set_config(config::file_cache_remove_block_qps_limit, 0);

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("recycle_deleting_blocks_recreated");

    // A reader holds the block while the cache is cleared, so the block is only marked deleting.
    io::FileBlocks old_blocks;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.add_cell(key, context, 0, block_size, io::FileBlock::State::DOWNLOADED,
                                    cache_lock);
        ASSERT_NE(cell, nullptr);
        old_blocks.push_back(cell->file_block);
    }
    cache.clear_file_cache_sync();
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_EQ(cache._deleting_blocks.size(), 1);
    }

    // The reader releases it through its holder, which removes the block and its key.
    { io::FileBlocksHolder holder(std::move(old_blocks)); }
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_EQ(cache.get_cell(key, 0, cache_lock), nullptr);
        EXPECT_TRUE(cache._deleting_blocks.empty());
    }

    // The same offset is read again and cached by a new block before the next GC round.
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.add_cell(key, context, 0, block_size, io::FileBlock::State::DOWNLOADED,
                                    cache_lock);
        ASSERT_NE(cell, nullptr);
        EXPECT_FALSE(cell->file_block->is_deleting());
    }

    // The sweep must not take the new block for the one that was marked deleting.
    EXPECT_EQ(cache.recycle_deleting_blocks(16), 0);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_NE(cache.get_cell(key, 0, cache_lock), nullptr);
    }
    EXPECT_EQ(cache._cur_cache_size, block_size);

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, recycle_deleting_blocks_reclaims_empty_blocks) {
    std::string my_cache_path = caches_dir / "recycle_deleting_blocks_empty" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr size_t block_size = 4;
    io::FileCacheSettings settings;
    settings.query_queue_size = 64;
    settings.query_queue_elements = 16;
    settings.index_queue_size = 64;
    settings.index_queue_elements = 16;
    settings.disposable_queue_size = 64;
    settings.disposable_queue_elements = 16;
    settings.capacity = 192;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = 64;

    // Give the background GC thread no removal budget: the explicit recycle_deleting_blocks()
    // calls below must be the only thing reclaiming blocks, otherwise the assertions race with
    // it. The GC interval stays short, so ~BlockFileCache() never waits long for that thread.
    test::set_config(config::file_cache_remove_block_qps_limit, 0);

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("recycle_deleting_blocks_empty");

    // A block nobody started to download, referenced by something that is not a holder.
    io::FileBlockSPtr busy_ref;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.add_cell(key, context, 0, block_size, io::FileBlock::State::EMPTY,
                                    cache_lock);
        ASSERT_NE(cell, nullptr);
        busy_ref = cell->file_block;
    }
    cache.clear_file_cache_sync();
    busy_ref.reset();

    // Nobody will ever download it, so the sweep has to remove it.
    EXPECT_EQ(cache.recycle_deleting_blocks(16), 1);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_EQ(cache.get_cell(key, 0, cache_lock), nullptr);
        EXPECT_TRUE(cache._deleting_blocks.empty());
    }
    EXPECT_EQ(cache._cur_cache_size, 0);

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, recycle_deleting_blocks_reclaims_block_removed_while_downloading) {
    std::string my_cache_path = caches_dir / "recycle_deleting_blocks_downloading" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    constexpr size_t block_size = 4;
    io::FileCacheSettings settings;
    settings.query_queue_size = 64;
    settings.query_queue_elements = 16;
    settings.index_queue_size = 64;
    settings.index_queue_elements = 16;
    settings.disposable_queue_size = 64;
    settings.disposable_queue_elements = 16;
    settings.capacity = 192;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = 64;

    // Give the background GC thread no removal budget: the explicit recycle_deleting_blocks()
    // calls below must be the only thing reclaiming blocks, otherwise the assertions race with
    // it. The GC interval stays short, so ~BlockFileCache() never waits long for that thread.
    test::set_config(config::file_cache_remove_block_qps_limit, 0);

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("recycle_deleting_blocks_downloading");

    io::FileBlockSPtr block;
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.add_cell(key, context, 0, block_size, io::FileBlock::State::DOWNLOADED,
                                    cache_lock);
        ASSERT_NE(cell, nullptr);
        FileBlockTestAccessor::set_state(*cell->file_block, io::FileBlock::State::DOWNLOADING);
        FileBlockTestAccessor::set_downloader_id(*cell->file_block, 1234);
        block = cell->file_block;
    }

    // remove() cannot erase a block that is still downloading, it only marks it deleting.
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        std::lock_guard<std::mutex> block_lock(block->_mutex);
        cache.remove(block, cache_lock, block_lock, false);
    }
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        EXPECT_EQ(cache._deleting_blocks.count(io::AccessKeyAndOffset(key, 0)), 1);
    }

    // Drop the reference the way a non-holder does. The sweep still leaves the block to its
    // downloader.
    block.reset();
    EXPECT_EQ(cache.recycle_deleting_blocks(16), 0);

    // Once the download is done nobody would remove the block but the sweep.
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.get_cell(key, 0, cache_lock);
        ASSERT_NE(cell, nullptr);
        FileBlockTestAccessor::set_state(*cell->file_block, io::FileBlock::State::DOWNLOADED);
    }
    EXPECT_EQ(cache.recycle_deleting_blocks(16), 1);
    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto& queue = cache.get_queue(io::FileCacheType::NORMAL);
        EXPECT_EQ(cache.get_cell(key, 0, cache_lock), nullptr);
        EXPECT_TRUE(cache._deleting_blocks.empty());
        EXPECT_EQ(queue.get_elements_num(cache_lock), 0);
        EXPECT_EQ(queue.get_capacity(cache_lock), 0);
    }
    EXPECT_EQ(cache._cur_cache_size, 0);

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, clear_file_cache_sync_factory_rejects_concurrent_sync_clear) {
    std::string my_cache_path = caches_dir / "clear_file_cache_sync_factory_busy" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    auto* factory = FileCacheFactory::instance();
    factory->_caches.clear();
    factory->_path_to_cache.clear();
    factory->_capacity = 0;

    io::FileCacheSettings settings;
    settings.query_queue_size = 1024;
    settings.query_queue_elements = 128;
    settings.index_queue_size = 1024;
    settings.index_queue_elements = 128;
    settings.disposable_queue_size = 1024;
    settings.disposable_queue_elements = 128;
    settings.capacity = 2048;
    settings.max_file_block_size = 64;
    settings.max_query_cache_size = 1024;
    ASSERT_TRUE(factory->create_file_cache(my_cache_path, settings).ok());
    auto* cache = factory->get_by_path(my_cache_path);
    ASSERT_NE(cache, nullptr);
    wait_until_cache_ready(*cache);

    io::CacheContext context;
    context.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("clear_file_cache_sync_factory_busy");
    {
        std::lock_guard<std::mutex> cache_lock(cache->_mutex);
        ASSERT_NE(cache->add_cell(key, context, 0, 4, io::FileBlock::State::DOWNLOADED, cache_lock),
                  nullptr);
    }

    std::promise<void> remove_entered;
    std::promise<void> release_remove;
    auto release_remove_future = release_remove.get_future().share();
    std::atomic_bool remove_released {false};
    auto release_remove_once = [&]() {
        if (!remove_released.exchange(true)) {
            release_remove.set_value();
        }
    };
    std::atomic_bool block_first_remove {true};
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "FSFileCacheStorage::remove",
            [&](auto&& args) {
                try_any_cast_ret<Status>(args)->second = true;
                if (block_first_remove.exchange(false)) {
                    remove_entered.set_value();
                    release_remove_future.wait();
                }
            },
            &guard);
    sp->enable_processing();
    Defer defer {[&] {
        release_remove_once();
        sp->disable_processing();
        sp->clear_all_call_backs();
        factory->_caches.clear();
        factory->_path_to_cache.clear();
        factory->_capacity = 0;
        if (fs::exists(my_cache_path)) {
            fs::remove_all(my_cache_path);
        }
    }};

    auto first_clear =
            std::async(std::launch::async, [factory] { return factory->clear_file_caches(true); });
    ASSERT_EQ(remove_entered.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);

    auto second_result = factory->clear_file_caches(true);
    EXPECT_NE(second_result.find("already running"), std::string::npos);

    release_remove_once();
    auto first_result = first_clear.get();
    EXPECT_NE(first_result.find("clear_file_cache_sync"), std::string::npos);
}

TEST_F(BlockFileCacheTest, remove_directly) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");
    auto key2 = io::BlockFileCache::hash("key2");
    io::BlockFileCache cache(cache_base_path, settings);
    context.cache_type = io::FileCacheType::TTL;
    context.expiration_time = 3600;
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    {
        auto holder = cache.get_or_set(key1, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }

    context.expiration_time = 0;
    context.cache_type = io::FileCacheType::NORMAL;
    {
        auto holder = cache.get_or_set(key2, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }
    cache.remove_if_cached(key1);
    cache.remove_if_cached(key2);

    EXPECT_EQ(cache._cur_cache_size, 0);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, test_evict_metrics_only_count_downloaded_blocks) {
    config::enable_evict_file_cache_in_advance = false;
}

TEST_F(BlockFileCacheTest, test_evict_metrics_only_count_downloaded_blocks) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    const auto downloaded_key = io::BlockFileCache::hash("downloaded-key");
    const auto empty_key = io::BlockFileCache::hash("empty-key");

    {
        auto holder = cache.get_or_set(downloaded_key, 0, 5, context);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        ASSERT_TRUE(holder.file_blocks.front()->get_or_set_downloader() ==
                    io::FileBlock::get_caller_id());
        download(holder.file_blocks.front());
    }
    EXPECT_EQ(cache._cur_cache_size, 5);
    const auto before_downloaded_remove = cache.get_stats_unsafe();
    const auto before_downloaded_queue_evict_size =
            cache._queue_evict_size_metrics[file_cache_type_index(context.cache_type)]->get_value();
    cache.remove_if_cached(downloaded_key);
    const auto after_downloaded_remove = cache.get_stats_unsafe();
    EXPECT_EQ(after_downloaded_remove.at("total_removed_size") -
                      before_downloaded_remove.at("total_removed_size"),
              5);
    EXPECT_EQ(cache._queue_evict_size_metrics[file_cache_type_index(context.cache_type)]
                              ->get_value() -
                      before_downloaded_queue_evict_size,
              5);
    EXPECT_EQ(cache._cur_cache_size, 0);

    const auto before_empty_remove = cache.get_stats_unsafe();
    const auto before_empty_queue_evict_size =
            cache._queue_evict_size_metrics[file_cache_type_index(context.cache_type)]->get_value();
    {
        auto holder = cache.get_or_set(empty_key, 0, 5, context);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        EXPECT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::EMPTY);
        EXPECT_EQ(cache._cur_cache_size, 5);
    }
    const auto after_empty_remove = cache.get_stats_unsafe();
    EXPECT_EQ(after_empty_remove.at("total_removed_size"),
              before_empty_remove.at("total_removed_size"));
    EXPECT_EQ(
            cache._queue_evict_size_metrics[file_cache_type_index(context.cache_type)]->get_value(),
            before_empty_queue_evict_size);
    EXPECT_EQ(cache._cur_cache_size, 0);

    EXPECT_EQ(after_downloaded_remove.at("evict_not_downloaded_size"),
              before_downloaded_remove.at("evict_not_downloaded_size"));
    EXPECT_EQ(after_downloaded_remove.at("evict_not_downloaded_num"),
              before_downloaded_remove.at("evict_not_downloaded_num"));
    EXPECT_EQ(after_empty_remove.at("evict_not_downloaded_size") -
                      before_empty_remove.at("evict_not_downloaded_size"),
              5);
    EXPECT_EQ(after_empty_remove.at("evict_not_downloaded_num") -
                      before_empty_remove.at("evict_not_downloaded_num"),
              1);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, late_holder_remove_skips_missing_cache_cell) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 0;

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;

    auto key = io::BlockFileCache::hash("late-holder-remove-skips-missing-cache-cell");
    auto holder = std::make_unique<FileBlocksHolder>(cache.get_or_set(key, 0, 5, context));
    auto blocks = fromHolder(*holder);
    ASSERT_EQ(blocks.size(), 1);

    auto file_block = blocks[0];
    ASSERT_EQ(file_block->get_or_set_downloader(), io::FileBlock::get_caller_id());
    download(file_block);
    file_block->set_deleting();

    ASSERT_EQ(cache._cur_cache_size, 5);
    {
        auto* cache_ptr = &cache;
        SCOPED_CACHE_LOCK(cache_ptr->_mutex, cache_ptr);
        auto file_it = cache._files.find(key);
        ASSERT_NE(file_it, cache._files.end());
        auto cell_it = file_it->second.find(0);
        ASSERT_NE(cell_it, file_it->second.end());
        auto& cell = cell_it->second;
        ASSERT_TRUE(cell.queue_iterator.has_value());

        auto& queue = cache.get_queue(file_block->cache_type());
        queue.remove(*cell.queue_iterator, cache_lock);
        cache._cur_cache_size -= file_block->range().size();

        file_it->second.erase(cell_it);
        if (file_it->second.empty()) {
            cache._files.erase(file_it);
        }
    }

    blocks.clear();
    ASSERT_EQ(file_block.use_count(), 2);

    holder.reset();

    EXPECT_EQ(cache._cur_cache_size, 0);
    EXPECT_EQ(cache.get_file_blocks_num(io::FileCacheType::NORMAL), 0);

    file_block.reset();
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, late_holder_remove_skips_replaced_cache_cell) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 0;

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;

    auto key = io::BlockFileCache::hash("late-holder-remove-skips-replaced-cache-cell");
    auto old_holder = std::make_unique<FileBlocksHolder>(cache.get_or_set(key, 0, 5, context));
    auto old_blocks = fromHolder(*old_holder);
    ASSERT_EQ(old_blocks.size(), 1);

    auto old_file_block = old_blocks[0];
    ASSERT_EQ(old_file_block->get_or_set_downloader(), io::FileBlock::get_caller_id());
    download(old_file_block);
    old_file_block->set_deleting();

    ASSERT_EQ(cache._cur_cache_size, 5);
    {
        auto* cache_ptr = &cache;
        SCOPED_CACHE_LOCK(cache_ptr->_mutex, cache_ptr);
        auto file_it = cache._files.find(key);
        ASSERT_NE(file_it, cache._files.end());
        auto cell_it = file_it->second.find(0);
        ASSERT_NE(cell_it, file_it->second.end());
        auto& cell = cell_it->second;
        ASSERT_TRUE(cell.queue_iterator.has_value());

        auto& queue = cache.get_queue(old_file_block->cache_type());
        queue.remove(*cell.queue_iterator, cache_lock);
        cache._cur_cache_size -= old_file_block->range().size();

        file_it->second.erase(cell_it);
        if (file_it->second.empty()) {
            cache._files.erase(file_it);
        }
    }

    old_blocks.clear();
    ASSERT_EQ(old_file_block.use_count(), 2);

    auto new_holder = std::make_unique<FileBlocksHolder>(cache.get_or_set(key, 0, 5, context));
    auto new_blocks = fromHolder(*new_holder);
    ASSERT_EQ(new_blocks.size(), 1);

    auto new_file_block = new_blocks[0];
    ASSERT_NE(new_file_block.get(), old_file_block.get());
    ASSERT_EQ(cache._cur_cache_size, 5);
    {
        auto* cache_ptr = &cache;
        SCOPED_CACHE_LOCK(cache_ptr->_mutex, cache_ptr);
        auto* cell = cache.get_cell(key, 0, cache_lock);
        ASSERT_NE(cell, nullptr);
        ASSERT_EQ(cell->file_block.get(), new_file_block.get());
    }

    old_holder.reset();

    EXPECT_EQ(old_file_block->cell, nullptr);
    EXPECT_EQ(cache._cur_cache_size, 5);
    EXPECT_EQ(cache.get_file_blocks_num(io::FileCacheType::NORMAL), 1);
    {
        auto* cache_ptr = &cache;
        SCOPED_CACHE_LOCK(cache_ptr->_mutex, cache_ptr);
        auto* cell = cache.get_cell(key, 0, cache_lock);
        ASSERT_NE(cell, nullptr);
        EXPECT_EQ(cell->file_block.get(), new_file_block.get());
    }

    new_blocks.clear();
    new_file_block->set_deleting();
    new_file_block.reset();
    new_holder.reset();
    old_file_block.reset();

    EXPECT_EQ(cache._cur_cache_size, 0);
    EXPECT_EQ(cache.get_file_blocks_num(io::FileCacheType::NORMAL), 0);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, test_factory_1) {
    std::string cache_path2 = caches_dir / "cache2" / "";
    std::string cache_path3 = caches_dir / "cache3" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    if (fs::exists(cache_path2)) {
        fs::remove_all(cache_path2);
    }
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::set_sleep_time",
            [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 1000; }, &guard1);
    SyncPoint::CallbackGuard guard2;
    sp->set_call_back(
            "BlockFileCache::set_remove_batch",
            [](auto&& args) { *try_any_cast<int*>(args[0]) = 2; }, &guard2);
    sp->enable_processing();
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_path2, settings).ok());
    std::this_thread::sleep_for(std::chrono::seconds(2));
    EXPECT_EQ(FileCacheFactory::instance()->get_cache_instance_size(), 2);
    EXPECT_EQ(FileCacheFactory::instance()->get_capacity(), 180);
    EXPECT_EQ(FileCacheFactory::instance()->get_by_path(cache_path2)->get_base_path(), cache_path2);
    auto key1 = io::BlockFileCache::hash("key1");
    EXPECT_EQ(FileCacheFactory::instance()->get_by_path(key1)->get_base_path(), cache_base_path);
    EXPECT_EQ(FileCacheFactory::instance()->get_by_path(cache_path3), nullptr);

    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    auto cache = FileCacheFactory::instance()->get_by_path(key1);
    int i = 0;
    while (i++ < 1000) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_LT(i, 1000);
    context.cache_type = io::FileCacheType::NORMAL;
    for (int64_t offset = 0; offset < 60; offset += 5) {
        auto holder = cache->get_or_set(key1, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    FileCacheFactory::instance()->clear_file_caches(false);

    EXPECT_EQ(cache->_cur_cache_size, 0);

    for (int64_t offset = 0; offset < 60; offset += 5) {
        auto holder = cache->get_or_set(key1, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    FileCacheFactory::instance()->clear_file_caches(true);
    EXPECT_EQ(cache->_cur_cache_size, 0);
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, create_file_caches_preserves_config_order) {
    reset_file_cache_factory_for_test();
    std::string cache_path2 = caches_dir / "cache2" / "";
    std::string cache_path3 = caches_dir / "cache3" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    if (fs::exists(cache_path2)) {
        fs::remove_all(cache_path2);
    }
    if (fs::exists(cache_path3)) {
        fs::remove_all(cache_path3);
    }
    Defer cleanup {[&] {
        reset_file_cache_factory_for_test();
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
        if (fs::exists(cache_path2)) {
            fs::remove_all(cache_path2);
        }
        if (fs::exists(cache_path3)) {
            fs::remove_all(cache_path3);
        }
    }};

    std::vector<CachePath> cache_paths;
    cache_paths.emplace_back(cache_base_path, 90, 30, DEFAULT_NORMAL_PERCENT,
                             DEFAULT_DISPOSABLE_PERCENT, DEFAULT_INDEX_PERCENT, DEFAULT_TTL_PERCENT,
                             "disk");
    cache_paths.emplace_back(cache_path2, 120, 30, DEFAULT_NORMAL_PERCENT,
                             DEFAULT_DISPOSABLE_PERCENT, DEFAULT_INDEX_PERCENT, DEFAULT_TTL_PERCENT,
                             "disk");
    cache_paths.emplace_back(cache_base_path, 90, 30, DEFAULT_NORMAL_PERCENT,
                             DEFAULT_DISPOSABLE_PERCENT, DEFAULT_INDEX_PERCENT, DEFAULT_TTL_PERCENT,
                             "disk");
    cache_paths.emplace_back(cache_path3, 150, 30, DEFAULT_NORMAL_PERCENT,
                             DEFAULT_DISPOSABLE_PERCENT, DEFAULT_INDEX_PERCENT, DEFAULT_TTL_PERCENT,
                             "disk");

    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_caches(cache_paths, [](const std::string&,
                                                             const Status&) { return false; })
                        .ok());

    const auto& caches = FileCacheFactory::instance()->get_caches();
    ASSERT_EQ(caches.size(), 3);
    EXPECT_EQ(caches[0]->get_base_path(), cache_base_path);
    EXPECT_EQ(caches[1]->get_base_path(), cache_path2);
    EXPECT_EQ(caches[2]->get_base_path(), cache_path3);
    EXPECT_EQ(FileCacheFactory::instance()->get_by_path(cache_base_path)->get_base_path(),
              cache_base_path);
    EXPECT_EQ(FileCacheFactory::instance()->get_by_path(cache_path2)->get_base_path(), cache_path2);
    EXPECT_EQ(FileCacheFactory::instance()->get_by_path(cache_path3)->get_base_path(), cache_path3);
    EXPECT_EQ(FileCacheFactory::instance()->get_capacity(), 360);

    for (const auto& cache : caches) {
        wait_until_cache_ready(*cache);
    }

    for (int i = 0; i < 64; ++i) {
        auto key = io::BlockFileCache::hash("factory_order_key_" + std::to_string(i));
        const auto expected_path = caches[KeyHash()(key) % caches.size()]->get_base_path();
        EXPECT_EQ(FileCacheFactory::instance()->get_by_path(key)->get_base_path(), expected_path);
    }
}

TEST_F(BlockFileCacheTest, create_file_caches_rejects_a_factory_left_without_any_cache) {
    reset_file_cache_factory_for_test();
    // A regular file where a cache directory would go: no cache can be created below it.
    const std::string blocker = (caches_dir / "cache_path_blocker").string();
    const std::string broken_path = (caches_dir / "cache_path_blocker" / "cache" / "").string();
    const std::string usable_path = (caches_dir / "usable_cache" / "").string();
    fs::remove_all(blocker);
    fs::remove_all(usable_path);
    std::ofstream(blocker).close();
    Defer cleanup {[&] {
        reset_file_cache_factory_for_test();
        fs::remove_all(blocker);
        fs::remove_all(usable_path);
    }};
    auto cache_path = [](const std::string& path) {
        return CachePath(path, 90, 30, DEFAULT_NORMAL_PERCENT, DEFAULT_DISPOSABLE_PERCENT,
                         DEFAULT_INDEX_PERCENT, DEFAULT_TTL_PERCENT, "disk");
    };
    std::vector<std::string> skipped;
    auto skip_broken = [&skipped](const std::string& path, const Status&) {
        skipped.push_back(path);
        return true;
    };

    // ignore_broken_disk skips the only path. get_by_path() would then divide by zero, so the
    // factory must report failure rather than an empty success.
    EXPECT_FALSE(FileCacheFactory::instance()
                         ->create_file_caches({cache_path(broken_path)}, skip_broken)
                         .ok());
    EXPECT_EQ(skipped, std::vector<std::string> {broken_path});
    EXPECT_EQ(FileCacheFactory::instance()->get_cache_instance_size(), 0);

    // With a usable path left, the broken one is still skipped and the usable one is kept.
    skipped.clear();
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_caches({cache_path(broken_path), cache_path(usable_path)},
                                             skip_broken)
                        .ok());
    EXPECT_EQ(skipped, std::vector<std::string> {broken_path});
    ASSERT_EQ(FileCacheFactory::instance()->get_cache_instance_size(), 1);
    EXPECT_EQ(FileCacheFactory::instance()->get_caches()[0]->get_base_path(), usable_path);
    wait_until_cache_ready(*FileCacheFactory::instance()->get_caches()[0]);
}

TEST_F(BlockFileCacheTest, test_factory_2) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    test::set_config(config::clear_file_cache, true);
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto key = io::BlockFileCache::hash("key1");
    auto cache = FileCacheFactory::instance()->get_by_path(key);
    int i = 0;
    while (i++ < 1000) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_LT(i, 1000);
    EXPECT_EQ(cache->_cur_cache_size, 0);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    test::set_config(config::clear_file_cache, false);
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, test_factory_3) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    io::FileCacheSettings settings;
    settings.query_queue_size = INT64_MAX;
    settings.query_queue_elements = 100000000;
    settings.index_queue_size = 0;
    settings.index_queue_elements = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.capacity = INT64_MAX;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto key = io::BlockFileCache::hash("key1");
    auto cache = FileCacheFactory::instance()->get_by_path(key);
    int i = 0;
    while (i++ < 1000) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_LT(i, 1000);
    EXPECT_LT(cache->capacity(), INT64_MAX);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, test_hash_key) {
    auto key1 = io::BlockFileCache::hash("key1");
    EXPECT_EQ(key1.to_string(), "f36131fb4ba563c17e727cd0cdd63689");
}

TEST_F(BlockFileCacheTest, test_cache_context) {
    {
        io::IOContext io_ctx;
        io_ctx.is_index_data = true;
        CacheContext cache_context;
        cache_context.cache_type = FileCacheType::INDEX;
        EXPECT_EQ(CacheContext(&io_ctx), cache_context);
    }
    {
        TUniqueId query_id;
        query_id.hi = 1;
        query_id.lo = 2;
        io::IOContext io_ctx;
        io_ctx.query_id = &query_id;
        CacheContext cache_context;
        cache_context.query_id = query_id;
        cache_context.cache_type = FileCacheType::NORMAL;
        EXPECT_EQ(CacheContext(&io_ctx), cache_context);
    }
    {
        io::IOContext io_ctx;
        io_ctx.is_disposable = true;
        CacheContext cache_context;
        cache_context.cache_type = FileCacheType::DISPOSABLE;
        EXPECT_EQ(CacheContext(&io_ctx), cache_context);
    }
    {
        io::IOContext io_ctx;
        int64_t expiration_time = 120;
        io_ctx.expiration_time = expiration_time;
        CacheContext cache_context;
        cache_context.cache_type = FileCacheType::TTL;
        cache_context.expiration_time = expiration_time;
        EXPECT_EQ(CacheContext(&io_ctx), cache_context);
    }
}

TEST_F(BlockFileCacheTest, test_disposable) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }

    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::NORMAL);
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = FileCacheType::DISPOSABLE;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::string queue_str;
    {
        std::lock_guard lock(cache._mutex);
        queue_str = cache._normal_queue.to_string(lock);
    }
    cache.get_or_set(key, 28, 1, context);
    {
        std::lock_guard lock(cache._mutex);
        EXPECT_EQ(queue_str, cache._normal_queue.to_string(lock));
    }
    EXPECT_EQ(cache.get_used_cache_size(FileCacheType::DISPOSABLE), 0);
}

TEST_F(BlockFileCacheTest, test_query_limit) {
    {
        test::set_config(config::enable_file_cache_query_limit, true);
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
        fs::create_directories(cache_base_path);
        TUniqueId query_id;
        query_id.hi = 1;
        query_id.lo = 1;
        io::FileCacheSettings settings;
        settings.query_queue_size = 30;
        settings.query_queue_elements = 5;
        settings.index_queue_size = 0;
        settings.index_queue_elements = 0;
        settings.disposable_queue_size = 0;
        settings.disposable_queue_elements = 0;
        settings.capacity = 30;
        settings.max_file_block_size = 30;
        settings.max_query_cache_size = 15;
        io::CacheContext context;
        ReadStatistics rstats;
        context.stats = &rstats;
        context.cache_type = FileCacheType::NORMAL;
        context.query_id = query_id;
        auto key = io::BlockFileCache::hash("key1");

        ASSERT_TRUE(
                FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
        auto cache = FileCacheFactory::instance()->get_by_path(key);
        int i = 0;
        while (i++ < 1000) {
            if (cache->get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_LT(i, 1000);
        auto query_context_holder =
                FileCacheFactory::instance()->get_query_context_holders(query_id, 50);
        for (int64_t offset = 0; offset < 60; offset += 5) {
            auto holder = cache->get_or_set(key, offset, 5, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                         io::FileBlock::State::DOWNLOADED);
        }
        EXPECT_EQ(cache->_cur_cache_size, 15);
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, state_to_string) {
    EXPECT_EQ(FileBlock::state_to_string(FileBlock::State::EMPTY), "EMPTY");
    EXPECT_EQ(FileBlock::state_to_string(FileBlock::State::SKIP_CACHE), "SKIP_CACHE");
    EXPECT_EQ(FileBlock::state_to_string(FileBlock::State::DOWNLOADING), "DOWNLOADING");
    EXPECT_EQ(FileBlock::state_to_string(FileBlock::State::DOWNLOADED), "DOWNLOADED");
}

TEST_F(BlockFileCacheTest, surfix_to_cache_type) {
    EXPECT_EQ(surfix_to_cache_type("idx"), FileCacheType::INDEX);
    EXPECT_EQ(surfix_to_cache_type("disposable"), FileCacheType::DISPOSABLE);
    EXPECT_EQ(surfix_to_cache_type("ttl"), FileCacheType::TTL);
}

TEST_F(BlockFileCacheTest, append_many_time) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 0;
    settings.index_queue_elements = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 15;
    auto key = io::BlockFileCache::hash("key1");
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = FileCacheType::NORMAL;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    {
        auto holder = cache.get_or_set(key, 0, 5, context);
        for (int64_t i = 0; i < 5; i++) {
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            ASSERT_TRUE(blocks[0]->append(Slice("0", 1)).ok());
            std::lock_guard lock(blocks[0]->_mutex);
            EXPECT_EQ(blocks[0]->_downloaded_size, i + 1);
        }
    }
    {
        auto holder = cache.get_or_set(key, 0, 5, context);
        auto blocks = fromHolder(holder);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
        ASSERT_TRUE(blocks[0]->change_cache_type(FileCacheType::INDEX).ok());
        if (auto storage = dynamic_cast<FSFileCacheStorage*>(cache._storage.get());
            storage != nullptr) {
            auto dir = storage->get_path_in_local_cache_v3(blocks[0]->get_hash_value());
            EXPECT_TRUE(fs::exists(storage->get_path_in_local_cache_v3(dir, blocks[0]->offset())));
        }
        ASSERT_TRUE(blocks[0]->change_cache_type(FileCacheType::INDEX).ok());
        auto sp = SyncPoint::get_instance();
        sp->enable_processing();
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileSystem::rename",
                [&](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        {
            ASSERT_TRUE(blocks[0]->change_cache_type(FileCacheType::NORMAL).ok());
            EXPECT_EQ(blocks[0]->cache_type(), FileCacheType::NORMAL);
            std::string buffer;
            buffer.resize(5);
            EXPECT_TRUE(blocks[0]->read(Slice(buffer.data(), 5), 0).ok());
            EXPECT_EQ(buffer, std::string(5, '0'));
        }
    }
    {
        auto sp = SyncPoint::get_instance();
        sp->enable_processing();
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "LocalFileWriter::close",
                [&](auto&& values) {
                    std::pair<Status, bool>* pairs =
                            try_any_cast<std::pair<Status, bool>*>(values.back());
                    pairs->second = true;
                },
                &guard1);
        auto holder = cache.get_or_set(key, 5, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        ASSERT_TRUE(blocks[0]->append(Slice("00000", 5)).ok());
    }
    {
        auto holder = cache.get_or_set(key, 5, 5, context);
        auto blocks = fromHolder(holder);
        assert_range(1, blocks[0], io::FileBlock::Range(5, 9), io::FileBlock::State::EMPTY);
    }
    {
        auto holder = cache.get_or_set(key, 5, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        ASSERT_TRUE(blocks[0]->append(Slice("00000", 5)).ok());
        ASSERT_TRUE(blocks[0]->finalize().ok());
        assert_range(1, blocks[0], io::FileBlock::Range(5, 9), io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(blocks[0]->wait(), FileBlock::State::DOWNLOADED);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, query_file_cache) {
    config::enable_file_cache_query_limit = false;
}

TEST_F(BlockFileCacheTest, query_file_cache) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    TUniqueId id;
    id.hi = id.lo = 1;
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 0;
    settings.index_queue_elements = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 15;
    auto key = io::BlockFileCache::hash("key1");
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = FileCacheType::NORMAL;
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        for (int i = 0; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            };
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(cache.get_query_context_holder(id, 50), nullptr);
    }
    test::set_config(config::enable_file_cache_query_limit, true);
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    id.hi = id.lo = 0;
    EXPECT_EQ(cache.get_query_context_holder(id, 50)->context, nullptr);
    id.hi = id.lo = 1;
    auto query_ctx_1 = cache.get_query_context_holder(id, 50);
    ASSERT_NE(query_ctx_1, nullptr);
    for (int64_t offset = 0; offset < 60; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    auto query_ctx_2 = cache.get_query_context_holder(id, 50);
    EXPECT_EQ(query_ctx_1->query_id, query_ctx_2->query_id);
    std::lock_guard lock(cache._mutex);
    EXPECT_EQ(query_ctx_1->context->get_cache_size(lock),
              query_ctx_2->context->get_cache_size(lock));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, query_file_cache_reserve) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    TUniqueId id;
    id.hi = id.lo = 1;
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 0;
    settings.index_queue_elements = 0;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 15;
    auto key = io::BlockFileCache::hash("key1");
    auto key2 = io::BlockFileCache::hash("key2");
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = FileCacheType::NORMAL;
    context.query_id = id;
    test::set_config(config::enable_file_cache_query_limit, true);
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    auto query_ctx_1 = cache.get_query_context_holder(id, 50);
    ASSERT_NE(query_ctx_1, nullptr);
    {
        auto holder = cache.get_or_set(key, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }
    {
        auto holder = cache.get_or_set(key2, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }
    context.query_id.hi = context.query_id.lo = 0;
    for (int64_t offset = 5; offset < 30; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    context.query_id.hi = context.query_id.lo = 1;
    for (int64_t offset = 35; offset < 65; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);
    auto key = io::BlockFileCache::hash("tmp_file");
    EXPECT_EQ(reader._cache_hash, key);
    EXPECT_EQ(local_reader->path().native(), reader.path().native());
    EXPECT_EQ(local_reader->size(), reader.size());
    EXPECT_FALSE(reader.closed());
    EXPECT_EQ(local_reader->path().native(), reader.get_remote_reader()->path().native());
    {
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        RuntimeProfile profile("file_cache_test");
        FileCacheProfileReporter reporter(&profile);
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(reader.read_at(32222, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(std::string(64_kb, '0'), buffer);
        reporter.update(&stats);
    }
    {
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        EXPECT_FALSE(
                reader.read_at(10_mb + 2, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                        .ok());
    }
    {
        std::string buffer;
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        EXPECT_TRUE(
                reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(bytes_read, 0);
    }
    {
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(reader.read_at(32222, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(std::string(64_kb, '0'), buffer);
    }
    {
        std::string buffer;
        buffer.resize(10_mb + 1);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(
                reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
        for (int i = 0; i < 10; i++) {
            std::string data(1_mb, '0' + i);
            EXPECT_EQ(data, buffer.substr(i * 1024 * 1024, 1_mb));
        }
        std::string data(1, '0');
        EXPECT_EQ(data, buffer.substr(10_mb, 1));
    }
    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_accepts_null_io_context) {
    std::string cache_base_path =
            caches_dir / "cached_remote_file_reader_accepts_null_io_context" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());

    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; ++i) {
        if (cache->get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));

    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(64_kb, '\0');
    size_t bytes_read {0};
    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read).ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(std::string(64_kb, '0'), buffer);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_tail) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_tail" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    context.cache_type = io::FileCacheType::NORMAL;
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);
    {
        std::string buffer;
        buffer.resize(1);
        IOContext io_ctx;
        RuntimeProfile profile("file_cache_test");
        FileCacheProfileReporter reporter(&profile);
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(reader.read_at(10_mb, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(std::string(1, '0'), buffer);
        reporter.update(&stats);
    }
    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    {
        auto key = io::BlockFileCache::hash("tmp_file");
        auto cache = FileCacheFactory::instance()->get_by_path(key);
        auto holder = cache->get_or_set(key, 9_mb, 1024_kb + 1, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 2);
        assert_range(1, blocks[0], io::FileBlock::Range(9_mb, 10_mb - 1),
                     io::FileBlock::State::DOWNLOADED);
        assert_range(2, blocks[1], io::FileBlock::Range(10_mb, 10_mb),
                     io::FileBlock::State::DOWNLOADED);
    }
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_error_handle) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_error_handle" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_caches[0].get();
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    {
        Defer defer {[sp] { sp->clear_call_back("LocalFileWriter::appendv"); }};
        sp->set_call_back("LocalFileWriter::appendv", [&](auto&& values) {
            std::pair<Status, bool>* pairs = try_any_cast<std::pair<Status, bool>*>(values.back());
            pairs->second = true;
        });
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(
                reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(std::string(64_kb, '0'), buffer);
        EXPECT_EQ(stats.bytes_write_into_cache, 0);
    }
    {
        Defer defer {[sp] { sp->clear_call_back("LocalFileWriter::close"); }};
        sp->set_call_back("LocalFileWriter::close", [&](auto&& values) {
            std::pair<Status, bool>* pairs = try_any_cast<std::pair<Status, bool>*>(values.back());
            pairs->second = true;
        });
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(
                reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(std::string(64_kb, '0'), buffer);
        EXPECT_EQ(stats.bytes_write_into_cache, 0);
    }
    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

extern bvar::Adder<uint64_t> g_read_cache_self_heal_on_not_found;

DORIS_TEST_CONFIG(BlockFileCacheTest,
                  cached_remote_file_reader_warmup_does_not_update_global_metrics) {
    config::enable_read_cache_file_directly = false;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_warmup_does_not_update_global_metrics) {
    std::string cache_base_path = caches_dir / "cached_remote_reader_warmup_metrics" / "";
    BlockFileCache* cache = nullptr;
    ASSERT_TRUE(create_cached_remote_reader_cache(cache_base_path, &cache).ok());
    Defer cleanup_cache {[&] { cleanup_cached_remote_reader_cache(cache_base_path); }};

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(64_kb, '\0');
    size_t bytes_read = 0;

    auto before_normal_read = get_file_cache_metric_snapshot();
    FileCacheStatistics normal_stats;
    IOContext normal_ctx;
    normal_ctx.file_cache_stats = &normal_stats;
    ASSERT_TRUE(
            reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &normal_ctx).ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(std::string(64_kb, '0'), buffer);
    EXPECT_EQ(normal_stats.bytes_read_from_local, 0);
    EXPECT_EQ(normal_stats.bytes_read_from_remote, 64_kb);
    EXPECT_EQ(normal_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(normal_stats.num_local_io_total, 0);
    EXPECT_EQ(normal_stats.num_remote_io_total, 1);
    auto after_normal_read = get_file_cache_metric_snapshot();
    expect_file_cache_metric_delta(before_normal_read, after_normal_read, 0, 64_kb, 0);

    auto before_warmup_miss = get_file_cache_metric_snapshot();
    FileCacheStatistics warmup_miss_stats;
    IOContext warmup_miss_ctx;
    warmup_miss_ctx.file_cache_stats = &warmup_miss_stats;
    warmup_miss_ctx.is_warmup = true;
    buffer.assign(64_kb, '\0');
    ASSERT_TRUE(
            reader.read_at(2_mb, Slice(buffer.data(), buffer.size()), &bytes_read, &warmup_miss_ctx)
                    .ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(std::string(64_kb, '2'), buffer);
    EXPECT_EQ(warmup_miss_stats.bytes_read_from_local, 0);
    EXPECT_EQ(warmup_miss_stats.bytes_read_from_remote, 64_kb);
    EXPECT_EQ(warmup_miss_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(warmup_miss_stats.num_remote_io_total, 1);
    auto after_warmup_miss = get_file_cache_metric_snapshot();
    expect_file_cache_metric_delta(before_warmup_miss, after_warmup_miss, 0, 0, 0);

    auto before_warmup_hit = get_file_cache_metric_snapshot();
    FileCacheStatistics warmup_hit_stats;
    IOContext warmup_hit_ctx;
    warmup_hit_ctx.file_cache_stats = &warmup_hit_stats;
    warmup_hit_ctx.is_warmup = true;
    buffer.assign(64_kb, '\0');
    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &warmup_hit_ctx)
                        .ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(std::string(64_kb, '0'), buffer);
    EXPECT_EQ(warmup_hit_stats.bytes_read_from_local, 64_kb);
    EXPECT_EQ(warmup_hit_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(warmup_hit_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(warmup_hit_stats.num_local_io_total, 1);
    auto after_warmup_hit = get_file_cache_metric_snapshot();
    expect_file_cache_metric_delta(before_warmup_hit, after_warmup_hit, 0, 0, 0);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
}

DORIS_TEST_CONFIG(BlockFileCacheTest,
                  cached_remote_file_reader_mixed_hit_miss_stats_are_split_by_bytes) {
    config::enable_read_cache_file_directly = false;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_mixed_hit_miss_stats_are_split_by_bytes) {
    std::string cache_base_path = caches_dir / "cached_remote_reader_mixed_hit_miss_stats" / "";
    BlockFileCache* cache = nullptr;
    ASSERT_TRUE(create_cached_remote_reader_cache(cache_base_path, &cache).ok());
    Defer cleanup_cache {[&] { cleanup_cached_remote_reader_cache(cache_base_path); }};

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(64_kb, '\0');
    size_t bytes_read = 0;
    FileCacheStatistics prime_stats;
    IOContext prime_ctx;
    prime_ctx.file_cache_stats = &prime_stats;
    ASSERT_TRUE(
            reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &prime_ctx).ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(prime_stats.bytes_read_from_remote, 64_kb);

    auto before_mixed_read = get_file_cache_metric_snapshot();
    FileCacheStatistics mixed_stats;
    IOContext mixed_ctx;
    mixed_ctx.file_cache_stats = &mixed_stats;
    buffer.assign(64_kb, '\0');
    ASSERT_TRUE(reader.read_at(1_mb - 32_kb, Slice(buffer.data(), buffer.size()), &bytes_read,
                               &mixed_ctx)
                        .ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(buffer.substr(0, 32_kb), std::string(32_kb, '0'));
    EXPECT_EQ(buffer.substr(32_kb), std::string(32_kb, '1'));
    EXPECT_EQ(mixed_stats.bytes_read_from_local, 32_kb);
    EXPECT_EQ(mixed_stats.bytes_read_from_remote, 32_kb);
    EXPECT_EQ(mixed_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(mixed_stats.num_local_io_total, 1);
    EXPECT_EQ(mixed_stats.num_remote_io_total, 1);
    EXPECT_EQ(mixed_stats.num_peer_io_total, 0);
    auto after_mixed_read = get_file_cache_metric_snapshot();
    expect_file_cache_metric_delta(before_mixed_read, after_mixed_read, 32_kb, 32_kb, 0);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
}

DORIS_TEST_CONFIG(BlockFileCacheTest, cached_remote_file_reader_self_heal_on_downloaded_not_found) {
    config::enable_read_cache_file_directly = false;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_self_heal_on_downloaded_not_found) {
    std::string cache_base_path =
            caches_dir / "cached_remote_reader_self_heal_on_downloaded_not_found" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    Defer cleanup_cache {[&] { cleanup_cached_remote_reader_cache(cache_base_path); }};
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    auto memory_reader = std::make_shared<InMemoryFileReader>(local_reader);
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(memory_reader, opts);

    uint64_t before_self_heal = g_read_cache_self_heal_on_not_found.get_value();

    std::string buffer(64_kb, '\0');
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);
    EXPECT_EQ(stats.bytes_read_from_local, 0);
    EXPECT_EQ(stats.bytes_read_from_remote, 64_kb);
    EXPECT_EQ(stats.bytes_read_from_peer, 0);

    auto key = io::BlockFileCache::hash("tmp_file");

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer defer {[&] {
        sp->clear_call_back("LocalFileReader::read_at_impl");
        sp->disable_processing();
    }};
    sp->set_call_back("LocalFileReader::read_at_impl", [&](auto&& values) {
        std::pair<Status, bool>* pair = try_any_cast<std::pair<Status, bool>*>(values.back());
        pair->first = Status::NotFound("inject cache file not found");
        pair->second = true;
    });

    auto before_fallback_read = get_file_cache_metric_snapshot();
    FileCacheStatistics fallback_stats;
    IOContext fallback_ctx;
    fallback_ctx.file_cache_stats = &fallback_stats;
    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &fallback_ctx)
                        .ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);
    EXPECT_EQ(fallback_stats.bytes_read_from_local, 0);
    EXPECT_EQ(fallback_stats.bytes_read_from_remote, 64_kb);
    EXPECT_EQ(fallback_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(fallback_stats.num_local_io_total, 0);
    EXPECT_EQ(fallback_stats.num_remote_io_total, 1);
    EXPECT_EQ(fallback_stats.num_peer_io_total, 0);
    auto after_fallback_read = get_file_cache_metric_snapshot();
    expect_file_cache_metric_delta(before_fallback_read, after_fallback_read, 0, 64_kb, 0);

    bool self_healed = false;
    for (int i = 0; i < 100; ++i) {
        io::CacheContext verify_ctx;
        ReadStatistics verify_stats;
        verify_ctx.stats = &verify_stats;
        verify_ctx.cache_type = io::FileCacheType::NORMAL;
        auto verify_holder = cache->get_or_set(key, 0, 64_kb, verify_ctx);
        auto verify_blocks = fromHolder(verify_holder);
        if (verify_blocks.size() == 1 && verify_blocks[0]->state() == io::FileBlock::State::EMPTY) {
            self_healed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(self_healed);
    EXPECT_EQ(g_read_cache_self_heal_on_not_found.get_value(), before_self_heal + 1);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
}

DORIS_TEST_CONFIG(BlockFileCacheTest,
                  cached_remote_file_reader_no_self_heal_on_non_not_found_error) {
    config::enable_read_cache_file_directly = false;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_no_self_heal_on_non_not_found_error) {
    std::string cache_base_path =
            caches_dir / "cached_remote_reader_no_self_heal_on_non_not_found_error" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(64_kb, '\0');
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    size_t bytes_read = 0;
    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    uint64_t before_self_heal = g_read_cache_self_heal_on_not_found.get_value();
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer defer {[&] {
        sp->clear_call_back("LocalFileReader::read_at_impl");
        sp->disable_processing();
    }};
    sp->set_call_back("LocalFileReader::read_at_impl", [&](auto&& values) {
        std::pair<Status, bool>* pair = try_any_cast<std::pair<Status, bool>*>(values.back());
        pair->first = Status::IOError("inject io error for cache read");
        pair->second = true;
    });

    auto st = reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(g_read_cache_self_heal_on_not_found.get_value(), before_self_heal);

    sp->clear_call_back("LocalFileReader::read_at_impl");
    sp->disable_processing();

    io::CacheContext verify_ctx;
    ReadStatistics verify_stats;
    verify_ctx.stats = &verify_stats;
    verify_ctx.cache_type = io::FileCacheType::NORMAL;
    auto key = io::BlockFileCache::hash("tmp_file");
    auto verify_holder = cache->get_or_set(key, 0, 64_kb, verify_ctx);
    auto verify_blocks = fromHolder(verify_holder);
    ASSERT_EQ(verify_blocks.size(), 1);
    EXPECT_EQ(verify_blocks[0]->state(), io::FileBlock::State::DOWNLOADED);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

DORIS_TEST_CONFIG(BlockFileCacheTest,
                  cached_remote_file_reader_failed_read_does_not_update_metrics) {
    config::enable_read_cache_file_directly = true;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_failed_read_does_not_update_metrics) {
    std::string cache_base_path = caches_dir / "cached_remote_reader_failed_read_metrics" / "";
    BlockFileCache* cache = nullptr;
    ASSERT_TRUE(create_cached_remote_reader_cache(cache_base_path, &cache).ok());
    Defer cleanup_cache {[&] { cleanup_cached_remote_reader_cache(cache_base_path); }};

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    auto remote_reader = std::make_shared<InMemoryFileReader>(local_reader);
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto failing_remote_reader =
            std::make_shared<FailAfterOffsetFileReader>(remote_reader, static_cast<size_t>(1_mb));
    CachedRemoteFileReader reader(failing_remote_reader, opts);

    std::string buffer(64_kb, '\0');
    size_t bytes_read = 0;
    FileCacheStatistics prime_stats;
    IOContext prime_ctx;
    prime_ctx.file_cache_stats = &prime_stats;
    ASSERT_TRUE(
            reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &prime_ctx).ok());
    EXPECT_EQ(bytes_read, 64_kb);
    EXPECT_EQ(prime_stats.bytes_read_from_remote, 64_kb);
    EXPECT_EQ(cache->_cur_cache_size, 1_mb);

    failing_remote_reader->set_fail(true);

    auto before_failed_read = get_file_cache_metric_snapshot();
    FileCacheStatistics failed_stats;
    IOContext failed_ctx;
    failed_ctx.file_cache_stats = &failed_stats;
    buffer.assign(64_kb, '\0');
    auto st = reader.read_at(1_mb - 100, Slice(buffer.data(), buffer.size()), &bytes_read,
                             &failed_ctx);
    ASSERT_FALSE(st.ok());
    auto after_failed_read = get_file_cache_metric_snapshot();
    expect_file_cache_metric_delta(before_failed_read, after_failed_read, 0, 0, 0);
    EXPECT_EQ(buffer.substr(0, 100), std::string(100, '0'));
    EXPECT_EQ(failed_stats.bytes_read_from_local, 0);
    EXPECT_EQ(failed_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(failed_stats.bytes_read_from_peer, 0);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_init) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_init" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 83886080;
    settings.query_queue_elements = 80;
    settings.index_queue_size = 10485760;
    settings.index_queue_elements = 10;
    settings.disposable_queue_size = 10485760;
    settings.disposable_queue_elements = 10;
    settings.capacity = 104857600;
    settings.max_file_block_size = 1048576;
    settings.max_query_cache_size = 0;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_caches[0].get();
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = false;
    opts.tablet_id = 10086;
    {
        opts.mtime = UnixSeconds() - 1000;
        CachedRemoteFileReader reader(local_reader, opts);
        auto key = io::BlockFileCache::hash(
                fmt::format("{}:{}", local_reader->path().native(), opts.mtime));
        EXPECT_EQ(reader._cache_hash, key);
    }
    {
        opts.cache_base_path = cache_base_path;
        CachedRemoteFileReader reader(local_reader, opts);
        EXPECT_EQ(reader._cache->get_base_path(), cache_base_path);
    }
    {
        opts.cache_base_path = caches_dir / "cache2" / "";
        CachedRemoteFileReader reader(local_reader, opts);
        EXPECT_EQ(reader._cache->get_base_path(), cache_base_path);
    }
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_concurrent) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_concurrent" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    bool flag1 = false;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer defer {[sp] {
        sp->clear_call_back("CachedRemoteFileReader::DOWNLOADING");
        sp->clear_call_back("CachedRemoteFileReader::EMPTY");
    }};
    sp->set_call_back("CachedRemoteFileReader::DOWNLOADING", [&](auto&&) { flag1 = true; });
    sp->set_call_back("CachedRemoteFileReader::EMPTY", [&](auto&&) {
        while (!flag1) {
        }
    });
    std::thread thread([&]() {
        SCOPED_INIT_THREAD_CONTEXT();
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(std::string(64_kb, '0'), buffer);
    });
    std::string buffer;
    buffer.resize(64_kb);
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    size_t bytes_read {0};
    ASSERT_TRUE(
            reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);
    if (thread.joinable()) {
        thread.join();
    }
    EXPECT_TRUE(reader->close().ok());
    EXPECT_TRUE(reader->closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_concurrent_2) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_concurrent_2" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer defer {[sp] {
        sp->clear_call_back("CachedRemoteFileReader::DOWNLOADING");
        sp->clear_call_back("CachedRemoteFileReader::EMPTY");
        sp->clear_call_back("CachedRemoteFileReader::max_wait_time");
    }};
    sp->set_call_back("CachedRemoteFileReader::EMPTY",
                      [&](auto&&) { std::this_thread::sleep_for(std::chrono::seconds(3)); });
    sp->set_call_back("CachedRemoteFileReader::max_wait_time",
                      [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 2; });
    std::thread thread([&]() {
        SCOPED_INIT_THREAD_CONTEXT();
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        size_t bytes_read {0};
        ASSERT_TRUE(reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(std::string(64_kb, '0'), buffer);
    });
    std::string buffer;
    buffer.resize(64_kb);
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    size_t bytes_read {0};
    ASSERT_TRUE(
            reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);
    if (thread.joinable()) {
        thread.join();
    }
    EXPECT_TRUE(reader->close().ok());
    EXPECT_TRUE(reader->closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, test_hot_data) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    auto key1 = io::BlockFileCache::hash("key1");
    auto key2 = io::BlockFileCache::hash("key2");
    int64_t expiration_time = 300;
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    cache._normal_queue.hot_data_interval = 1;
    {
        context.cache_type = FileCacheType::INDEX;
        auto holder = cache.get_or_set(key1, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }
    {
        context.cache_type = FileCacheType::INDEX;
        auto holder = cache.get_or_set(key1, 15, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(15, 19), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(15, 19), io::FileBlock::State::DOWNLOADED);
    }
    {
        context.cache_type = FileCacheType::DISPOSABLE;
        auto holder = cache.get_or_set(key1, 5, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(5, 9), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(5, 9), io::FileBlock::State::DOWNLOADED);
    }
    {
        context.cache_type = FileCacheType::NORMAL;
        auto holder = cache.get_or_set(key1, 10, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(10, 14), io::FileBlock::State::DOWNLOADED);
    }
    {
        context.cache_type = FileCacheType::TTL;
        context.expiration_time = expiration_time;
        auto holder = cache.get_or_set(key2, 0, 5, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(1, blocks[0], io::FileBlock::Range(0, 4), io::FileBlock::State::DOWNLOADED);
    }
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(cache.get_hot_blocks_meta(key1).size(), 2);
    EXPECT_EQ(cache.get_hot_blocks_meta(key2).size(), 1);
}

#if 0 // load from meta store won't trigger this test
TEST_F(BlockFileCacheTest, test_async_load_with_error_file_1) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::INDEX);
    auto sp = SyncPoint::get_instance();
    Defer defer {[sp] { sp->clear_all_call_backs(); }};
    sp->enable_processing();
    io::FileCacheSettings settings;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::INDEX;
    auto key = io::BlockFileCache::hash("key1");
    auto key_str = key.to_string();
    auto dir = fs::path(cache_base_path) / key_str.substr(0, 3) / (key_str + "_0");
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::TmpFile1",
            [&](auto&&) {
                FileWriterPtr writer;
                ASSERT_TRUE(global_local_filesystem()->create_file(dir / "error", &writer).ok());
                ASSERT_TRUE(writer->append(Slice("111", 3)).ok());
                ASSERT_TRUE(writer->close().ok());

                ASSERT_TRUE(
                        global_local_filesystem()->create_file(dir / "10086_tmp", &writer).ok());
                ASSERT_TRUE(writer->append(Slice("111", 3)).ok());
                ASSERT_TRUE(writer->close().ok());

                ASSERT_TRUE(
                        global_local_filesystem()->create_file(dir / "20086_idx", &writer).ok());
                ASSERT_TRUE(writer->close().ok());

                ASSERT_TRUE(
                        global_local_filesystem()->create_file(dir / "30086_idx", &writer).ok());
                ASSERT_TRUE(writer->append(Slice("111", 3)).ok());
                ASSERT_TRUE(writer->close().ok());
            },
            &guard1);
    sp->set_call_back("BlockFileCache::REMOVE_FILE", [&](auto&& args) {
        if (*try_any_cast<std::string*>(args[0]) == "30086_idx") {
            static_cast<void>(global_local_filesystem()->delete_file(dir / "30086_idx"));
        }
    });
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    auto holder = cache.get_or_set(key, 100, 1, context); /// Add range [9, 9]
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    assert_range(1, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::EMPTY);
    ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
    assert_range(2, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::DOWNLOADING);
    auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) /
                  (key_str + "_" + std::to_string(blocks[0]->expiration_time()));
    ASSERT_TRUE(fs::exists(subdir));
    size_t size = blocks[0]->range().size();
    std::string data(size, '0');
    Slice result(data.data(), size);
    ASSERT_TRUE(blocks[0]->append(result));
    ASSERT_TRUE(blocks[0]->finalize());
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, test_async_load_with_error_file_2) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    test_file_cache(io::FileCacheType::INDEX);
    auto sp = SyncPoint::get_instance();
    Defer defer {[sp] { sp->clear_all_call_backs(); }};
    sp->enable_processing();
    io::FileCacheSettings settings;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::INDEX;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    std::string dir;
    if (auto storage = dynamic_cast<FSFileCacheStorage*>(cache._storage.get());
        storage != nullptr) {
        dir = storage->get_path_in_local_cache_v2(key, 0);
    }
    std::atomic_bool flag1 = false;
    std::atomic_bool flag2 = false;
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::TmpFile1",
            [&](auto&&) {
                FileWriterPtr writer;
                ASSERT_TRUE(global_local_filesystem()->create_file(dir / "error", &writer).ok());
                ASSERT_TRUE(writer->append(Slice("111", 3)).ok());
                ASSERT_TRUE(writer->close().ok());

                ASSERT_TRUE(
                        global_local_filesystem()->create_file(dir / "10086_tmp", &writer).ok());
                ASSERT_TRUE(writer->append(Slice("111", 3)).ok());
                ASSERT_TRUE(writer->close().ok());

                ASSERT_TRUE(
                        global_local_filesystem()->create_file(dir / "20086_idx", &writer).ok());
                ASSERT_TRUE(writer->close().ok());

                ASSERT_TRUE(
                        global_local_filesystem()->create_file(dir / "30086_idx", &writer).ok());
                ASSERT_TRUE(writer->append(Slice("111", 3)).ok());
                ASSERT_TRUE(writer->close().ok());
                while (!flag1) {
                }
            },
            &guard1);
    SyncPoint::CallbackGuard guard2;
    sp->set_call_back(
            "BlockFileCache::TmpFile2", [&](auto&&) { flag2 = true; }, &guard2);
    sp->set_call_back("BlockFileCache::REMOVE_FILE", [&](auto&& args) {
        if (*try_any_cast<std::string*>(args[0]) == "30086_idx") {
            static_cast<void>(global_local_filesystem()->delete_file(dir / "30086_idx"));
        }
    });
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    auto holder = cache.get_or_set(key, 100, 1, context); /// Add range [9, 9]
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    assert_range(1, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::EMPTY);
    ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
    assert_range(2, blocks[0], io::FileBlock::Range(100, 100), io::FileBlock::State::DOWNLOADING);
    auto subdir = fs::path(cache_base_path) / key_str.substr(0, 3) /
                  (key_str + "_" + std::to_string(blocks[0]->expiration_time()));
    ASSERT_TRUE(fs::exists(subdir));
    size_t size = blocks[0]->range().size();
    std::string data(size, '0');
    Slice result(data.data(), size);
    ASSERT_TRUE(blocks[0]->append(result));
    ASSERT_TRUE(blocks[0]->finalize());
    flag1 = true;
    for (int i = 0; i < 100 && !flag2; i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(flag2);
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}
#endif

TEST_F(BlockFileCacheTest, test_check_disk_reource_limit_1) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    io::FileCacheSettings settings;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::BlockFileCache cache(cache_base_path, settings);
    // Enter below exit: the cache puts both back to 88 and 80.
    test::set_config(config::file_cache_enter_disk_resource_limit_mode_percent, 49);
    test::set_config(config::file_cache_exit_disk_resource_limit_mode_percent, 50);
    test::expect_config_change(config::file_cache_enter_disk_resource_limit_mode_percent);
    test::expect_config_change(config::file_cache_exit_disk_resource_limit_mode_percent);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(config::file_cache_enter_disk_resource_limit_mode_percent, 88);
    EXPECT_EQ(config::file_cache_exit_disk_resource_limit_mode_percent, 80);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, test_check_disk_reource_limit_2) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    // Above the 2% enter threshold below. Declared before the cache so that it outlives the
    // cache's monitor thread.
    io::ScopedSimulatedDiskUsage disk_usage(std::pair {10, 1});
    io::FileCacheSettings settings;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::BlockFileCache cache(cache_base_path, settings);
    test::set_config(config::file_cache_enter_disk_resource_limit_mode_percent, 2);
    test::set_config(config::file_cache_exit_disk_resource_limit_mode_percent, 1);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_EQ(config::file_cache_enter_disk_resource_limit_mode_percent, 2);
    EXPECT_EQ(config::file_cache_exit_disk_resource_limit_mode_percent, 1);
    EXPECT_TRUE(cache._disk_resource_limit_mode.load());
    test::set_config(config::file_cache_enter_disk_resource_limit_mode_percent, 99);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, test_check_disk_reource_limit_3) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    // Both just below the 98% exit threshold below. Declared before the cache so that it outlives
    // the cache's monitor thread.
    io::ScopedSimulatedDiskUsage disk_usage(std::pair {97, 97});
    io::FileCacheSettings settings;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::BlockFileCache cache(cache_base_path, settings);
    cache._disk_resource_limit_mode = true;
    test::set_config(config::file_cache_exit_disk_resource_limit_mode_percent, 98);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_FALSE(cache._disk_resource_limit_mode.load());
    test::set_config(config::file_cache_exit_disk_resource_limit_mode_percent, 80);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

// doris_be_test never lets a cache see how full this machine's disk is (run_all_tests.cpp).
TEST_F(BlockFileCacheTest, simulated_disk_usage_replaces_the_statfs_numbers) {
    const auto found = io::simulated_disk_usage();
    ASSERT_TRUE(found.has_value());
    {
        io::ScopedSimulatedDiskUsage full(std::pair {95, 3});
        std::pair<int, int> percent {-1, -1};
        ASSERT_EQ(0, disk_used_percentage(caches_dir.string(), &percent));
        EXPECT_EQ(std::pair(95, 3), percent);
        // statfs() still runs, so a missing directory is still an error.
        EXPECT_NE(0, disk_used_percentage("/non/existent/path/OOXXOO", &percent));
        {
            io::ScopedSimulatedDiskUsage real(std::nullopt);
            EXPECT_FALSE(io::simulated_disk_usage().has_value());
        }
        EXPECT_EQ(std::optional(std::pair(95, 3)), io::simulated_disk_usage());
    }
    EXPECT_EQ(found, io::simulated_disk_usage());
}

DORIS_TEST_CONFIG(BlockFileCacheTest, test_check_disk_resource_limit_hysteresis) {
    config::file_cache_enter_disk_resource_limit_mode_percent = 85;
    config::file_cache_exit_disk_resource_limit_mode_percent = 80;
}

TEST_F(BlockFileCacheTest, test_check_disk_resource_limit_hysteresis) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

    auto* sp = SyncPoint::get_instance();
    Defer defer {[&] {
        sp->disable_processing();
        sp->clear_call_back("BlockFileCache::disk_used_percentage:1");
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
    }};

    io::FileCacheSettings settings;
    settings.capacity = 100_mb;
    settings.storage = "disk";
    io::BlockFileCache cache(cache_base_path, settings);

    std::pair<int, int> disk_usage {90, 70};
    sp->set_call_back("BlockFileCache::disk_used_percentage:1", [&](auto&& values) {
        *try_any_cast<std::pair<int, int>*>(values.back()) = disk_usage;
    });
    sp->enable_processing();

    cache.check_disk_resource_limit();
    EXPECT_TRUE(cache._disk_resource_limit_mode.load());
    EXPECT_EQ(cache._disk_limit_mode_metrics->get_value(), cache._disk_resource_limit_mode.load());

    cache._disk_resource_limit_mode = false;
    disk_usage = {70, 90};
    cache.check_disk_resource_limit();
    EXPECT_TRUE(cache._disk_resource_limit_mode.load());
    EXPECT_EQ(cache._disk_limit_mode_metrics->get_value(), cache._disk_resource_limit_mode.load());

    ASSERT_GT(cache._capacity, cache._cur_cache_size);
    disk_usage = {82, 70};
    cache.check_disk_resource_limit();
    EXPECT_TRUE(cache._disk_resource_limit_mode.load());
    EXPECT_EQ(cache._disk_limit_mode_metrics->get_value(), cache._disk_resource_limit_mode.load());

    disk_usage = {70, 70};
    cache.check_disk_resource_limit();
    EXPECT_FALSE(cache._disk_resource_limit_mode.load());
    EXPECT_EQ(cache._disk_limit_mode_metrics->get_value(), cache._disk_resource_limit_mode.load());
}

TEST_F(BlockFileCacheTest, test_check_disk_resource_limit_statfs_failure_preserves_state) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    Defer cleanup {[&] {
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
    }};

    io::FileCacheSettings settings;
    settings.capacity = 100_mb;
    settings.storage = "disk";
    io::BlockFileCache cache(cache_base_path, settings);
    cache._disk_resource_limit_mode = true;
    cache._disk_limit_mode_metrics->set_value(1);
    cache._cache_base_path = "/non/existent/path/OOXXOO";

    cache.check_disk_resource_limit();

    EXPECT_TRUE(cache._disk_resource_limit_mode.load());
    EXPECT_EQ(cache._disk_limit_mode_metrics->get_value(), 1);
}

TEST_F(BlockFileCacheTest, test_align_size) {
    const size_t total_size = 10_mb + 10086;
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(0, 100, total_size);
        EXPECT_EQ(offset, 0);
        EXPECT_EQ(size, 1_mb);
    }
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(1_mb - 1, 2, total_size);
        EXPECT_EQ(offset, 0);
        EXPECT_EQ(size, 2_mb);
    }
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(0, 1_mb + 10086, total_size);
        EXPECT_EQ(offset, 0);
        EXPECT_EQ(size, 2_mb);
    }
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(10_mb + 1, 1086, total_size);
        EXPECT_EQ(offset, 9_mb);
        EXPECT_EQ(size, 1_mb + 10086);
    }
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(10_mb + 1, 108600, total_size);
        EXPECT_EQ(offset, 9_mb);
        EXPECT_EQ(size, 1_mb + 10086);
    }
    {
        auto [offset, size] =
                CachedRemoteFileReader::s_align_size(4_mb + 108600, 108600, total_size);
        EXPECT_EQ(offset, 4_mb);
        EXPECT_EQ(size, 1_mb);
    }
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(4_mb, 1_mb, total_size);
        EXPECT_EQ(offset, 4_mb);
        EXPECT_EQ(size, 1_mb);
    }
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(4_mb, 1, total_size);
        EXPECT_EQ(offset, 4_mb);
        EXPECT_EQ(size, 1_mb);
    }
    {
        auto [offset, size] = CachedRemoteFileReader::s_align_size(4_mb + 108600, 1_mb, total_size);
        EXPECT_EQ(offset, 4_mb);
        EXPECT_EQ(size, 2_mb);
    }
    std::random_device rd;  // a seed source for the random number engine
    std::mt19937 gen(rd()); // mersenne_twister_engine seeded with rd()
    std::uniform_int_distribution<> distrib(0, 10_mb + 10086);
    for (int loop_i = 0; loop_i < 1000; ++loop_i) {
        size_t read_size = distrib(gen) % 1_mb;
        size_t read_offset = distrib(gen);
        auto [offset, size] =
                CachedRemoteFileReader::s_align_size(read_offset, read_size, total_size);
        EXPECT_EQ(offset % 1_mb, 0);
        EXPECT_GE(size, 1_mb);
        EXPECT_LE(size, 2_mb);
    }
}

TEST_F(BlockFileCacheTest, remove_if_cached_when_isnt_releasable) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    auto holder = cache.get_or_set(key, 0, 10, context); /// Add range [0, 9]
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
    assert_range(1, blocks[0], io::FileBlock::Range(0, 9), io::FileBlock::State::DOWNLOADING);
    cache.remove_if_cached(key);
    ASSERT_TRUE(blocks[0]->append(Slice("aaaa", 4)).ok());
    ASSERT_TRUE(blocks[0]->finalize().ok());
}

DORIS_TEST_CONFIG(BlockFileCacheTest, cached_remote_file_reader_opt_lock) {
    config::enable_read_cache_file_directly = true;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_opt_lock) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_opt_lock" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    io::FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    {
        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
        auto reader = CachedRemoteFileReader(local_reader, opts);
        EXPECT_EQ(reader._cache_file_readers.size(), 0);
        std::string buffer;
        buffer.resize(6_mb);
        IOContext io_ctx;
        size_t bytes_read {0};
        ASSERT_TRUE(reader.read_at(1_mb, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(reader._cache_file_readers.size(), 6);
    }
    {
        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
        auto reader = CachedRemoteFileReader(local_reader, opts);
        EXPECT_EQ(reader._cache_file_readers.size(), 6);
        std::random_device rd;  // a seed source for the random number engine
        std::mt19937 gen(rd()); // mersenne_twister_engine seeded with rd()
        std::uniform_int_distribution<> distrib(1_mb, 7_mb);
        for (int loop_i = 0; loop_i < 1000; ++loop_i) {
            size_t read_offset = distrib(gen);
            size_t read_size = distrib(gen) % 1_mb;
            if (read_offset + read_size > 7_mb || read_size == 0) {
                read_size = 1;
            }
            std::string buffer;
            buffer.resize(read_size);
            IOContext io_ctx;
            size_t bytes_read {0};
            ASSERT_TRUE(reader.read_at(read_offset, Slice(buffer.data(), buffer.size()),
                                       &bytes_read, &io_ctx)
                                .ok());
            EXPECT_EQ(bytes_read, read_size);
            int num = read_offset / 1_mb;
            size_t upper_offset = (num + 1) * 1_mb;
            if (upper_offset < read_offset + read_size) {
                size_t limit_size = upper_offset - read_offset;
                EXPECT_EQ(std::string(limit_size, '0' + num), buffer.substr(0, limit_size));
                EXPECT_EQ(std::string(read_size - limit_size, '0' + (num + 1)),
                          buffer.substr(limit_size));
            } else {
                EXPECT_EQ(std::string(read_size, '0' + num), buffer);
            }
        }
    }
    {
        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
        auto reader = CachedRemoteFileReader(local_reader, opts);
        std::string buffer;
        buffer.resize(10086);
        IOContext io_ctx;
        size_t bytes_read {0};
        ASSERT_TRUE(reader.read_at(9_mb, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_EQ(buffer, std::string(10086, '9'));
        EXPECT_EQ(reader._cache_file_readers.size(), 7);
    }
    {
        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader).ok());
        auto reader = CachedRemoteFileReader(local_reader, opts);
        std::string buffer;
        buffer.resize(10086);
        IOContext io_ctx;
        size_t bytes_read {0};
        ASSERT_TRUE(
                reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(buffer, std::string(10086, '0'));
        EXPECT_EQ(reader._cache_file_readers.size(), 8);
    }
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

DORIS_TEST_CONFIG(BlockFileCacheTest, remove_from_other_queue_1) {
    config::file_cache_enable_evict_from_other_queue_by_size = false;
}

TEST_F(BlockFileCacheTest, remove_from_other_queue_1) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.capacity = 60;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    context.cache_type = io::FileCacheType::INDEX;

    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (int64_t offset = 0; offset < 60; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    context.cache_type = io::FileCacheType::NORMAL;
    for (int64_t offset = 60; offset < 70; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::SKIP_CACHE);
    }
    test::set_config(config::file_cache_enable_evict_from_other_queue_by_size, true);
    for (int64_t offset = 60; offset < 70; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    EXPECT_EQ(cache._cur_cache_size, 60);
    EXPECT_EQ(cache._index_queue.cache_size, 50);
    EXPECT_EQ(cache._normal_queue.cache_size, 10);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, remove_from_other_queue_2) {
    config::file_cache_enable_evict_from_other_queue_by_size = true;
}

TEST_F(BlockFileCacheTest, remove_from_other_queue_2) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 0;
    settings.disposable_queue_elements = 0;
    settings.capacity = 60;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    context.cache_type = io::FileCacheType::INDEX;

    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (int64_t offset = 0; offset < 40; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    context.cache_type = io::FileCacheType::NORMAL;
    for (int64_t offset = 40; offset < 60; offset += 5) {
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    context.cache_type = io::FileCacheType::INDEX;
    {
        int64_t offset = 60;
        auto holder = cache.get_or_set(key, offset, 1, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset),
                     io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(cache._cur_cache_size, 56);
        EXPECT_EQ(cache._index_queue.cache_size, 36);
        EXPECT_EQ(cache._normal_queue.cache_size, 20);
    }
    {
        int64_t offset = 61;
        auto holder = cache.get_or_set(key, offset, 9, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 8),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 8),
                     io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(cache._cur_cache_size, 60);
        EXPECT_EQ(cache._index_queue.cache_size, 40);
        EXPECT_EQ(cache._normal_queue.cache_size, 20);
    }
    {
        int64_t offset = 70;
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
        EXPECT_EQ(cache._cur_cache_size, 60);
        EXPECT_EQ(cache._index_queue.cache_size, 40);
        EXPECT_EQ(cache._normal_queue.cache_size, 20);
    }
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, reset_capacity) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.query_id = query_id;
    auto key = io::BlockFileCache::hash("key1");
    auto key2 = io::BlockFileCache::hash("key2");
    io::BlockFileCache cache(cache_base_path, settings);
    auto sp = SyncPoint::get_instance();
    Defer defer {[sp] {
        sp->clear_call_back("BlockFileCache::set_remove_batch");
        sp->clear_call_back("BlockFileCache::set_sleep_time");
    }};
    sp->set_call_back("BlockFileCache::set_sleep_time",
                      [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 1000; });
    sp->set_call_back("BlockFileCache::set_remove_batch",
                      [](auto&& args) { *try_any_cast<int*>(args[0]) = 2; });
    sp->enable_processing();
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (int64_t offset = 0; offset < 45; offset += 5) {
        context.cache_type = static_cast<io::FileCacheType>((offset / 5) % 3);
        auto holder = cache.get_or_set(key, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    context.cache_type = io::FileCacheType::TTL;
    context.expiration_time = 120;
    for (int64_t offset = 45; offset < 90; offset += 5) {
        auto holder = cache.get_or_set(key2, offset, 5, context);
        auto segments = fromHolder(holder);
        ASSERT_EQ(segments.size(), 1);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(segments[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(segments[0]);
        assert_range(1, segments[0], io::FileBlock::Range(offset, offset + 4),
                     io::FileBlock::State::DOWNLOADED);
    }
    cache._disk_resource_limit_mode = false;
    cache._disk_limit_mode_metrics->set_value(0);
    std::cout << cache.reset_capacity(30) << std::endl;

    EXPECT_EQ(cache._cur_cache_size, 30);
    EXPECT_FALSE(cache._disk_resource_limit_mode.load());
    EXPECT_EQ(cache._disk_limit_mode_metrics->get_value(), 0);
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

/*
 TEST_F(BlockFileCacheTest, load_cache1) {
     if (fs::exists(cache_base_path)) {
         fs::remove_all(cache_base_path);
     }
     fs::create_directories(cache_base_path);
     test_file_cache(FileCacheType::NORMAL);
     int64_t expiration_time = 120;
     auto key1 = io::BlockFileCache::hash("key1");
     ASSERT_TRUE(global_local_filesystem()
                         ->rename(cache_base_path + "/" + key1.to_string().substr(0, 3) + "/" +
                                          key1.to_string() + "_0",
                                  cache_base_path + "/" + key1.to_string().substr(0, 3) + "/" +
                                          key1.to_string() + "_" + std::to_string(expiration_time))
                         .ok());
     io::FileCacheSettings settings;
     settings.query_queue_size = 30;
     settings.query_queue_elements = 5;
     settings.capacity = 30;
     settings.max_file_block_size = 30;
     settings.max_query_cache_size = 30;
     io::BlockFileCache cache(cache_base_path, settings);
     ASSERT_TRUE(cache.initialize());
     for (int i = 0; i < 100; i++) {
         if (cache.get_async_open_success()) {
             break;
         };
         std::this_thread::sleep_for(std::chrono::milliseconds(1));
     }
     EXPECT_EQ(cache._normal_queue.cache_size, 0);
     EXPECT_TRUE(cache._key_to_time.contains(key1));
     auto& offset = cache._files[key1];
     for (auto& [offset, cell] : offset) {
         EXPECT_EQ(cell.file_block->cache_type(), FileCacheType::TTL);
         std::string cur_path;
         if (auto storage = dynamic_cast<FSFileCacheStorage*>(cache._storage.get());
             storage != nullptr) {
             std::string dir =
                     storage->get_path_in_local_cache(key1, cell.file_block->expiration_time());
             cur_path = storage->get_path_in_local_cache(dir, cell.file_block->offset(),
                                                         cell.file_block->cache_type());
         }
         EXPECT_EQ(cur_path, cache_base_path + key1.to_string().substr(0, 3) + "/" +
                                     key1.to_string() + "_" + std::to_string(expiration_time) + "/" +
                                     std::to_string(offset) + "_ttl");
     }
 }
 TEST_F(BlockFileCacheTest, load_cache2) {
     if (fs::exists(cache_base_path)) {
         fs::remove_all(cache_base_path);
     }
     fs::create_directories(cache_base_path);
     test_file_cache(FileCacheType::NORMAL);
     auto key1 = io::BlockFileCache::hash("key1");
     ASSERT_TRUE(global_local_filesystem()
                         ->rename(cache_base_path + "/" + key1.to_string().substr(0, 3) + "/" +
                                          key1.to_string() + "_0/0",
                                  cache_base_path + "/" + key1.to_string().substr(0, 3) + "/" +
                                          key1.to_string() + "_0/0_ttl")
                         .ok());
     io::FileCacheSettings settings;
     settings.query_queue_size = 30;
     settings.query_queue_elements = 5;
     settings.capacity = 30;
     settings.max_file_block_size = 30;
     settings.max_query_cache_size = 30;
     io::BlockFileCache cache(cache_base_path, settings);
     ASSERT_TRUE(cache.initialize());
     for (int i = 0; i < 100; i++) {
         if (cache.get_async_open_success()) {
             break;
         };
         std::this_thread::sleep_for(std::chrono::milliseconds(1));
     }
     auto& offset = cache._files[key1];
     for (auto& [offset, cell] : offset) {
         EXPECT_EQ(cell.file_block->cache_type(), FileCacheType::NORMAL);
         std::string cur_path;
         if (auto storage = dynamic_cast<FSFileCacheStorage*>(cache._storage.get());
             storage != nullptr) {
             std::string dir =
                     storage->get_path_in_local_cache(key1, cell.file_block->expiration_time());
             cur_path = storage->get_path_in_local_cache(dir, cell.file_block->offset(),
                                                         cell.file_block->cache_type());
         }
         EXPECT_EQ(cur_path, cache_base_path + key1.to_string().substr(0, 3) + "/" +
                                     key1.to_string() + "_0/" + std::to_string(offset));
     }
 }
 */

TEST_F(BlockFileCacheTest, DISABLE_test_load) {
    GTEST_SKIP();
    // test both path formats when loading file cache into memory
    // old file path format, [hash]_[expiration]/[offset]_ttl
    // new file path format, [hash]_[expiration]/[offset]
    const int64_t expiration = 1987654321;
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    auto sp = SyncPoint::get_instance();
    Defer defer {[sp] { sp->clear_all_call_backs(); }};
    io::FileCacheSettings settings;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.capacity = 30;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::TTL;
    context.expiration_time = expiration;
    auto key = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    std::string dir = cache_base_path + key.to_string().substr(0, 3) + "/" + key.to_string() + "_0";
    std::cout << dir << std::endl;
    auto st = global_local_filesystem()->create_directory(dir, false);
    if (!st.ok()) {
        std::cout << dir << " create failed";
        ASSERT_TRUE(false);
    }
    sp->set_call_back("BlockFileCache::BeforeScan", [&](auto&&) {
        FileWriterPtr writer;
        ASSERT_TRUE(global_local_filesystem()->create_file(dir / "10086", &writer).ok());
        ASSERT_TRUE(writer->append(Slice("111", 3)).ok());
        ASSERT_TRUE(writer->close().ok());

        ASSERT_TRUE(global_local_filesystem()->create_file(dir / "20086", &writer).ok());
        ASSERT_TRUE(writer->append(Slice("222", 3)).ok());
        ASSERT_TRUE(writer->close().ok());

        ASSERT_TRUE(global_local_filesystem()->create_file(dir / "30086", &writer).ok());
        ASSERT_TRUE(writer->append(Slice("333", 3)).ok());
        ASSERT_TRUE(writer->close().ok());
    });
    sp->enable_processing();
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    {
        auto type = cache.dump_single_cache_type(key, 10086);
        ASSERT_TRUE(type == "ttl");
        auto holder = cache.get_or_set(key, 10086, 3, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(10086, 10086 + 3 - 1),
                     io::FileBlock::State::DOWNLOADED);
        ASSERT_TRUE(blocks[0]->cache_type() == io::FileCacheType::TTL);
        // OK, looks like old format is correctly loaded, let's read it
        std::string buffer;
        buffer.resize(3);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.data(), buffer.size()), 0).ok());
        ASSERT_EQ(buffer, "111");
        // OK, read successfully, let's try removing it
        std::mutex m1, m2;
        std::lock_guard cache_lock(m1);
        std::lock_guard block_lock(m2);
        cache.remove(blocks[0], cache_lock, block_lock);
        ASSERT_FALSE(fs::exists(dir / "10086"));
    }
    {
        auto type = cache.dump_single_cache_type(key, 20086);
        ASSERT_TRUE(type == "normal");
        auto holder = cache.get_or_set(key, 20086, 3, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        assert_range(1, blocks[0], io::FileBlock::Range(20086, 20086 + 3 - 1),
                     io::FileBlock::State::DOWNLOADED);
        ASSERT_TRUE(blocks[0]->cache_type() == io::FileCacheType::NORMAL);
        // OK, looks like old format is correctly loaded, let's read it
        std::string buffer;
        buffer.resize(3);
        ASSERT_TRUE(blocks[0]->read(Slice(buffer.data(), buffer.size()), 0).ok());
        ASSERT_EQ(buffer, "222");
        // OK, read successfully, let's try removing it
        std::mutex m1, m2;
        std::lock_guard cache_lock(m1);
        std::lock_guard block_lock(m2);
        cache.remove(blocks[0], cache_lock, block_lock);
        ASSERT_FALSE(fs::exists(dir / "20086"));
    }
}

TEST_F(BlockFileCacheTest, file_cache_path_storage_parse) {
    {
        std::string file_cache_path =
                "[{\"path\": \"xxx\", \"total_size\":102400, \"storage\": \"memory\"}]";
        std::vector<doris::CachePath> cache_paths;
        ASSERT_TRUE(parse_conf_cache_paths(file_cache_path, cache_paths).ok());
        ASSERT_EQ(cache_paths.size(), 1);
        ASSERT_TRUE(cache_paths[0].path == "memory");
        ASSERT_TRUE(cache_paths[0].total_bytes == 102400);
        ASSERT_TRUE(cache_paths[0].storage == "memory");
    }
    {
        std::string file_cache_path = "[{\"path\": \"memory\", \"total_size\":102400}]";
        std::vector<doris::CachePath> cache_paths;
        ASSERT_TRUE(parse_conf_cache_paths(file_cache_path, cache_paths).ok());
        ASSERT_EQ(cache_paths.size(), 1);
        ASSERT_TRUE(cache_paths[0].path == "memory");
        ASSERT_TRUE(cache_paths[0].total_bytes == 102400);
        ASSERT_TRUE(cache_paths[0].storage == "disk");
    }
}

TEST_F(BlockFileCacheTest, populate_empty_cache_with_disposable) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    size_t limit = 1000000;
    size_t cache_max = 10000000;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::DISPOSABLE;
    context.query_id = query_id;
    // context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());
    int64_t offset = 0;
    // fill the cache to its limit
    for (; offset < limit; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    // grab more exceed the limit to max cache capacity
    for (; offset < cache_max; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], cache_max);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 0);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::DISPOSABLE]->get_value(), 0);

    // grab more exceed the cache capacity
    size_t exceed = 2000000;
    for (; offset < (cache_max + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], cache_max);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 0);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::DISPOSABLE]->get_value(),
              exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, populate_empty_cache_with_normal) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    size_t limit = 3000000;
    size_t cache_max = 10000000;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    // context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 5000; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());
    int64_t offset = 0;
    // fill the cache to its limit
    for (; offset < limit; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    // grab more exceed the limit to max cache capacity
    for (; offset < cache_max; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], cache_max);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::NORMAL]->get_value(), 0);

    // grab more exceed the cache capacity
    size_t exceed = 2000000;
    for (; offset < (cache_max + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], cache_max);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::NORMAL]->get_value(), exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, populate_empty_cache_with_index) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    size_t limit = 1000000;
    size_t cache_max = 10000000;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::INDEX;
    context.query_id = query_id;
    // context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());
    int64_t offset = 0;
    // fill the cache to its limit
    for (; offset < limit; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    // grab more exceed the limit to max cache capacity
    for (; offset < cache_max; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], cache_max);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 0);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::INDEX]->get_value(), 0);

    // grab more exceed the cache capacity
    size_t exceed = 2000000;
    for (; offset < (cache_max + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], cache_max);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 0);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::INDEX]->get_value(), exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, populate_empty_cache_with_ttl) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    size_t limit = 5000000;
    size_t cache_max = 10000000;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::TTL;
    context.query_id = query_id;
    context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());
    int64_t offset = 0;
    // fill the cache to its limit
    for (; offset < limit; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    // grab more exceed the limit to max cache capacity
    for (; offset < cache_max; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], cache_max);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 0);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::TTL]->get_value(), 0);

    // grab more exceed the cache capacity
    size_t exceed = 2000000;
    for (; offset < (cache_max + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], cache_max);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 0);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::TTL]->get_value(), exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, disposable_seize_after_normal) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    size_t limit = 1000000;
    size_t cache_max = 10000000;

    io::CacheContext context1;
    ReadStatistics rstats;
    context1.stats = &rstats;
    context1.cache_type = io::FileCacheType::NORMAL;
    context1.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");

    int64_t offset = 0;
    // fill the cache
    for (; offset < cache_max; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context1);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], cache_max);
    // our hero comes to the stage
    io::CacheContext context2;
    context2.stats = &rstats;
    context2.cache_type = io::FileCacheType::DISPOSABLE;
    context2.query_id = query_id;
    auto key2 = io::BlockFileCache::hash("key2");
    offset = 0;
    for (; offset < limit; offset += 100000) {
        auto holder = cache.get_or_set(key2, offset, 100000, context2);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], limit);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], cache_max - limit);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::DISPOSABLE]
                      ->get_value(),
              limit);

    // grab more exceed the limit
    size_t exceed = 2000000;
    for (; offset < (limit + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key2, offset, 100000, context2);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], limit);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], cache_max - limit);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::DISPOSABLE]->get_value(),
              exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, seize_after_full) {
    struct Args {
        io::FileCacheType first_type;
        io::FileCacheType second_type;
        size_t second_limit;
        std::string first_metrics;
        std::string second_metrics;
    };

    std::vector<Args> args_vec = {
            {io::FileCacheType::NORMAL, io::FileCacheType::DISPOSABLE, 1000000,
             "normal_queue_curr_size", "disposable_queue_curr_size"},
            {io::FileCacheType::NORMAL, io::FileCacheType::INDEX, 1000000, "normal_queue_curr_size",
             "index_queue_curr_size"},
            {io::FileCacheType::NORMAL, io::FileCacheType::TTL, 5000000, "normal_queue_curr_size",
             "ttl_queue_curr_size"},
            {io::FileCacheType::DISPOSABLE, io::FileCacheType::NORMAL, 3000000,
             "disposable_queue_curr_size", "normal_queue_curr_size"},
            {io::FileCacheType::DISPOSABLE, io::FileCacheType::INDEX, 1000000,
             "disposable_queue_curr_size", "index_queue_curr_size"},
            {io::FileCacheType::DISPOSABLE, io::FileCacheType::TTL, 5000000,
             "disposable_queue_curr_size", "ttl_queue_curr_size"},
            {io::FileCacheType::INDEX, io::FileCacheType::NORMAL, 3000000, "index_queue_curr_size",
             "normal_queue_curr_size"},
            {io::FileCacheType::INDEX, io::FileCacheType::DISPOSABLE, 1000000,
             "index_queue_curr_size", "disposable_queue_curr_size"},
            {io::FileCacheType::INDEX, io::FileCacheType::TTL, 5000000, "index_queue_curr_size",
             "ttl_queue_curr_size"},
            {io::FileCacheType::TTL, io::FileCacheType::NORMAL, 3000000, "ttl_queue_curr_size",
             "normal_queue_curr_size"},
            {io::FileCacheType::TTL, io::FileCacheType::DISPOSABLE, 1000000, "ttl_queue_curr_size",
             "disposable_queue_curr_size"},
            {io::FileCacheType::TTL, io::FileCacheType::INDEX, 1000000, "ttl_queue_curr_size",
             "index_queue_curr_size"},
    };

    for (auto& args : args_vec) {
        std::cout << "filled with " << io::cache_type_to_string(args.first_type)
                  << " and seize with " << io::cache_type_to_string(args.second_type) << std::endl;
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
        fs::create_directories(cache_base_path);
        TUniqueId query_id;
        query_id.hi = 1;
        query_id.lo = 1;
        io::FileCacheSettings settings;

        settings.ttl_queue_size = 5000000;
        settings.ttl_queue_elements = 50000;
        settings.query_queue_size = 3000000;
        settings.query_queue_elements = 30000;
        settings.index_queue_size = 1000000;
        settings.index_queue_elements = 10000;
        settings.disposable_queue_size = 1000000;
        settings.disposable_queue_elements = 10000;
        settings.capacity = 10000000;
        settings.max_file_block_size = 100000;
        settings.max_query_cache_size = 30;

        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(cache.get_async_open_success());

        size_t limit = args.second_limit;
        size_t cache_max = 10000000;

        io::CacheContext context1;
        ReadStatistics rstats;
        context1.stats = &rstats;
        context1.cache_type = args.first_type;
        context1.query_id = query_id;
        if (args.first_type == io::FileCacheType::TTL) {
            context1.expiration_time = 120;
        }
        auto key1 = io::BlockFileCache::hash("key1");

        int64_t offset = 0;
        // fill the cache
        for (; offset < cache_max; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context1);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);

            blocks.clear();
        }
        ASSERT_EQ(cache.get_stats_unsafe()[args.first_metrics], cache_max);
        // our hero comes to the stage
        io::CacheContext context2;
        context2.stats = &rstats;
        context2.cache_type = args.second_type;
        context2.query_id = query_id;
        if (context2.cache_type == io::FileCacheType::TTL) {
            context2.expiration_time = 120;
        }
        auto key2 = io::BlockFileCache::hash("key2");
        offset = 0;
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key2, offset, 100000, context2);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);

            blocks.clear();
        }
        ASSERT_EQ(cache.get_stats_unsafe()[args.second_metrics], limit);
        ASSERT_EQ(cache.get_stats_unsafe()[args.first_metrics], cache_max - limit);
        ASSERT_EQ(
                cache._evict_by_size_metrics_matrix[args.first_type][args.second_type]->get_value(),
                limit);

        // grab more exceed the limit
        size_t exceed = 2000000;
        for (; offset < (limit + exceed); offset += 100000) {
            auto holder = cache.get_or_set(key2, offset, 100000, context2);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);

            blocks.clear();
        }
        ASSERT_EQ(cache.get_stats_unsafe()[args.second_metrics], limit);
        ASSERT_EQ(cache.get_stats_unsafe()[args.first_metrics], cache_max - limit);
        ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[args.second_type]->get_value(), exceed);

        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
    }
}

TEST_F(BlockFileCacheTest, evict_privilege_order_for_disposable) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    io::CacheContext context1;
    ReadStatistics rstats;
    context1.stats = &rstats;
    context1.cache_type = io::FileCacheType::NORMAL;
    context1.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");

    int64_t offset = 0;

    for (; offset < 3500000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context1);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context2;
    context2.stats = &rstats;
    context2.cache_type = io::FileCacheType::INDEX;
    context2.query_id = query_id;
    auto key2 = io::BlockFileCache::hash("key2");

    offset = 0;

    for (; offset < 1300000; offset += 100000) {
        auto holder = cache.get_or_set(key2, offset, 100000, context2);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context3;
    context3.stats = &rstats;
    context3.cache_type = io::FileCacheType::TTL;
    context3.query_id = query_id;
    context3.expiration_time = 120;
    auto key3 = io::BlockFileCache::hash("key3");

    offset = 0;

    for (; offset < 5200000; offset += 100000) {
        auto holder = cache.get_or_set(key3, offset, 100000, context3);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5200000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1300000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3500000);

    // our hero comes to the stage
    io::CacheContext context4;
    context4.stats = &rstats;
    context4.cache_type = io::FileCacheType::DISPOSABLE;
    context4.query_id = query_id;
    auto key4 = io::BlockFileCache::hash("key4");

    offset = 0;

    for (; offset < 1000000; offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::DISPOSABLE]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::DISPOSABLE]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::DISPOSABLE]
                      ->get_value(),
              200000);

    size_t exceed = 200000;
    for (; offset < (1000000 + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::DISPOSABLE]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::DISPOSABLE]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::DISPOSABLE]
                      ->get_value(),
              200000);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::DISPOSABLE]->get_value(),
              exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, evict_privilege_order_for_normal) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    io::CacheContext context1;
    ReadStatistics rstats;
    context1.stats = &rstats;
    context1.cache_type = io::FileCacheType::DISPOSABLE;
    context1.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");

    int64_t offset = 0;

    for (; offset < 1500000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context1);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context2;
    context2.stats = &rstats;
    context2.cache_type = io::FileCacheType::INDEX;
    context2.query_id = query_id;
    auto key2 = io::BlockFileCache::hash("key2");

    offset = 0;

    for (; offset < 1300000; offset += 100000) {
        auto holder = cache.get_or_set(key2, offset, 100000, context2);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context3;
    context3.stats = &rstats;
    context3.cache_type = io::FileCacheType::TTL;
    context3.query_id = query_id;
    context3.expiration_time = 120;
    auto key3 = io::BlockFileCache::hash("key3");

    offset = 0;

    for (; offset < 7200000; offset += 100000) {
        auto holder = cache.get_or_set(key3, offset, 100000, context3);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1500000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 7200000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1300000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 0);

    // our hero comes to the stage
    io::CacheContext context4;
    context4.stats = &rstats;
    context4.cache_type = io::FileCacheType::NORMAL;
    context4.query_id = query_id;
    auto key4 = io::BlockFileCache::hash("key4");

    offset = 0;

    for (; offset < 3000000; offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::NORMAL]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::NORMAL]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::NORMAL]
                      ->get_value(),
              2200000);

    size_t exceed = 200000;
    for (; offset < (3000000 + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::NORMAL]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::NORMAL]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::NORMAL]
                      ->get_value(),
              2200000);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::NORMAL]->get_value(), exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, evict_privilege_order_for_index) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    io::CacheContext context1;
    ReadStatistics rstats;
    context1.stats = &rstats;
    context1.cache_type = io::FileCacheType::DISPOSABLE;
    context1.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");

    int64_t offset = 0;

    for (; offset < 1500000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context1);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context2;
    context2.stats = &rstats;
    context2.cache_type = io::FileCacheType::NORMAL;
    context2.query_id = query_id;
    auto key2 = io::BlockFileCache::hash("key2");

    offset = 0;

    for (; offset < 3300000; offset += 100000) {
        auto holder = cache.get_or_set(key2, offset, 100000, context2);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context3;
    context3.stats = &rstats;
    context3.cache_type = io::FileCacheType::TTL;
    context3.query_id = query_id;
    context3.expiration_time = 120;
    auto key3 = io::BlockFileCache::hash("key3");

    offset = 0;

    for (; offset < 5200000; offset += 100000) {
        auto holder = cache.get_or_set(key3, offset, 100000, context3);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1500000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5200000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3300000);

    // our hero comes to the stage
    io::CacheContext context4;
    context4.stats = &rstats;
    context4.cache_type = io::FileCacheType::INDEX;
    context4.query_id = query_id;
    auto key4 = io::BlockFileCache::hash("key4");

    offset = 0;

    for (; offset < 1000000; offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::INDEX]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::INDEX]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::INDEX]
                      ->get_value(),
              200000);

    size_t exceed = 200000;
    for (; offset < (1000000 + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::INDEX]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::INDEX]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::INDEX]
                      ->get_value(),
              200000);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::INDEX]->get_value(), exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, evict_privilege_order_for_ttl) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    io::CacheContext context1;
    ReadStatistics rstats;
    context1.stats = &rstats;
    context1.cache_type = io::FileCacheType::DISPOSABLE;
    context1.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");

    int64_t offset = 0;

    for (; offset < 1500000; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context1);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context2;
    context2.stats = &rstats;
    context2.cache_type = io::FileCacheType::INDEX;
    context2.query_id = query_id;
    auto key2 = io::BlockFileCache::hash("key2");

    offset = 0;

    for (; offset < 1300000; offset += 100000) {
        auto holder = cache.get_or_set(key2, offset, 100000, context2);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    io::CacheContext context3;
    context3.stats = &rstats;
    context3.cache_type = io::FileCacheType::NORMAL;
    context3.query_id = query_id;
    auto key3 = io::BlockFileCache::hash("key3");

    offset = 0;

    for (; offset < 7200000; offset += 100000) {
        auto holder = cache.get_or_set(key3, offset, 100000, context3);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1500000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1300000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 7200000);

    // our hero comes to the stage
    io::CacheContext context4;
    context4.stats = &rstats;
    context4.cache_type = io::FileCacheType::TTL;
    context4.query_id = query_id;
    context4.expiration_time = 120;
    auto key4 = io::BlockFileCache::hash("key4");

    offset = 0;

    for (; offset < 5000000; offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::TTL]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::TTL]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::TTL]
                      ->get_value(),
              4200000);

    size_t exceed = 200000;
    for (; offset < (5000000 + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key4, offset, 100000, context4);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 5000000);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 1000000);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 3000000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::TTL]
                      ->get_value(),
              500000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::TTL]
                      ->get_value(),
              300000);
    ASSERT_EQ(cache._evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::TTL]
                      ->get_value(),
              4200000);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::TTL]->get_value(), exceed);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

TEST_F(BlockFileCacheTest, evict_in_advance) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    // Run cleanup after the cache destructor joins its eviction workers.
    Defer remove_cache_directory([] {
        std::error_code error;
        fs::remove_all(cache_base_path, error);
        EXPECT_FALSE(error) << error.message();
    });
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "BlockFileCache::set_sleep_time",
            [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 1000; }, &guard1);
    sp->enable_processing();
    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    size_t limit = 1000000;
    size_t cache_max = 10000000;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    // context.expiration_time = 120;
    auto key1 = io::BlockFileCache::hash("key1");
    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());

    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());
    int64_t offset = 0;
    // fill the cache to its limit
    for (; offset < limit; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    // grab more exceed the limit to max cache capacity
    for (; offset < cache_max; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], cache_max);
    ASSERT_EQ(cache._evict_by_self_lru_metrics_matrix[FileCacheType::INDEX]->get_value(), 0);

    // grab more exceed the cache capacity
    size_t exceed = 2000000;
    for (; offset < (cache_max + exceed); offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);

        assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::EMPTY);
        ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
        download(blocks[0]);
        assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                     io::FileBlock::State::DOWNLOADED);

        blocks.clear();
    }
    ASSERT_EQ(cache.get_stats_unsafe()["disposable_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["ttl_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["index_queue_curr_size"], 0);
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], cache_max);

    test::set_config(config::file_cache_evict_in_advance_batch_bytes,
                     200000);                                           // evict 2 200000 blocks
    test::set_config(config::enable_evict_file_cache_in_advance, true); // enable evict in advance
    std::this_thread::sleep_for(std::chrono::milliseconds(2000));       // wait for clear
    std::lock_guard lock(cache._mutex);
    const auto stats = cache.get_stats_unsafe();
    ASSERT_EQ(stats.at("disposable_queue_curr_size"), 0);
    ASSERT_EQ(stats.at("ttl_queue_curr_size"), 0);
    ASSERT_EQ(stats.at("index_queue_curr_size"), 0);
    ASSERT_LE(stats.at("normal_queue_curr_size"), cache_max - 400000);
}

TEST_F(BlockFileCacheTest, evict_in_advance_skip_warmup_blocks) {
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);

    io::FileCacheSettings settings;
    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    Defer defer {[&]() {
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
    }};

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    cache._need_evict_cache_in_advance = true;
    test::set_config(config::enable_evict_file_cache_in_advance, true);
    test::set_config(config::file_cache_evict_in_advance_batch_bytes, 100000);

    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.is_warmup = true;

    auto key = io::BlockFileCache::hash("warmup-key");
    auto holder = cache.get_or_set(key, 0, 100000, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    download(blocks[0]);
    blocks.clear();

    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 100000);
    std::this_thread::sleep_for(
            std::chrono::milliseconds(config::file_cache_evict_in_advance_interval_ms * 2));
    ASSERT_EQ(cache.get_stats_unsafe()["normal_queue_curr_size"], 100000);
}

TEST_F(BlockFileCacheTest, test_check_need_evict_cache_in_advance) {
    std::string cache_base_path = "./ut_file_cache_dir";
    fs::create_directories(cache_base_path);

    io::FileCacheSettings settings;
    settings.capacity = 100_mb;
    settings.storage = "disk";
    settings.query_queue_size = 50_mb;
    settings.index_queue_size = 20_mb;
    settings.disposable_queue_size = 20_mb;
    settings.ttl_queue_size = 10_mb;

    // this one for memory storage
    {
        settings.storage = "memory";
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_FALSE(cache._need_evict_cache_in_advance.load());
        cache.check_need_evict_cache_in_advance();
        ASSERT_FALSE(cache._need_evict_cache_in_advance.load());
    }

    // the rest for disk
    settings.storage = "disk";

    // bad disk path
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_FALSE(cache._need_evict_cache_in_advance.load());

        cache._cache_base_path = "/non/existent/path/OOXXOO";
        cache.check_need_evict_cache_in_advance();
        ASSERT_FALSE(cache._need_evict_cache_in_advance.load());
    }

    // conditions for enter need evict cache in advance
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_FALSE(cache._need_evict_cache_in_advance.load());

        // condition1 space usage rate exceed threshold
        test::set_config(config::file_cache_enter_need_evict_cache_in_advance_percent, 70);
        test::set_config(config::file_cache_exit_need_evict_cache_in_advance_percent, 65);

        SyncPoint::get_instance()->set_call_back(
                "BlockFileCache::disk_used_percentage:1", [](std::vector<std::any>&& values) {
                    auto* percent = try_any_cast<std::pair<int, int>*>(values.back());
                    percent->first = 75; // set high
                    percent->second = 60;
                });

        SyncPoint::get_instance()->enable_processing();
        cache.check_need_evict_cache_in_advance();
        ASSERT_TRUE(cache._need_evict_cache_in_advance.load());
        SyncPoint::get_instance()->disable_processing();
        SyncPoint::get_instance()->clear_all_call_backs();

        // condition2 inode usage rate exceed threshold
        cache._need_evict_cache_in_advance = false;

        SyncPoint::get_instance()->set_call_back(
                "BlockFileCache::disk_used_percentage:1", [](std::vector<std::any>&& values) {
                    auto* percent = try_any_cast<std::pair<int, int>*>(values.back());
                    percent->first = 60;
                    percent->second = 75; // set high
                });

        SyncPoint::get_instance()->enable_processing();
        cache.check_need_evict_cache_in_advance();
        ASSERT_TRUE(cache._need_evict_cache_in_advance.load());
        SyncPoint::get_instance()->disable_processing();
        SyncPoint::get_instance()->clear_all_call_backs();

        // condition3 cache size usage rate exceed threshold
        cache._need_evict_cache_in_advance = false;
        cache._cur_cache_size = 80_mb; // set high
        cache.check_need_evict_cache_in_advance();
        ASSERT_TRUE(cache._need_evict_cache_in_advance.load());
    }

    // conditions for exit need evict cache in advance
    {
        io::BlockFileCache cache(cache_base_path, settings);
        cache._need_evict_cache_in_advance = true;
        cache._cur_cache_size = 50_mb; // set low

        SyncPoint::get_instance()->set_call_back(
                "BlockFileCache::disk_used_percentage:1", [](std::vector<std::any>&& values) {
                    auto* percent = try_any_cast<std::pair<int, int>*>(values.back());
                    percent->first = 50;  // set low
                    percent->second = 50; // set low
                });

        SyncPoint::get_instance()->enable_processing();
        cache.check_need_evict_cache_in_advance();
        ASSERT_FALSE(cache._need_evict_cache_in_advance.load());
        SyncPoint::get_instance()->disable_processing();
        SyncPoint::get_instance()->clear_all_call_backs();
    }

    // config parameter validation
    {
        io::BlockFileCache cache(cache_base_path, settings);

        // set wrong config value: the cache puts both back to 78 and 75
        test::set_config(config::file_cache_enter_need_evict_cache_in_advance_percent, 70);
        test::set_config(config::file_cache_exit_need_evict_cache_in_advance_percent, 75);
        test::expect_config_change(config::file_cache_enter_need_evict_cache_in_advance_percent);
        test::expect_config_change(config::file_cache_exit_need_evict_cache_in_advance_percent);

        cache.check_need_evict_cache_in_advance();

        // reset to default value
        ASSERT_EQ(config::file_cache_enter_need_evict_cache_in_advance_percent, 78);
        ASSERT_EQ(config::file_cache_exit_need_evict_cache_in_advance_percent, 75);
    }

    fs::remove_all(cache_base_path);
}

// Disk usage conditions that trigger need_evict_cache_in_advance, and no GC at all.
DORIS_TEST_CONFIG(BlockFileCacheTest, test_evict_cache_in_advance_skip) {
    config::file_cache_enter_need_evict_cache_in_advance_percent = 70;
    config::file_cache_exit_need_evict_cache_in_advance_percent = 65;
    config::file_cache_background_gc_interval_ms = 10000000;
}

TEST_F(BlockFileCacheTest, test_evict_cache_in_advance_skip) {
    // std::string cache_base_path = "./ut_file_cache_dir";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }

    fs::create_directories(cache_base_path);

    io::FileCacheSettings settings;
    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    SyncPoint::get_instance()->set_call_back(
            "BlockFileCache::disk_used_percentage:1", [](std::vector<std::any>&& values) {
                auto* percent = try_any_cast<std::pair<int, int>*>(values.back());
                percent->first = 75; // set high
                percent->second = 60;
            });
    SyncPoint::get_instance()->enable_processing();

    io::BlockFileCache cache(cache_base_path, settings);
    ASSERT_TRUE(cache.initialize());

    int i = 0;
    for (; i < 100; i++) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    cache.check_need_evict_cache_in_advance();
    ASSERT_TRUE(cache._need_evict_cache_in_advance.load());

    // Set recycle keys threshold and fill with enough keys
    test::set_config(config::file_cache_evict_in_advance_recycle_keys_num_threshold, 10);
    for (int i = 0; i < 15; i++) {
        io::FileCacheKey key;
        key.hash = io::BlockFileCache::hash("key" + std::to_string(i));
        key.offset = 0;
        key.meta = {};
        cache._recycle_keys.enqueue(key);
    }

    // Fill cache similar to evict_in_advance test
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    auto key1 = io::BlockFileCache::hash("key1");

    // Fill cache to its limit
    size_t limit = 1000000;
    int64_t offset = 0;
    for (; offset < limit; offset += 100000) {
        auto holder = cache.get_or_set(key1, offset, 100000, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        download(blocks[0]);
        blocks.clear();
    }

    // Get initial recycle keys size
    size_t initial_recycle_keys_size = cache._recycle_keys.size_approx();

    // Run background evict in advance

    std::this_thread::sleep_for(
            std::chrono::milliseconds(config::file_cache_evict_in_advance_interval_ms * 10));

    // Verify no new items were added to recycle keys
    ASSERT_EQ(cache._recycle_keys.size_approx(), initial_recycle_keys_size);

    SyncPoint::get_instance()->disable_processing();
    SyncPoint::get_instance()->clear_all_call_backs();
    // fs::remove_all(cache_base_path);
}

TEST_F(BlockFileCacheTest, validate_get_or_set_crash) {
    {
        if (fs::exists(cache_base_path)) {
            fs::remove_all(cache_base_path);
        }
        fs::create_directories(cache_base_path);

        auto sp = SyncPoint::get_instance();
        sp->enable_processing();

        TUniqueId query_id;
        query_id.hi = 1;
        query_id.lo = 1;
        io::FileCacheSettings settings;

        settings.ttl_queue_size = 5000000;
        settings.ttl_queue_elements = 50000;
        settings.query_queue_size = 3000000;
        settings.query_queue_elements = 30000;
        settings.index_queue_size = 1000000;
        settings.index_queue_elements = 10000;
        settings.disposable_queue_size = 1000000;
        settings.disposable_queue_elements = 10000;
        settings.capacity = 10000000;
        settings.max_file_block_size = 100000;
        settings.max_query_cache_size = 30;

        // block the async load process
        std::atomic_bool flag1 {false};
        SyncPoint::CallbackGuard guard1;
        sp->set_call_back(
                "BlockFileCache::BeforeScan",
                [&](auto&&) {
                    // create a tmp file in hash "key1"   lru_cache_test/cache1/f36/f36131fb4ba563c17e727cd0cdd63689_0/0_tmp
                    ASSERT_TRUE(global_local_filesystem()->create_directory(
                            fs::current_path() / "lru_cache_test" / "cache1" / "f36" /
                            "f36131fb4ba563c17e727cd0cdd63689_0"));
                    FileWriterPtr writer;
                    ASSERT_TRUE(global_local_filesystem()
                                        ->create_file("lru_cache_test/cache1/f36/"
                                                      "f36131fb4ba563c17e727cd0cdd63689_0/0_tmp",
                                                      &writer)
                                        .ok());
                    ASSERT_TRUE(writer->append(Slice("333", 3)).ok());
                    ASSERT_TRUE(writer->close().ok());
                    while (!flag1) {
                    }
                },
                &guard1);

        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());

        std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        // make a get request in async open phase
        {
            io::CacheContext context1;
            ReadStatistics rstats;
            context1.stats = &rstats;
            context1.cache_type = io::FileCacheType::DISPOSABLE;
            context1.query_id = query_id;
            auto key1 = io::BlockFileCache::hash("key1");
            LOG(INFO) << key1.to_string();
            auto holder = cache.get_or_set(key1, 0, 100000, context1);
        }

        // continue async load
        flag1 = true;
        int i = 0;
        for (; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_TRUE(cache.get_async_open_success());

        io::CacheContext context1;
        ReadStatistics rstats;
        context1.stats = &rstats;
        context1.cache_type = io::FileCacheType::DISPOSABLE;
        context1.query_id = query_id;
        auto key1 = io::BlockFileCache::hash("key1");

        // get key1 againqq
        int64_t offset = 0;
        {
            auto holder = cache.get_or_set(key1, offset, 100000, context1);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);

            blocks.clear();
        }
    }

    SyncPoint::get_instance()->disable_processing();
    SyncPoint::get_instance()->clear_all_call_backs();

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

extern bvar::Adder<uint64_t> g_skip_local_cache_io_sum_bytes;

DORIS_TEST_CONFIG(BlockFileCacheTest, reader_dryrun_when_download_file_cache) {
    config::enable_reader_dryrun_when_download_file_cache = true;
}

TEST_F(BlockFileCacheTest, reader_dryrun_when_download_file_cache) {
    std::string cache_base_path = caches_dir / "reader_dryrun_when_download_file_cache" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);
    auto key = io::BlockFileCache::hash("tmp_file");
    EXPECT_EQ(reader._cache_hash, key);
    EXPECT_EQ(local_reader->path().native(), reader.path().native());
    EXPECT_EQ(local_reader->size(), reader.size());
    EXPECT_FALSE(reader.closed());
    EXPECT_EQ(local_reader->path().native(), reader.get_remote_reader()->path().native());
    // The counter is process-wide: check what these reads add to it.
    const uint64_t skip_local_cache_io_bytes_before = g_skip_local_cache_io_sum_bytes.get_value();
    {
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        RuntimeProfile profile("file_cache_test");
        FileCacheProfileReporter reporter(&profile);
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        io_ctx.is_dryrun = true;
        size_t bytes_read {0};
        ASSERT_TRUE(reader.read_at(32222, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());
        EXPECT_TRUE(std::all_of(buffer.begin(), buffer.end(), [](char c) { return c == '\0'; }));
        reporter.update(&stats);
    }
    {
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        RuntimeProfile profile("file_cache_test");
        FileCacheProfileReporter reporter(&profile);
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        io_ctx.is_dryrun = true;
        size_t bytes_read {0};
        ASSERT_TRUE(reader.read_at(32222, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                            .ok());

        EXPECT_TRUE(std::all_of(buffer.begin(), buffer.end(), [](char c) { return c == '\0'; }));
        reporter.update(&stats);
    }
    EXPECT_EQ(g_skip_local_cache_io_sum_bytes.get_value() - skip_local_cache_io_bytes_before,
              65536);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_tablet_id_guard) {
    // Ensure get_tablet_id gracefully returns nullopt
    std::string fake_path = "/mnt/data";
    auto tablet_id = get_tablet_id(fake_path);
    EXPECT_FALSE(tablet_id.has_value());
}

void move_dir_to_version1(const std::string& dirPath) {
    try {
        // layer 1
        for (const auto& entry : fs::directory_iterator(dirPath)) {
            if (fs::is_directory(entry)) {
                std::string firstLevelDir = entry.path().string();

                // layer 2
                for (const auto& subEntry : fs::directory_iterator(firstLevelDir)) {
                    if (fs::is_directory(subEntry)) {
                        std::string secondLevelDir = subEntry.path().string();
                        std::string newPath = dirPath + subEntry.path().filename().string();

                        // Check if newPath ends with "_0"
                        if (newPath.size() >= 2 && newPath.substr(newPath.size() - 2) == "_0") {
                            // Remove the "_0" suffix
                            newPath = newPath.substr(0, newPath.size() - 2);
                        }

                        // move 2 to 1
                        fs::rename(secondLevelDir, newPath);
                        LOG(INFO) << "Moved: " << secondLevelDir << " to " << newPath;
                    }
                }

                // rm original 1
                fs::remove_all(firstLevelDir);
                LOG(INFO) << "Deleted: " << firstLevelDir;
            }
        }
        std::fstream file(dirPath + "/version", std::ios::out | std::ios::in);
        if (file.is_open()) {
            file << "1.0";
            file.close();
            LOG(INFO) << "version 1.0 written";
        }
    } catch (const std::filesystem::filesystem_error& e) {
        LOG(WARNING) << "Error: " << e.what();
    }
}

void copy_dir(const fs::path& sourceDir, const fs::path& destinationDir) {
    if (!fs::exists(destinationDir)) {
        fs::create_directories(destinationDir);
    }

    for (const auto& entry : fs::directory_iterator(sourceDir)) {
        const auto& path = entry.path();
        if (fs::is_directory(path)) {
            copy_dir(path, destinationDir / path.filename());
        } else {
            fs::copy_file(path, destinationDir / path.filename(),
                          fs::copy_options::overwrite_existing);
        }
    }
}

//TODO(zhengyu): add v2 -> v3 upgrade test
TEST_F(BlockFileCacheTest, DISABLE_test_upgrade_cache_dir_version) {
    GTEST_SKIP();
    test::set_config(config::enable_evict_file_cache_in_advance, false);
    test::set_config(config::file_cache_enter_disk_resource_limit_mode_percent, 99);

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }

    auto sp = SyncPoint::get_instance();
    sp->set_call_back("FSFileCacheStorage::read_file_cache_version", [](auto&& args) {
        *try_any_cast<Status*>(args[0]) = Status::IOError("inject io error");
    });

    fs::create_directories(cache_base_path);
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 1;
    io::FileCacheSettings settings;

    settings.ttl_queue_size = 5000000;
    settings.ttl_queue_elements = 50000;
    settings.query_queue_size = 3000000;
    settings.query_queue_elements = 30000;
    settings.index_queue_size = 1000000;
    settings.index_queue_elements = 10000;
    settings.disposable_queue_size = 1000000;
    settings.disposable_queue_elements = 10000;
    settings.capacity = 10000000;
    settings.max_file_block_size = 100000;
    settings.max_query_cache_size = 30;

    size_t limit = 1000000;
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;
    context.query_id = query_id;
    // context.expiration_time = 120;
    LOG(INFO) << "start from empty";
    auto key1 = io::BlockFileCache::hash("key1");
    test::set_config(config::ignore_file_cache_dir_upgrade_failure, true);
    { // the 1st cache initialize
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(1, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY);
            ASSERT_TRUE(blocks[0]->get_or_set_downloader() == io::FileBlock::get_caller_id());
            download(blocks[0]);
            assert_range(2, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);

            blocks.clear();
        }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    LOG(INFO) << "normal no upgrade";
    { // the 2nd cache initialize
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(3, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED); // already download in the 1st try
            blocks.clear();
        }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    move_dir_to_version1(cache_base_path);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    // try the 3rd, update dir
    LOG(INFO) << "normal upgrade";
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(4, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED); // update should success

            blocks.clear();
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    move_dir_to_version1(cache_base_path);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    // inject failure and try the 4th
    sp->enable_processing();
    LOG(INFO) << "error injected upgrade";
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 100; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(5, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY); // inject failure removed the files
            download(blocks[0]);
            assert_range(6, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
            blocks.clear();
        }
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    move_dir_to_version1(cache_base_path);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    test::set_config(config::ignore_file_cache_dir_upgrade_failure, false);
    LOG(INFO) << "error injected upgrade without ignore";
    { // set ignore_file_cache_dir_upgrade_failure = false, inject failure and try the 5th cache initialize
        io::BlockFileCache cache(cache_base_path, settings);
        // (void)cache.initialize(); // thow exception!
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    sp->clear_call_back("FSFileCacheStorage::read_file_cache_version");

    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    move_dir_to_version1(cache_base_path);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    test::set_config(config::ignore_file_cache_dir_upgrade_failure, true);
    sp->set_call_back("FSFileCacheStorage::collect_directory_entries", [](auto&& args) {
        throw doris::Exception(
                Status::InternalError("Inject exception to collect_directory_entries"));
    });
    LOG(INFO) << "collect_directory_entries exception injected upgrade";
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 1000; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(7, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY); // inject failure removed the files
            download(blocks[0]);
            assert_range(8, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
            blocks.clear();
        }
    }
    sp->clear_call_back("FSFileCacheStorage::collect_directory_entries");

    LOG(INFO) << "upgrade_cache_dir_if_necessary_rename exception injected upgrade";
    sp->set_call_back("FSFileCacheStorage::upgrade_cache_dir_if_necessary_rename", [](auto&& args) {
        throw doris::Exception(
                Status::InternalError("Inject exception to upgrade_cache_dir_if_necessary_rename"));
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    move_dir_to_version1(cache_base_path);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    test::set_config(config::ignore_file_cache_dir_upgrade_failure, true);
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 1000; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(9, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY); // inject failure removed the files
            download(blocks[0]);
            assert_range(10, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
            blocks.clear();
        }
    }
    sp->clear_call_back("FSFileCacheStorage::upgrade_cache_dir_if_necessary_rename");

    // mock upgrade when delete
    LOG(INFO) << "upgrade_cache_dir_if_necessary_rename delete old error injected upgrade";
    sp->set_call_back("FSFileCacheStorage::upgrade_cache_dir_if_necessary_rename", [](auto&& args) {
        std::string file_path = *try_any_cast<const std::string*>(args.at(0));
        LOG(INFO) << "file_path=" << file_path;
        std::error_code ec;
        bool is_exist = std::filesystem::exists(file_path, ec);
        ASSERT_TRUE(is_exist);
        fs::remove_all(file_path);
        is_exist = std::filesystem::exists(file_path, ec);
        ASSERT_FALSE(is_exist);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    move_dir_to_version1(cache_base_path);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    test::set_config(config::ignore_file_cache_dir_upgrade_failure, true);
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 1000; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);

            assert_range(11, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::EMPTY); // inject failure removed the files
            download(blocks[0]);
            assert_range(12, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
            blocks.clear();
        }
    }
    sp->clear_call_back("FSFileCacheStorage::upgrade_cache_dir_if_necessary_rename");

    // mock concurrent query create target file while upgrading
    LOG(INFO) << "upgrade_cache_dir_if_necessary_rename new already exists error injected upgrade";
    sp->set_call_back("FSFileCacheStorage::upgrade_cache_dir_if_necessary_rename", [](auto&& args) {
        std::string file_path = *try_any_cast<const std::string*>(args.at(0));
        LOG(INFO) << "file_path=" << file_path;
        std::string new_file_path = *try_any_cast<const std::string*>(args.at(1));
        LOG(INFO) << "new_file_path=" << new_file_path;
        std::error_code ec;
        bool is_exist = std::filesystem::exists(new_file_path, ec);
        ASSERT_FALSE(is_exist);
        is_exist = std::filesystem::exists(file_path, ec);
        ASSERT_TRUE(is_exist);
        copy_dir(file_path, new_file_path);
        is_exist = std::filesystem::exists(new_file_path, ec);
        ASSERT_TRUE(is_exist);
        is_exist = std::filesystem::exists(file_path, ec);
        ASSERT_TRUE(is_exist);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    move_dir_to_version1(cache_base_path);
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    test::set_config(config::ignore_file_cache_dir_upgrade_failure, true);
    {
        io::BlockFileCache cache(cache_base_path, settings);
        ASSERT_TRUE(cache.initialize());
        int i = 0;
        for (; i < 1000; i++) {
            if (cache.get_async_open_success()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(cache.get_async_open_success());
        int64_t offset = 0;
        // fill the cache to its limit
        for (; offset < limit; offset += 100000) {
            auto holder = cache.get_or_set(key1, offset, 100000, context);
            auto blocks = fromHolder(holder);
            ASSERT_EQ(blocks.size(), 1);
            assert_range(13, blocks[0], io::FileBlock::Range(offset, offset + 99999),
                         io::FileBlock::State::DOWNLOADED);
            blocks.clear();
        }
    }
    sp->clear_call_back("FSFileCacheStorage::upgrade_cache_dir_if_necessary_rename");

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
}

DORIS_TEST_CONFIG(BlockFileCacheTest, cached_remote_file_reader_ttl_index) {
    config::enable_evict_file_cache_in_advance = false;
    config::file_cache_enter_disk_resource_limit_mode_percent = 99;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_ttl_index) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_ttl_index" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    BlockFileCache* cache = FileCacheFactory::instance()->get_by_path(cache_base_path);

    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);
    auto key = io::BlockFileCache::hash("tmp_file");
    EXPECT_EQ(reader._cache_hash, key);
    EXPECT_EQ(local_reader->path().native(), reader.path().native());
    EXPECT_EQ(local_reader->size(), reader.size());
    EXPECT_FALSE(reader.closed());
    EXPECT_EQ(local_reader->path().native(), reader.get_remote_reader()->path().native());
    {
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        io_ctx.expiration_time = 120;
        size_t bytes_read {0};
        EXPECT_TRUE(
                reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    }
    std::this_thread::sleep_for(std::chrono::seconds(3));
    LOG(INFO) << "ttl:" << cache->_ttl_queue.cache_size;
    LOG(INFO) << "index:" << cache->_index_queue.cache_size;
    LOG(INFO) << "normal:" << cache->_normal_queue.cache_size;
    LOG(INFO) << "disp:" << cache->_disposable_queue.cache_size;
    EXPECT_EQ(cache->_ttl_queue.cache_size, 1048576);
    EXPECT_EQ(cache->_index_queue.cache_size, 0);
    EXPECT_EQ(cache->_normal_queue.cache_size, 0);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    // First clear the file caches properly
    FileCacheFactory::instance()->clear_file_caches(true);
    std::this_thread::sleep_for(std::chrono::seconds(1));

    // Then clean up internal state (following the pattern from other tests)
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_normal_index) {
    std::string cache_base_path = caches_dir / "cached_remote_file_reader_normal_index" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    BlockFileCache* cache = FileCacheFactory::instance()->get_by_path(cache_base_path);

    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);
    auto key = io::BlockFileCache::hash("tmp_file");
    EXPECT_EQ(reader._cache_hash, key);
    EXPECT_EQ(local_reader->path().native(), reader.path().native());
    EXPECT_EQ(local_reader->size(), reader.size());
    EXPECT_FALSE(reader.closed());
    EXPECT_EQ(local_reader->path().native(), reader.get_remote_reader()->path().native());

    {
        std::string buffer;
        buffer.resize(64_kb);
        IOContext io_ctx;
        FileCacheStatistics stats;
        io_ctx.file_cache_stats = &stats;
        io_ctx.is_index_data = true;
        // io_ctx.expiration_time = 120;
        size_t bytes_read {0};
        EXPECT_TRUE(
                reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    }
    std::this_thread::sleep_for(std::chrono::seconds(3));
    LOG(INFO) << "ttl:" << cache->_ttl_queue.cache_size;
    LOG(INFO) << "index:" << cache->_index_queue.cache_size;
    LOG(INFO) << "normal:" << cache->_normal_queue.cache_size;
    LOG(INFO) << "disp:" << cache->_disposable_queue.cache_size;
    EXPECT_EQ(cache->_ttl_queue.cache_size, 0);
    EXPECT_EQ(cache->_index_queue.cache_size, 1048576);

    EXPECT_TRUE(reader.close().ok());
    EXPECT_TRUE(reader.closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, test_reset_capacity) {
    std::string cache_path2 = caches_dir / "cache2" / "";

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    if (fs::exists(cache_path2)) {
        fs::remove_all(cache_path2);
    }

    io::FileCacheSettings settings;
    settings.query_queue_size = 30;
    settings.query_queue_elements = 5;
    settings.index_queue_size = 30;
    settings.index_queue_elements = 5;
    settings.disposable_queue_size = 30;
    settings.disposable_queue_elements = 5;
    settings.capacity = 90;
    settings.max_file_block_size = 30;
    settings.max_query_cache_size = 30;
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_path2, settings).ok());
    std::this_thread::sleep_for(std::chrono::seconds(2));
    EXPECT_EQ(FileCacheFactory::instance()->get_cache_instance_size(), 2);
    EXPECT_EQ(FileCacheFactory::instance()->get_capacity(), 180);

    // valid path + valid capacity
    auto s = FileCacheFactory::instance()->reset_capacity(cache_base_path, 80);
    LOG(INFO) << s;
    EXPECT_EQ(FileCacheFactory::instance()->get_capacity(), 170);

    // empty path + valid capacity
    s = FileCacheFactory::instance()->reset_capacity("", 70);
    LOG(INFO) << s;
    EXPECT_EQ(FileCacheFactory::instance()->get_capacity(), 140);

    // invalid path + valid capacity
    s = FileCacheFactory::instance()->reset_capacity("/not/exist/haha", 70);
    LOG(INFO) << s;
    EXPECT_EQ(FileCacheFactory::instance()->get_capacity(), 140);

    // valid path + invalid capacity
    s = FileCacheFactory::instance()->reset_capacity(cache_base_path, INT64_MAX);
    LOG(INFO) << s;
    EXPECT_LT(FileCacheFactory::instance()->get_capacity(), INT64_MAX);
    EXPECT_GT(FileCacheFactory::instance()->get_capacity(), 70);

    // valid path + zero capacity
    s = FileCacheFactory::instance()->reset_capacity(cache_base_path, 0);
    LOG(INFO) << s;
    EXPECT_LT(FileCacheFactory::instance()->get_capacity(), INT64_MAX);
    EXPECT_GT(FileCacheFactory::instance()->get_capacity(), 70);

    // empty path + invalid capacity
    s = FileCacheFactory::instance()->reset_capacity("", INT64_MAX);
    LOG(INFO) << s;
    EXPECT_LT(FileCacheFactory::instance()->get_capacity(), INT64_MAX);
    EXPECT_GT(FileCacheFactory::instance()->get_capacity(), 70);

    // empty path + zero capacity
    s = FileCacheFactory::instance()->reset_capacity("", 0);
    LOG(INFO) << s;
    EXPECT_LT(FileCacheFactory::instance()->get_capacity(), INT64_MAX);
    EXPECT_GT(FileCacheFactory::instance()->get_capacity(), 70);

    FileCacheFactory::instance()->clear_file_caches(true);
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    if (fs::exists(cache_path2)) {
        fs::remove_all(cache_path2);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, DISABLE_cached_remote_file_reader_direct_read_and_evict_cache) {
    GTEST_SKIP();
    test::set_config(config::enable_read_cache_file_directly, true);
    std::string cache_base_path = caches_dir / "cache_direct_read" / "";
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer;
    buffer.resize(64_kb);
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    size_t bytes_read {0};
    ASSERT_TRUE(
            reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);

    EXPECT_GT(cache->_cur_cache_size, 0);

    auto ret_str = FileCacheFactory::instance()->clear_file_caches(
            /*sync*/ false); // use async to evict cache
    std::cout << ret_str << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(3));

    // evict would be success even if one reference is held by the reader
    EXPECT_EQ(cache->_cur_cache_size, 0);

    // try to read sth
    ASSERT_TRUE(
            reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);

    EXPECT_TRUE(reader->close().ok());
    EXPECT_TRUE(reader->closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

extern bvar::Adder<uint64_t> g_read_cache_direct_whole_num;
extern bvar::Adder<uint64_t> g_read_cache_direct_partial_num;
extern bvar::Adder<uint64_t> g_read_cache_indirect_num;
extern bvar::Adder<uint64_t> g_read_cache_direct_whole_bytes;
extern bvar::Adder<uint64_t> g_read_cache_direct_partial_bytes;
extern bvar::Adder<uint64_t> g_read_cache_indirect_bytes;

DORIS_TEST_CONFIG(BlockFileCacheTest, cached_remote_file_reader_direct_read_bytes_check) {
    config::enable_evict_file_cache_in_advance = false;
    config::file_cache_enter_disk_resource_limit_mode_percent = 99;
    config::enable_read_cache_file_directly = true;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_direct_read_bytes_check) {
    std::string cache_base_path = caches_dir / "cache_direct_read_bytes_check" / "";
    uint64_t org_g_read_cache_direct_whole_num = g_read_cache_direct_whole_num.get_value();
    uint64_t org_g_read_cache_direct_whole_bytes = g_read_cache_direct_whole_bytes.get_value();
    uint64_t org_g_read_cache_direct_partial_num = g_read_cache_direct_partial_num.get_value();
    uint64_t org_g_read_cache_indirect_num = g_read_cache_indirect_num.get_value();
    uint64_t org_g_read_cache_direct_partial_bytes = g_read_cache_direct_partial_bytes.get_value();
    uint64_t org_g_read_cache_indirect_bytes = g_read_cache_indirect_bytes.get_value();

    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    fs::create_directories(cache_base_path);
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
    ASSERT_TRUE(FileCacheFactory::instance()->create_file_cache(cache_base_path, settings).ok());
    auto cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    for (int i = 0; i < 100; i++) {
        if (cache->get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(tmp_file, &local_reader));
    io::FileReaderOptions opts;
    opts.cache_type = io::cache_type_from_string("file_block_cache");
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer;
    buffer.resize(64_kb);
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    size_t bytes_read {0};
    // read offset 100 size 64k
    ASSERT_TRUE(
            reader->read_at(100, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);

    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(cache->_cur_cache_size, 1048576);
    EXPECT_EQ(g_read_cache_indirect_num.get_value() - org_g_read_cache_indirect_num, 1);
    EXPECT_EQ(g_read_cache_indirect_bytes.get_value() - org_g_read_cache_indirect_bytes, 64_kb);

    // read offset 640k size 64k
    ASSERT_TRUE(
            reader->read_at(10 * 64_kb, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                    .ok());
    EXPECT_EQ(std::string(64_kb, '0'), buffer);
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(cache->_cur_cache_size, 1048576);
    EXPECT_EQ(g_read_cache_direct_whole_num.get_value() - org_g_read_cache_direct_whole_num, 1);
    EXPECT_EQ(g_read_cache_direct_whole_bytes.get_value() - org_g_read_cache_direct_whole_bytes,
              64_kb);

    // try to read first two blocks
    FileCacheStatistics partial_stats;
    IOContext partial_io_ctx;
    partial_io_ctx.file_cache_stats = &partial_stats;
    auto before_partial_read = get_file_cache_metric_snapshot();
    ASSERT_TRUE(reader->read_at(1048576 - 100, Slice(buffer.data(), buffer.size()), &bytes_read,
                                &partial_io_ctx)
                        .ok());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    EXPECT_EQ(partial_stats.bytes_read_from_local, 100);
    EXPECT_EQ(partial_stats.bytes_read_from_remote, 64_kb - 100);
    EXPECT_EQ(partial_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(partial_stats.num_local_io_total, 1);
    EXPECT_EQ(partial_stats.num_remote_io_total, 1);
    EXPECT_EQ(partial_stats.num_peer_io_total, 0);
    auto after_partial_read = get_file_cache_metric_snapshot();
    expect_file_cache_metric_delta(before_partial_read, after_partial_read, 100, 64_kb - 100, 0);
    EXPECT_EQ(cache->_cur_cache_size, 2097152);
    EXPECT_EQ(g_read_cache_direct_partial_num.get_value() - org_g_read_cache_direct_partial_num, 1);
    EXPECT_EQ(g_read_cache_direct_partial_bytes.get_value() - org_g_read_cache_direct_partial_bytes,
              100);
    EXPECT_EQ(g_read_cache_indirect_bytes.get_value() - org_g_read_cache_indirect_bytes,
              64_kb + 64_kb - 100);

    EXPECT_TRUE(reader->close().ok());
    EXPECT_TRUE(reader->closed());
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (fs::exists(cache_base_path)) {
        fs::remove_all(cache_base_path);
    }
    FileCacheFactory::instance()->_caches.clear();
    FileCacheFactory::instance()->_path_to_cache.clear();
    FileCacheFactory::instance()->_capacity = 0;
}

TEST_F(BlockFileCacheTest, finalize_empty_block) {
    std::string my_cache_path = caches_dir / "empty_block_test" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    io::FileCacheSettings settings;
    settings.capacity = 100;
    settings.max_file_block_size = 100;
    io::BlockFileCache mgr(my_cache_path, settings);
    ASSERT_TRUE(mgr.initialize().ok());

    for (int i = 0; i < 100; i++) {
        if (mgr.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    auto key = io::BlockFileCache::hash("empty_block_test");
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;

    {
        auto holder = mgr.get_or_set(key, 0, 10, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        auto block = blocks[0];
        ASSERT_EQ(block->state(), io::FileBlock::State::EMPTY);

        ASSERT_EQ(block->get_or_set_downloader(), io::FileBlock::get_caller_id());
        ASSERT_EQ(block->state(), io::FileBlock::State::DOWNLOADING);

        // Call finalize without calling append()
        Status st = block->finalize();
        ASSERT_FALSE(st.ok());
        ASSERT_EQ(block->state(), io::FileBlock::State::EMPTY);
        ASSERT_EQ(block->get_downloader(), 0);
    }
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, finalize_partial_block) {
    std::string my_cache_path = caches_dir / "partial_block_test" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    io::FileCacheSettings settings;
    settings.capacity = 100;
    settings.max_file_block_size = 100;
    io::BlockFileCache mgr(my_cache_path, settings);
    ASSERT_TRUE(mgr.initialize().ok());

    for (int i = 0; i < 100; i++) {
        if (mgr.get_async_open_success()) {
            break;
        };
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    auto key = io::BlockFileCache::hash("partial_block_test");
    io::CacheContext context;
    ReadStatistics rstats;
    context.stats = &rstats;
    context.cache_type = io::FileCacheType::NORMAL;

    {
        auto holder = mgr.get_or_set(key, 0, 10, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        auto block = blocks[0];
        ASSERT_EQ(block->get_or_set_downloader(), io::FileBlock::get_caller_id());

        std::string data(5, '0');
        ASSERT_TRUE(block->append(Slice(data.data(), data.size())).ok());

        // Finalize a block that only has 5 bytes out of 10
        Status st = block->finalize();
        ASSERT_TRUE(st.ok());
        ASSERT_EQ(block->state(), io::FileBlock::State::DOWNLOADED);
        ASSERT_EQ(block->range().size(), 5);
        ASSERT_EQ(block->range().right, 4);
    }

    // Verify it was shrunk in the cache
    ASSERT_EQ(mgr.get_used_cache_size(io::FileCacheType::NORMAL), 5);

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, set_downloaded_empty_block_branch) {
    FileCacheKey key;
    key.hash = io::BlockFileCache::hash("set_downloaded_empty_block_branch");
    key.offset = 0;
    key.meta.type = io::FileCacheType::NORMAL;
    key.meta.expiration_time = 0;

    // mgr is intentionally nullptr: this branch returns before touching storage.
    io::FileBlock block(key, 10, nullptr, io::FileBlock::State::EMPTY);
    FileBlockTestAccessor::set_state(block, io::FileBlock::State::DOWNLOADING);
    FileBlockTestAccessor::set_downloader_id(block, 123);
    FileBlockTestAccessor::set_downloaded_size(block, 0);

    Status st = FileBlockTestAccessor::call_set_downloaded(block);
    ASSERT_FALSE(st.ok());
    ASSERT_EQ(block.state(), io::FileBlock::State::EMPTY);
    ASSERT_EQ(block.get_downloader(), 0);
}

DORIS_TEST_CONFIG(BlockFileCacheTest,
                  cached_remote_file_reader_try_read_from_cached_files_directly_full_hit) {
    config::enable_read_cache_file_directly = false;
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_try_read_from_cached_files_directly_full_hit) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_cached_remote_reader_test_file("cached_remote_reader_direct_full_hit", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_direct_full_hit_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);

    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("direct-full-hit"), 0, 8, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 2);

    test::set_config(config::enable_read_cache_file_directly, true);
    for (auto& block : blocks) {
        append_cached_remote_reader_block(block, content);
        reader._insert_file_reader(block);
    }

    std::string buffer(6, '#');
    size_t bytes_read = 0;
    size_t already_read = 0;
    ReadStatistics read_stats;
    SourceReadBreakdown source_read_breakdown;
    EXPECT_TRUE(reader._try_read_from_cached_files_directly(
            1, Slice(buffer.data(), buffer.size()), buffer.size(), false, read_stats,
            source_read_breakdown, already_read, &bytes_read));
    EXPECT_EQ(buffer, "bcdefg");
    EXPECT_EQ(already_read, buffer.size());
    EXPECT_EQ(bytes_read, buffer.size());
    EXPECT_TRUE(read_stats.hit_cache);
}

DORIS_TEST_CONFIG(
        BlockFileCacheTest,
        cached_remote_file_reader_try_read_from_cached_files_directly_partial_and_dryrun) {
    config::enable_read_cache_file_directly = false;
}

TEST_F(BlockFileCacheTest,
       cached_remote_file_reader_try_read_from_cached_files_directly_partial_and_dryrun) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cached_remote_reader_test_file(
            "cached_remote_reader_direct_partial_and_dryrun", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_direct_partial_and_dryrun_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    CachedRemoteFileReader reader(local_reader, opts);

    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    auto key = io::BlockFileCache::hash("direct-partial-gap");

    FileBlocksHolder first_holder = cache->get_or_set(key, 0, 4, context);
    auto first_blocks = fromHolder(first_holder);
    ASSERT_EQ(first_blocks.size(), 1);

    FileBlocksHolder second_holder = cache->get_or_set(key, 8, 4, context);
    auto second_blocks = fromHolder(second_holder);
    ASSERT_EQ(second_blocks.size(), 1);

    test::set_config(config::enable_read_cache_file_directly, true);
    append_cached_remote_reader_block(first_blocks[0], content);
    append_cached_remote_reader_block(second_blocks[0], content);
    reader._insert_file_reader(first_blocks[0]);
    reader._insert_file_reader(second_blocks[0]);

    std::string partial_buffer(7, '#');
    size_t partial_bytes_read = 99;
    size_t partial_already_read = 0;
    ReadStatistics partial_stats;
    SourceReadBreakdown partial_source_read_breakdown;
    EXPECT_FALSE(reader._try_read_from_cached_files_directly(
            2, Slice(partial_buffer.data(), partial_buffer.size()), partial_buffer.size(), false,
            partial_stats, partial_source_read_breakdown, partial_already_read,
            &partial_bytes_read));
    EXPECT_EQ(partial_buffer, "cd#####");
    EXPECT_EQ(partial_already_read, 2);
    EXPECT_EQ(partial_bytes_read, 99);

    std::string dryrun_buffer(4, '#');
    size_t dryrun_bytes_read = 0;
    size_t dryrun_already_read = 0;
    ReadStatistics dryrun_stats;
    SourceReadBreakdown dryrun_source_read_breakdown;
    EXPECT_TRUE(reader._try_read_from_cached_files_directly(
            8, Slice(dryrun_buffer.data(), dryrun_buffer.size()), dryrun_buffer.size(), true,
            dryrun_stats, dryrun_source_read_breakdown, dryrun_already_read, &dryrun_bytes_read));
    EXPECT_EQ(dryrun_buffer, "####");
    EXPECT_EQ(dryrun_already_read, dryrun_buffer.size());
    EXPECT_EQ(dryrun_bytes_read, dryrun_buffer.size());
    EXPECT_TRUE(dryrun_stats.hit_cache);
}

namespace {

// Downloads the first two tiny blocks of key and, if reader is given, registers them for its
// direct reads.
void cache_first_two_blocks(io::BlockFileCache* cache, const UInt128Wrapper& key,
                            const std::string& content, CachedRemoteFileReader* reader) {
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder = cache->get_or_set(key, 0, 8, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 2);
    for (auto& block : blocks) {
        append_cached_remote_reader_block(block, content);
        if (reader != nullptr) {
            reader->_insert_file_reader(block);
        }
    }
}

void expect_first_two_blocks_releasable(io::BlockFileCache* cache, const UInt128Wrapper& key) {
    std::lock_guard<std::mutex> cache_lock(cache->_mutex);
    for (size_t offset : {0, 4}) {
        auto* cell = cache->get_cell(key, offset, cache_lock);
        ASSERT_NE(cell, nullptr) << "offset=" << offset;
        EXPECT_TRUE(cell->releasable()) << "offset=" << offset;
    }
}

} // namespace

// Several readers of one segment file, such as the one in SegmentCache and a temporary one that
// bypasses it, know about the same downloaded blocks. None of them may keep those blocks busy, or
// a sync clear can only mark the blocks deleting and they stay on disk while any reader lives.
DORIS_TEST_CONFIG(BlockFileCacheTest,
                  cached_remote_file_readers_of_same_file_do_not_keep_blocks_busy) {
    config::enable_read_cache_file_directly = true;
}

TEST_F(BlockFileCacheTest, cached_remote_file_readers_of_same_file_do_not_keep_blocks_busy) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_cached_remote_reader_test_file("cached_remote_readers_not_busy", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_readers_not_busy_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    // A reader of a doris table finds the cached blocks by the file name.
    const auto key = io::BlockFileCache::hash(file_path.filename().native());
    cache_first_two_blocks(cache, key, content, nullptr);

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = 10086;
    // Each reader closes its own local reader when it goes away.
    FileReaderSPtr long_lived_local_reader;
    FileReaderSPtr temporary_local_reader;
    ASSERT_TRUE(global_local_filesystem()
                        ->open_file(file_path.string(), &long_lived_local_reader)
                        .ok());
    ASSERT_TRUE(
            global_local_filesystem()->open_file(file_path.string(), &temporary_local_reader).ok());
    auto long_lived_reader =
            std::make_shared<CachedRemoteFileReader>(long_lived_local_reader, opts);
    auto temporary_reader = std::make_shared<CachedRemoteFileReader>(temporary_local_reader, opts);
    ASSERT_EQ(long_lived_reader->_cache_file_readers.size(), 2);
    ASSERT_EQ(temporary_reader->_cache_file_readers.size(), 2);
    expect_first_two_blocks_releasable(cache, key);

    // The temporary reader going away must not change how the other one is accounted for.
    temporary_reader.reset();
    expect_first_two_blocks_releasable(cache, key);

    auto msg = cache->clear_file_cache_sync();
    EXPECT_NE(msg.find("num_cells_to_delete=2"), std::string::npos) << msg;
    EXPECT_NE(msg.find("num_cells_wait_recycle=0"), std::string::npos) << msg;
    {
        std::lock_guard<std::mutex> cache_lock(cache->_mutex);
        EXPECT_EQ(cache->get_cell(key, 0, cache_lock), nullptr);
        EXPECT_EQ(cache->get_cell(key, 4, cache_lock), nullptr);
    }

    // The reader still has entries for the dropped blocks, but must not read through them.
    std::string buffer(6, '#');
    size_t bytes_read = 0;
    size_t already_read = 0;
    ReadStatistics read_stats;
    SourceReadBreakdown source_read_breakdown;
    EXPECT_FALSE(long_lived_reader->_try_read_from_cached_files_directly(
            1, Slice(buffer.data(), buffer.size()), buffer.size(), false, read_stats,
            source_read_breakdown, already_read, &bytes_read));
    EXPECT_EQ(already_read, 0);
    EXPECT_EQ(buffer, "######");

    // Once the range is cached again, the new blocks replace the stale entries.
    cache_first_two_blocks(cache, key, content, long_lived_reader.get());
    expect_first_two_blocks_releasable(cache, key);
    EXPECT_TRUE(long_lived_reader->_try_read_from_cached_files_directly(
            1, Slice(buffer.data(), buffer.size()), buffer.size(), false, read_stats,
            source_read_breakdown, already_read, &bytes_read));
    EXPECT_EQ(buffer, "bcdefg");
}

// Looking blocks up by key must not change whether the cache considers them in use. A block held
// by a reader through FileBlocksHolder must stay busy, so clear can only mark it deleting.
TEST_F(BlockFileCacheTest, get_blocks_by_key_does_not_make_busy_blocks_releasable) {
    const std::string content = "abcd";
    const fs::path cache_path = caches_dir / "get_blocks_by_key_busy_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    const auto key = io::BlockFileCache::hash("get_blocks_by_key_busy");
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);

    auto holder = std::make_unique<FileBlocksHolder>(cache->get_or_set(key, 0, 4, context));
    ASSERT_EQ(holder->file_blocks.size(), 1);
    append_cached_remote_reader_block(holder->file_blocks.front(), content);

    ASSERT_EQ(cache->get_blocks_by_key(key).size(), 1);
    {
        std::lock_guard<std::mutex> cache_lock(cache->_mutex);
        auto* cell = cache->get_cell(key, 0, cache_lock);
        ASSERT_NE(cell, nullptr);
        EXPECT_FALSE(cell->releasable());
    }

    auto msg = cache->clear_file_cache_sync();
    EXPECT_NE(msg.find("num_cells_wait_recycle=1"), std::string::npos) << msg;
    {
        std::lock_guard<std::mutex> cache_lock(cache->_mutex);
        auto* cell = cache->get_cell(key, 0, cache_lock);
        ASSERT_NE(cell, nullptr);
        EXPECT_TRUE(cell->file_block->is_deleting());
    }

    // The holder is the last user, so releasing it finishes the deletion.
    holder.reset();
    {
        std::lock_guard<std::mutex> cache_lock(cache->_mutex);
        EXPECT_EQ(cache->get_cell(key, 0, cache_lock), nullptr);
    }
}

TEST_F(BlockFileCacheTest, file_block_appendv_persists_segmented_payload_to_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_appendv_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("appendv-fs"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);

    append_cached_remote_reader_blockv(blocks[0], {"ab", "cd"});

    std::string buffer(4, '#');
    ASSERT_TRUE(blocks[0]->read(Slice(buffer.data(), buffer.size()), 0).ok());
    EXPECT_EQ(buffer, "abcd");
}

TEST_F(BlockFileCacheTest, file_block_append_iobuf_persists_payload_to_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_append_iobuf_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("append-iobuf-fs"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);

    append_cached_remote_reader_block_iobuf(blocks[0], {"ab", "cd"});

    std::string buffer(4, '#');
    ASSERT_TRUE(blocks[0]->read(Slice(buffer.data(), buffer.size()), 0).ok());
    EXPECT_EQ(buffer, "abcd");
}

TEST_F(BlockFileCacheTest, file_block_append_iobuf_persists_payload_to_memory_cache) {
    const fs::path cache_path = caches_dir / "file_block_append_iobuf_memory_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache = create_cached_remote_reader_test_cache(
            cache_path, kCachedRemoteReaderTinyBlockSize, "memory");
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("append-iobuf-memory"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);

    append_cached_remote_reader_block_iobuf(blocks[0], {"ab", "cd"});

    std::string buffer(4, '#');
    ASSERT_TRUE(blocks[0]->read(Slice(buffer.data(), buffer.size()), 0).ok());
    EXPECT_EQ(buffer, "abcd");
}

TEST_F(BlockFileCacheTest, file_block_append_iobuf_bypasses_appendv_for_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_append_iobuf_bypass_appendv_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
        DebugPoints::instance()->clear();
    }};

    test::set_config(config::enable_debug_points, true);

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    DebugPoints::instance()->add_with_params("LocalFileWriter::appendv.io_error",
                                             {{"sub_path", cache_path.string()}});
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder = cache->get_or_set(
            io::BlockFileCache::hash("append-iobuf-bypass-appendv-fs"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);

    append_cached_remote_reader_block_iobuf(blocks[0], {"ab", "cd"});

    std::string buffer(4, '#');
    ASSERT_TRUE(blocks[0]->read(Slice(buffer.data(), buffer.size()), 0).ok());
    EXPECT_EQ(buffer, "abcd");
}

TEST_F(BlockFileCacheTest, fs_file_cache_storage_append_iobuf_falls_back_to_appendv) {
    FSFileCacheStorage storage;
    const auto key = make_test_file_cache_key("append-iobuf-fallback");

    auto fallback_state = std::make_shared<MockFallbackAppendvWriterState>();
    auto* fallback_writer = new MockFallbackAppendvWriter(Status::OK(), fallback_state);
    storage.set_file_writer_for_test(key, FileWriterPtr(fallback_writer));

    butil::IOBuf payload;
    payload.append("ab", 2);
    payload.append("cd", 2);
    ASSERT_TRUE(storage.append_iobuf(key, payload).ok());

    EXPECT_EQ(fallback_state->appendv_call_count, 1);
    EXPECT_EQ(fallback_state->captured, "abcd");
    EXPECT_EQ(fallback_state->bytes_appended, 4);
    EXPECT_FALSE(fallback_state->destroyed);
}

TEST_F(BlockFileCacheTest, fs_file_cache_storage_append_iobuf_propagates_fallback_appendv_error) {
    FSFileCacheStorage storage;
    const auto key = make_test_file_cache_key("append-iobuf-fallback-error");

    auto fallback_state = std::make_shared<MockFallbackAppendvWriterState>();
    auto* fallback_writer = new MockFallbackAppendvWriter(
            Status::IOError("mock fallback appendv error"), fallback_state);
    storage.set_file_writer_for_test(key, FileWriterPtr(fallback_writer));

    butil::IOBuf payload;
    payload.append("ab", 2);
    payload.append("cd", 2);
    auto st = storage.append_iobuf(key, payload);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(fallback_state->appendv_call_count, 1);
    EXPECT_EQ(fallback_state->captured, "");
    EXPECT_EQ(fallback_state->bytes_appended, 0);
    EXPECT_TRUE(fallback_state->destroyed);
}

TEST_F(BlockFileCacheTest,
       file_block_append_iobuf_propagates_local_writer_iobuf_error_for_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_append_iobuf_error_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "LocalFileWriter::append_iobuf",
            [&](auto&& values) {
                std::pair<Status, bool>* pairs =
                        try_any_cast<std::pair<Status, bool>*>(values.back());
                pairs->second = true;
            },
            &guard1);

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("append-iobuf-error-fs"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    ASSERT_EQ(blocks[0]->get_or_set_downloader(), io::FileBlock::get_caller_id());

    butil::IOBuf payload;
    payload.append("ab", 2);
    payload.append("cd", 2);
    EXPECT_FALSE(blocks[0]->append_iobuf(payload).ok());
}

TEST_F(BlockFileCacheTest, file_block_appendv_failure_cleans_tmp_writer_for_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_appendv_failure_cleanup_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "LocalFileWriter::appendv",
            [&](auto&& values) {
                std::pair<Status, bool>* pairs =
                        try_any_cast<std::pair<Status, bool>*>(values.back());
                pairs->second = true;
            },
            &guard1);
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    const auto cache_key = io::BlockFileCache::hash("appendv-failure-cleanup-fs");

    {
        FileBlocksHolder holder = cache->get_or_set(cache_key, 0, 4, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        ASSERT_EQ(blocks[0]->get_or_set_downloader(), io::FileBlock::get_caller_id());
        EXPECT_FALSE(blocks[0]->append(Slice("abcd", 4)).ok());
    }

    EXPECT_EQ(count_cached_remote_reader_tmp_files(cache_path), 0);
    sp->clear_call_back("LocalFileWriter::appendv");

    {
        FileBlocksHolder holder = cache->get_or_set(cache_key, 0, 4, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        append_cached_remote_reader_block(blocks[0], "abcd");
        EXPECT_EQ(fs::file_size(blocks[0]->get_cache_file()), 4);
    }
}

TEST_F(BlockFileCacheTest, lru_restore_size_mismatch_does_not_underflow_on_clear) {
    std::string my_cache_path =
            caches_dir / "lru_restore_size_mismatch_does_not_underflow_on_clear" / "";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);

    io::FileCacheSettings settings;
    settings.query_queue_size = 1_mb;
    settings.query_queue_elements = 30;
    settings.capacity = 1_mb;
    settings.max_file_block_size = 1_mb;
    settings.max_query_cache_size = 1_mb;

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    for (int i = 0; i < 100; ++i) {
        if (cache.get_async_open_success()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(cache.get_async_open_success());

    auto hash = io::BlockFileCache::hash("lru_restore_size_mismatch_does_not_underflow_on_clear");
    io::CacheContext ctx;
    TUniqueId qid;
    qid.hi = 1;
    qid.lo = 1;
    ctx.query_id = qid;
    ctx.cache_type = io::FileCacheType::NORMAL;
    ReadStatistics rstats;
    ctx.stats = &rstats;

    constexpr size_t old_size = 128_kb;
    constexpr size_t new_size = 64_kb;
    constexpr size_t offset = 0;

    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        auto* cell = cache.add_cell(hash, ctx, offset, old_size, io::FileBlock::State::DOWNLOADED,
                                    cache_lock);
        ASSERT_NE(cell, nullptr);
        ASSERT_EQ(cell->file_block->range().size(), old_size);
        ASSERT_EQ(cache._cur_cache_size, old_size);

        auto* storage = dynamic_cast<io::FSFileCacheStorage*>(cache._storage.get());
        ASSERT_NE(storage, nullptr);
        ASSERT_TRUE(storage->handle_already_loaded_block(&cache, hash, offset, new_size,
                                                         /*tablet_id*/ 0, cache_lock));
        ASSERT_EQ(cell->file_block->range().size(), new_size);
        ASSERT_EQ(cell->file_block->range().right, offset + new_size - 1);
        ASSERT_EQ(cache._cur_cache_size, new_size);
        ASSERT_EQ(cache.get_queue(io::FileCacheType::NORMAL).get_capacity(cache_lock), new_size);
    }

    cache.clear_file_cache_async();

    {
        std::lock_guard<std::mutex> cache_lock(cache._mutex);
        ASSERT_EQ(cache._cur_cache_size, 0);
        ASSERT_EQ(cache.get_queue(io::FileCacheType::NORMAL).get_capacity(cache_lock), 0);
        ASSERT_TRUE(cache._files.empty());
    }

    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
}

TEST_F(BlockFileCacheTest, file_block_append_iobuf_failure_cleans_tmp_writer_for_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_append_iobuf_failure_cleanup_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "LocalFileWriter::append_iobuf",
            [&](auto&& values) {
                std::pair<Status, bool>* pairs =
                        try_any_cast<std::pair<Status, bool>*>(values.back());
                pairs->second = true;
            },
            &guard1);

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    const auto cache_key = io::BlockFileCache::hash("append-iobuf-failure-cleanup-fs");

    {
        FileBlocksHolder holder = cache->get_or_set(cache_key, 0, 4, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        ASSERT_EQ(blocks[0]->get_or_set_downloader(), io::FileBlock::get_caller_id());

        butil::IOBuf payload;
        payload.append("ab", 2);
        payload.append("cd", 2);
        EXPECT_FALSE(blocks[0]->append_iobuf(payload).ok());
    }

    EXPECT_EQ(count_cached_remote_reader_tmp_files(cache_path), 0);
    sp->clear_call_back("LocalFileWriter::append_iobuf");

    {
        FileBlocksHolder holder = cache->get_or_set(cache_key, 0, 4, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        append_cached_remote_reader_block_iobuf(blocks[0], {"ab", "cd"});
        EXPECT_EQ(fs::file_size(blocks[0]->get_cache_file()), 4);
    }
}

TEST_F(BlockFileCacheTest, file_block_finalize_failure_cleans_tmp_writer_for_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_finalize_failure_cleanup_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "LocalFileWriter::close",
            [&](auto&& values) {
                std::pair<Status, bool>* pairs =
                        try_any_cast<std::pair<Status, bool>*>(values.back());
                pairs->second = true;
            },
            &guard1);
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    const auto cache_key = io::BlockFileCache::hash("finalize-failure-cleanup-fs");

    {
        FileBlocksHolder holder = cache->get_or_set(cache_key, 0, 4, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        ASSERT_EQ(blocks[0]->get_or_set_downloader(), io::FileBlock::get_caller_id());
        ASSERT_TRUE(blocks[0]->append(Slice("abcd", 4)).ok());
        EXPECT_FALSE(blocks[0]->finalize().ok());
    }

    EXPECT_EQ(count_cached_remote_reader_tmp_files(cache_path), 0);
    sp->clear_call_back("LocalFileWriter::close");

    {
        FileBlocksHolder holder = cache->get_or_set(cache_key, 0, 4, context);
        auto blocks = fromHolder(holder);
        ASSERT_EQ(blocks.size(), 1);
        append_cached_remote_reader_block(blocks[0], "abcd");
        EXPECT_EQ(fs::file_size(blocks[0]->get_cache_file()), 4);
    }
}

TEST_F(BlockFileCacheTest, file_block_append_iobuf_reads_to_iobuf_from_fs_cache) {
    const fs::path cache_path = caches_dir / "file_block_append_iobuf_read_to_iobuf_fs_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder = cache->get_or_set(
            io::BlockFileCache::hash("append-iobuf-read-to-iobuf-fs"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);

    append_cached_remote_reader_block_iobuf(blocks[0], {"ab", "cd"});

    butil::IOBuf out;
    size_t bytes_read = 0;
    ASSERT_TRUE(blocks[0]->read_to_iobuf(&out, 1, 2, &bytes_read).ok());
    EXPECT_EQ(bytes_read, 2);

    std::string buffer(2, '#');
    ASSERT_EQ(out.copy_to(buffer.data(), buffer.size()), buffer.size());
    EXPECT_EQ(buffer, "bc");
}

TEST_F(BlockFileCacheTest, file_block_append_iobuf_reads_to_iobuf_from_memory_cache) {
    const fs::path cache_path = caches_dir / "file_block_append_iobuf_read_to_iobuf_memory_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache = create_cached_remote_reader_test_cache(
            cache_path, kCachedRemoteReaderTinyBlockSize, "memory");
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder = cache->get_or_set(
            io::BlockFileCache::hash("append-iobuf-read-to-iobuf-memory"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);

    append_cached_remote_reader_block_iobuf(blocks[0], {"ab", "cd"});

    butil::IOBuf out;
    size_t bytes_read = 0;
    ASSERT_TRUE(blocks[0]->read_to_iobuf(&out, 1, 2, &bytes_read).ok());
    EXPECT_EQ(bytes_read, 2);

    std::string buffer(2, '#');
    ASSERT_EQ(out.copy_to(buffer.data(), buffer.size()), buffer.size());
    EXPECT_EQ(buffer, "bc");
}

TEST_F(BlockFileCacheTest, file_block_appendv_persists_segmented_payload_to_memory_cache) {
    const fs::path cache_path = caches_dir / "file_block_appendv_memory_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache = create_cached_remote_reader_test_cache(
            cache_path, kCachedRemoteReaderTinyBlockSize, "memory");
    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("appendv-memory"), 0, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);

    append_cached_remote_reader_blockv(blocks[0], {"ab", "cd"});

    std::string buffer(4, '#');
    ASSERT_TRUE(blocks[0]->read(Slice(buffer.data(), buffer.size()), 0).ok());
    EXPECT_EQ(buffer, "abcd");
}

TEST_F(BlockFileCacheTest,
       cached_remote_file_reader_read_remote_blocks_into_cache_copy_boundaries) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cached_remote_reader_test_file(
            "cached_remote_reader_remote_blocks_copy_boundaries", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_remote_blocks_copy_boundaries_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = false;
    opts.cache_base_path = cache_path.string();
    opts.mtime = 1;
    CachedRemoteFileReader reader(local_reader, opts);

    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("remote-copy-boundary"), 4, 8, context);

    std::vector<FileBlockSPtr> empty_blocks;
    for (auto& block : holder.file_blocks) {
        ASSERT_EQ(block->state(), io::FileBlock::State::EMPTY);
        ASSERT_EQ(block->get_or_set_downloader(), io::FileBlock::get_caller_id());
        empty_blocks.push_back(block);
    }

    std::string buffer(8, '#');
    size_t indirect_read_bytes = 0;
    size_t empty_start = std::numeric_limits<size_t>::max();
    size_t empty_end = std::numeric_limits<size_t>::max();
    PeerFetchedBlockSet peer_fetched_blocks;
    ReadStatistics read_stats;
    SourceReadBreakdown source_read_breakdown;
    IOContext io_ctx;
    ASSERT_TRUE(reader._read_remote_blocks_into_cache(
                              empty_blocks, 2, 8, 2, Slice(buffer.data(), buffer.size()), false,
                              read_stats, source_read_breakdown, &io_ctx, indirect_read_bytes,
                              empty_start, empty_end, peer_fetched_blocks)
                        .ok());

    EXPECT_EQ(empty_start, 4);
    EXPECT_EQ(empty_end, 11);
    EXPECT_EQ(indirect_read_bytes, 6);
    EXPECT_EQ(buffer, "##efghij");
    EXPECT_EQ(read_stats.bytes_write_into_file_cache, 8);

    for (auto& block : empty_blocks) {
        EXPECT_EQ(block->state(), io::FileBlock::State::DOWNLOADED);
        std::string block_buffer(block->range().size(), '#');
        ASSERT_TRUE(block->read(Slice(block_buffer.data(), block_buffer.size()), 0).ok());
        EXPECT_EQ(block_buffer, content.substr(block->range().left, block->range().size()));
    }
}

TEST_F(BlockFileCacheTest, cached_remote_file_reader_read_remote_blocks_into_cache_dryrun_no_copy) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cached_remote_reader_test_file(
            "cached_remote_reader_remote_blocks_dryrun", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_remote_blocks_dryrun_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = false;
    opts.cache_base_path = cache_path.string();
    opts.mtime = 1;
    CachedRemoteFileReader reader(local_reader, opts);

    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("remote-dryrun"), 0, 4, context);

    std::vector<FileBlockSPtr> empty_blocks;
    for (auto& block : holder.file_blocks) {
        ASSERT_EQ(block->get_or_set_downloader(), io::FileBlock::get_caller_id());
        empty_blocks.push_back(block);
    }

    std::string buffer(4, '#');
    size_t indirect_read_bytes = 0;
    size_t empty_start = 99;
    size_t empty_end = 99;
    PeerFetchedBlockSet peer_fetched_blocks;
    ReadStatistics read_stats;
    SourceReadBreakdown source_read_breakdown;
    IOContext io_ctx;
    ASSERT_TRUE(reader._read_remote_blocks_into_cache(
                              empty_blocks, 1, 3, 0, Slice(buffer.data(), buffer.size()), true,
                              read_stats, source_read_breakdown, &io_ctx, indirect_read_bytes,
                              empty_start, empty_end, peer_fetched_blocks)
                        .ok());

    EXPECT_EQ(empty_start, 0);
    EXPECT_EQ(empty_end, 3);
    EXPECT_EQ(indirect_read_bytes, 0);
    EXPECT_EQ(buffer, "####");
    EXPECT_EQ(read_stats.bytes_write_into_file_cache, 4);
}

TEST_F(BlockFileCacheTest,
       cached_remote_file_reader_read_remaining_blocks_from_cache_partial_edges) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cached_remote_reader_test_file(
            "cached_remote_reader_remaining_blocks_partial_edges", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_remaining_blocks_partial_edges_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = false;
    opts.cache_base_path = cache_path.string();
    opts.mtime = 1;
    CachedRemoteFileReader reader(local_reader, opts);

    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("remaining-partial"), 0, 12, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 3);
    append_cached_remote_reader_block(blocks[0], content);
    append_cached_remote_reader_block(blocks[2], content);

    std::string buffer(10, '#');
    IOContext io_ctx;
    size_t indirect_read_bytes = 0;
    size_t bytes_read = 0;
    PeerFetchedBlockSet peer_fetched_blocks;
    ReadStatistics read_stats;
    SourceReadBreakdown source_read_breakdown;
    ASSERT_TRUE(reader._read_remaining_blocks_from_cache(
                              holder, 1, 10, Slice(buffer.data(), buffer.size()), false, 4, 7,
                              peer_fetched_blocks, read_stats, source_read_breakdown,
                              indirect_read_bytes, &bytes_read, &io_ctx)
                        .ok());

    EXPECT_EQ(buffer, "bcd####ijk");
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(indirect_read_bytes, 6);
    EXPECT_TRUE(read_stats.hit_cache);
}

TEST_F(BlockFileCacheTest,
       cached_remote_file_reader_read_remaining_blocks_from_cache_skips_only_peer_blocks) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cached_remote_reader_test_file(
            "cached_remote_reader_remaining_blocks_peer_skip", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_remaining_blocks_peer_skip_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = false;
    opts.cache_base_path = cache_path.string();
    opts.mtime = 1;
    CachedRemoteFileReader reader(local_reader, opts);

    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("remaining-peer-skip"), 0, 12, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 3);
    append_cached_remote_reader_block(blocks[0], content);
    append_cached_remote_reader_block(blocks[2], content);

    std::string buffer(10, '#');
    IOContext io_ctx;
    size_t indirect_read_bytes = 0;
    size_t bytes_read = 0;
    PeerFetchedBlockSet peer_fetched_blocks;
    peer_fetched_blocks.insert(blocks[1].get());
    ReadStatistics read_stats;
    SourceReadBreakdown source_read_breakdown;
    ASSERT_TRUE(reader._read_remaining_blocks_from_cache(
                              holder, 1, 10, Slice(buffer.data(), buffer.size()), false, 0, 0,
                              peer_fetched_blocks, read_stats, source_read_breakdown,
                              indirect_read_bytes, &bytes_read, &io_ctx)
                        .ok());

    EXPECT_EQ(buffer, "bcd####ijk");
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(indirect_read_bytes, 6);
    EXPECT_TRUE(read_stats.hit_cache);
}

TEST_F(BlockFileCacheTest,
       cached_remote_file_reader_read_remaining_blocks_from_cache_remote_fallback) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cached_remote_reader_test_file(
            "cached_remote_reader_remaining_blocks_remote_fallback", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_remaining_blocks_remote_fallback_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        std::error_code ignore;
        fs::remove_all(cache_path, ignore);
        clear_cached_remote_reader_factory();
    }};

    auto* cache =
            create_cached_remote_reader_test_cache(cache_path, kCachedRemoteReaderTinyBlockSize);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    io::FileReaderOptions opts;
    opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = false;
    opts.cache_base_path = cache_path.string();
    opts.mtime = 1;
    CachedRemoteFileReader reader(local_reader, opts);

    ReadStatistics cache_stats;
    auto context = create_cached_remote_reader_context(&cache_stats);
    FileBlocksHolder holder =
            cache->get_or_set(io::BlockFileCache::hash("remaining-fallback"), 0, 4, context);

    std::string buffer(2, '#');
    IOContext io_ctx;
    size_t indirect_read_bytes = 0;
    size_t bytes_read = 0;
    PeerFetchedBlockSet peer_fetched_blocks;
    ReadStatistics read_stats;
    SourceReadBreakdown source_read_breakdown;
    ASSERT_TRUE(reader._read_remaining_blocks_from_cache(
                              holder, 1, 2, Slice(buffer.data(), buffer.size()), false, 0, 0,
                              peer_fetched_blocks, read_stats, source_read_breakdown,
                              indirect_read_bytes, &bytes_read, &io_ctx)
                        .ok());

    EXPECT_EQ(buffer, "bc");
    EXPECT_EQ(bytes_read, 2);
    EXPECT_EQ(indirect_read_bytes, 2);
    EXPECT_FALSE(read_stats.hit_cache);
    EXPECT_FALSE(read_stats.from_peer_cache);
}

TEST_F(BlockFileCacheTest, remove_prevents_resurrection_during_async_open) {
    // Reopen a persistent cache without waiting for async restore to finish:
    // 1. Lazy restore must NOT resurrect a removed DOWNLOADED block as a zombie DOWNLOADED cell
    //    while its async disk unlink is still pending (so non-overwrite seed retry rebuilds it).
    // 2. The background DB loader snapshot taken before removal must NOT resurrect deleted blocks
    //    or clobber blocks re-seeded during async open, while untouched persisted blocks still
    //    restore cleanly.
    std::string my_cache_path = cache_base_path + "_async_open_resurrection";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);
    Defer remove_dir {[&] {
        if (fs::exists(my_cache_path)) {
            fs::remove_all(my_cache_path);
        }
    }};

    constexpr size_t block_size = 64;
    constexpr int64_t tablet_id = 1001;
    io::FileCacheSettings settings;
    settings.query_queue_size = 4096;
    settings.query_queue_elements = 64;
    settings.index_queue_size = 4096;
    settings.index_queue_elements = 64;
    settings.disposable_queue_size = 4096;
    settings.disposable_queue_elements = 64;
    settings.capacity = 4096;
    settings.max_file_block_size = block_size;
    settings.max_query_cache_size = 4096;

    int64_t origin_interval = config::file_cache_background_gc_interval_ms;
    int64_t origin_qps = config::file_cache_remove_block_qps_limit;
    int64_t origin_lru_dump = config::file_cache_background_lru_dump_tail_record_num;
    config::file_cache_background_gc_interval_ms = 20;
    config::file_cache_remove_block_qps_limit = 1000;
    config::file_cache_background_lru_dump_tail_record_num = 0;
    Defer restore_cfg {[&] {
        config::file_cache_background_gc_interval_ms = origin_interval;
        config::file_cache_remove_block_qps_limit = origin_qps;
        config::file_cache_background_lru_dump_tail_record_num = origin_lru_dump;
    }};

    const auto hash_p = io::BlockFileCache::hash("async_open_pinned_retire");
    const auto hash_reseed = io::BlockFileCache::hash("async_open_reseeded");
    const auto hash_healthy = io::BlockFileCache::hash("async_open_healthy");

    // Step 1: Persist three NORMAL blocks in an initial cache instance and shut it down cleanly.
    {
        io::BlockFileCache initial_cache(my_cache_path, settings);
        ASSERT_TRUE(initial_cache.initialize());
        wait_until_cache_ready(initial_cache);

        auto write_block = [&](const io::UInt128Wrapper& h, char fill) {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = initial_cache.get_or_set(h, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            auto& fb = holder.file_blocks.front();
            ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
            std::string payload(block_size, fill);
            ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
            ASSERT_TRUE(fb->finalize().ok());
        };
        write_block(hash_p, 'O');
        write_block(hash_reseed, 'O');
        write_block(hash_healthy, 'H');
    }

    // Step 2: Reopen the same persistent directory with background DB restore paused AFTER taking
    // its RocksDB snapshot (so !get_async_open_success() and the snapshot already sees all 3 keys).
    std::mutex gate_mtx;
    std::condition_variable gate_cv;
    bool loader_paused = false;
    bool loader_release = false;
    bool gc_paused = false;
    bool gc_release = false;

    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard loader_guard;
    SyncPoint::CallbackGuard gc_guard;
    sp->set_call_back(
            "FSFileCacheStorage::load_cache_info_into_memory_from_db:after_snapshot",
            [&](auto&&) {
                std::unique_lock lk(gate_mtx);
                loader_paused = true;
                gate_cv.notify_all();
                gate_cv.wait(lk, [&]() { return loader_release; });
            },
            &loader_guard);
    sp->set_call_back(
            "FSFileCacheStorage::remove",
            [&](auto&& args) {
                const auto* key = try_any_cast<const io::FileCacheKey*>(args[0]);
                if (key == nullptr || key->hash != hash_p) {
                    return;
                }
                std::unique_lock lk(gate_mtx);
                gc_paused = true;
                gate_cv.notify_all();
                gate_cv.wait(lk, [&]() { return gc_release; });
            },
            &gc_guard);
    sp->enable_processing();

    std::unique_ptr<io::BlockFileCache> cache;
    Defer cleanup {[&] {
        {
            std::lock_guard lk(gate_mtx);
            loader_release = true;
            gc_release = true;
        }
        gate_cv.notify_all();
        cache.reset();
        sp->disable_processing();
        sp->clear_all_call_backs();
    }};

    cache = std::make_unique<io::BlockFileCache>(my_cache_path, settings);
    ASSERT_TRUE(cache->initialize());
    // Do NOT call wait_until_cache_ready(*cache); wait only until the snapshot gate is reached.
    {
        std::unique_lock lk(gate_mtx);
        ASSERT_TRUE(gate_cv.wait_for(lk, std::chrono::seconds(5), [&]() { return loader_paused; }));
    }
    ASSERT_FALSE(cache->get_async_open_success());
    ASSERT_TRUE(cache->dump_structure(hash_p).empty());
    ASSERT_TRUE(cache->dump_structure(hash_reseed).empty());
    ASSERT_TRUE(cache->dump_structure(hash_healthy).empty());

    // Step 3: Plain peer read lazily restores hash_p and holds a plain FileBlockSPtr pin.
    io::FileBlockSPtr peer_pin;
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache->get_or_set(hash_p, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        peer_pin = holder.file_blocks.front();
        ASSERT_EQ(peer_pin->state(), io::FileBlock::State::DOWNLOADED);
        std::string buf(block_size, '\0');
        ASSERT_TRUE(peer_pin->read(Slice(buf.data(), buf.size()), 0).ok());
        ASSERT_EQ(buf, std::string(block_size, 'O'));
    }

    // Default async clear marks the pinned block deleting until its pin is released.
    cache->clear_file_cache_async();
    EXPECT_TRUE(cache->is_block_deleting(peer_pin));

    // Peer releases its pin; GC retires hash_p and pauses BEFORE unlinking disk file & metadata.
    peer_pin.reset();
    {
        std::unique_lock lk(gate_mtx);
        ASSERT_TRUE(gate_cv.wait_for(lk, std::chrono::seconds(5), [&]() { return gc_paused; }));
    }
    ASSERT_FALSE(cache->get_async_open_success());
    EXPECT_TRUE(cache->dump_structure(hash_p).empty());

    // Step 4: Lookup/admission runs while !_async_open_done and the older queued unlink is still
    // pending. Lazy restore MUST NOT resurrect hash_p as DOWNLOADED, and admission MUST degrade
    // to SKIP_CACHE so a refill cannot finalize to the same v3 path before the old unlink runs.
    const int64_t async_remove_count_before = cache->_storage_async_remove_latency_us->count();
    EXPECT_TRUE(cache->has_pending_async_remove(hash_p, 0));
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache->get_or_set(hash_p, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        auto& fb = holder.file_blocks.front();
        EXPECT_EQ(fb->state(), io::FileBlock::State::SKIP_CACHE);
    }
    EXPECT_TRUE(cache->dump_structure(hash_p).empty());

    // Release old unlink and wait until background GC completes _storage->remove(key).
    {
        std::lock_guard lk(gate_mtx);
        gc_release = true;
    }
    gate_cv.notify_all();
    const auto gc_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (cache->_storage_async_remove_latency_us->count() <= async_remove_count_before &&
           std::chrono::steady_clock::now() < gc_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_GT(cache->_storage_async_remove_latency_us->count(), async_remove_count_before);
    EXPECT_FALSE(cache->has_pending_async_remove(hash_p, 0));
    EXPECT_TRUE(cache->dump_structure(hash_p).empty());

    // Step 5: While STILL !_async_open_done, lazy-load, synchronously remove, and immediately
    // re-seed hash_reseed with new content 'R' so we also verify the stale DB snapshot will not
    // overwrite or resurrect it.
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        {
            auto old_holder = cache->get_or_set(hash_reseed, 0, block_size, ctx);
            ASSERT_EQ(old_holder.file_blocks.size(), 1);
            ASSERT_EQ(old_holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
        }
        cache->remove_if_cached(hash_reseed);
        ASSERT_TRUE(cache->dump_structure(hash_reseed).empty());

        auto new_holder = cache->get_or_set(hash_reseed, 0, block_size, ctx);
        ASSERT_EQ(new_holder.file_blocks.size(), 1);
        auto& fb = new_holder.file_blocks.front();
        ASSERT_EQ(fb->state(), io::FileBlock::State::EMPTY);
        ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
        std::string reseed_payload(block_size, 'R');
        ASSERT_TRUE(fb->append(Slice(reseed_payload.data(), reseed_payload.size())).ok());
        ASSERT_TRUE(fb->finalize().ok());
    }

    // Verify tombstones were recorded during IN_PROGRESS before releasing the loader.
    const size_t empty_tombstone_buckets =
            std::unordered_set<io::AccessKeyAndOffset, io::KeyAndOffsetHash>().bucket_count();
    {
        std::lock_guard lock(cache->_mutex);
        ASSERT_GE(cache->_removed_during_async_open.size(), 2);
    }

    // Step 6: Release the background DB loader whose snapshot predates both removals and wait for
    // async open to finish.
    {
        std::lock_guard lk(gate_mtx);
        loader_release = true;
    }
    gate_cv.notify_all();
    wait_until_cache_ready(*cache);

    {
        std::lock_guard lock(cache->_mutex);
        EXPECT_TRUE(cache->_removed_during_async_open.empty());
        EXPECT_LE(cache->_removed_during_async_open.bucket_count(), empty_tombstone_buckets);
    }

    // Pre-unlink snapshot MUST NOT have resurrected hash_p as a zombie DOWNLOADED cell.
    EXPECT_TRUE(cache->dump_structure(hash_p).empty());

    // Non-overwrite seed retry now allocates EMPTY, writes 'N', and reads back 'N' from disk.
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache->get_or_set(hash_p, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        auto& fb = holder.file_blocks.front();
        ASSERT_EQ(fb->state(), io::FileBlock::State::EMPTY);
        ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
        std::string new_payload(block_size, 'N');
        ASSERT_TRUE(fb->append(Slice(new_payload.data(), new_payload.size())).ok());
        ASSERT_TRUE(fb->finalize().ok());
    }
    auto verify_read = [&](const io::UInt128Wrapper& h, char expected) {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache->get_or_set(h, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        ASSERT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
        std::string buf(block_size, '\0');
        ASSERT_TRUE(holder.file_blocks.front()->read(Slice(buf.data(), buf.size()), 0).ok());
        EXPECT_EQ(buf, std::string(block_size, expected));
    };
    verify_read(hash_p, 'N');
    verify_read(hash_reseed, 'R');
    verify_read(hash_healthy, 'H');

    // Step 7: Also verify after async open SUCCEEDED that an in-flight async unlink still fences
    // refill via SKIP_CACHE until GC completes, after which refill succeeds and survives.
    {
        std::lock_guard lk(gate_mtx);
        gc_paused = false;
        gc_release = false;
    }
    const int64_t post_open_remove_count = cache->_storage_async_remove_latency_us->count();
    cache->remove_if_cached_async(hash_p);
    {
        std::unique_lock lk(gate_mtx);
        ASSERT_TRUE(gate_cv.wait_for(lk, std::chrono::seconds(5), [&]() { return gc_paused; }));
    }
    EXPECT_TRUE(cache->has_pending_async_remove(hash_p, 0));
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache->get_or_set(hash_p, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        EXPECT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::SKIP_CACHE);
    }
    {
        std::lock_guard lk(gate_mtx);
        gc_release = true;
    }
    gate_cv.notify_all();
    const auto post_open_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (cache->_storage_async_remove_latency_us->count() <= post_open_remove_count &&
           std::chrono::steady_clock::now() < post_open_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_GT(cache->_storage_async_remove_latency_us->count(), post_open_remove_count);
    EXPECT_FALSE(cache->has_pending_async_remove(hash_p, 0));
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache->get_or_set(hash_p, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        auto& fb = holder.file_blocks.front();
        ASSERT_EQ(fb->state(), io::FileBlock::State::EMPTY);
        ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
        std::string payload(block_size, 'P');
        ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
        ASSERT_TRUE(fb->finalize().ok());
    }
    verify_read(hash_p, 'P');
}

TEST_F(BlockFileCacheTest, async_open_failure_closes_restore_epoch_and_bounds_tombstones) {
    // When the background async-open loader terminates with an IO error (e.g. unreadable version
    // file with ignore_file_cache_dir_upgrade_failure=false), the cache must transition to a
    // terminal FAILED state that:
    // 1. Keeps get_async_open_success() == false and sets is_async_open_failed() == true.
    // 2. Releases _removed_during_async_open and stops collecting tombstones on subsequent
    //    write/finalize/remove churn (preventing unbounded memory growth).
    // 3. Preserves lazy recovery for intact on-disk blocks (so they remain readable and evictable
    //    under disk pressure) while preventing resurrection of removed blocks via pending-remove
    //    fencing and on-disk file existence checks.
    std::string my_cache_path = cache_base_path + "_async_open_failure";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);
    Defer remove_dir {[&] {
        if (fs::exists(my_cache_path)) {
            fs::remove_all(my_cache_path);
        }
    }};

    constexpr size_t block_size = 64;
    constexpr int64_t tablet_id = 1001;
    io::FileCacheSettings settings;
    settings.query_queue_size = 4096;
    settings.query_queue_elements = 64;
    settings.index_queue_size = 4096;
    settings.index_queue_elements = 64;
    settings.disposable_queue_size = 4096;
    settings.disposable_queue_elements = 64;
    settings.ttl_queue_size = 4096;
    settings.ttl_queue_elements = 64;
    settings.capacity = 4096;
    settings.max_file_block_size = block_size;
    settings.max_query_cache_size = 4096;

    int64_t origin_interval = config::file_cache_background_gc_interval_ms;
    int64_t origin_qps = config::file_cache_remove_block_qps_limit;
    int64_t origin_lru_dump = config::file_cache_background_lru_dump_tail_record_num;
    bool origin_ignore_upgrade = config::ignore_file_cache_dir_upgrade_failure;
    bool origin_evict_in_advance = config::enable_evict_file_cache_in_advance;
    int32_t origin_enter_limit = config::file_cache_enter_disk_resource_limit_mode_percent;
    int32_t origin_exit_limit = config::file_cache_exit_disk_resource_limit_mode_percent;
    config::file_cache_background_gc_interval_ms = 20;
    config::file_cache_remove_block_qps_limit = 1000;
    config::file_cache_background_lru_dump_tail_record_num = 0;
    config::ignore_file_cache_dir_upgrade_failure = false;
    config::enable_evict_file_cache_in_advance = false;
    config::file_cache_enter_disk_resource_limit_mode_percent = 85;
    config::file_cache_exit_disk_resource_limit_mode_percent = 80;
    Defer restore_cfg {[&] {
        config::file_cache_background_gc_interval_ms = origin_interval;
        config::file_cache_remove_block_qps_limit = origin_qps;
        config::file_cache_background_lru_dump_tail_record_num = origin_lru_dump;
        config::ignore_file_cache_dir_upgrade_failure = origin_ignore_upgrade;
        config::enable_evict_file_cache_in_advance = origin_evict_in_advance;
        config::file_cache_enter_disk_resource_limit_mode_percent = origin_enter_limit;
        config::file_cache_exit_disk_resource_limit_mode_percent = origin_exit_limit;
    }};

    const auto hash_persisted = io::BlockFileCache::hash("async_open_fail_persisted");
    const auto hash_removed_pre_fail = io::BlockFileCache::hash("async_open_fail_removed_pre");
    const auto hash_eisdir_persisted = io::BlockFileCache::hash("async_open_fail_eisdir_persisted");
    const auto hash_v2_ttl = io::BlockFileCache::hash("async_open_fail_legacy_v2_ttl");
    const uint64_t legacy_ttl_expiration = static_cast<uint64_t>(std::time(nullptr)) + 3600;
    const size_t empty_tombstone_buckets =
            std::unordered_set<io::AccessKeyAndOffset, io::KeyAndOffsetHash>().bucket_count();

    // Step 1: Persist valid NORMAL blocks and a TTL block, then relocate the TTL block's backing
    // file to a legacy v2 `0_ttl` path to verify legacy v2 recovery and removal on FAILED.
    std::string v2_ttl_file_path;
    {
        io::BlockFileCache initial_cache(my_cache_path, settings);
        ASSERT_TRUE(initial_cache.initialize());
        wait_until_cache_ready(initial_cache);

        auto seed = [&](const io::UInt128Wrapper& h, char fill, io::FileCacheType type,
                        uint64_t expiration_time) {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = type;
            ctx.expiration_time = expiration_time;
            ctx.tablet_id = tablet_id;
            auto holder = initial_cache.get_or_set(h, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            auto& fb = holder.file_blocks.front();
            ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
            std::string payload(block_size, fill);
            ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
            ASSERT_TRUE(fb->finalize().ok());
        };
        seed(hash_persisted, 'O', io::FileCacheType::NORMAL, 0);
        seed(hash_removed_pre_fail, 'X', io::FileCacheType::NORMAL, 0);
        seed(hash_eisdir_persisted, 'E', io::FileCacheType::NORMAL, 0);
        seed(hash_v2_ttl, 'V', io::FileCacheType::TTL, legacy_ttl_expiration);

        auto* fs_storage = static_cast<io::FSFileCacheStorage*>(initial_cache._storage.get());
        const std::string v3_ttl_dir = fs_storage->get_path_in_local_cache_v3(hash_v2_ttl);
        const std::string v3_ttl_file = fs_storage->get_path_in_local_cache_v3(v3_ttl_dir, 0);
        const std::string v2_ttl_dir =
                fs_storage->get_path_in_local_cache_v2(hash_v2_ttl, legacy_ttl_expiration);
        v2_ttl_file_path = (fs::path(v2_ttl_dir) / "0_ttl").string();
        fs::create_directories(v2_ttl_dir);
        fs::rename(v3_ttl_file, v2_ttl_file_path);
        fs::remove_all(v3_ttl_dir);
    }
    ASSERT_TRUE(fs::exists(v2_ttl_file_path));

    // Step 2: Pause the real background loader in IN_PROGRESS, accumulate tombstones (and grow
    // bucket storage), then fail the loader so FAILED must release the non-empty tombstone set.
    {
        std::mutex gate_mtx;
        std::condition_variable gate_cv;
        bool loader_paused = false;
        bool loader_release = false;
        bool monitor_paused = false;
        bool monitor_release = false;
        std::atomic<bool> pause_db_worker {false};
        bool db_worker_paused = false;
        bool db_worker_release = false;
        std::atomic<int> injected_disk_usage_pct {10};

        auto* sp = SyncPoint::get_instance();
        SyncPoint::CallbackGuard loader_guard;
        SyncPoint::CallbackGuard monitor_guard;
        SyncPoint::CallbackGuard disk_usage_guard;
        SyncPoint::CallbackGuard db_worker_guard;
        sp->set_call_back(
                "BlockFileCache::TmpFile1",
                [&](auto&&) {
                    {
                        std::unique_lock lk(gate_mtx);
                        loader_paused = true;
                        gate_cv.notify_all();
                        gate_cv.wait(lk, [&]() { return loader_release; });
                    }
                    throw doris::Exception(Status::IOError("injected loader failure"));
                },
                &loader_guard);
        sp->set_call_back(
                "BlockFileCache::set_sleep_time",
                [&](auto&&) {
                    std::unique_lock lk(gate_mtx);
                    monitor_paused = true;
                    gate_cv.notify_all();
                    gate_cv.wait(lk, [&]() { return monitor_release; });
                },
                &monitor_guard);
        sp->set_call_back(
                "BlockFileCache::disk_used_percentage:1",
                [&](auto&& values) {
                    auto* percent = try_any_cast<std::pair<int, int>*>(values.back());
                    const int pct = injected_disk_usage_pct.load(std::memory_order_acquire);
                    *percent = {pct, pct};
                },
                &disk_usage_guard);
        sp->set_call_back(
                "CacheBlockMetaStore::async_write_worker:before_dequeue",
                [&](auto&&) {
                    if (!pause_db_worker.load(std::memory_order_acquire)) {
                        return;
                    }
                    std::unique_lock lk(gate_mtx);
                    db_worker_paused = true;
                    gate_cv.notify_all();
                    gate_cv.wait(lk, [&]() { return db_worker_release; });
                },
                &db_worker_guard);
        sp->enable_processing();

        std::unique_ptr<io::BlockFileCache> cache;
        Defer cleanup {[&] {
            pause_db_worker.store(false, std::memory_order_release);
            {
                std::lock_guard lk(gate_mtx);
                loader_release = true;
                monitor_release = true;
                db_worker_release = true;
            }
            gate_cv.notify_all();
            cache.reset();
            sp->disable_processing();
            sp->clear_all_call_backs();
        }};

        cache = std::make_unique<io::BlockFileCache>(my_cache_path, settings);
        ASSERT_TRUE(cache->initialize());
        {
            std::unique_lock lk(gate_mtx);
            ASSERT_TRUE(gate_cv.wait_for(lk, std::chrono::seconds(5),
                                         [&]() { return loader_paused && monitor_paused; }));
        }
        ASSERT_FALSE(cache->get_async_open_success());
        ASSERT_FALSE(cache->is_async_open_failed());

        // Lazily load and remove a pre-existing persisted block while IN_PROGRESS, and accumulate
        // tombstones to grow hash-table bucket storage before FAILED releases them.
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = cache->get_or_set(hash_removed_pre_fail, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            ASSERT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
        }
        // Pause the metadata DB worker before removing hash_removed_pre_fail so its stale
        // RocksDB row stays visible across the FAILED transition and retry lookup.
        pause_db_worker.store(true, std::memory_order_release);
        {
            std::unique_lock lk(gate_mtx);
            ASSERT_TRUE(gate_cv.wait_for(lk, std::chrono::seconds(5),
                                         [&]() { return db_worker_paused; }));
        }
        auto* fs_storage = static_cast<io::FSFileCacheStorage*>(cache->_storage.get());
        const std::string removed_v3_file = fs_storage->get_path_in_local_cache_v3(
                fs_storage->get_path_in_local_cache_v3(hash_removed_pre_fail), 0);
        ASSERT_TRUE(fs::exists(removed_v3_file));
        cache->remove_if_cached(hash_removed_pre_fail);
        ASSERT_TRUE(cache->dump_structure(hash_removed_pre_fail).empty());
        ASSERT_FALSE(fs::exists(removed_v3_file));
        ASSERT_TRUE(fs_storage->get_meta_store()
                            ->get(io::BlockMetaKey(tablet_id, hash_removed_pre_fail, 0))
                            .has_value());

        for (int i = 0; i < 16; ++i) {
            const auto h =
                    io::BlockFileCache::hash("async_open_pre_fail_tombstone_" + std::to_string(i));
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            {
                auto holder = cache->get_or_set(h, 0, block_size, ctx);
                ASSERT_EQ(holder.file_blocks.size(), 1);
                auto& fb = holder.file_blocks.front();
                ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
                std::string payload(block_size, static_cast<char>('a' + (i % 26)));
                ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
                ASSERT_TRUE(fb->finalize().ok());
            }
            cache->remove_if_cached(h);
        }
        {
            std::lock_guard lock(cache->_mutex);
            ASSERT_EQ(cache->_removed_during_async_open.size(), 17);
            ASSERT_GT(cache->_removed_during_async_open.bucket_count(), empty_tombstone_buckets);
        }

        // Release loader to throw and transition to FAILED.
        {
            std::lock_guard lk(gate_mtx);
            loader_release = true;
        }
        gate_cv.notify_all();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!cache->is_async_open_failed() && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_TRUE(cache->is_async_open_failed());
        EXPECT_FALSE(cache->get_async_open_success());

        // Pre-existing tombstones AND their hash-table buckets must be released on FAILED.
        {
            std::lock_guard lock(cache->_mutex);
            EXPECT_TRUE(cache->_removed_during_async_open.empty());
            EXPECT_LE(cache->_removed_during_async_open.bucket_count(), empty_tombstone_buckets);
        }

        // Removed block MUST NOT be resurrected after FAILED even though tombstones were cleared
        // AND its stale RocksDB row is still visible (DB worker is still paused).
        ASSERT_TRUE(fs_storage->get_meta_store()
                            ->get(io::BlockMetaKey(tablet_id, hash_removed_pre_fail, 0))
                            .has_value());
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = cache->get_or_set(hash_removed_pre_fail, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            EXPECT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::EMPTY);
        }
        EXPECT_TRUE(cache->dump_structure(hash_removed_pre_fail).empty());

        // Release DB worker now that the FAILED filesystem-existence guard has been exercised
        // against the live stale RocksDB row.
        pause_db_worker.store(false, std::memory_order_release);
        {
            std::lock_guard lk(gate_mtx);
            db_worker_release = true;
        }
        gate_cv.notify_all();

        // Intact persisted block MUST still be recoverable on FAILED and rejoin eviction queues.
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = cache->get_or_set(hash_persisted, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            ASSERT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
            std::string buf(block_size, '\0');
            ASSERT_TRUE(holder.file_blocks.front()->read(Slice(buf.data(), buf.size()), 0).ok());
            EXPECT_EQ(buf, std::string(block_size, 'O'));
        }
        EXPECT_FALSE(cache->dump_structure(hash_persisted).empty());

        // Under disk pressure after FAILED, drive _disk_resource_limit_mode deterministically via
        // disk_used_percentage while the background monitor is paused, then verify recovered
        // persisted blocks are evicted to make room for new reservations and are not resurrected.
        injected_disk_usage_pct.store(95, std::memory_order_release);
        cache->check_disk_resource_limit();
        ASSERT_TRUE(cache->_disk_resource_limit_mode.load());
        {
            const auto hash_pressure = io::BlockFileCache::hash("async_open_fail_pressure_new");
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = cache->get_or_set(hash_pressure, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            EXPECT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::EMPTY);
        }
        EXPECT_TRUE(cache->dump_structure(hash_persisted).empty());
        injected_disk_usage_pct.store(10, std::memory_order_release);
        cache->check_disk_resource_limit();
        ASSERT_FALSE(cache->_disk_resource_limit_mode.load());
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = cache->get_or_set(hash_persisted, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            EXPECT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::EMPTY);
        }

        // Subsequent write/finalize/remove churn (sync and async) must not add new tombstones.
        for (int i = 0; i < 16; ++i) {
            const auto h = io::BlockFileCache::hash("async_open_fail_churn_" + std::to_string(i));
            {
                io::ReadStatistics stats;
                io::CacheContext ctx;
                ctx.stats = &stats;
                ctx.cache_type = io::FileCacheType::NORMAL;
                ctx.tablet_id = tablet_id;
                auto holder = cache->get_or_set(h, 0, block_size, ctx);
                ASSERT_EQ(holder.file_blocks.size(), 1);
                auto& fb = holder.file_blocks.front();
                ASSERT_EQ(fb->state(), io::FileBlock::State::EMPTY);
                ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
                std::string payload(block_size, static_cast<char>('A' + (i % 26)));
                ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
                ASSERT_TRUE(fb->finalize().ok());
            }
            if ((i % 2) == 0) {
                cache->remove_if_cached(h);
            } else {
                cache->remove_if_cached_async(h);
            }
            EXPECT_TRUE(cache->dump_structure(h).empty());
        }
        {
            std::lock_guard lock(cache->_mutex);
            EXPECT_TRUE(cache->_removed_during_async_open.empty());
            EXPECT_LE(cache->_removed_during_async_open.bucket_count(), empty_tombstone_buckets);
        }
    }

    // Step 3: Also verify real read_file_cache_version() EISDIR failure (no SyncPoint) transitions
    // to FAILED, preserves lazy recovery for intact on-disk blocks, does not resurrect removed
    // blocks, and keeps tombstones empty.
    fs::path version_path = fs::path(my_cache_path) / "version";
    if (fs::exists(version_path)) {
        fs::remove_all(version_path);
    }
    fs::create_directory(version_path);

    {
        std::mutex eisdir_gate_mtx;
        std::condition_variable eisdir_gate_cv;
        std::atomic<bool> pause_eisdir_db {false};
        bool eisdir_db_paused = false;
        bool eisdir_db_release = false;

        auto* sp = SyncPoint::get_instance();
        SyncPoint::CallbackGuard eisdir_db_guard;
        sp->set_call_back(
                "CacheBlockMetaStore::async_write_worker:before_dequeue",
                [&](auto&&) {
                    if (!pause_eisdir_db.load(std::memory_order_acquire)) {
                        return;
                    }
                    std::unique_lock lk(eisdir_gate_mtx);
                    eisdir_db_paused = true;
                    eisdir_gate_cv.notify_all();
                    eisdir_gate_cv.wait(lk, [&]() { return eisdir_db_release; });
                },
                &eisdir_db_guard);
        sp->enable_processing();

        std::unique_ptr<io::BlockFileCache> eisdir_cache;
        Defer eisdir_cleanup {[&] {
            pause_eisdir_db.store(false, std::memory_order_release);
            {
                std::lock_guard lk(eisdir_gate_mtx);
                eisdir_db_release = true;
            }
            eisdir_gate_cv.notify_all();
            eisdir_cache.reset();
            sp->disable_processing();
            sp->clear_all_call_backs();
        }};

        eisdir_cache = std::make_unique<io::BlockFileCache>(my_cache_path, settings);
        ASSERT_TRUE(eisdir_cache->initialize());

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!eisdir_cache->is_async_open_failed() &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_TRUE(eisdir_cache->is_async_open_failed());
        EXPECT_FALSE(eisdir_cache->get_async_open_success());

        // Intact v3 persisted block is recovered as DOWNLOADED and readable.
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = eisdir_cache->get_or_set(hash_eisdir_persisted, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            ASSERT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
            std::string buf(block_size, '\0');
            ASSERT_TRUE(holder.file_blocks.front()->read(Slice(buf.data(), buf.size()), 0).ok());
            EXPECT_EQ(buf, std::string(block_size, 'E'));
        }
        // Intact legacy v2 `0_ttl` block is also recovered as DOWNLOADED and readable on FAILED.
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::TTL;
            ctx.expiration_time = legacy_ttl_expiration;
            ctx.tablet_id = tablet_id;
            auto holder = eisdir_cache->get_or_set(hash_v2_ttl, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            ASSERT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
            std::string buf(block_size, '\0');
            ASSERT_TRUE(holder.file_blocks.front()->read(Slice(buf.data(), buf.size()), 0).ok());
            EXPECT_EQ(buf, std::string(block_size, 'V'));
        }

        // Pause DB worker and remove both blocks in FAILED mode: both files (including legacy
        // `0_ttl`) are unlinked synchronously while stale RocksDB rows remain visible, tombstones
        // stay empty, and neither block resurrects on retry.
        pause_eisdir_db.store(true, std::memory_order_release);
        {
            std::unique_lock lk(eisdir_gate_mtx);
            ASSERT_TRUE(eisdir_gate_cv.wait_for(lk, std::chrono::seconds(5),
                                                [&]() { return eisdir_db_paused; }));
        }
        auto* eisdir_fs = static_cast<io::FSFileCacheStorage*>(eisdir_cache->_storage.get());
        eisdir_cache->remove_if_cached(hash_eisdir_persisted);
        eisdir_cache->remove_if_cached(hash_v2_ttl);
        EXPECT_TRUE(eisdir_cache->dump_structure(hash_eisdir_persisted).empty());
        EXPECT_TRUE(eisdir_cache->dump_structure(hash_v2_ttl).empty());
        EXPECT_FALSE(fs::exists(v2_ttl_file_path));
        ASSERT_TRUE(eisdir_fs->get_meta_store()
                            ->get(io::BlockMetaKey(tablet_id, hash_v2_ttl, 0))
                            .has_value());
        {
            std::lock_guard lock(eisdir_cache->_mutex);
            EXPECT_TRUE(eisdir_cache->_removed_during_async_open.empty());
            EXPECT_LE(eisdir_cache->_removed_during_async_open.bucket_count(),
                      empty_tombstone_buckets);
        }
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = eisdir_cache->get_or_set(hash_eisdir_persisted, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            EXPECT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::EMPTY);
        }
        {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::TTL;
            ctx.expiration_time = legacy_ttl_expiration;
            ctx.tablet_id = tablet_id;
            auto holder = eisdir_cache->get_or_set(hash_v2_ttl, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            EXPECT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::EMPTY);
        }
        EXPECT_TRUE(eisdir_cache->dump_structure(hash_eisdir_persisted).empty());
        EXPECT_TRUE(eisdir_cache->dump_structure(hash_v2_ttl).empty());
    }
}

TEST_F(BlockFileCacheTest, async_remove_and_refill_preserves_metadata_ordering_across_reopen) {
    // Regression test for cross-producer metadata ordering in CacheBlockMetaStore:
    // While the metadata DB worker is paused, background GC (Producer A) unlinks an old block and
    // enqueues metadata DELETE, then a refill thread (Producer B) refills the same key with new
    // payload and enqueues metadata PUT plus a burst of additional PUTs. Draining the queue and
    // reopening the cache must restore the refilled block from RocksDB metadata with the new data.
    std::string my_cache_path = cache_base_path + "_meta_ordering";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);
    Defer remove_dir {[&] {
        if (fs::exists(my_cache_path)) {
            fs::remove_all(my_cache_path);
        }
    }};

    constexpr size_t block_size = 64;
    constexpr int64_t tablet_id = 2002;
    io::FileCacheSettings settings;
    settings.query_queue_size = 8192;
    settings.query_queue_elements = 128;
    settings.index_queue_size = 8192;
    settings.index_queue_elements = 128;
    settings.disposable_queue_size = 8192;
    settings.disposable_queue_elements = 128;
    settings.capacity = 8192;
    settings.max_file_block_size = block_size;
    settings.max_query_cache_size = 8192;

    int64_t origin_interval = config::file_cache_background_gc_interval_ms;
    int64_t origin_qps = config::file_cache_remove_block_qps_limit;
    int64_t origin_lru_dump = config::file_cache_background_lru_dump_tail_record_num;
    config::file_cache_background_gc_interval_ms = 20;
    config::file_cache_remove_block_qps_limit = 1000;
    config::file_cache_background_lru_dump_tail_record_num = 0;
    Defer restore_cfg {[&] {
        config::file_cache_background_gc_interval_ms = origin_interval;
        config::file_cache_remove_block_qps_limit = origin_qps;
        config::file_cache_background_lru_dump_tail_record_num = origin_lru_dump;
    }};

    const auto hash_target = io::BlockFileCache::hash("meta_order_target");

    // Step 1: Persist initial block 'O' and shut down cleanly so its metadata PUT is committed
    // in RocksDB before the test instance opens (the test instance's queue will therefore contain
    // only the async DELETE and refill PUTs, never a trailing initial PUT).
    {
        io::BlockFileCache initial_cache(my_cache_path, settings);
        ASSERT_TRUE(initial_cache.initialize());
        wait_until_cache_ready(initial_cache);

        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = initial_cache.get_or_set(hash_target, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        auto& fb = holder.file_blocks.front();
        ASSERT_EQ(fb->state(), io::FileBlock::State::EMPTY);
        ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
        std::string payload(block_size, 'O');
        ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
        ASSERT_TRUE(fb->finalize().ok());
    }

    // Step 2: Reopen, confirm 'O' was restored from RocksDB, then pause the DB worker before
    // cross-producer DELETE (GC) and PUT (refill) enqueue into CacheBlockMetaStore.
    {
        std::mutex gate_mtx;
        std::condition_variable gate_cv;
        std::atomic<bool> pause_db_worker {false};
        bool db_worker_paused = false;
        bool db_worker_release = false;

        auto* sp = SyncPoint::get_instance();
        SyncPoint::CallbackGuard db_worker_guard;
        sp->set_call_back(
                "CacheBlockMetaStore::async_write_worker:before_dequeue",
                [&](auto&&) {
                    if (!pause_db_worker.load(std::memory_order_acquire)) {
                        return;
                    }
                    std::unique_lock lk(gate_mtx);
                    db_worker_paused = true;
                    gate_cv.notify_all();
                    gate_cv.wait(lk, [&]() { return db_worker_release; });
                },
                &db_worker_guard);
        sp->enable_processing();

        std::unique_ptr<io::BlockFileCache> cache;
        Defer cleanup {[&] {
            pause_db_worker.store(false, std::memory_order_release);
            {
                std::lock_guard lk(gate_mtx);
                db_worker_release = true;
            }
            gate_cv.notify_all();
            cache.reset();
            sp->disable_processing();
            sp->clear_all_call_backs();
        }};

        cache = std::make_unique<io::BlockFileCache>(my_cache_path, settings);
        ASSERT_TRUE(cache->initialize());
        wait_until_cache_ready(*cache);
        ASSERT_FALSE(cache->dump_structure(hash_target).empty());

        auto write_block = [&](const io::UInt128Wrapper& h, char fill) {
            io::ReadStatistics stats;
            io::CacheContext ctx;
            ctx.stats = &stats;
            ctx.cache_type = io::FileCacheType::NORMAL;
            ctx.tablet_id = tablet_id;
            auto holder = cache->get_or_set(h, 0, block_size, ctx);
            ASSERT_EQ(holder.file_blocks.size(), 1);
            auto& fb = holder.file_blocks.front();
            ASSERT_EQ(fb->state(), io::FileBlock::State::EMPTY);
            ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
            std::string payload(block_size, fill);
            ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
            ASSERT_TRUE(fb->finalize().ok());
        };

        pause_db_worker.store(true, std::memory_order_release);
        {
            std::unique_lock lk(gate_mtx);
            ASSERT_TRUE(gate_cv.wait_for(lk, std::chrono::seconds(5),
                                         [&]() { return db_worker_paused; }));
        }

        // Producer A (background GC thread): unlink 'O' and enqueue metadata DELETE.
        const int64_t remove_count_before = cache->_storage_async_remove_latency_us->count();
        cache->remove_if_cached_async(hash_target);
        const auto gc_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (cache->_storage_async_remove_latency_us->count() <= remove_count_before &&
               std::chrono::steady_clock::now() < gc_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_GT(cache->_storage_async_remove_latency_us->count(), remove_count_before);
        ASSERT_FALSE(cache->has_pending_async_remove(hash_target, 0));

        // Producer B (separate refill thread): refill hash_target with 'N' and enqueue a burst
        // of extra PUTs to maximize backlog skew between Producer A and Producer B.
        std::thread refill_thread([&] {
            write_block(hash_target, 'N');
            for (int i = 0; i < 32; ++i) {
                const auto extra =
                        io::BlockFileCache::hash("meta_order_extra_" + std::to_string(i));
                write_block(extra, static_cast<char>('a' + (i % 26)));
            }
        });
        refill_thread.join();

        // Release DB worker; cache teardown drains every queued metadata op in FIFO order.
        pause_db_worker.store(false, std::memory_order_release);
        {
            std::lock_guard lk(gate_mtx);
            db_worker_release = true;
        }
        gate_cv.notify_all();
    }

    // Reopen from disk: v3 startup restores from RocksDB metadata; hash_target must be present
    // as DOWNLOADED and return the refilled 'N' payload.
    io::BlockFileCache reopened_cache(my_cache_path, settings);
    ASSERT_TRUE(reopened_cache.initialize());
    wait_until_cache_ready(reopened_cache);
    EXPECT_FALSE(reopened_cache.dump_structure(hash_target).empty());
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = reopened_cache.get_or_set(hash_target, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        ASSERT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
        std::string buf(block_size, '\0');
        ASSERT_TRUE(holder.file_blocks.front()->read(Slice(buf.data(), buf.size()), 0).ok());
        EXPECT_EQ(buf, std::string(block_size, 'N'));
    }
}

TEST_F(BlockFileCacheTest, low_positive_gc_qps_still_drains_pending_async_remove_fence) {
    // Regression test: when qps_limit * interval_ms < 1000 (e.g. qps=5, interval=20ms => 100
    // milli-ops per tick), run_background_gc() must carry fractional budget across ticks so
    // _recycle_keys still drains, _pending_async_removes clears, and refills do not stay stuck on
    // SKIP_CACHE forever.
    std::string my_cache_path = cache_base_path + "_low_qps_gc_drain";
    if (fs::exists(my_cache_path)) {
        fs::remove_all(my_cache_path);
    }
    fs::create_directories(my_cache_path);
    Defer remove_dir {[&] {
        if (fs::exists(my_cache_path)) {
            fs::remove_all(my_cache_path);
        }
    }};

    constexpr size_t block_size = 64;
    constexpr int64_t tablet_id = 2003;
    io::FileCacheSettings settings;
    settings.query_queue_size = 4096;
    settings.query_queue_elements = 64;
    settings.index_queue_size = 4096;
    settings.index_queue_elements = 64;
    settings.disposable_queue_size = 4096;
    settings.disposable_queue_elements = 64;
    settings.capacity = 4096;
    settings.max_file_block_size = block_size;
    settings.max_query_cache_size = 4096;

    int64_t origin_interval = config::file_cache_background_gc_interval_ms;
    int64_t origin_qps = config::file_cache_remove_block_qps_limit;
    int64_t origin_lru_dump = config::file_cache_background_lru_dump_tail_record_num;
    config::file_cache_background_gc_interval_ms = 20;
    config::file_cache_remove_block_qps_limit = 5; // 5 * 20 = 100 < 1000 milli-ops/tick
    config::file_cache_background_lru_dump_tail_record_num = 0;
    Defer restore_cfg {[&] {
        config::file_cache_background_gc_interval_ms = origin_interval;
        config::file_cache_remove_block_qps_limit = origin_qps;
        config::file_cache_background_lru_dump_tail_record_num = origin_lru_dump;
    }};

    io::BlockFileCache cache(my_cache_path, settings);
    ASSERT_TRUE(cache.initialize());
    wait_until_cache_ready(cache);

    const auto hash_key = io::BlockFileCache::hash("low_qps_gc_drain_key");
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache.get_or_set(hash_key, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        auto& fb = holder.file_blocks.front();
        ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
        std::string payload(block_size, 'O');
        ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
        ASSERT_TRUE(fb->finalize().ok());
    }

    const int64_t remove_count_before = cache._storage_async_remove_latency_us->count();
    cache.remove_if_cached_async(hash_key);

    // At 5 QPS (200ms/op), fractional budget accumulation must drain within well under 5s.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (cache._storage_async_remove_latency_us->count() <= remove_count_before &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_GT(cache._storage_async_remove_latency_us->count(), remove_count_before);
    EXPECT_FALSE(cache.has_pending_async_remove(hash_key, 0));

    // Refill must now be eligible (EMPTY, not stuck on SKIP_CACHE) and persist 'N'.
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache.get_or_set(hash_key, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        auto& fb = holder.file_blocks.front();
        ASSERT_EQ(fb->state(), io::FileBlock::State::EMPTY);
        ASSERT_EQ(fb->get_or_set_downloader(), io::FileBlock::get_caller_id());
        std::string payload(block_size, 'N');
        ASSERT_TRUE(fb->append(Slice(payload.data(), payload.size())).ok());
        ASSERT_TRUE(fb->finalize().ok());
    }
    {
        io::ReadStatistics stats;
        io::CacheContext ctx;
        ctx.stats = &stats;
        ctx.cache_type = io::FileCacheType::NORMAL;
        ctx.tablet_id = tablet_id;
        auto holder = cache.get_or_set(hash_key, 0, block_size, ctx);
        ASSERT_EQ(holder.file_blocks.size(), 1);
        ASSERT_EQ(holder.file_blocks.front()->state(), io::FileBlock::State::DOWNLOADED);
        std::string buf(block_size, '\0');
        ASSERT_TRUE(holder.file_blocks.front()->read(Slice(buf.data(), buf.size()), 0).ok());
        EXPECT_EQ(buf, std::string(block_size, 'N'));
    }
}

} // namespace doris::io
