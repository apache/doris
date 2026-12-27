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

#include "io/fs/buffered_reader.h"

#include <glog/logging.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <limits.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <memory>
#include <ostream>
#include <thread>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/file_reader_writer_fwd.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "testutil/test_config.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"
#include "util/stopwatch.hpp"
#include "util/threadpool.h"

namespace doris {
using io::FileReader;
class BufferedReaderTest : public testing::Test {
public:
    BufferedReaderTest() = default;

protected:
    void SetUp() override {
        std::unique_ptr<ThreadPool> _pool;
        static_cast<void>(ThreadPoolBuilder("BufferedReaderPrefetchThreadPool")
                                  .set_min_threads(5)
                                  .set_max_threads(10)
                                  .build(&_pool));
        ExecEnv::GetInstance()->_buffered_reader_prefetch_thread_pool = std::move(_pool);
    }
    void TearDown() override {
        ExecEnv::GetInstance()->_buffered_reader_prefetch_thread_pool.reset();
    }
};

class SyncLocalFileReader : public io::FileReader {
public:
    SyncLocalFileReader(io::FileReaderSPtr reader) : _reader(std::move(reader)) {}
    ~SyncLocalFileReader() override = default;

    Status close() override {
        std::unique_lock<std::mutex> lck {_lock};
        return _reader->close();
    }

    const io::Path& path() const override { return _reader->path(); }

    size_t size() const override { return _reader->size(); }

    bool closed() const override { return _reader->closed(); }

    int64_t mtime() const override { return _reader->mtime(); }

private:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        std::unique_lock<std::mutex> lck {_lock};
        return _reader->read_at(offset, result, bytes_read);
    }

    io::FileReaderSPtr _reader;
    std::mutex _lock;
};

class MockOffsetFileReader : public io::FileReader {
public:
    MockOffsetFileReader(size_t size) : _size(size) {};

    ~MockOffsetFileReader() override = default;

    Status close() override {
        _closed = true;
        return Status::OK();
    }

    const io::Path& path() const override { return _path; }

    size_t size() const override { return _size; }

    bool closed() const override { return _closed; }

    int64_t mtime() const override { return 0; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* /*io_ctx*/) override {
        if (offset >= _size) {
            *bytes_read = 0;
            return Status::OK();
        }
        *bytes_read = std::min(_size - offset, result.size);
        for (size_t i = 0; i < *bytes_read; ++i) {
            result.data[i] = (offset + i) % UCHAR_MAX;
        }
        return Status::OK();
    }

private:
    size_t _size;
    bool _closed = false;
    io::Path _path = "/tmp/mock";
};

class BlockingFileReader : public io::FileReader {
public:
    BlockingFileReader(size_t size, CountDownLatch* read_started, CountDownLatch* continue_read,
                       std::atomic<bool>* destroyed)
            : _size(size),
              _read_started(read_started),
              _continue_read(continue_read),
              _destroyed(destroyed) {}

    ~BlockingFileReader() override { _destroyed->store(true); }

    Status close() override {
        _closed = true;
        return Status::OK();
    }

    const io::Path& path() const override { return _path; }

    size_t size() const override { return _size; }

    bool closed() const override { return _closed; }

    int64_t mtime() const override { return 0; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        _read_started->count_down();
        _continue_read->wait();
        if (offset >= _size) {
            *bytes_read = 0;
            return Status::OK();
        }
        *bytes_read = std::min(_size - offset, result.size);
        memset(result.data, 0, *bytes_read);
        io_ctx->file_cache_stats->bytes_read_from_remote += *bytes_read;
        return Status::OK();
    }

private:
    size_t _size;
    CountDownLatch* _read_started;
    CountDownLatch* _continue_read;
    std::atomic<bool>* _destroyed;
    bool _closed = false;
    io::Path _path = "/tmp/blocking";
};

class TestingRangeCacheFileReader : public io::FileReader {
public:
    TestingRangeCacheFileReader(std::shared_ptr<io::FileReader> delegate) : _delegate(delegate) {};

    ~TestingRangeCacheFileReader() override = default;

    Status close() override { return _delegate->close(); }

    const io::Path& path() const override { return _delegate->path(); }

    size_t size() const override { return _delegate->size(); }

    bool closed() const override { return _delegate->closed(); }

    int64_t mtime() const override { return _delegate->mtime(); }

    const io::PrefetchRange& last_read_range() const { return *_last_read_range; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        _last_read_range = std::make_unique<io::PrefetchRange>(offset, offset + result.size);
        return _delegate->read_at_impl(offset, result, bytes_read, io_ctx);
    }

private:
    std::shared_ptr<io::FileReader> _delegate;
    std::unique_ptr<io::PrefetchRange> _last_read_range;
};

TEST_F(BufferedReaderTest, normal_use) {
    // buffered_reader_test_file 950 bytes
    io::FileReaderSPtr local_reader;
    static_cast<void>(io::global_local_filesystem()->open_file(
            "./be/test/io/fs/test_data/buffered_reader/buffered_reader_test_file", &local_reader));
    auto sync_local_reader = std::make_shared<SyncLocalFileReader>(std::move(local_reader));
    io::PrefetchBufferedReader reader(nullptr, std::move(sync_local_reader),
                                      io::PrefetchRange(0, 1024));
    uint8_t buf[1024];
    Slice result {buf, 1024};
    MonotonicStopWatch watch;
    watch.start();
    size_t read_length = 0;
    auto st = reader.read_at(0, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(950, read_length);
    LOG(INFO) << "read bytes " << read_length << " using time " << watch.elapsed_time();
}

TEST_F(BufferedReaderTest, test_validity) {
    // buffered_reader_test_file.txt 45 bytes
    io::FileReaderSPtr local_reader;
    static_cast<void>(io::global_local_filesystem()->open_file(
            "./be/test/io/fs/test_data/buffered_reader/buffered_reader_test_file.txt",
            &local_reader));
    auto sync_local_reader = std::make_shared<SyncLocalFileReader>(std::move(local_reader));
    io::PrefetchBufferedReader reader(nullptr, std::move(sync_local_reader),
                                      io::PrefetchRange(0, 1024));
    Status st;
    uint8_t buf[10];
    Slice result {buf, 10};
    size_t offset = 0;
    size_t read_length = 0;

    st = reader.read_at(offset, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_NE(read_length, 0);
    EXPECT_STREQ("bdfhjlnprt", std::string((char*)buf, read_length).c_str());
    offset += read_length;

    st = reader.read_at(offset, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_NE(read_length, 0);
    EXPECT_STREQ("vxzAbCdEfG", std::string((char*)buf, read_length).c_str());
    offset += read_length;

    st = reader.read_at(offset, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_NE(read_length, 0);
    EXPECT_STREQ("hIj\n\nMnOpQ", std::string((char*)buf, read_length).c_str());
    offset += read_length;

    st = reader.read_at(offset, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_NE(read_length, 0);
    EXPECT_STREQ("rStUvWxYz\n", std::string((char*)buf, read_length).c_str());
    offset += read_length;

    st = reader.read_at(offset, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_NE(read_length, 0);
    EXPECT_STREQ("IjKl", std::string((char*)buf, 4).c_str());
    offset += read_length;

    st = reader.read_at(offset, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(read_length, 0);
}

TEST_F(BufferedReaderTest, test_seek) {
    // buffered_reader_test_file.txt 45 bytes
    io::FileReaderSPtr local_reader;
    static_cast<void>(io::global_local_filesystem()->open_file(
            "./be/test/io/fs/test_data/buffered_reader/buffered_reader_test_file.txt",
            &local_reader));
    auto sync_local_reader = std::make_shared<SyncLocalFileReader>(std::move(local_reader));
    io::PrefetchBufferedReader reader(nullptr, std::move(sync_local_reader),
                                      io::PrefetchRange(0, 1024));

    Status st;
    uint8_t buf[10];
    Slice result {buf, 10};
    size_t read_length = 0;

    // Seek to the end of the file
    EXPECT_TRUE(st.ok());
    st = reader.read_at(45, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(read_length, 0);

    // Seek to the beginning of the file
    st = reader.read_at(0, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_STREQ("bdfhjlnprt", std::string((char*)buf, read_length).c_str());
    EXPECT_EQ(read_length, 10);

    // Seek to a wrong position
    st = reader.read_at(-1, result, &read_length);
    EXPECT_TRUE(st.ok());
    // to test if it would reset the result
    EXPECT_STREQ("bdfhjlnprt", std::string((char*)buf, 10).c_str());
    EXPECT_EQ(read_length, 0);

    // Seek to a wrong position
    st = reader.read_at(-1000, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_STREQ("bdfhjlnprt", std::string((char*)buf, 10).c_str());
    EXPECT_EQ(read_length, 0);

    // Seek to a wrong position
    st = reader.read_at(1000, result, &read_length);
    EXPECT_TRUE(st.ok());
    EXPECT_STREQ("bdfhjlnprt", std::string((char*)buf, 10).c_str());
    EXPECT_EQ(read_length, 0);
}

TEST_F(BufferedReaderTest, test_miss) {
    // buffered_reader_test_file.txt 45 bytes
    io::FileReaderSPtr local_reader;
    static_cast<void>(io::global_local_filesystem()->open_file(
            "./be/test/io/fs/test_data/buffered_reader/buffered_reader_test_file.txt",
            &local_reader));
    auto sync_local_reader = std::make_shared<SyncLocalFileReader>(std::move(local_reader));
    io::PrefetchBufferedReader reader(nullptr, std::move(sync_local_reader),
                                      io::PrefetchRange(0, 1024));
    uint8_t buf[128];
    Slice result {buf, 128};
    size_t bytes_read;

    auto st = reader.read_at(20, Slice {buf, 10}, &bytes_read);
    EXPECT_TRUE(st.ok());
    EXPECT_STREQ("hIj\n\nMnOpQ", std::string((char*)buf, (size_t)bytes_read).c_str());
    EXPECT_EQ(10, bytes_read);

    st = reader.read_at(0, Slice {buf, 5}, &bytes_read);
    EXPECT_TRUE(st.ok());
    EXPECT_STREQ("bdfhj", std::string((char*)buf, (size_t)bytes_read).c_str());
    EXPECT_EQ(5, bytes_read);

    st = reader.read_at(5, Slice {buf, 10}, &bytes_read);
    EXPECT_TRUE(st.ok());
    EXPECT_STREQ("lnprtvxzAb", std::string((char*)buf, (size_t)bytes_read).c_str());
    EXPECT_EQ(10, bytes_read);

    // if requested length is larger than the capacity of buffer, do not
    // need to copy the character into local buffer.
    st = reader.read_at(0, Slice {buf, 128}, &bytes_read);
    EXPECT_TRUE(st.ok());
    EXPECT_STREQ("bdfhjlnprt", std::string((char*)buf, 10).c_str());
    EXPECT_EQ(45, bytes_read);
}

class FailingPrefetchReader : public MockOffsetFileReader {
public:
    FailingPrefetchReader() : MockOffsetFileReader(1024) {}

private:
    Status read_at_impl(size_t, Slice, size_t* bytes_read, const io::IOContext*) override {
        *bytes_read = 0;
        return Status::IOError<false>("prefetch read failed");
    }
};

TEST_F(BufferedReaderTest, PrefetchFailureBeforeSubmitReturnsIsPreserved) {
    auto* pool = ExecEnv::GetInstance()->buffered_reader_prefetch_thread_pool();
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("PrefetchBuffer::after_submit", [pool](auto&&) { pool->wait(); });
    sp->enable_processing();
    Defer cleanup {[&] {
        sp->disable_processing();
        sp->clear_call_back("PrefetchBuffer::after_submit");
    }};
    auto buffer = std::make_shared<io::PrefetchBuffer>(
            io::PrefetchRange(0, 1024), 1024, 1024, std::make_shared<FailingPrefetchReader>(),
            std::make_shared<io::IOContext>(), [](auto&) {});
    // Complete the worker's failed read before the submitting thread handles its OK result.
    buffer->reset_offset(0);
    char data[1];
    size_t bytes_read = 0;
    auto status = buffer->read_buffer(0, data, sizeof(data), &bytes_read);
    EXPECT_TRUE(status.is<ErrorCode::IO_ERROR>()) << status;
    EXPECT_EQ(status.msg(), "prefetch read failed");
    EXPECT_EQ(bytes_read, 0);
    buffer->close();
}

TEST_F(BufferedReaderTest, PrefetchSubmissionFailureIsNotMaskedByTimeout) {
    auto* pool = ExecEnv::GetInstance()->buffered_reader_prefetch_thread_pool();
    pool->shutdown();
    auto buffer = std::make_shared<io::PrefetchBuffer>(
            io::PrefetchRange(0, 1024), 1024, 1024, std::make_shared<FailingPrefetchReader>(),
            std::make_shared<io::IOContext>(), [](auto&) {});
    buffer->reset_offset(0);
    char data[1];
    size_t bytes_read = 0;
    auto status = buffer->read_buffer(0, data, sizeof(data), &bytes_read);
    EXPECT_TRUE(status.is<ErrorCode::SERVICE_UNAVAILABLE>()) << status;
    EXPECT_EQ(bytes_read, 0);
    buffer->close();
}

// A read timeout must not let close/destruction release the scanner's borrowed state.
TEST_F(BufferedReaderTest, prefetch_close_drains_timed_out_reads) {
    test::set_config(config::buffered_reader_read_timeout_ms, 20);

    for (bool explicit_close : {false, true}) {
        SCOPED_TRACE(explicit_close);
        CountDownLatch read_started(1);
        CountDownLatch continue_read(1);
        CountDownLatch close_started(1);
        CountDownLatch close_finished(1);
        std::atomic<bool> reader_destroyed = false;
        io::FileCacheStatistics stats;
        auto io_ctx = std::make_shared<io::IOContext>();
        io_ctx->file_cache_stats = &stats;
        auto inner_reader = std::make_shared<BlockingFileReader>(1024, &read_started,
                                                                 &continue_read, &reader_destroyed);
        auto reader = std::make_unique<io::PrefetchBufferedReader>(
                nullptr, std::move(inner_reader), io::PrefetchRange(0, 1024), io_ctx);
        uint8_t buf[1];
        size_t bytes_read = 0;
        EXPECT_TRUE(reader->read_at(0, Slice {buf, 1}, &bytes_read).is<ErrorCode::TIMEOUT>());
        EXPECT_TRUE(read_started.wait_for(std::chrono::seconds(5)));
        EXPECT_EQ(stats.bytes_read_from_remote, 0);

        std::thread finish_read([&] {
            close_started.wait();
            // Hold the request beyond the old close timeout. Closing must remain blocked.
            EXPECT_FALSE(close_finished.wait_for(std::chrono::milliseconds(100)));
            EXPECT_FALSE(reader_destroyed.load());
            continue_read.count_down();
        });
        close_started.count_down();
        if (explicit_close) {
            EXPECT_TRUE(reader->close().ok());
        }
        reader.reset();
        close_finished.count_down();
        finish_read.join();
        // Let the pool release its task captures before the destructor-observer goes out of scope.
        ExecEnv::GetInstance()->buffered_reader_prefetch_thread_pool()->wait();
        EXPECT_TRUE(reader_destroyed.load());
        EXPECT_EQ(stats.bytes_read_from_remote, 1024);
    }
}

class PrefetchStatisticsFileReader : public MockOffsetFileReader {
public:
    PrefetchStatisticsFileReader(size_t size, io::FileCacheStatistics* scanner_stats,
                                 CountDownLatch* started, CountDownLatch* resume)
            : MockOffsetFileReader(size),
              _scanner_stats(scanner_stats),
              _started(started),
              _resume(resume) {}

    std::atomic<bool> used_scanner_stats = false;

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        if (io_ctx->file_cache_stats == _scanner_stats) {
            used_scanner_stats = true;
        }
        RETURN_IF_ERROR(MockOffsetFileReader::read_at_impl(offset, result, bytes_read, io_ctx));
        auto* stats = io_ctx->file_cache_stats;
        stats->bytes_read_from_remote += *bytes_read;
        ++stats->num_remote_io_total;
        stats->peer_hosts.insert("prefetch-test");
        stats->remote_only_on_miss_triggered = true;
        stats->remote_only_on_miss_threshold_bytes = 42;
        _started->count_down();
        _resume->wait();
        return Status::OK();
    }

private:
    io::FileCacheStatistics* _scanner_stats;
    CountDownLatch* _started;
    CountDownLatch* _resume;
};

TEST_F(BufferedReaderTest, prefetch_merges_worker_cache_statistics_on_consumer) {
    constexpr size_t buffer_size = 4 * 1024 * 1024;
    constexpr size_t file_size = 5 * buffer_size;
    CountDownLatch started(4);
    CountDownLatch resume(1);
    io::FileCacheStatistics stats;
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->file_cache_stats = &stats;
    auto inner =
            std::make_shared<PrefetchStatisticsFileReader>(file_size, &stats, &started, &resume);
    io::PrefetchBufferedReader reader(nullptr, inner, io::PrefetchRange(0, file_size), io_ctx,
                                      4 * buffer_size);
    std::thread release_workers([&] {
        EXPECT_TRUE(started.wait_for(std::chrono::seconds(5)));
        // All four workers have updated their counters, but the consumer has not merged them.
        EXPECT_FALSE(inner->used_scanner_stats.load());
        EXPECT_EQ(stats.bytes_read_from_remote, 0);
        resume.count_down();
    });
    uint8_t buf[2];
    size_t bytes_read = 0;
    auto status = reader.read_at(0, Slice {buf, 1}, &bytes_read);
    release_workers.join();
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(stats.bytes_read_from_remote, buffer_size);
    ASSERT_TRUE(reader.read_at(1, Slice {buf, 1}, &bytes_read).ok());
    EXPECT_EQ(stats.bytes_read_from_remote, buffer_size); // No double merge for another slice.
    // Reuse slot 0 without consuming slots 1..3; close must still collect their statistics.
    ASSERT_TRUE(reader.read_at(4 * buffer_size, Slice {buf, 1}, &bytes_read).ok());
    EXPECT_EQ(stats.bytes_read_from_remote, 2 * buffer_size);
    ASSERT_TRUE(reader.close().ok());
    EXPECT_EQ(stats.bytes_read_from_remote, file_size);
    EXPECT_EQ(stats.num_remote_io_total, 5);
    EXPECT_EQ(stats.peer_hosts.count("prefetch-test"), 1);
    EXPECT_TRUE(stats.remote_only_on_miss_triggered);
    EXPECT_EQ(stats.remote_only_on_miss_threshold_bytes, 42);
    ASSERT_TRUE(reader.close().ok());
    EXPECT_EQ(stats.bytes_read_from_remote, file_size);
}

TEST_F(BufferedReaderTest, prefetch_normalizes_ring_capacity) {
    constexpr size_t mb = 1024 * 1024;
    constexpr size_t file_size = 10 * mb;
    std::vector<uint8_t> expected(file_size);
    for (size_t i = 0; i < file_size; ++i) {
        expected[i] = i % UCHAR_MAX;
    }
    // Includes less than one buffer, a non-multiple of 4 MiB, and a multi-slot ring.
    for (int capacity_mb : {0, 1, 6, 10, 16}) {
        test::set_config(config::remote_storage_read_buffer_mb, capacity_mb);
        for (size_t start : {size_t {0}, 4 * mb + 7}) {
            SCOPED_TRACE(capacity_mb);
            SCOPED_TRACE(start);
            io::PrefetchBufferedReader reader(nullptr,
                                              std::make_shared<MockOffsetFileReader>(file_size),
                                              io::PrefetchRange(start, file_size));
            std::vector<uint8_t> data(3 * mb);
            for (size_t offset = start; offset < file_size;) {
                size_t bytes_read = 0;
                ASSERT_TRUE(
                        reader.read_at(offset, Slice {data.data(), data.size()}, &bytes_read).ok());
                ASSERT_EQ(bytes_read, std::min(data.size(), file_size - offset));
                ASSERT_TRUE(std::equal(data.begin(), data.begin() + bytes_read,
                                       expected.begin() + offset))
                        << offset;
                offset += bytes_read;
            }
            ASSERT_TRUE(reader.close().ok());
        }
    }
}

TEST_F(BufferedReaderTest, test_read_amplify) {
    size_t kb = 1024;
    io::FileReaderSPtr offset_reader = std::make_shared<MockOffsetFileReader>(2048 * kb); // 2MB
    std::vector<io::PrefetchRange> random_access_ranges;
    random_access_ranges.emplace_back(0, 1 * kb); // column0
    // if read the follow slice, amplified_ratio = 1, but data size <= MIN_READ_SIZE
    random_access_ranges.emplace_back(3 * kb, 4 * kb); // column1
    // if read the follow slice, amplified_ratio = 1,
    // but merge the next rand, amplified_ratio will be decreased
    random_access_ranges.emplace_back(5 * kb, 6 * kb);  // column2
    random_access_ranges.emplace_back(7 * kb, 12 * kb); // column3
    // read the last range first, so we can't merge the last range when reading the former ranges,
    // even if the amplified_ratio < 0.8
    random_access_ranges.emplace_back(512 * kb, 2048 * kb); // column4

    io::MergeRangeFileReader merge_reader(nullptr, offset_reader, random_access_ranges);
    std::vector<char> data(2048 * kb); // 2MB
    Slice result(data.data(), 2048 * kb);
    size_t bytes_read = 0;

    // read column4
    result.size = 1024 * kb;
    static_cast<void>(merge_reader.read_at(1024 * kb, result, &bytes_read, nullptr));
    EXPECT_EQ(bytes_read, 1024 * kb);
    EXPECT_EQ(merge_reader.statistics().request_bytes, 1024 * kb);
    EXPECT_EQ(merge_reader.statistics().merged_bytes, 1024 * kb);
    // read column0
    result.size = 1 * kb;
    // will merge column 0 ~ 3
    static_cast<void>(merge_reader.read_at(0, result, &bytes_read, nullptr));
    EXPECT_EQ(bytes_read, 1 * kb);
    EXPECT_EQ(merge_reader.statistics().merged_bytes, 1024 * kb + 12 * kb);
    // read column1
    result.size = 1 * kb;
    static_cast<void>(merge_reader.read_at(3 * kb, result, &bytes_read, nullptr));
    // read column2
    result.size = 1 * kb;
    static_cast<void>(merge_reader.read_at(5 * kb, result, &bytes_read, nullptr));
    // read column3
    result.size = 5 * kb;
    static_cast<void>(merge_reader.read_at(7 * kb, result, &bytes_read, nullptr));
    EXPECT_EQ(merge_reader.statistics().request_bytes, 1024 * kb + 8 * kb);
    EXPECT_EQ(merge_reader.statistics().merged_bytes, 1024 * kb + 12 * kb);
}

TEST_F(BufferedReaderTest, test_merged_io) {
    io::FileReaderSPtr offset_reader =
            std::make_shared<MockOffsetFileReader>(128 * 1024 * 1024); // 128MB
    std::vector<io::PrefetchRange> random_access_ranges;
    for (size_t i = 0; i < 32; ++i) {
        // 32 columns, every column is 3MB
        size_t start_offset = 4 * 1024 * 1024 * i;
        size_t end_offset = start_offset + 3 * 1024 * 1024;
        random_access_ranges.emplace_back(start_offset, end_offset);
    }
    io::MergeRangeFileReader merge_reader(nullptr, offset_reader, random_access_ranges);
    char data[2 * 1024 * 1024]; // 2MB;
    Slice result(data, 1 * 1024 * 1024);
    size_t bytes_read = 0;

    // read column 0
    static_cast<void>(static_cast<void>(merge_reader.read_at(0, result, &bytes_read, nullptr)));
    // will merge 3MB + 1MB + 3MB, and read out 1MB
    // so _remaining in MergeRangeFileReader is: ${NUM_BOX}MB - (3MB + 3MB - 1MB)
    EXPECT_EQ((io::MergeRangeFileReader::NUM_BOX - 5) * 1024 * 1024,
              merge_reader.buffer_remaining());
    auto& range_cached_data = merge_reader.range_cached_data();
    // range 0 is read out 1MB, so the cached range is [1MB, 3MB)
    // range 1 is not read, so the cached range is [4MB, 7MB)
    EXPECT_EQ(1 * 1024 * 1024, range_cached_data[0].start_offset);
    EXPECT_EQ(3 * 1024 * 1024, range_cached_data[0].end_offset);
    EXPECT_EQ(4 * 1024 * 1024, range_cached_data[1].start_offset);
    EXPECT_EQ(7 * 1024 * 1024, range_cached_data[1].end_offset);

    // read column 1
    static_cast<void>(
            static_cast<void>(merge_reader.read_at(4 * 1024 * 1024, result, &bytes_read, nullptr)));
    // the column 1 is already cached
    EXPECT_EQ(5 * 1024 * 1024, range_cached_data[1].start_offset);
    EXPECT_EQ(7 * 1024 * 1024, range_cached_data[1].end_offset);
    EXPECT_EQ((io::MergeRangeFileReader::NUM_BOX - 4) * 1024 * 1024,
              merge_reader.buffer_remaining());

    // read all cached data
    static_cast<void>(
            static_cast<void>(merge_reader.read_at(1 * 1024 * 1024, result, &bytes_read, nullptr)));
    static_cast<void>(
            static_cast<void>(merge_reader.read_at(2 * 1024 * 1024, result, &bytes_read, nullptr)));
    static_cast<void>(
            static_cast<void>(merge_reader.read_at(5 * 1024 * 1024, result, &bytes_read, nullptr)));
    static_cast<void>(
            static_cast<void>(merge_reader.read_at(6 * 1024 * 1024, result, &bytes_read, nullptr)));
    EXPECT_EQ(io::MergeRangeFileReader::TOTAL_BUFFER_SIZE, merge_reader.buffer_remaining());

    // read all remaining columns
    for (int i = 0; i < 3; ++i) {
        for (size_t col = 2; col < 32; col++) {
            if (i == 0) {
                size_t start_offset = 4 * 1024 * 1024 * col;
                size_t to_read = 729 * 1024; // read 729KB
                static_cast<void>(static_cast<void>(merge_reader.read_at(
                        start_offset, Slice(data, to_read), &bytes_read, nullptr)));
                EXPECT_EQ(to_read, bytes_read);
                EXPECT_EQ(start_offset % UCHAR_MAX, (uint8_t)data[0]);
            } else if (i == 1) {
                size_t start_offset = 4 * 1024 * 1024 * col + 729 * 1024;
                size_t to_read = 1872 * 1024; // read 1872KB
                static_cast<void>(static_cast<void>(merge_reader.read_at(
                        start_offset, Slice(data, to_read), &bytes_read, nullptr)));
                EXPECT_EQ(to_read, bytes_read);
                EXPECT_EQ(start_offset % UCHAR_MAX, (uint8_t)data[0]);
            } else if (i == 2) {
                size_t start_offset = 4 * 1024 * 1024 * col + 729 * 1024 + 1872 * 1024;
                size_t to_read = 471 * 1024; // read 471KB
                static_cast<void>(static_cast<void>(merge_reader.read_at(
                        start_offset, Slice(data, to_read), &bytes_read, nullptr)));
                EXPECT_EQ(to_read, bytes_read);
                EXPECT_EQ(start_offset % UCHAR_MAX, (uint8_t)data[0]);
            }
        }
    }

    // check the final state
    EXPECT_EQ(io::MergeRangeFileReader::TOTAL_BUFFER_SIZE, merge_reader.buffer_remaining());
    for (auto& cached_data : merge_reader.range_cached_data()) {
        EXPECT_TRUE(cached_data.empty());
    }
    for (auto& ref : merge_reader.box_reference()) {
        EXPECT_TRUE(ref == 0);
    }
}

TEST_F(BufferedReaderTest, test_range_cache_file_reader) {
    io::FileReaderSPtr offset_reader = std::make_shared<MockOffsetFileReader>(128 * 1024 * 1024);
    auto testing_reader = std::make_shared<TestingRangeCacheFileReader>(offset_reader);

    int64_t orc_max_merge_distance = 1L * 1024L * 1024L;
    int64_t orc_once_max_read_size = 8L * 1024L * 1024L;

    {
        std::vector<io::PrefetchRange> tiny_stripe_ranges = {
                io::PrefetchRange(3, 33),
                io::PrefetchRange(33, 63),
                io::PrefetchRange(63, 8L * 1024L * 1024L + 63),
        };
        std::vector<io::PrefetchRange> prefetch_merge_ranges =
                io::PrefetchRange::merge_adjacent_seq_ranges(
                        tiny_stripe_ranges, orc_max_merge_distance, orc_once_max_read_size);
        auto range_finder =
                std::make_shared<io::LinearProbeRangeFinder>(std::move(prefetch_merge_ranges));
        io::RangeCacheFileReader range_cache_file_reader(nullptr, testing_reader, range_finder);
        char data[1];
        Slice result(data, 1);
        size_t bytes_read;
        EXPECT_TRUE(range_cache_file_reader.read_at(3, result, &bytes_read, nullptr).ok());
        EXPECT_EQ(io::PrefetchRange(3, 63), testing_reader->last_read_range());

        EXPECT_TRUE(range_cache_file_reader.read_at(63, result, &bytes_read, nullptr).ok());
        EXPECT_EQ(io::PrefetchRange(63, 8 * 1024L * 1024L + 63), testing_reader->last_read_range());
        EXPECT_TRUE(range_cache_file_reader.close().ok());
    }

    {
        std::vector<io::PrefetchRange> tiny_stripe_ranges = {
                io::PrefetchRange(3, 33),
                io::PrefetchRange(33, 63),
                io::PrefetchRange(63, 8L * 1024L * 1024L + 63),
        };
        std::vector<io::PrefetchRange> prefetch_merge_ranges =
                io::PrefetchRange::merge_adjacent_seq_ranges(
                        tiny_stripe_ranges, orc_max_merge_distance, orc_once_max_read_size);
        auto range_finder =
                std::make_shared<io::LinearProbeRangeFinder>(std::move(prefetch_merge_ranges));
        io::RangeCacheFileReader range_cache_file_reader(nullptr, testing_reader, range_finder);
        char data[1];
        Slice result(data, 1);
        size_t bytes_read;
        EXPECT_TRUE(range_cache_file_reader.read_at(62, result, &bytes_read, nullptr).ok());
        EXPECT_EQ(io::PrefetchRange(3, 63), testing_reader->last_read_range());

        EXPECT_TRUE(range_cache_file_reader.read_at(63, result, &bytes_read, nullptr).ok());
        EXPECT_EQ(io::PrefetchRange(63, 8L * 1024L * 1024L + 63),
                  testing_reader->last_read_range());
        EXPECT_TRUE(range_cache_file_reader.close().ok());
    }

    {
        std::vector<io::PrefetchRange> tiny_stripe_ranges = {
                io::PrefetchRange(3, 3),
                io::PrefetchRange(4, 1048576L * 5L + 4),
                io::PrefetchRange(1048576L * 5L + 4, 1048576L * 3L + 1048576L * 5L + 4),
        };
        std::vector<io::PrefetchRange> prefetch_merge_ranges =
                io::PrefetchRange::merge_adjacent_seq_ranges(
                        tiny_stripe_ranges, orc_max_merge_distance, orc_once_max_read_size);
        auto range_finder =
                std::make_shared<io::LinearProbeRangeFinder>(std::move(prefetch_merge_ranges));
        io::RangeCacheFileReader range_cache_file_reader(nullptr, testing_reader, range_finder);
        char data[1];
        Slice result(data, 1);
        size_t bytes_read;
        EXPECT_TRUE(range_cache_file_reader.read_at(3, result, &bytes_read, nullptr).ok());
        EXPECT_EQ(io::PrefetchRange(3, 1 + 1048576 * 5 + 3), testing_reader->last_read_range());

        EXPECT_TRUE(range_cache_file_reader.read_at(4 + 1048576 * 5, result, &bytes_read, nullptr)
                            .ok());
        EXPECT_EQ(io::PrefetchRange(4 + 1048576 * 5, 3 * 1048576 + 4 + 1048576 * 5),
                  testing_reader->last_read_range());
        EXPECT_TRUE(range_cache_file_reader.close().ok());
    }
}

} // end namespace doris
