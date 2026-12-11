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

#include "io/fs/file_handle_cache.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cpp/sync_point.h"
#include "gen_cpp/Status_types.h"
#include "io/fs/hdfs_file_reader.h"
#include "runtime/exec_env.h"
#include "runtime/thread_context.h"
#include "util/defer_op.h"

namespace doris::io {

TEST(FileHandleCacheTest, CacheKeyIncludesHdfsFs) {
    auto first_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto second_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x2));
    const std::string fname = "/user/hive/warehouse/table/data.parquet";
    constexpr int64_t mtime = 12345;

    EXPECT_TRUE(FileHandleCache::same_cache_key_for_test(first_fs, fname, mtime, first_fs, fname,
                                                         mtime));
    EXPECT_FALSE(FileHandleCache::same_cache_key_for_test(first_fs, fname, mtime, second_fs, fname,
                                                          mtime));
    EXPECT_FALSE(FileHandleCache::same_cache_key_for_test(first_fs, fname, mtime, first_fs,
                                                          fname + ".other", mtime));
    EXPECT_FALSE(FileHandleCache::same_cache_key_for_test(first_fs, fname, mtime, first_fs, fname,
                                                          mtime + 1));
}

// init(file_size>0) does not open the file.
TEST(FileHandleCacheTest, InitWithKnownFileSizeDoesNotOpenFile) {
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/nonexistent/file.parquet", 12345);
    auto st = handle.init(4096);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(handle.file_size(), 4096);
    EXPECT_EQ(handle.file(), nullptr);
}

// Destructor is safe when file was never opened.
TEST(FileHandleCacheTest, DestructorSafeWithoutOpen) {
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    {
        ExclusiveHdfsFileHandle handle(mock_fs, "/nonexistent/file.parquet", 12345);
        ASSERT_TRUE(handle.init(4096).ok());
        EXPECT_EQ(handle.file(), nullptr);
    }
}

// Register a SyncPoint callback that returns a fixed value.
template <typename T>
static void set_mock_return(const std::string& point, T value, SyncPoint::CallbackGuard* guard) {
    SyncPoint::get_instance()->set_call_back(
            point,
            [value = std::move(value)](auto&& args) {
                auto* ret = try_any_cast_ret<T>(args);
                ret->first = std::move(value);
                ret->second = true;
            },
            guard);
}

// Mocks hdfsOpenFile/hdfsCloseFile/hdfsGetPathInfo/hdfsUnbufferFile via SyncPoint to avoid JNI.
struct MockHandleGuard {
    SyncPoint::CallbackGuard open_guard;
    SyncPoint::CallbackGuard close_guard;
    SyncPoint::CallbackGuard info_guard;
    SyncPoint::CallbackGuard unbuffer_guard;
    MockHandleGuard(hdfsFile mock_file, int64_t file_size = 4096) {
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        set_mock_return<hdfsFile>("HdfsFileHandle::ensure_open::hdfsOpenFile", mock_file,
                                  &open_guard);
        set_mock_return<int>("HdfsFileHandle::close::hdfsCloseFile", 0, &close_guard);
        // Each hit allocates a fresh heap info so init()'s real hdfsFreeFileInfo can free it safely.
        sp->set_call_back(
                "HdfsFileHandle::init::hdfsGetPathInfo",
                [file_size](auto&& args) {
                    auto* ret = try_any_cast_ret<hdfsFileInfo*>(args);
                    auto* info = static_cast<hdfsFileInfo*>(calloc(1, sizeof(hdfsFileInfo)));
                    info->mSize = file_size;
                    info->mName = strdup("/test/mock-file.parquet");
                    ret->first = info;
                    ret->second = true;
                },
                &info_guard);
        set_mock_return<int>("HdfsFileHandle::close::hdfsUnbufferFile", 0, &unbuffer_guard);
    }
    ~MockHandleGuard() { SyncPoint::get_instance()->disable_processing(); }
};

// ensure_open() succeeds via SyncPoint mock.
TEST(FileHandleCacheTest, EnsureOpenSucceedsWithMock) {
    MockHandleGuard mg(reinterpret_cast<hdfsFile>(static_cast<uintptr_t>(0xdeadbeef)));
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/file.parquet", 12345);
    ASSERT_TRUE(handle.init(4096).ok());
    EXPECT_EQ(handle.file(), nullptr);

    ASSERT_TRUE(handle.ensure_open().ok());
    EXPECT_NE(handle.file(), nullptr);
}

// ensure_open() fails when mock returns nullptr.
TEST(FileHandleCacheTest, EnsureOpenFailsWithMock) {
    MockHandleGuard mg(nullptr);
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/file.parquet", 12345);
    ASSERT_TRUE(handle.init(4096).ok());

    auto st = handle.ensure_open();
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(handle.file(), nullptr);
}

// ensure_open() is idempotent via call_once.
TEST(FileHandleCacheTest, EnsureOpenIsIdempotentWithMock) {
    MockHandleGuard mg(reinterpret_cast<hdfsFile>(static_cast<uintptr_t>(0xdeadbeef)));
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/file.parquet", 12345);
    ASSERT_TRUE(handle.init(4096).ok());

    ASSERT_TRUE(handle.ensure_open().ok());
    ASSERT_TRUE(handle.ensure_open().ok());
}

// init(-1) fetches file_size via mocked hdfsGetPathInfo.
TEST(FileHandleCacheTest, InitWithUnknownFileSizeWithMock) {
    MockHandleGuard mg(nullptr, 8192);
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/file.parquet", 12345);

    ASSERT_TRUE(handle.init(-1).ok());
    EXPECT_EQ(handle.file_size(), 8192);
    EXPECT_EQ(handle.file(), nullptr);
}

// init(-1) fails when hdfsGetPathInfo returns nullptr.
TEST(FileHandleCacheTest, InitFailsWhenGetPathInfoReturnsNull) {
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/file.parquet", 12345);

    SyncPoint::get_instance()->enable_processing();
    Defer defer {[&]() { SyncPoint::get_instance()->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    set_mock_return<hdfsFileInfo*>("HdfsFileHandle::init::hdfsGetPathInfo", nullptr, &guard);
    SyncPoint::CallbackGuard err_guard;
    set_mock_return<std::string>("HdfsFileHandle::init::hdfs_error", "connection refused",
                                 &err_guard);

    auto st = handle.init(-1);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::INTERNAL_ERROR);
}

// init(-1) returns NotFound when the file is missing.
TEST(FileHandleCacheTest, InitReturnsNotFoundForMissingFile) {
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/missing.parquet", 12345);

    SyncPoint::get_instance()->enable_processing();
    Defer defer {[&]() { SyncPoint::get_instance()->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    set_mock_return<hdfsFileInfo*>("HdfsFileHandle::init::hdfsGetPathInfo", nullptr, &guard);
    SyncPoint::CallbackGuard err_guard;
    set_mock_return<std::string>("HdfsFileHandle::init::hdfs_error", "No such file or directory",
                                 &err_guard);

    auto st = handle.init(-1);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::NOT_FOUND);
}

// ensure_open() returns NotFound when error contains "No such file or directory".
TEST(FileHandleCacheTest, EnsureOpenReturnsNotFoundForMissingFile) {
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/missing.parquet", 12345);
    ASSERT_TRUE(handle.init(4096).ok());

    SyncPoint::get_instance()->enable_processing();
    Defer defer {[&]() { SyncPoint::get_instance()->disable_processing(); }};
    SyncPoint::CallbackGuard open_guard;
    set_mock_return<hdfsFile>("HdfsFileHandle::ensure_open::hdfsOpenFile", nullptr, &open_guard);
    SyncPoint::CallbackGuard err_guard;
    set_mock_return<std::string>("HdfsFileHandle::ensure_open::hdfs_error",
                                 "No such file or directory", &err_guard);

    auto st = handle.ensure_open();
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::NOT_FOUND);
}

// --- Cache lifecycle tests ---

// Helper: create a FileHandleCache with small capacity for testing.
static std::unique_ptr<FileHandleCache> make_test_cache() {
    return std::make_unique<FileHandleCache>(4, 1, 0);
}

// Helper: get a file handle from cache, asserting success.
static void get_handle(FileHandleCache& cache, const hdfsFS& fs, const std::string& fname,
                       int64_t mtime, FileHandleCache::Accessor* accessor, bool* cache_hit) {
    ASSERT_TRUE(cache.get_file_handle(fs, fname, mtime, 4096, false, accessor, cache_hit).ok());
}

// ensure_open succeeds → ~Accessor releases (unbuffer OK) → next get_file_handle hits cache.
TEST(FileHandleCacheTest, OpenedHandleReleasedBackToCache) {
    MockHandleGuard mg(reinterpret_cast<hdfsFile>(static_cast<uintptr_t>(0xdeadbeef)));
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/opened_release.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    {
        FileHandleCache::Accessor accessor;
        get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit);
        EXPECT_FALSE(cache_hit);
        ASSERT_TRUE(accessor.get()->ensure_open().ok());
        EXPECT_NE(accessor.get()->file(), nullptr);
    }

    FileHandleCache::Accessor accessor2;
    get_handle(*cache, mock_fs, fname, mtime, &accessor2, &cache_hit);
#ifdef USE_HADOOP_HDFS
    EXPECT_TRUE(cache_hit);
    EXPECT_NE(accessor2.get()->file(), nullptr);
#else
    // libhdfs3: ~Accessor() destroys the opened handle, so the next lookup must miss.
    EXPECT_FALSE(cache_hit);
    EXPECT_EQ(accessor2.get()->file(), nullptr);
#endif
}

// ensure_open fails → ~Accessor destroys → next get_file_handle misses cache.
TEST(FileHandleCacheTest, OpenFailedHandleDestroyedNotCached) {
    MockHandleGuard mg(nullptr);
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/open_fail.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    {
        FileHandleCache::Accessor accessor;
        get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit);
        EXPECT_FALSE(cache_hit);
        auto st = accessor.get()->ensure_open();
        ASSERT_FALSE(st.ok());
        EXPECT_EQ(accessor.get()->file(), nullptr);
    }

    FileHandleCache::Accessor accessor2;
    get_handle(*cache, mock_fs, fname, mtime, &accessor2, &cache_hit);
    EXPECT_FALSE(cache_hit);
}

// read_at triggers ensure_open failure → reader destroyed → ~Accessor destroys → cache miss.
TEST(FileHandleCacheTest, ReadAtOpenFailedHandleDestroyedNotCached) {
    MockHandleGuard mg(nullptr);
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/read_at_fail.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    {
        FileHandleCache::Accessor accessor;
        get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit);
        EXPECT_FALSE(cache_hit);
        auto reader =
                std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);
        char buf[16];
        size_t bytes_read = 0;
        auto st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
        ASSERT_FALSE(st.ok());
    }

    FileHandleCache::Accessor accessor2;
    get_handle(*cache, mock_fs, fname, mtime, &accessor2, &cache_hit);
    EXPECT_FALSE(cache_hit);
}

// Serial ensure_open() preserves Status inside call_once.
TEST(FileHandleCacheTest, OpenFailurePreservesStatusInsideCallOnce) {
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/serial_fail.parquet", 12345);
    ASSERT_TRUE(handle.init(4096).ok());

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer defer {[&]() { sp->disable_processing(); }};
    SyncPoint::CallbackGuard open_guard;
    set_mock_return<hdfsFile>("HdfsFileHandle::ensure_open::hdfsOpenFile", nullptr, &open_guard);
    SyncPoint::CallbackGuard err_guard;
    set_mock_return<std::string>("HdfsFileHandle::ensure_open::hdfs_error",
                                 "No such file or directory", &err_guard);

    // First call opens and fails -> NotFound.
    auto st1 = handle.ensure_open();
    ASSERT_FALSE(st1.ok());
    EXPECT_EQ(st1.code(), TStatusCode::NOT_FOUND);

    // Change hdfs_error mock to a different value; _open_status must be preserved.
    sp->clear_call_back("HdfsFileHandle::ensure_open::hdfs_error");
    set_mock_return<std::string>("HdfsFileHandle::ensure_open::hdfs_error", "Permission denied",
                                 &err_guard);

    auto st2 = handle.ensure_open();
    ASSERT_FALSE(st2.ok());
    EXPECT_EQ(st2.code(), TStatusCode::NOT_FOUND);
}

// Concurrent ensure_open() must return the same Status to all callers.
TEST(FileHandleCacheTest, ConcurrentOpenFailureReturnsSameStatusToAllCallers) {
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    ExclusiveHdfsFileHandle handle(mock_fs, "/test/concurrent_fail.parquet", 12345);
    ASSERT_TRUE(handle.init(4096).ok());

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer defer {[&]() { sp->disable_processing(); }};
    SyncPoint::CallbackGuard open_guard;
    set_mock_return<hdfsFile>("HdfsFileHandle::ensure_open::hdfsOpenFile", nullptr, &open_guard);

    // Simulate libhdfs thread-local last-error: only first call returns real message.
    std::atomic<int> err_call_count {0};
    SyncPoint::CallbackGuard err_guard;
    sp->set_call_back(
            "HdfsFileHandle::ensure_open::hdfs_error",
            [&err_call_count](auto&& args) {
                auto* ret = try_any_cast_ret<std::string>(args);
                if (err_call_count.fetch_add(1) == 0) {
                    ret->first = "No such file or directory";
                } else {
                    ret->first = "";
                }
                ret->second = true;
            },
            &err_guard);

    constexpr int kNumThreads = 8;
    std::vector<std::thread> threads;
    std::vector<TStatusCode::type> codes(kNumThreads);
    for (int i = 0; i < kNumThreads; ++i) {
        threads.emplace_back([&handle, &codes, i]() {
            auto st = handle.ensure_open();
            codes[i] = static_cast<TStatusCode::type>(st.code());
        });
    }
    for (auto& t : threads) {
        t.join();
    }

    for (int i = 0; i < kNumThreads; ++i) {
        EXPECT_EQ(codes[i], TStatusCode::NOT_FOUND) << "thread " << i << " got code " << codes[i];
    }
}

// A read after close must fail before lazy open: no hdfsOpenFile call is allowed.
TEST(FileHandleCacheTest, ReadAfterCloseSkipsLazyOpen) {
    MockHandleGuard mg(reinterpret_cast<hdfsFile>(static_cast<uintptr_t>(0xdeadbeef)));
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/close_before_read.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    FileHandleCache::Accessor accessor;
    get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit);
    auto reader = std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);

    ASSERT_TRUE(reader->close().ok());
    char buf[16];
    size_t bytes_read = 0;
    auto st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::INTERNAL_ERROR);
    // "read closed file" proves the closed guard fired before lazy open.
    EXPECT_NE(st.to_string().find("read closed file"), std::string::npos);
}

// Second read_at after a failed read must fail without crashing.
TEST(FileHandleCacheTest, SecondReadAfterFailureDoesNotCrash) {
    MockHandleGuard mg(reinterpret_cast<hdfsFile>(static_cast<uintptr_t>(0xdeadbeef)));
    auto mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/second_read.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    FileHandleCache::Accessor accessor;
    get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit);
    auto reader = std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);

    char buf[16];
    size_t bytes_read = 0;
    // offset > file_size(4096) -> IOError, which marks the reader's handle broken.
    auto st1 = reader->read_at(5000, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_FALSE(st1.ok());
    // Confirm error came from do_read_at_impl's offset guard.
    EXPECT_EQ(st1.code(), TStatusCode::IO_ERROR);

    // Second read must not crash; it fails before using the handle.
    auto st2 = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_FALSE(st2.ok());
    EXPECT_EQ(st2.code(), TStatusCode::INTERNAL_ERROR);
    EXPECT_NE(st2.to_string().find("after a failed read"), std::string::npos) << st2;
}

// --- HdfsFileReader after a failed read ---

// These tests fake hdfsPread, which only the Hadoop libhdfs read path calls. The libhdfs3 path
// reads with hdfsSeek and hdfsRead instead.
#ifdef USE_HADOOP_HDFS

namespace file_handle_cache_test {

// Where HdfsReadFake holds the first read until release_held(): nowhere, in its hdfsPread, or after
// its first broken check and before the reader counts it.
enum class ReadHold { NONE, PREAD, BEFORE_COUNT };

// Fakes the libhdfs calls behind HdfsFileReader reads through SyncPoint and counts the handles
// opened and closed. The n-th hdfsPread returns pread_results[n], where -1 is a failed read.
class HdfsReadFake {
public:
    explicit HdfsReadFake(std::vector<tSize> pread_results, ReadHold hold = ReadHold::NONE)
            : _pread_results(std::move(pread_results)),
              _hold(hold),
              _was_enabled(SyncPoint::get_instance()->get_enable()) {
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        sp->set_call_back(
                "HdfsFileHandle::ensure_open::hdfsOpenFile",
                [this](auto&& args) {
                    _opens++;
                    auto* ret = try_any_cast_ret<hdfsFile>(args);
                    ret->first = reinterpret_cast<hdfsFile>(static_cast<uintptr_t>(0xdeadbeef));
                    ret->second = true;
                },
                &_open_guard);
        sp->set_call_back(
                "HdfsFileHandle::close::hdfsCloseFile",
                [this](auto&& args) {
                    _closes++;
                    auto* ret = try_any_cast_ret<int>(args);
                    ret->first = 0;
                    ret->second = true;
                },
                &_close_guard);
        set_mock_return<int>("HdfsFileHandle::close::hdfsUnbufferFile", 0, &_unbuffer_guard);
        set_mock_return<std::string>("HdfsFileReader::do_read_at_impl::hdfs_error",
                                     "fake hdfsPread failure", &_error_guard);
        sp->set_call_back(
                "HdfsFileReader::read_at_impl::before_count_read",
                [this](auto&&) {
                    if (_count_point_calls++ == 0 && _hold == ReadHold::BEFORE_COUNT) {
                        _wait_for_release();
                    }
                },
                &_count_guard);
        sp->set_call_back(
                "HdfsFileReader::do_read_at_impl::hdfsPread",
                [this](auto&& args) {
                    size_t call = _pread_calls++;
                    if (call == 0 && _hold == ReadHold::PREAD) {
                        _wait_for_release();
                    }
                    if (call >= _pread_results.size()) {
                        ADD_FAILURE() << "unexpected hdfsPread call " << call;
                    }
                    auto* ret = try_any_cast_ret<tSize>(args);
                    ret->first = call < _pread_results.size() ? _pread_results[call] : -1;
                    ret->second = true;
                },
                &_pread_guard);
    }

    // Leave SyncPoint processing as it was before this fake, since it is process-wide state.
    ~HdfsReadFake() {
        if (!_was_enabled) {
            SyncPoint::get_instance()->disable_processing();
        }
    }

    int opens() const { return _opens; }
    int closes() const { return _closes; }
    size_t pread_calls() const { return _pread_calls; }

    bool wait_held() {
        std::unique_lock lock(_mutex);
        return _cv.wait_for(lock, kWaitLimit, [this] { return _held; });
    }

    void release_held() {
        std::scoped_lock lock(_mutex);
        _released = true;
        _cv.notify_all();
    }

private:
    static constexpr auto kWaitLimit = std::chrono::seconds(60);

    void _wait_for_release() {
        std::unique_lock lock(_mutex);
        _held = true;
        _cv.notify_all();
        if (!_cv.wait_for(lock, kWaitLimit, [this] { return _released; })) {
            ADD_FAILURE() << "the held read was never released";
        }
    }

    const std::vector<tSize> _pread_results;
    const ReadHold _hold;
    const bool _was_enabled;
    std::atomic<int> _opens = 0;
    std::atomic<int> _closes = 0;
    std::atomic<size_t> _pread_calls = 0;
    std::atomic<size_t> _count_point_calls = 0;
    std::mutex _mutex;
    std::condition_variable _cv;
    bool _held = false;
    bool _released = false;
    // Declared last so the callbacks are cleared before the state they use is destroyed.
    SyncPoint::CallbackGuard _open_guard;
    SyncPoint::CallbackGuard _close_guard;
    SyncPoint::CallbackGuard _unbuffer_guard;
    SyncPoint::CallbackGuard _error_guard;
    SyncPoint::CallbackGuard _count_guard;
    SyncPoint::CallbackGuard _pread_guard;
};

} // namespace file_handle_cache_test

// size() still returns the file size after a failed read.
TEST(FileHandleCacheTest, SizeAfterFailedReadUsesRecordedSize) {
    file_handle_cache_test::HdfsReadFake fake({-1});
    auto* mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/size_after_failed_read.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    FileHandleCache::Accessor accessor;
    ASSERT_NO_FATAL_FAILURE(get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit));
    auto reader = std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);
    EXPECT_EQ(reader->size(), 4096U);

    char buf[16];
    size_t bytes_read = 0;
    auto st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_EQ(st.code(), TStatusCode::INTERNAL_ERROR) << st;
    EXPECT_EQ(reader->size(), 4096U);
}

// A failed read must not close the handle while another read still uses it. Later reads fail
// without using the handle, and the read that ends last closes it.
TEST(FileHandleCacheTest, FailedReadKeepsHandleOpenForReadsInFlight) {
    // hdfsPread calls in order: the held read (it succeeds once released), then the read that
    // fails while the held read waits.
    file_handle_cache_test::HdfsReadFake fake({16, -1}, file_handle_cache_test::ReadHold::PREAD);
    auto* mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/read_in_flight.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    FileHandleCache::Accessor accessor;
    ASSERT_NO_FATAL_FAILURE(get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit));
    auto reader = std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);

    Status held_st;
    size_t held_bytes = 0;
    std::thread held_read([&]() {
        SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
        char held_buf[16];
        held_st = reader->read_at(0, {held_buf, sizeof(held_buf)}, &held_bytes, nullptr);
    });
    Defer finish_held_read {[&]() {
        fake.release_held();
        if (held_read.joinable()) {
            held_read.join();
        }
    }};
    ASSERT_TRUE(fake.wait_held());

    char buf[16];
    size_t bytes_read = 0;
    auto st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_EQ(st.code(), TStatusCode::INTERNAL_ERROR) << st;
    EXPECT_EQ(fake.closes(), 0);

    st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_EQ(st.code(), TStatusCode::INTERNAL_ERROR) << st;
    EXPECT_NE(st.to_string().find("after a failed read"), std::string::npos) << st;
    EXPECT_EQ(fake.pread_calls(), 2U);

    fake.release_held();
    held_read.join();
    ASSERT_TRUE(held_st.ok()) << held_st;
    EXPECT_EQ(held_bytes, 16U);
    EXPECT_EQ(fake.closes(), 1);

    reader.reset();
    EXPECT_EQ(fake.closes(), 1);
    EXPECT_EQ(fake.opens(), 1);
}

// A read that passed the first broken check and paused before it was counted must not use the
// handle after another read failed and closed it.
TEST(FileHandleCacheTest, ReadResumingAfterHandleClosedDoesNotUseIt) {
    file_handle_cache_test::HdfsReadFake fake({-1}, file_handle_cache_test::ReadHold::BEFORE_COUNT);
    auto* mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/read_resuming_after_close.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    FileHandleCache::Accessor accessor;
    ASSERT_NO_FATAL_FAILURE(get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit));
    auto reader = std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);

    Status paused_st;
    std::thread paused_read([&]() {
        SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
        char paused_buf[16];
        size_t paused_bytes = 0;
        paused_st = reader->read_at(0, {paused_buf, sizeof(paused_buf)}, &paused_bytes, nullptr);
    });
    Defer finish_paused_read {[&]() {
        fake.release_held();
        if (paused_read.joinable()) {
            paused_read.join();
        }
    }};
    ASSERT_TRUE(fake.wait_held());

    // The failing read is the only counted read, so it closes the handle when it ends.
    char buf[16];
    size_t bytes_read = 0;
    auto st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_EQ(st.code(), TStatusCode::INTERNAL_ERROR) << st;
    EXPECT_EQ(fake.closes(), 1);

    fake.release_held();
    paused_read.join();
    ASSERT_EQ(paused_st.code(), TStatusCode::INTERNAL_ERROR) << paused_st;
    EXPECT_NE(paused_st.to_string().find("after a failed read"), std::string::npos) << paused_st;
    EXPECT_EQ(fake.opens(), 1);
    EXPECT_EQ(fake.pread_calls(), 1U);

    reader.reset();
    EXPECT_EQ(fake.closes(), 1);
}

// After a failed read with no other read in flight, the handle is closed and not cached while the
// reader is still alive. Later reads fail, and releasing the reader does not close it again.
TEST(FileHandleCacheTest, BrokenHandleDestroyedWhenLastReadEnds) {
    file_handle_cache_test::HdfsReadFake fake({-1});
    auto* mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/broken_handle_last_read.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    FileHandleCache::Accessor accessor;
    ASSERT_NO_FATAL_FAILURE(get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit));
    auto reader = std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);

    char buf[16];
    size_t bytes_read = 0;
    auto st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_EQ(st.code(), TStatusCode::INTERNAL_ERROR) << st;
    EXPECT_EQ(fake.closes(), 1);
    FileHandleCache::Accessor next;
    ASSERT_NO_FATAL_FAILURE(get_handle(*cache, mock_fs, fname, mtime, &next, &cache_hit));
    EXPECT_FALSE(cache_hit);

    st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_EQ(st.code(), TStatusCode::INTERNAL_ERROR) << st;
    EXPECT_NE(st.to_string().find("after a failed read"), std::string::npos) << st;
    EXPECT_EQ(fake.pread_calls(), 1U);

    reader.reset();
    EXPECT_EQ(fake.closes(), 1);
}

// A reader whose reads succeed returns its open handle to the cache when it is released.
TEST(FileHandleCacheTest, HealthyReaderReturnsHandleToCache) {
    file_handle_cache_test::HdfsReadFake fake({16});
    auto* mock_fs = reinterpret_cast<hdfsFS>(static_cast<uintptr_t>(0x1));
    auto cache = make_test_cache();
    const std::string fname = "/test/healthy_reader_released.parquet";
    constexpr int64_t mtime = 12345;

    bool cache_hit = false;
    FileHandleCache::Accessor accessor;
    ASSERT_NO_FATAL_FAILURE(get_handle(*cache, mock_fs, fname, mtime, &accessor, &cache_hit));
    auto reader = std::make_shared<HdfsFileReader>(Path(fname), "hdfs", std::move(accessor), mtime);

    char buf[16];
    size_t bytes_read = 0;
    auto st = reader->read_at(0, {buf, sizeof(buf)}, &bytes_read, nullptr);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(bytes_read, sizeof(buf));

    reader.reset();
    EXPECT_EQ(fake.closes(), 0);
    FileHandleCache::Accessor next;
    ASSERT_NO_FATAL_FAILURE(get_handle(*cache, mock_fs, fname, mtime, &next, &cache_hit));
    EXPECT_TRUE(cache_hit);
    EXPECT_NE(next.get()->file(), nullptr);
}

#endif // USE_HADOOP_HDFS

} // namespace doris::io
