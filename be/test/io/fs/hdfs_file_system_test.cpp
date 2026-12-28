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

#include "io/fs/hdfs_file_system.h"

#include <gtest/gtest.h>

#include <map>
#include <string>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/Status_types.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/cache/file_block.h"
#include "io/cache/file_cache_common.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_writer.h"
#include "io/fs/hdfs_file_writer.h"
#include "io/fs/local_file_system.h"
#include "testutil/scoped_file_cache.h"
#include "util/defer_op.h"

namespace doris {

static constexpr std::string_view test_dir = "ut_dir/hdfs_test";

TEST(HdfsFileSystemTest, RejectsCacheBlockSizeNotDividingHdfsBatch) {
    EXPECT_TRUE(io::validate_hdfs_write_batch_buffer_size(1, 1024 * 1024).ok());
    EXPECT_TRUE(io::validate_hdfs_write_batch_buffer_size(1, 256 * 1024).ok());
    EXPECT_FALSE(io::validate_hdfs_write_batch_buffer_size(1, 640 * 1024).ok());
    EXPECT_FALSE(io::validate_hdfs_write_batch_buffer_size(1, 2 * 1024 * 1024).ok());
}

TEST(HdfsFileSystemTest, Write) {
    Status st;
    const auto& local_fs = io::global_local_filesystem();
    st = local_fs->delete_directory(test_dir);
    ASSERT_TRUE(st.ok()) << st;
    st = local_fs->create_directory(test_dir);
    ASSERT_TRUE(st.ok()) << st;

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();

    io::FileWriterPtr local_file_writer;
    st = local_fs->create_file(fmt::format("{}/mock_hdfs_file", test_dir), &local_file_writer);
    ASSERT_TRUE(st.ok()) << st;

    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "HdfsFileWriter::close::hdfsHSync",
            [](auto&& args) {
                auto* ret = try_any_cast_ret<int>(args);
                ret->first = 0; // noop, return success
                ret->second = true;
            },
            &guard1);

    SyncPoint::CallbackGuard guard2;
    sp->set_call_back(
            "HdfsFileWriter::close::hdfsCloseFile",
            [&](auto&& args) {
                auto st = local_file_writer->close();
                ASSERT_TRUE(st.ok()) << st;
                auto* ret = try_any_cast_ret<int>(args);
                ret->first = 0; // return success
                ret->second = true;
            },
            &guard2);

    SyncPoint::CallbackGuard guard3;
    sp->set_call_back(
            "HdfsFileWriter::append_hdfs_file::hdfsWrite",
            [&](auto&& args) {
                auto content = try_any_cast<std::string_view>(args[0]);
                auto st = local_file_writer->append({content.data(), content.size()});
                ASSERT_TRUE(st.ok()) << st;
                auto* ret = try_any_cast_ret<int>(args);
                ret->first = content.size(); // return bytes written
                ret->second = true;
            },
            &guard3);

    SyncPoint::CallbackGuard guard4;
    sp->set_call_back(
            "HdfsFileWriter::finalize::hdfsFlush",
            [](auto&& args) {
                auto* ret = try_any_cast_ret<int>(args);
                ret->first = 0; // noop, return success
                ret->second = true;
            },
            &guard4);

    constexpr size_t MB = 1024 * 1024;
    test::ScopedFileCache cache;
    const auto saved_batch_size_mb = config::hdfs_write_batch_buffer_size_mb;
    Defer restore_batch_size {
            [&] { config::hdfs_write_batch_buffer_size_mb = saved_batch_size_mb; }};
    auto settings = io::get_file_cache_settings(32 * MB, 0);
    settings.storage = "memory";
    settings.max_file_block_size = MB;
    ASSERT_TRUE(cache.factory().create_file_cache("memory", settings).ok());
    config::hdfs_write_batch_buffer_size_mb = 1;

    io::FileWriterOptions opts {.write_file_cache = true};
    auto hdfs_file_writer = std::make_unique<io::HdfsFileWriter>("mock_hdfs_file", nullptr, nullptr,
                                                                 "fs_name", &opts);

    std::string content_1000(1000, 'a');
    std::string content_1M(MB, 'b');
    std::string content_2M(2 * MB, 'c');

    for (int i = 0; i < 1200; ++i) {
        st = hdfs_file_writer->append(content_1000);
        ASSERT_TRUE(st.ok()) << st;
    }

    st = hdfs_file_writer->append(content_1M);
    ASSERT_TRUE(st.ok()) << st;

    st = hdfs_file_writer->append(content_2M);
    ASSERT_TRUE(st.ok()) << st;

    st = hdfs_file_writer->close();
    ASSERT_TRUE(st.ok()) << st;

    // Check mock file content
    io::FileReaderSPtr local_file_reader;
    st = local_fs->open_file(fmt::format("{}/mock_hdfs_file", test_dir), &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(hdfs_file_writer->bytes_appended(), local_file_reader->size());

    auto buf = std::make_unique<char[]>(1024 * 1024 * 2);
    size_t bytes_read;
    size_t offset = 0;
    for (int i = 0; i < 1200; ++i) {
        st = local_file_reader->read_at(offset, {buf.get(), content_1000.size()}, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(bytes_read, content_1000.size());
        ASSERT_EQ(std::string_view(buf.get(), bytes_read), content_1000);
        offset += bytes_read;
    }
    st = local_file_reader->read_at(offset, {buf.get(), content_1M.size()}, &bytes_read);
    ASSERT_EQ(bytes_read, content_1M.size());
    offset += bytes_read;
    ASSERT_EQ(std::string_view(buf.get(), bytes_read), content_1M);
    st = local_file_reader->read_at(offset, {buf.get(), content_2M.size()}, &bytes_read);
    ASSERT_EQ(bytes_read, content_2M.size());
    ASSERT_EQ(std::string_view(buf.get(), bytes_read), content_2M);
    offset += bytes_read;

    const auto key = io::BlockFileCache::hash("mock_hdfs_file");
    const auto blocks = cache.factory().get_by_path(key)->get_blocks_by_key(key);
    size_t cached_bytes = 0;
    for (const auto& [block_offset, block] : blocks) {
        ASSERT_EQ(cached_bytes, block_offset);
        std::string cached(block->range().size(), '\0');
        std::string expected(cached.size(), '\0');
        ASSERT_TRUE(block->read(Slice(cached), 0).ok());
        ASSERT_TRUE(local_file_reader->read_at(block_offset, Slice(expected), &bytes_read).ok());
        ASSERT_EQ(bytes_read, cached.size());
        EXPECT_EQ(0, cached.compare(expected)) << "cache block at offset " << block_offset;
        cached_bytes += cached.size();
    }
    EXPECT_EQ(local_file_reader->size(), cached_bytes);

    st = local_fs->delete_directory(test_dir);
}

// Guarded: the enable_java_support check is compiled out on libhdfs3 builds.
#ifdef USE_HADOOP_HDFS
// create() returns error when java support is disabled.
TEST(HdfsFileSystemTest, CreateFailsWhenJavaSupportDisabled) {
    const bool old_enable_java_support = config::enable_java_support;
    config::enable_java_support = false;
    Defer defer {[&]() { config::enable_java_support = old_enable_java_support; }};
    std::map<std::string, std::string> properties;
    auto res = io::HdfsFileSystem::create(properties, "hdfs://namenode:8020", "test_id", "/");
    ASSERT_FALSE(res.has_value());
    EXPECT_NE(res.error().to_string().find("enable_java_support"), std::string::npos);
}
#endif

// open_file_internal returns IOError when _fs_handler is null.
TEST(HdfsFileSystemTest, OpenFileFailsWithoutHandler) {
    THdfsParams params;
    io::HdfsFileSystem fs(params, "hdfs://namenode:8020", "test_id", "/");
    io::FileReaderSPtr reader;
    auto st = fs.open_file_internal("/test/file.parquet", &reader, io::FileReaderOptions::DEFAULT);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::IO_ERROR);
}

// file_size_impl returns IOError when _fs_handler is null.
TEST(HdfsFileSystemTest, FileSizeFailsWithoutHandler) {
    THdfsParams params;
    io::HdfsFileSystem fs(params, "hdfs://namenode:8020", "test_id", "/");
    int64_t file_size = 0;
    auto st = fs.file_size_impl("/test/file.parquet", &file_size);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::IO_ERROR);
}

// exists_impl returns IOError when _fs_handler is null.
TEST(HdfsFileSystemTest, ExistsFailsWithoutHandler) {
    THdfsParams params;
    io::HdfsFileSystem fs(params, "hdfs://namenode:8020", "test_id", "/");
    bool exists = false;
    auto st = fs.exists_impl("/test/file.parquet", &exists);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::IO_ERROR);
}

// create_directory_impl returns IOError when _fs_handler is null.
TEST(HdfsFileSystemTest, CreateDirectoryFailsWithoutHandler) {
    THdfsParams params;
    io::HdfsFileSystem fs(params, "hdfs://namenode:8020", "test_id", "/");
    auto st = fs.create_directory_impl("/test/dir", false);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::IO_ERROR);
}

// rename_impl returns IOError when _fs_handler is null.
TEST(HdfsFileSystemTest, RenameFailsWithoutHandler) {
    THdfsParams params;
    io::HdfsFileSystem fs(params, "hdfs://namenode:8020", "test_id", "/");
    auto st = fs.rename_impl("/test/old.parquet", "/test/new.parquet");
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(st.code(), TStatusCode::IO_ERROR);
}

} // namespace doris
