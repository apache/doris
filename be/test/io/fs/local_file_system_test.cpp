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

#include "io/fs/local_file_system.h"

#include <butil/iobuf.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/uio.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_writer.h"
#include "util/slice.h"

namespace doris {

static constexpr std::string_view test_dir = "ut_dir/local_fs_test";

class LocalFileSystemTest : public testing::Test {
public:
    void SetUp() override {
        Status st;
        st = io::global_local_filesystem()->delete_directory(test_dir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(test_dir);
        ASSERT_TRUE(st.ok()) << st;
    }

    void TearDown() override {
        Status st;
        st = io::global_local_filesystem()->delete_directory(test_dir);
        EXPECT_TRUE(st.ok()) << st;
    }
};

bool check_exist(const std::string& path) {
    bool res = false;
    auto st = io::global_local_filesystem()->exists(path, &res);
    EXPECT_TRUE(st.ok()) << st;
    return res;
}

Status save_string_file(const std::string& path, const std::string& content) {
    io::FileWriterPtr file_writer;
    RETURN_IF_ERROR(io::global_local_filesystem()->create_file(path, &file_writer));
    RETURN_IF_ERROR(file_writer->append(content));
    return file_writer->close();
}

TEST_F(LocalFileSystemTest, WriteRead) {
    auto fname = fmt::format("{}/abc", test_dir);
    io::FileWriterPtr file_writer;
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;
    Slice field1("123456789");
    st = file_writer->append(field1);
    ASSERT_TRUE(st.ok()) << st;

    std::string buf;
    for (int i = 0; i < 100; ++i) {
        buf.push_back((char)i);
    }
    st = file_writer->append(buf);
    ASSERT_TRUE(st.ok()) << st;
    Slice abc("abc");
    Slice bcd("bcd");
    Slice slices[2] {abc, bcd};
    st = file_writer->appendv(slices, 2);
    ASSERT_TRUE(st.ok()) << st;
    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(file_writer->bytes_appended(), 115);

    int64_t fsize;
    st = io::global_local_filesystem()->file_size(fname, &fsize);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(115, fsize);
    {
        io::FileReaderSPtr file_reader;
        st = io::global_local_filesystem()->open_file(fname, &file_reader);
        ASSERT_TRUE(st.ok()) << st;

        char mem[1024];
        Slice slice1(mem, 9);
        Slice slice2(mem + 9, 100);
        Slice slice3(mem + 9 + 100, 3);
        Slice slice4(mem + 9 + 100 + 3, 3);
        size_t bytes_read = 0;
        st = file_reader->read_at(0, slice1, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(9, bytes_read);
        EXPECT_EQ(std::string_view(slice1.data, slice1.size), "123456789");
        st = file_reader->read_at(9, slice2, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(100, bytes_read);
        for (int i = 0; i < 100; ++i) {
            EXPECT_EQ((int)slice2.data[i], i);
        }

        st = file_reader->read_at(109, slice3, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(3, bytes_read);
        EXPECT_EQ(std::string_view(slice3.data, slice3.size), "abc");
        st = file_reader->read_at(112, slice4, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(3, bytes_read);
        EXPECT_EQ(std::string_view(slice4.data, slice4.size), "bcd");

        st = file_reader->close();
        ASSERT_TRUE(st.ok()) << st;
    }
}

TEST_F(LocalFileSystemTest, WriteReadIOBuf) {
    auto fname = fmt::format("{}/append_iobuf", test_dir);
    io::FileWriterPtr file_writer;
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;

    auto* local_writer = dynamic_cast<io::LocalFileWriter*>(file_writer.get());
    ASSERT_NE(local_writer, nullptr);

    butil::IOBuf payload;
    payload.append("ab", 2);
    payload.append("cdef", 4);
    payload.append("gh", 2);
    st = local_writer->append_iobuf(payload);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(file_writer->bytes_appended(), 8);

    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;

    int64_t fsize = 0;
    st = io::global_local_filesystem()->file_size(fname, &fsize);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(fsize, 8);

    io::FileReaderSPtr file_reader;
    st = io::global_local_filesystem()->open_file(fname, &file_reader);
    ASSERT_TRUE(st.ok()) << st;

    char buf[8];
    size_t bytes_read = 0;
    st = file_reader->read_at(0, {buf, sizeof(buf)}, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, sizeof(buf));
    EXPECT_EQ(std::string_view(buf, sizeof(buf)), "abcdefgh");

    butil::IOBuf read_buf;
    st = file_reader->read_at_iobuf(2, 4, &read_buf, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, 4);
    EXPECT_EQ(read_buf.to_string(), "cdef");
}

TEST_F(LocalFileSystemTest, AppendEmptyIOBuf) {
    auto fname = fmt::format("{}/append_empty_iobuf", test_dir);
    io::FileWriterPtr file_writer;
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;

    auto* local_writer = dynamic_cast<io::LocalFileWriter*>(file_writer.get());
    ASSERT_NE(local_writer, nullptr);

    butil::IOBuf payload;
    st = local_writer->append_iobuf(payload);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(file_writer->bytes_appended(), 0);

    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;

    int64_t fsize = -1;
    st = io::global_local_filesystem()->file_size(fname, &fsize);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(fsize, 0);
}

TEST_F(LocalFileSystemTest, AppendIOBufToClosedWriter) {
    auto fname = fmt::format("{}/append_iobuf_closed", test_dir);
    io::FileWriterPtr file_writer;
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;

    auto* local_writer = dynamic_cast<io::LocalFileWriter*>(file_writer.get());
    ASSERT_NE(local_writer, nullptr);

    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;

    butil::IOBuf payload;
    payload.append("ab", 2);
    st = local_writer->append_iobuf(payload);
    ASSERT_FALSE(st.ok()) << st;
}

TEST_F(LocalFileSystemTest, AppendIOBufRetriesOnEintr) {
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();

    auto fname = fmt::format("{}/append_iobuf_eintr", test_dir);
    io::FileWriterPtr file_writer;
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;

    auto* local_writer = dynamic_cast<io::LocalFileWriter*>(file_writer.get());
    ASSERT_NE(local_writer, nullptr);

    int retry = 2;
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "LocalFileWriter::cut_into_file_descriptor",
            [&retry](auto&& args) {
                if (retry-- > 0) {
                    auto* ret = try_any_cast_ret<ssize_t>(args);
                    ret->first = -1;
                    ret->second = true;
                    errno = EINTR;
                } else {
                    auto* ret = try_any_cast_ret<ssize_t>(args);
                    ret->second = false;
                }
            },
            &guard1);

    butil::IOBuf payload;
    payload.append("ab", 2);
    payload.append("cd", 2);
    st = local_writer->append_iobuf(payload);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(file_writer->bytes_appended(), 4);

    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;

    io::FileReaderSPtr file_reader;
    st = io::global_local_filesystem()->open_file(fname, &file_reader);
    ASSERT_TRUE(st.ok()) << st;

    char buf[4];
    size_t bytes_read = 0;
    st = file_reader->read_at(0, {buf, sizeof(buf)}, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, sizeof(buf));
    EXPECT_EQ(std::string_view(buf, sizeof(buf)), "abcd");
}

TEST_F(LocalFileSystemTest, Exist) {
    auto fname = fmt::format("{}/abc", test_dir);
    ASSERT_FALSE(check_exist(fname));
    io::FileWriterPtr file_writer;
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;
    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(check_exist(fname));
}

TEST_F(LocalFileSystemTest, GetInodeInfo) {
    size_t total = 0;
    size_t available = 0;
    Status st;
    struct statvfs vfs {};
    // The inode total is not a constant on every file system. APFS reports the free inodes as
    // 40 x the free blocks of the container, so f_files changes whenever any process creates or
    // deletes a file or allocates or frees space, e.g. by 40 when another process allocates one
    // block between the two reads. Retry until a statvfs() taken right after get_inode_info()
    // sees the same total.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        st = io::global_local_filesystem()->get_inode_info(test_dir, &total, &available);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(::statvfs(std::string(test_dir).c_str(), &vfs), 0);
    } while (total != vfs.f_files && std::chrono::steady_clock::now() < deadline);
    // Some file systems (e.g. btrfs) allocate inodes dynamically and report a total of 0, so only
    // the relation between the two values is portable.
    EXPECT_GE(total, available);
    // The free inode count changes concurrently, so only cross-check the total.
    EXPECT_EQ(total, vfs.f_files);

    st = io::global_local_filesystem()->get_inode_info(fmt::format("{}/not_exist", test_dir),
                                                       &total, &available);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is<ErrorCode::NOT_FOUND>()) << st;
}

TEST_F(LocalFileSystemTest, List) {
    io::FileWriterPtr file_writer;
    auto fname = fmt::format("{}/abc", test_dir);
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;
    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(check_exist(fname));
    std::vector<io::FileInfo> files;
    bool exists;
    st = io::global_local_filesystem()->list(fname, false, &files, &exists);
    ASSERT_FALSE(st.ok()) << st; // Not a dir, can not list

    auto dname = fmt::format("{}/dir/dir1/dir2", test_dir);
    st = io::global_local_filesystem()->create_directory(dname);
    ASSERT_TRUE(st.ok()) << st;
    files.clear();
    st = io::global_local_filesystem()->list(dname, false, &files, &exists);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(files.empty());
    for (int i = 0; i < 10; ++i) {
        st = save_string_file(fmt::format("{}/{}", dname, i), "abc");
        ASSERT_TRUE(st.ok()) << st;
    }
    files.clear();
    st = io::global_local_filesystem()->list(dname, false, &files, &exists);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(files.size(), 10);
    std::sort(files.begin(), files.end(),
              [](auto&& file1, auto&& file2) { return file1.file_name < file2.file_name; });
    for (int i = 0; i < 10; ++i) {
        ASSERT_EQ(std::to_string(i), files[i].file_name);
    }
}

TEST_F(LocalFileSystemTest, Delete) {
    io::FileWriterPtr file_writer;
    auto fname = fmt::format("{}/abc", test_dir);
    auto st = save_string_file(fname, "abc");
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(check_exist(fname));
    st = io::global_local_filesystem()->delete_directory(fname);
    ASSERT_FALSE(st.ok()) << st;
    st = io::global_local_filesystem()->delete_file(fname);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_FALSE(check_exist(fname));
    st = io::global_local_filesystem()->delete_file(fname);
    ASSERT_TRUE(st.ok()) << st; // Delete non-existed file is ok

    auto dname = fmt::format("{}/dir/dir1/dir2", test_dir);
    st = io::global_local_filesystem()->create_directory(dname);
    ASSERT_TRUE(st.ok()) << st;
    for (int i = 0; i < 10; ++i) {
        st = save_string_file(fmt::format("{}/{}", dname, i), "abc");
        ASSERT_TRUE(st.ok()) << st;
    }
    st = io::global_local_filesystem()->delete_file(dname);
    ASSERT_FALSE(st.ok()) << st;
    st = io::global_local_filesystem()->delete_directory(dname);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_FALSE(check_exist(dname));
    st = io::global_local_filesystem()->delete_directory(dname);
    ASSERT_TRUE(st.ok()) << st;                                     // Delete non-existed dir is ok
    ASSERT_TRUE(check_exist(fmt::format("{}/dir/dir1", test_dir))); // Parent should exist
}

TEST_F(LocalFileSystemTest, DeleteEmptyDirectory) {
    auto empty_dir = fmt::format("{}/empty_dir", test_dir);
    auto st = io::global_local_filesystem()->create_directory(empty_dir);
    ASSERT_TRUE(st.ok()) << st;

    st = io::global_local_filesystem()->delete_empty_directory(empty_dir);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_FALSE(check_exist(empty_dir));
    st = io::global_local_filesystem()->delete_empty_directory(empty_dir);
    ASSERT_TRUE(st.ok()) << st;

    auto non_empty_dir = fmt::format("{}/non_empty_dir", test_dir);
    auto child_file = fmt::format("{}/child", non_empty_dir);
    st = io::global_local_filesystem()->create_directory(non_empty_dir);
    ASSERT_TRUE(st.ok()) << st;
    st = save_string_file(child_file, "abc");
    ASSERT_TRUE(st.ok()) << st;

    st = io::global_local_filesystem()->delete_empty_directory(non_empty_dir);
    ASSERT_FALSE(st.ok()) << st;
    ASSERT_TRUE(check_exist(non_empty_dir));
    ASSERT_TRUE(check_exist(child_file));
}

TEST_F(LocalFileSystemTest, AbnormalFileWriter) {
    auto fname = fmt::format("{}/abc", test_dir);
    {
        io::FileWriterPtr file_writer;
        auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
        ASSERT_TRUE(st.ok()) << st;
        st = file_writer->append("abc");
        ASSERT_TRUE(st.ok()) << st;
        // ~LocalFileWriter
    }
    ASSERT_FALSE(check_exist(fname));
    io::FileReaderSPtr file_reader;
    auto st = io::global_local_filesystem()->open_file(fname, &file_reader);
    ASSERT_FALSE(st.ok()) << st; // Cannot open non-existed file

    io::FileWriterPtr file_writer;
    st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;
    st = file_writer->append("abc");
    ASSERT_TRUE(st.ok()) << st;
    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;
    st = file_writer->append("abc");
    ASSERT_FALSE(st.ok()) << st;
    ASSERT_EQ(file_writer->bytes_appended(), 3);
    st = io::global_local_filesystem()->open_file(fname, &file_reader);
    ASSERT_TRUE(st.ok()) << st;
    char buf[1024];
    size_t bytes_read;
    st = file_reader->read_at(0, {buf, 3}, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, 3);
    EXPECT_EQ(std::string_view(buf, 3), "abc");
    st = file_reader->read_at(3, {buf + 3, 1}, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, 0);
}

TEST_F(LocalFileSystemTest, AbnormalWriteRead) {
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();

    // Test EIO
    auto fname = fmt::format("{}/abc", test_dir);
    io::FileWriterPtr file_writer;
    auto st = io::global_local_filesystem()->create_file(fname, &file_writer);
    ASSERT_TRUE(st.ok()) << st;
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "LocalFileWriter::writev",
            [](auto&& args) {
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = -1;
                ret->second = true;
                errno = EIO;
            },
            &guard1);
    st = file_writer->append("abc");
    ASSERT_FALSE(st.ok()) << st;

    // Test EINTR
    int retry = 2;
    sp->set_call_back(
            "LocalFileWriter::writev",
            [&retry](auto&& args) {
                if (retry-- > 0) {
                    auto* ret = try_any_cast_ret<ssize_t>(args);
                    ret->first = -1;
                    ret->second = true;
                    errno = EINTR;
                } else {
                    auto* ret = try_any_cast_ret<ssize_t>(args);
                    ret->second = false;
                }
            },
            &guard1);
    st = file_writer->append("abc");
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(file_writer->bytes_appended(), 3);

    // Test partial write
    std::vector<Slice> content {"defg", "hijklmn", "opqrstu", "vwxyz"};
    std::vector<std::vector<iovec>> partial_content {
            {{content[0].data, 4}, {content[1].data, 2}},
            {{content[1].data + 2, 5}},
            {{content[2].data, 4}},
            {{content[2].data + 4, 3}, {content[3].data, 5}}};
    size_t idx = 0;
    sp->set_call_back(
            "LocalFileWriter::writev",
            [&partial_content, &idx](auto&& args) {
                // Mock partial write
                auto fd = try_any_cast<int>(args[0]);
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = ::writev(fd, partial_content[idx].data(), partial_content[idx].size());
                ret->second = true;
                ++idx;
            },
            &guard1);
    st = file_writer->appendv(content.data(), content.size());
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(file_writer->bytes_appended(), 26);

    st = file_writer->close();
    ASSERT_TRUE(st.ok()) << st;

    io::FileReaderSPtr file_reader;
    st = io::global_local_filesystem()->open_file(fname, &file_reader);
    ASSERT_TRUE(st.ok()) << st;
    char buf[1024];
    size_t bytes_read = 0;
    st = file_reader->read_at(0, {buf, 26}, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, 26);
    EXPECT_EQ(std::string_view(buf, 26), "abcdefghijklmnopqrstuvwxyz");

    // Test EIO
    SyncPoint::CallbackGuard guard2;
    sp->set_call_back(
            "LocalFileReader::pread",
            [](auto&& args) {
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = -1;
                ret->second = true;
                errno = EIO;
            },
            &guard2);
    st = file_reader->read_at(0, {buf, 26}, &bytes_read);
    ASSERT_FALSE(st.ok()) << st;

    // Test EINTR
    retry = 2;
    sp->set_call_back(
            "LocalFileReader::pread",
            [&retry](auto&& args) {
                if (retry-- > 0) {
                    auto* ret = try_any_cast_ret<ssize_t>(args);
                    ret->first = -1;
                    ret->second = true;
                    errno = EINTR;
                } else {
                    auto* ret = try_any_cast_ret<ssize_t>(args);
                    ret->second = false;
                }
            },
            &guard2);
    memset(buf, 0, sizeof(buf));
    st = file_reader->read_at(0, {buf, 26}, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, 26);
    EXPECT_EQ(std::string_view(buf, 26), "abcdefghijklmnopqrstuvwxyz");

    // Test partial read
    size_t offset = 0;
    sp->set_call_back(
            "LocalFileReader::pread",
            [&offset](auto&& args) {
                // Mock partial read
                auto fd = try_any_cast<int>(args[0]);
                auto* buf = try_any_cast<char*>(args[1]);
                auto* ret = try_any_cast_ret<ssize_t>(args);
                ret->first = ::pread(fd, buf, 5, offset);
                ret->second = true;
                offset += ret->first;
            },
            &guard2);
    memset(buf, 0, sizeof(buf));
    st = file_reader->read_at(0, {buf, 26}, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(bytes_read, 26);
    EXPECT_EQ(std::string_view(buf, 26), "abcdefghijklmnopqrstuvwxyz");
}

TEST_F(LocalFileSystemTest, TestGlob) {
    // safe_glob() resolves patterns under config::user_files_secure_path (${DORIS_HOME} by
    // default), so create the files there. The fixed "./be/ut_build_ASAN/test/" it used before
    // matched that directory only when the test ran from the repository root of an ASAN build,
    // with run-be-ut.sh's DORIS_HOME.
    std::string path = config::user_files_secure_path + "/file_path/";
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(path).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(path + "1").ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(path + "2").ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(path + "3").ok());

    auto st = save_string_file(path + "1/f1.txt", "just test");
    ASSERT_TRUE(st.ok()) << st;
    st = save_string_file(path + "1/f2.txt", "just test");
    ASSERT_TRUE(st.ok()) << st;
    st = save_string_file(path + "f3.txt", "just test");
    ASSERT_TRUE(st.ok()) << st;

    std::vector<io::FileInfo> files;
    EXPECT_FALSE(io::global_local_filesystem()->safe_glob("./../*.txt", &files).ok());
    EXPECT_FALSE(io::global_local_filesystem()->safe_glob("/*.txt", &files).ok());
    EXPECT_TRUE(io::global_local_filesystem()->safe_glob("./file_path/1/*.txt", &files).ok());
    EXPECT_EQ(2, files.size());
    files.clear();
    EXPECT_TRUE(io::global_local_filesystem()->safe_glob("./file_path/*/*.txt", &files).ok());
    EXPECT_EQ(2, files.size());

    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(path).ok());
}

TEST_F(LocalFileSystemTest, TestConvertToAbsPath) {
    io::Path abs_path;
    Status st;

    // suppurt path:
    st = doris::io::LocalFileSystem::convert_to_abs_path("/abc/def", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("/abc/def", abs_path);

    st = doris::io::LocalFileSystem::convert_to_abs_path("file:/def/hij", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("/def/hij", abs_path);

    st = doris::io::LocalFileSystem::convert_to_abs_path("file://host:80/hij/abc", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("/hij/abc", abs_path);

    st = doris::io::LocalFileSystem::convert_to_abs_path("file://host/abc/def", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("/abc/def", abs_path);

    st = doris::io::LocalFileSystem::convert_to_abs_path("file:///def", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("/def", abs_path);

    st = doris::io::LocalFileSystem::convert_to_abs_path("file:///", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("/", abs_path);

    st = doris::io::LocalFileSystem::convert_to_abs_path("file://auth/", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("/", abs_path);

    st = doris::io::LocalFileSystem::convert_to_abs_path("abc", abs_path);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ("abc", abs_path);

    // not support path:
    st = doris::io::LocalFileSystem::convert_to_abs_path("file://auth", abs_path);
    ASSERT_TRUE(!st.ok());

    st = doris::io::LocalFileSystem::convert_to_abs_path("fileee:/abc", abs_path);
    ASSERT_TRUE(!st.ok());

    st = doris::io::LocalFileSystem::convert_to_abs_path("hdfs:///abc", abs_path);
    ASSERT_TRUE(!st.ok());

    st = doris::io::LocalFileSystem::convert_to_abs_path("hdfs:/abc", abs_path);
    ASSERT_TRUE(!st.ok());
}

TEST_F(LocalFileSystemTest, TestEqualOrSubPath) {
    EXPECT_TRUE(io::LocalFileSystem::equal_or_sub_path("/data/store", "/data/store"));
    EXPECT_TRUE(io::LocalFileSystem::equal_or_sub_path("/data/store", "/data/store/snapshot"));
    EXPECT_TRUE(io::LocalFileSystem::equal_or_sub_path("/data/store/./snapshot",
                                                       "/data/store/snapshot/dir/../dir"));
    EXPECT_FALSE(io::LocalFileSystem::equal_or_sub_path("/data/store1", "/data/store11/snapshot"));
    EXPECT_FALSE(io::LocalFileSystem::equal_or_sub_path("/data/store/snapshot", "/data/store"));
}
} // namespace doris
