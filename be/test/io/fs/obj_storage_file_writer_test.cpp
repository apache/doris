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

#include "io/fs/obj_storage_file_writer.h"

#include <aws/core/utils/HashingUtils.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/CompletedPart.h>
#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <aws/s3/model/UploadPartRequest.h>
#include <fmt/format.h>
#include <gen_cpp/Status_types.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <any>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <system_error>
#include <thread>
#include <type_traits>
#include <unordered_map>

#include "common/config.h"
#include "common/status.h"
#include "cpp/obj-storage/client/s3_obj_storage_client.h"
#include "cpp/sync_point.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "io/fs/obj_storage_file_buffer.h"
#include "io/fs/obj_storage_file_system.h"
#include "io/io_common.h"
#include "runtime/exec_env.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "testutil/mock/obj_storage_client_test_stub.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/thread.h"
#include "util/threadpool.h"
#include "util/uuid_generator.h"

using namespace doris::io;

namespace doris {

static std::shared_ptr<io::ObjStorageFileSystem> obj_fs {nullptr};

// This MockS3Client is only responsible for handling normal situations,
// while error injection is left to other macros to resolve
class MockS3Client {
public:
    MockS3Client() = default;
    ~MockS3Client() = default;

    Aws::S3::Model::CreateMultipartUploadOutcome create_multi_part_upload(
            const Aws::S3::Model::CreateMultipartUploadRequest request) {
        auto uuid = UUIDGenerator::instance()->next_uuid();
        std::stringstream ss;
        ss << uuid;
        upload_id = ss.str();
        bucket = request.GetBucket();
        key = request.GetKey();
        auto result = Aws::S3::Model::CreateMultipartUploadResult();
        result.SetUploadId(upload_id);
        auto outcome = Aws::S3::Model::CreateMultipartUploadOutcome(std::move(result));
        return outcome;
    }

    Aws::S3::Model::AbortMultipartUploadOutcome abort_multi_part_upload(
            const Aws::S3::Model::AbortMultipartUploadRequest& request) {
        if (request.GetKey() != key || request.GetBucket() != bucket ||
            upload_id != request.GetUploadId()) {
            return Aws::S3::Model::AbortMultipartUploadOutcome(
                    Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::NO_SUCH_UPLOAD,
                                                             false));
        }
        uploaded_parts.clear();
        return Aws::S3::Model::AbortMultipartUploadOutcome(
                Aws::S3::Model::AbortMultipartUploadResult());
    }

    Aws::S3::Model::UploadPartOutcome upload_part(const Aws::S3::Model::UploadPartRequest& request,
                                                  std::string_view buf) {
        if (request.GetKey() != key || request.GetBucket() != bucket ||
            upload_id != request.GetUploadId()) {
            return Aws::S3::Model::UploadPartOutcome(Aws::Client::AWSError<Aws::S3::S3Errors>(
                    Aws::S3::S3Errors::NO_SUCH_UPLOAD, false));
        }
        if (request.ContentMD5HasBeenSet()) {
            const auto& origin_md5 = request.GetContentMD5();
            auto content = request.GetBody();
            Aws::Utils::ByteBuffer part_md5(Aws::Utils::HashingUtils::CalculateMD5(*content));
            const auto& md5 = Aws::Utils::HashingUtils::Base64Encode(part_md5);
            if (origin_md5 != md5) {
                return Aws::S3::Model::UploadPartOutcome(Aws::Client::AWSError<Aws::S3::S3Errors>(
                        Aws::S3::S3Errors::INVALID_OBJECT_STATE, "wrong md5", "md5 not match",
                        false));
            }
        }
        {
            Slice slice {buf.data(), buf.size()};
            std::string str;
            str.resize(slice.get_size());
            std::memcpy(str.data(), slice.get_data(), slice.get_size());
            std::unique_lock lck {latch};
            uploaded_parts.insert({request.GetPartNumber(), std::move(str)});
            file_size += request.GetContentLength();
        }
        LOG_INFO("upload part size is {}", request.GetContentLength());
        return Aws::S3::Model::UploadPartOutcome(Aws::S3::Model::UploadPartResult());
    }

    Aws::S3::Model::CompleteMultipartUploadOutcome complete_multi_part_upload(
            const Aws::S3::Model::CompleteMultipartUploadRequest& request) {
        if (request.GetKey() != key || request.GetBucket() != bucket ||
            upload_id != request.GetUploadId()) {
            return Aws::S3::Model::CompleteMultipartUploadOutcome(
                    Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::NO_SUCH_UPLOAD,
                                                             false));
        }
        const auto& multi_part_upload = request.GetMultipartUpload();
        if (multi_part_upload.GetParts().size() != uploaded_parts.size()) {
            return Aws::S3::Model::CompleteMultipartUploadOutcome(
                    Aws::Client::AWSError<Aws::S3::S3Errors>(
                            Aws::S3::S3Errors::INVALID_OBJECT_STATE, "part num not match",
                            "part num not match", false));
        }
        for (size_t i = 0; i < multi_part_upload.GetParts().size(); i++) {
            if (i + 1 != multi_part_upload.GetParts().at(i).GetPartNumber()) {
                return Aws::S3::Model::CompleteMultipartUploadOutcome(
                        Aws::Client::AWSError<Aws::S3::S3Errors>(
                                Aws::S3::S3Errors::INVALID_OBJECT_STATE, "part num not coutinous",
                                "part num not coutinous", false));
            }
        }
        exists = true;
        return Aws::S3::Model::CompleteMultipartUploadOutcome(
                Aws::S3::Model::CompleteMultipartUploadResult());
    }

    Aws::S3::Model::PutObjectOutcome put_object(const Aws::S3::Model::PutObjectRequest& request,
                                                std::string_view& buf) {
        exists = true;
        file_size = request.GetContentLength();
        key = request.GetKey();
        bucket = request.GetBucket();
        Slice s {buf.data(), buf.size()};
        std::string str;
        str.resize(s.get_size());
        std::memcpy(str.data(), s.get_data(), s.get_size());
        uploaded_parts.insert({1, std::move(str)});
        return Aws::S3::Model::PutObjectOutcome(Aws::S3::Model::PutObjectResult());
    }

    Aws::S3::Model::HeadObjectOutcome head_object(
            const Aws::S3::Model::HeadObjectRequest& request) {
        if (request.GetKey() != key || request.GetBucket() != bucket || !exists) {
            auto error = Aws::Client::AWSError<Aws::S3::S3Errors>(
                    Aws::S3::S3Errors::RESOURCE_NOT_FOUND, false);
            error.SetResponseCode(Aws::Http::HttpResponseCode::NOT_FOUND);
            return Aws::S3::Model::HeadObjectOutcome(error);
        }
        auto result = Aws::S3::Model::HeadObjectResult();
        result.SetContentLength(file_size);
        return Aws::S3::Model::HeadObjectOutcome(result);
    }

    [[nodiscard]] const std::map<int64_t, std::string>& contents() const { return uploaded_parts; }

private:
    std::mutex latch;
    std::string upload_id;
    size_t file_size {0};
    std::map<int64_t, std::string> uploaded_parts;
    std::string key;
    std::string bucket;
    bool exists {false};
};

static std::shared_ptr<MockS3Client> mock_client = nullptr;

struct MockCallback {
    std::string point_name;
    std::function<void(std::vector<std::any>&&)> callback;
};

static auto test_mock_callbacks = std::array {
        MockCallback {"s3_file_writer::create_multi_part_upload",
                      [](auto&& outcome) {
                          const auto& req =
                                  try_any_cast<const Aws::S3::Model::CreateMultipartUploadRequest&>(
                                          outcome.at(0));
                          auto pair =
                                  try_any_cast_ret<Aws::S3::Model::CreateMultipartUploadOutcome>(
                                          outcome);
                          pair->second = true;
                          pair->first = mock_client->create_multi_part_upload(req);
                      }},
        MockCallback {"s3_file_writer::abort_multi_part",
                      [](auto&& outcome) {
                          const auto& req =
                                  try_any_cast<const Aws::S3::Model::AbortMultipartUploadRequest&>(
                                          outcome.at(0));
                          auto pair = try_any_cast_ret<Aws::S3::Model::AbortMultipartUploadOutcome>(
                                  outcome);
                          pair->second = true;
                          pair->first = mock_client->abort_multi_part_upload(req);
                      }},
        MockCallback {"s3_file_writer::upload_part",
                      [](auto&& outcome) {
                          const auto& req = try_any_cast<const Aws::S3::Model::UploadPartRequest&>(
                                  outcome.at(0));
                          const auto& buf = try_any_cast<std::string_view*>(outcome.at(1));
                          auto pair = try_any_cast_ret<Aws::S3::Model::UploadPartOutcome>(outcome);
                          pair->second = true;
                          pair->first = mock_client->upload_part(req, *buf);
                      }},
        MockCallback {
                "s3_file_writer::complete_multi_part",
                [](auto&& outcome) {
                    const auto& req =
                            try_any_cast<const Aws::S3::Model::CompleteMultipartUploadRequest&>(
                                    outcome.at(0));
                    auto pair = try_any_cast_ret<Aws::S3::Model::CompleteMultipartUploadOutcome>(
                            outcome);
                    pair->second = true;
                    pair->first = mock_client->complete_multi_part_upload(req);
                }},
        MockCallback {"s3_file_writer::put_object",
                      [](auto&& outcome) {
                          const auto& req = try_any_cast<const Aws::S3::Model::PutObjectRequest&>(
                                  outcome.at(0));
                          const auto& buf = try_any_cast<std::string_view*>(outcome.at(1));
                          auto pair = try_any_cast_ret<Aws::S3::Model::PutObjectOutcome>(outcome);
                          pair->second = true;
                          pair->first = mock_client->put_object(req, *buf);
                      }},
        MockCallback {"s3_file_system::head_object",
                      [](auto&& outcome) {
                          const auto& req = try_any_cast<const Aws::S3::Model::HeadObjectRequest&>(
                                  outcome.at(0));
                          auto pair = try_any_cast_ret<Aws::S3::Model::HeadObjectOutcome>(outcome);
                          pair->second = true;
                          pair->first = mock_client->head_object(req);
                      }},
        MockCallback {"s3_client_factory::create", [](auto&& outcome) {
                          auto pair = try_any_cast_ret<doris::ObjStorageClientBuildResult>(outcome);
                          pair->second = true;
                      }}};

class S3FileWriterTest : public testing::Test {
public:
    static void SetUpTestSuite() {
        auto sp = SyncPoint::get_instance();
        sp->enable_processing();
        std::for_each(test_mock_callbacks.begin(), test_mock_callbacks.end(),
                      [sp](const MockCallback& mockcallback) {
                          sp->set_call_back(mockcallback.point_name, mockcallback.callback);
                      });
        std::string cur_path = std::filesystem::current_path();
        ObjStorageResourceConfig s3_conf {
                .bucket = "fake_s3_bucket",
                .prefix = "s3_file_writer_test",
                .client = AwsObjStorageConfig {
                        .connection = {.endpoint = "fake_s3_endpoint"},
                        .auth = {.source = AccessKeyObjStorageAuth {.access_key = "fake_ak",
                                                                    .secret_key = "fake_sk"}},
                        .region = "fake_s3_region"}};
        LOG_INFO("s3 conf is {}", obj_storage_config_to_string(s3_conf.client));
        auto res = io::ObjStorageFileSystem::create(std::move(s3_conf), io::FileSystem::TMP_FS_ID);
        ASSERT_TRUE(res.has_value()) << res.error();
        obj_fs = res.value();

        std::unique_ptr<ThreadPool> _pool;
        std::ignore = ThreadPoolBuilder("s3_upload_file_thread_pool")
                              .set_min_threads(5)
                              .set_max_threads(10)
                              .build(&_pool);
        ExecEnv::GetInstance()->_obj_storage_upload_thread_pool = std::move(_pool);
    }

    static void TearDownTestSuite() {
        auto sp = SyncPoint::get_instance();
        std::for_each(test_mock_callbacks.begin(), test_mock_callbacks.end(),
                      [sp](const MockCallback& mockcallback) {
                          sp->clear_call_back(mockcallback.point_name);
                      });
        sp->disable_processing();
        ExecEnv::GetInstance()->_obj_storage_upload_thread_pool.reset();
        // Release the suite's S3 client before exit-time destruction of AWS logging globals.
        // The upload pool has stopped, so no upload can still use this filesystem.
        obj_fs.reset();
    }
};

// The writers are created with options, but this suite registers no file cache, so keep
// FileWriter::init_cache_builder() from looking one up. A test that needs the cache switches it on
// itself.
DORIS_TEST_SUITE_CONFIG(S3FileWriterTest) {
    config::enable_file_cache = false;
}

DORIS_TEST_CONFIG(S3FileWriterTest, DisableFileCacheWriteFromS3FileWriter) {
    config::enable_file_cache = true;
    config::enable_file_cache_write_from_s3_file_writer = false;
}

TEST_F(S3FileWriterTest, DisableFileCacheWriteFromS3FileWriter) {
    bool upload_called = false;
    bool cache_allocator_called = false;
    bool completion_called = false;

    OperationState state(
            [&completion_called](Status status) {
                EXPECT_TRUE(status.ok()) << status;
                completion_called = true;
                return false;
            },
            [] { return false; });
    UploadFileBuffer buffer([&upload_called](UploadFileBuffer&) { upload_called = true; },
                            std::move(state), 0,
                            [&cache_allocator_called]() -> FileBlocksHolderPtr {
                                cache_allocator_called = true;
                                return nullptr;
                            });

    std::string data = "test data";
    ASSERT_TRUE(buffer.append_data(Slice(data)).ok());
    buffer.on_upload();

    EXPECT_TRUE(upload_called);
    EXPECT_TRUE(completion_called);
    EXPECT_FALSE(cache_allocator_called);
}

TEST_F(S3FileWriterTest, multi_part_io_error) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    auto sp = SyncPoint::get_instance();
    int largerThan5MB = 0;
    sp->set_call_back("S3FileWriter::_upload_one_part", [&largerThan5MB](auto&& outcome) {
        // Deliberately make one upload one part task fail to test if s3 file writer could
        // handle io error
        if (largerThan5MB > 0) {
            LOG(INFO) << "set upload one part to error";
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            auto ptr = try_any_cast<
                    Aws::Utils::Outcome<Aws::S3::Model::UploadPartResult, Aws::S3::S3Error>*>(
                    outcome.back());
            *ptr = Aws::Utils::Outcome<Aws::S3::Model::UploadPartResult, Aws::S3::S3Error>(
                    Aws::Client::AWSError<Aws::S3::S3Errors>());
        }
        largerThan5MB++;
    });
    Defer defer {[&]() { sp->clear_call_back("S3FileWriter::_upload_one_part"); }};
    auto client = obj_fs->client_holder();
    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    constexpr int buf_size = 8192;

    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("multi_part_io_error", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    doris::Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    auto file_size = local_file_reader->size();
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        st = s3_file_writer->append(Slice(buf, bytes_read));
        ASSERT_TRUE(st.ok()) << st;
        offset += bytes_read;
    }
    ASSERT_EQ(s3_file_writer->bytes_appended(), file_size);
    st = s3_file_writer->close(true);
    ASSERT_TRUE(st.ok()) << st;
    // The second part would fail uploading itself to s3
    // so the result of close should be not ok
    st = s3_file_writer->close();
    ASSERT_FALSE(st.ok()) << st;
    bool exists = false;
    st = obj_fs->exists("multi_part_io_error", &exists);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_FALSE(exists);
}

TEST_F(S3FileWriterTest, offset_test) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();
    std::map<int, std::shared_ptr<io::FileBuffer>> bufs;

    auto sp = SyncPoint::get_instance();
    // The buffer wouldn't be submitted to the threadpool after it reaches 5MB, it would immediately
    // return when it finishes the appending data logic
    sp->set_call_back("s3_file_writer::appenv_1", [&bufs](auto&& outcome) {
        std::shared_ptr<io::FileBuffer> buf =
                *try_any_cast<std::shared_ptr<io::FileBuffer>*>(outcome.at(0));
        int part_num = try_any_cast<int>(outcome.at(1));
        bufs.emplace(part_num, buf);
    });
    sp->set_call_back("UploadFileBuffer::append_data", [](auto&& outcome) {
        auto pair = try_any_cast_ret<Status>(outcome);
        io::UploadFileBuffer& buf = *try_any_cast<io::UploadFileBuffer*>(outcome.at(0));
        auto size = try_any_cast<size_t>(outcome.at(1));
        buf._size += size;
        pair->second = true;
    });
    sp->set_call_back("UploadFileBuffer::submit", [](auto&& outcome) {
        auto buf = try_any_cast<io::FileBuffer*>(outcome.at(0));
        auto* upload_buf = dynamic_cast<io::UploadFileBuffer*>(buf);
        upload_buf->set_status(Status::OK());
        auto pair = try_any_cast_ret<Status>(outcome);
        pair->second = true;
    });
    Defer defer {[&]() {
        sp->clear_call_back("s3_file_writer::appenv_1");
        sp->clear_call_back("UploadFileBuffer::append_data");
        sp->clear_call_back("UploadFileBuffer::submit");
    }};

    {
        constexpr int buf_size = 8192; // 8 * 1024
        char buf[buf_size];
        doris::Slice slice(buf, buf_size);
        bufs.clear();
        io::FileWriterPtr s3_file_writer;
        auto st = obj_fs->create_file("file1", &s3_file_writer, &state);
        ASSERT_TRUE(st.ok()) << st;
        size_t offset = 0;
        constexpr size_t slice_num = 10;
        std::array<Slice, slice_num> slices;
        slices.fill(slice);
        int cur_part_num =
                dynamic_cast<io::ObjStorageFileWriter*>(s3_file_writer.get())->_cur_part_num;
        for (auto s : slices) {
            st = s3_file_writer->append(s);
            ASSERT_TRUE(st.ok()) << st;
            cur_part_num =
                    dynamic_cast<io::ObjStorageFileWriter*>(s3_file_writer.get())->_cur_part_num;
            const auto& buffer = bufs.at(cur_part_num);
            offset += s.get_size();
            ASSERT_EQ(buffer->get_file_offset(), 0);
            ASSERT_EQ(s3_file_writer->bytes_appended(), offset);
        }
    }

    {
        constexpr int buf_size = 8888;
        char buf[buf_size];
        doris::Slice slice(buf, buf_size);
        bufs.clear();
        io::FileWriterPtr s3_file_writer;
        auto st = obj_fs->create_file("file2", &s3_file_writer, &state);
        ASSERT_TRUE(st.ok()) << st;
        size_t offset = 0;
        constexpr size_t slice_num = 1024;
        std::array<Slice, slice_num> slices;
        slices.fill(slice);
        int cur_part_num =
                dynamic_cast<io::ObjStorageFileWriter*>(s3_file_writer.get())->_cur_part_num;
        for (auto s : slices) {
            st = s3_file_writer->append(s);
            ASSERT_TRUE(st.ok()) << st;
            auto ptr = dynamic_cast<io::ObjStorageFileWriter*>(s3_file_writer.get());
            cur_part_num = ptr->_cur_part_num;
            const auto& buffer = bufs.at(cur_part_num);
            offset += s.get_size();
            ASSERT_EQ(buffer->get_file_offset(), (cur_part_num - 1) * config::s3_write_buffer_size);
            ASSERT_EQ(s3_file_writer->bytes_appended(), offset);
        }
        st = s3_file_writer->close();
    }
}

TEST_F(S3FileWriterTest, UploadFailureIsVisibleBeforeCallbackCompletes) {
    mock_client = std::make_shared<MockS3Client>();
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(obj_fs->create_file("upload_status_publication", &file_writer).ok());
    auto* writer = static_cast<io::ObjStorageFileWriter*>(file_writer.get());
    CountDownLatch published(1);
    CountDownLatch release(1);
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("ObjStorageFileWriter::upload_failure_published", [&](auto&&) {
        published.count_down();
        release.wait();
    });
    writer->_countdown_event.add_count();
    std::thread callback([&] {
        EXPECT_TRUE(writer->_complete_part_task_callback(
                Status::IOError<false>("first upload failure")));
    });
    Defer cleanup {[&] {
        release.count_down();
        callback.join();
        sp->clear_call_back("ObjStorageFileWriter::upload_failure_published");
    }};
    ASSERT_TRUE(published.wait_for(std::chrono::seconds(5)));
    Slice data("x", 1);
    auto status = writer->appendv(&data, 1);
    EXPECT_TRUE(status.is<ErrorCode::IO_ERROR>()) << status;
    EXPECT_EQ(status.msg(), "first upload failure");
    EXPECT_EQ(writer->bytes_appended(), 0);

    // Another upload may fail while the first callback is still finishing.
    release.count_down();
    writer->_countdown_event.add_count();
    EXPECT_TRUE(writer->_complete_part_task_callback(
            Status::InternalError<false>("secondary upload failure")));
    status = writer->appendv(&data, 1);
    EXPECT_TRUE(status.is<ErrorCode::IO_ERROR>()) << status;
    EXPECT_EQ(status.msg(), "first upload failure");
}

TEST_F(S3FileWriterTest, put_object_io_error) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    auto sp = SyncPoint::get_instance();
    sp->set_call_back("S3FileWriter::_put_object", [](auto&& outcome) {
        // Deliberately make put object task fail to test if s3 file writer could
        // handle io error
        LOG(INFO) << "set put object to error";
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        io::ObjStorageFileWriter* writer = try_any_cast<io::ObjStorageFileWriter*>(outcome.at(0));
        auto* buf = try_any_cast<io::UploadFileBuffer*>(outcome.at(1));
        auto status = Status::IOError(
                "failed to put object (bucket={}, key={}, upload_id={}, exception=inject "
                "error): "
                "inject error",
                writer->_obj_storage_path_opts.bucket, writer->_obj_storage_path_opts.path.native(),
                writer->upload_id());
        buf->set_status(status);
        bool* pred = try_any_cast<bool*>(outcome.back());
        *pred = true;
    });
    Defer defer {[&]() { sp->clear_call_back("S3FileWriter::_put_object"); }};
    auto client = obj_fs->client_holder();
    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    constexpr int buf_size = 8192;

    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("put_object_io_error", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    // Only upload 4MB to trigger put object operation
    auto file_size = 4 * 1024 * 1024;
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        st = s3_file_writer->append(Slice(buf, bytes_read));
        ASSERT_TRUE(st.ok()) << st;
        offset += bytes_read;
    }
    ASSERT_EQ(s3_file_writer->bytes_appended(), file_size);
    st = s3_file_writer->close(true);
    ASSERT_TRUE(st.ok()) << st;
    // The object might be timeout but still succeed in loading
    st = s3_file_writer->close();
    ASSERT_FALSE(st.ok()) << st;
}

TEST_F(S3FileWriterTest, appendv_random_quit) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    io::FileReaderSPtr local_file_reader;

    ASSERT_EQ(Status::OK(), fs->open_file("./be/test/storage/test_data/all_types_100000.txt",
                                          &local_file_reader));

    constexpr int buf_size = 8192;
    size_t quit_time = rand() % local_file_reader->size();
    auto sp = SyncPoint::get_instance();
    sp->set_call_back("s3_file_writer::appenv", [&quit_time](auto&& st) {
        if (quit_time == 0) {
            auto pair = try_any_cast_ret<Status>(st);
            pair->second = true;
            pair->first = Status::InternalError("error");
            return;
        }
        quit_time--;
    });
    Defer defer {[&]() { sp->clear_call_back("s3_file_writer::appenv"); }};

    io::FileWriterPtr s3_file_writer;
    auto st = obj_fs->create_file("appendv_random_quit", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    auto file_size = local_file_reader->size();
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        auto st = s3_file_writer->append(Slice(buf, bytes_read));
        if (quit_time == 0) {
            ASSERT_FALSE(st.ok()) << st;
        } else {
            ASSERT_TRUE(st.ok()) << st;
        }
        offset += bytes_read;
    }
    bool exists = false;
    st = obj_fs->exists("appendv_random_quit", &exists);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_FALSE(exists);
}

TEST_F(S3FileWriterTest, multi_part_open_error) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    constexpr int buf_size = 5 * 1024 * 1024;
    auto sp = SyncPoint::get_instance();
    sp->set_call_back("s3_file_writer::_open", [](auto&& outcome) {
        auto open_outcome =
                try_any_cast<Aws::S3::Model::CreateMultipartUploadOutcome*>(outcome.back());
        *open_outcome =
                Aws::Utils::Outcome<Aws::S3::Model::CreateMultipartUploadResult, Aws::S3::S3Error>(
                        Aws::Client::AWSError<Aws::S3::S3Errors>());
    });
    Defer defer {[&]() { sp->clear_call_back("s3_file_writer::_open"); }};

    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("multi_part_open_error", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    auto buf = std::make_unique<char[]>(buf_size);
    Slice slice(buf.get(), buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    st = local_file_reader->read_at(offset, slice, &bytes_read);
    ASSERT_TRUE(st.ok()) << st;
    // Directly write 5MB would cause one create multi part upload request
    // and it would be rejectd one error
    st = s3_file_writer->append(Slice(buf.get(), bytes_read));
    ASSERT_FALSE(st.ok()) << st;
    bool exists = false;
    st = obj_fs->exists("multi_part_open_error", &exists);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_FALSE(exists);
}

// TEST_F(S3FileWriterTest, write_into_cache_io_error) {
//     mock_client = std::make_shared<MockS3Client>();
//     std::filesystem::path caches_dir =
//             std::filesystem::current_path() / "s3_file_writer_cache_test";
//     std::string cache_base_path = caches_dir / "cache1" / "";
//     Defer fs_clear {[&]() {
//         if (std::filesystem::exists(cache_base_path)) {
//             std::error_code ec;
//             std::filesystem::remove_all(cache_base_path, ec);
//         }
//     }};
//     io::FileCacheSettings settings;
//     settings.query_queue_size = 10 * 1024 * 1024;
//     settings.query_queue_elements = 100;
//     settings.total_size = 10 * 1024 * 1024;
//     settings.max_file_block_size = 1 * 1024 * 1024;
//     settings.max_query_cache_size = 30;
//     io::FileCacheFactory::instance()._caches.clear();
//     io::FileCacheFactory::instance()._path_to_cache.clear();
//     io::FileCacheFactory::instance()._total_cache_size = 0;
//     auto cache = std::make_unique<io::BlockFileCache>(cache_base_path, settings);
//     ASSERT_TRUE(cache->initialize());
//     while (true) {
//         if (cache->get_async_open_success()) {
//             break;
//         };
//         std::this_thread::sleep_for(std::chrono::milliseconds(1));
//     }
//     io::FileCacheFactory::instance()._caches.emplace_back(std::move(cache));
//     doris::io::FileWriterOptions state;
//     auto fs = io::global_local_filesystem();

//     io::FileReaderSPtr local_file_reader;

//     auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
//     ASSERT_TRUE(st.ok()) << st;

//     constexpr int buf_size = 8192;
//     auto sp = SyncPoint::get_instance();
//     config::enable_file_cache = true;
//     // Make append to cache return one error to test if it would exit
//     sp->set_call_back("file_block::append", [](auto&& values) {
//         LOG(INFO) << "file segment append";
//         auto pairs = try_any_cast_ret<Status>(values);
//         pairs->second = true;
//         pairs->first = Status::IOError("failed to append to cache file segments");
//     });
//     sp->set_call_back("ObjStorageFileWriter::_complete:3", [](auto&& values) {
//         LOG(INFO) << "don't send s3 complete request";
//         auto pairs = try_any_cast_ret<Status>(values);
//         pairs->second = true;
//     });
//     sp->set_call_back("UploadFileBuffer::upload_to_local_file_cache", [](auto&& values) {
//         LOG(INFO) << "Check if upload failed due to injected error";
//         bool ret = *try_any_cast<bool*>(values.back());
//         ASSERT_FALSE(ret);
//     });
//     Defer defer {[&]() {
//         sp->clear_call_back("file_block::append");
//         sp->clear_call_back("ObjStorageFileWriter::_complete:3");
//         sp->clear_call_back("UploadFileBuffer::upload_to_local_file_cache");
//         config::enable_file_cache = false;
//     }};

//     io::FileWriterPtr s3_file_writer;
//     st = obj_fs->create_file("write_into_cache_io_error", &s3_file_writer, &state);
//     ASSERT_TRUE(st.ok()) << st;

//     char buf[buf_size];
//     Slice slice(buf, buf_size);
//     size_t offset = 0;
//     size_t bytes_read = 0;
//     auto file_size = local_file_reader->size();
//     LOG(INFO) << "file size is " << file_size;
//     while (offset < file_size) {
//         st = local_file_reader->read_at(offset, slice, &bytes_read);
//         ASSERT_TRUE(st.ok()) << st;
//         st = s3_file_writer->append(Slice(buf, bytes_read));
//         ASSERT_TRUE(st.ok()) << st;
//         offset += bytes_read;
//     }
//     st = s3_file_writer->finalize();
//     ASSERT_TRUE(st.ok()) << st;
//     st = s3_file_writer->close();
//     ASSERT_TRUE(st.ok()) << st;
// }

// TEST_F(S3FileWriterTest, DISABLED_read_from_cache_io_error) {
//     std::filesystem::path caches_dir =
//             std::filesystem::current_path() / "s3_file_writer_cache_test";
//     std::string cache_base_path = caches_dir / "cache2" / "";
//     Defer fs_clear {[&]() {
//         if (std::filesystem::exists(cache_base_path)) {
//             std::filesystem::remove_all(cache_base_path);
//         }
//     }};
//     io::FileCacheSettings settings;
//     settings.query_queue_size = 10 * 1024 * 1024;
//     settings.query_queue_elements = 100;
//     settings.total_size = 10 * 1024 * 1024;
//     settings.max_file_block_size = 1 * 1024 * 1024;
//     settings.max_query_cache_size = 30;
//     io::FileCacheFactory::instance()._caches.clear();
//     io::FileCacheFactory::instance()._path_to_cache.clear();
//     io::FileCacheFactory::instance()._total_cache_size = 0;
//     auto cache = std::make_unique<io::BlockFileCache>(cache_base_path, settings);
//     ASSERT_TRUE(cache->initialize());
//     while (true) {
//         if (cache->get_async_open_success()) {
//             break;
//         };
//         std::this_thread::sleep_for(std::chrono::milliseconds(1));
//     }
//     io::FileCacheFactory::instance()._caches.emplace_back(std::move(cache));
//     doris::io::FileWriterOptions state;
//     auto fs = io::global_local_filesystem();

//     io::FileReaderSPtr local_file_reader;

//     auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
//     ASSERT_TRUE(st.ok()) << st;

//     constexpr int buf_size = 8192;
//     std::atomic_int empty_slice_times = 2;
//     auto sp = SyncPoint::get_instance();
//     config::enable_file_cache = true;
//     // Make the s3 file buffer pool return empty slice for the first two part
//     // to let the first two part be written into file cache first
//     sp->set_call_back("s3_file_bufferpool::allocate", [&empty_slice_times](auto&& values) {
//         LOG(INFO) << "file buffer pool allocate";
//         empty_slice_times--;
//         if (empty_slice_times >= 0) {
//             auto pairs = try_any_cast_ret<Slice>(values);
//             pairs->second = true;
//             LOG(INFO) << "return empty slice";
//         }
//     });
//     // Make append to cache return one error to test if it would exit
//     sp->set_call_back("file_block::read_at", [](auto&& values) {
//         LOG(INFO) << "file segment read at";
//         auto pairs = try_any_cast_ret<Status>(values);
//         pairs->second = true;
//         pairs->first = Status::IOError("failed to read from local cache file segments");
//     });
//     // Let read from cache some time for the next buffer to get one empty slice
//     sp->set_call_back("upload_file_buffer::read_from_cache", [](auto&& /*values*/) {
//         std::this_thread::sleep_for(std::chrono::milliseconds(500));
//     });
//     Defer defer {[&]() {
//         sp->clear_call_back("s3_file_bufferpool::allocate");
//         sp->clear_call_back("file_block::read_at");
//         sp->clear_call_back("upload_file_buffer::read_from_cache");
//         config::enable_file_cache = false;
//     }};

//     io::FileWriterPtr s3_file_writer;
//     st = obj_fs->create_file("read_from_cache_local_io_error", &s3_file_writer, &state);
//     ASSERT_TRUE(st.ok()) << st;

//     char buf[buf_size];
//     Slice slice(buf, buf_size);
//     size_t offset = 0;
//     size_t bytes_read = 0;
//     auto file_size = local_file_reader->size();
//     LOG(INFO) << "file size is " << file_size;
//     while (offset < file_size) {
//         st = local_file_reader->read_at(offset, slice, &bytes_read);
//         ASSERT_TRUE(st.ok()) << st;
//         auto st = s3_file_writer->append(Slice(buf, bytes_read));
//         ASSERT_TRUE(st.ok()) << st;
//         offset += bytes_read;
//     }
//     st = s3_file_writer->finalize();
//     ASSERT_TRUE(st.ok()) << st;
//     st = s3_file_writer->close();
//     ASSERT_FALSE(!st.ok()) << st;
//     bool exists = false;
//     st = obj_fs->exists("read_from_cache_local_io_error", &exists);
//     ASSERT_TRUE(st.ok()) << st;
//     ASSERT_FALSE(exists);
// }

TEST_F(S3FileWriterTest, normal) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    io::FileReaderSPtr local_file_reader;

    ASSERT_TRUE(
            fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader)
                    .ok());

    constexpr int buf_size = 8192;

    io::FileWriterPtr s3_file_writer;
    auto st = obj_fs->create_file("normal", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    auto file_size = local_file_reader->size();
    LOG_INFO("the file size is {}", file_size);
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        st = s3_file_writer->append(Slice(buf, bytes_read));
        ASSERT_TRUE(st.ok()) << st;
        offset += bytes_read;
    }
    ASSERT_EQ(s3_file_writer->bytes_appended(), file_size);
    st = s3_file_writer->close(true);
    ASSERT_TRUE(st.ok()) << st;
    st = s3_file_writer->close();
    ASSERT_TRUE(st.ok()) << st;
    int64_t s3_file_size = 0;
    st = obj_fs->file_size("normal", &s3_file_size);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(s3_file_size, file_size);
    const auto& contents = mock_client->contents();
    std::stringstream ss;
    for (size_t i = 1; i <= contents.size(); i++) {
        ss << contents.at(i);
    }
    std::string content = ss.str();
    std::unique_ptr<char[]> content_buf = std::make_unique<char[]>(file_size);
    Slice s(content_buf.get(), file_size);
    bytes_read = 0;
    st = local_file_reader->read_at(0, s, &bytes_read);
    ASSERT_EQ(0, std::memcmp(content.data(), s.get_data(), file_size));
}

TEST_F(S3FileWriterTest, smallFile) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_1000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    constexpr int buf_size = 8192;

    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("small", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    auto file_size = local_file_reader->size();
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        st = s3_file_writer->append(Slice(buf, bytes_read));
        ASSERT_TRUE(st.ok()) << st;
        offset += bytes_read;
    }
    ASSERT_EQ(s3_file_writer->bytes_appended(), file_size);
    st = s3_file_writer->close(true);
    ASSERT_TRUE(st.ok()) << st;
    st = s3_file_writer->close();
    ASSERT_TRUE(st.ok()) << st;
    int64_t s3_file_size = 0;
    st = obj_fs->file_size("small", &s3_file_size);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(s3_file_size, file_size);
    const auto& contents = mock_client->contents();
    std::stringstream ss;
    for (size_t i = 1; i <= contents.size(); i++) {
        ss << contents.at(i);
    }
    std::string content = ss.str();
    std::unique_ptr<char[]> content_buf = std::make_unique<char[]>(file_size);
    Slice s(content_buf.get(), file_size);
    bytes_read = 0;
    st = local_file_reader->read_at(0, s, &bytes_read);
    ASSERT_EQ(0, std::memcmp(content.data(), s.get_data(), file_size));
}

TEST_F(S3FileWriterTest, close_error) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_1000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    auto sp = SyncPoint::get_instance();
    sp->set_call_back("s3_file_writer::close", [](auto&& values) {
        auto pairs = try_any_cast_ret<Status>(values);
        pairs->second = true;
        pairs->first = Status::InternalError("failed to close s3 file writer");
        LOG(INFO) << "return error when closing s3 file writer";
    });
    sp->set_call_back("S3FileWriter::_put_object", [](auto&& values) {
        // Deliberately make put object task fail to test if s3 file writer could
        // handle io error
        LOG(INFO) << "set put object to error";
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        io::ObjStorageFileWriter* writer = try_any_cast<io::ObjStorageFileWriter*>(values.at(0));
        io::UploadFileBuffer* buf = try_any_cast<io::UploadFileBuffer*>(values.at(1));
        auto status = Status::IOError(
                "failed to put object (bucket={}, key={}, upload_id={}, exception=inject "
                "error): "
                "inject error",
                writer->_obj_storage_path_opts.bucket, writer->_obj_storage_path_opts.path.native(),
                writer->upload_id());
        buf->set_status(status);
        bool* pred = try_any_cast<bool*>(values.back());
        *pred = true;
    });
    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("close_error", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;
    Defer defer {[&]() {
        sp->clear_call_back("s3_file_writer::close");
        sp->clear_call_back("S3FileWriter::_put_object");
    }};

    st = s3_file_writer->close();
    ASSERT_FALSE(st.ok()) << st;
    bool exists = false;
    st = obj_fs->exists("close_error", &exists);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_FALSE(exists);
}

TEST_F(S3FileWriterTest, multi_part_complete_error_2) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    auto sp = SyncPoint::get_instance();
    sp->set_call_back("S3FileWriter::_complete:2", [](auto&& outcome) {
        // Deliberately make one upload one part task fail to test if s3 file writer could
        // handle io error
        auto* parts = try_any_cast<std::vector<io::ObjStorageCompletedPart>*>(outcome.back());
        size_t size = parts->size();
        parts->back().part_num = (size + 2);
    });
    Defer defer {[&]() { sp->clear_call_back("S3FileWriter::_complete:2"); }};
    auto client = obj_fs->client_holder();
    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    constexpr int buf_size = 8192;

    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("multi_part_io_error", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    auto file_size = local_file_reader->size();
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        st = s3_file_writer->append(Slice(buf, bytes_read));
        ASSERT_TRUE(st.ok()) << st;
        offset += bytes_read;
    }
    ASSERT_EQ(s3_file_writer->bytes_appended(), file_size);
    st = s3_file_writer->close(true);
    ASSERT_TRUE(st.ok()) << st;
    // The second part would fail uploading itself to s3
    // so the result of close should be not ok
    st = s3_file_writer->close();
    ASSERT_FALSE(st.ok()) << st;
}

TEST_F(S3FileWriterTest, multi_part_complete_error_1) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    auto sp = SyncPoint::get_instance();
    sp->set_call_back("S3FileWriter::_complete:1", [](auto&& outcome) {
        // Deliberately make one upload one part task fail to test if s3 file writer could
        // handle io error
        const auto& points = try_any_cast<
                const std::pair<std::atomic_bool*, std::vector<io::ObjStorageCompletedPart>*>&>(
                outcome.back());
        (*points.first) = false;
        points.second->pop_back();
    });
    Defer defer {[&]() { sp->clear_call_back("S3FileWriter::_complete:1"); }};
    auto client = obj_fs->client_holder();
    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    constexpr int buf_size = 8192;

    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("multi_part_io_error", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    auto file_size = local_file_reader->size();
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        st = s3_file_writer->append(Slice(buf, bytes_read));
        ASSERT_TRUE(st.ok()) << st;
        offset += bytes_read;
    }
    ASSERT_EQ(s3_file_writer->bytes_appended(), file_size);
    st = s3_file_writer->close(true);
    ASSERT_TRUE(st.ok()) << st;
    // The second part would fail uploading itself to s3
    // so the result of close should be not ok
    st = s3_file_writer->close();
    ASSERT_FALSE(st.ok()) << st;
}

TEST_F(S3FileWriterTest, multi_part_complete_error_3) {
    mock_client = std::make_shared<MockS3Client>();
    doris::io::FileWriterOptions state;
    auto fs = io::global_local_filesystem();

    auto sp = SyncPoint::get_instance();
    sp->set_call_back("S3FileWriter::_complete:3", [](auto&& outcome) {
        auto pair = try_any_cast_ret<io::ObjStorageResponse>(outcome);
        pair->second = true;
        pair->first =
                io::ObjStorageResponse {.status = {TStatusCode::INTERNAL_ERROR, "inject error"}};
    });
    Defer defer {[&]() { sp->clear_call_back("S3FileWriter::_complete:3"); }};
    auto client = obj_fs->client_holder();
    io::FileReaderSPtr local_file_reader;

    auto st = fs->open_file("./be/test/storage/test_data/all_types_100000.txt", &local_file_reader);
    ASSERT_TRUE(st.ok()) << st;

    constexpr int buf_size = 8192;

    io::FileWriterPtr s3_file_writer;
    st = obj_fs->create_file("multi_part_io_error", &s3_file_writer, &state);
    ASSERT_TRUE(st.ok()) << st;

    char buf[buf_size];
    Slice slice(buf, buf_size);
    size_t offset = 0;
    size_t bytes_read = 0;
    auto file_size = local_file_reader->size();
    while (offset < file_size) {
        st = local_file_reader->read_at(offset, slice, &bytes_read);
        ASSERT_TRUE(st.ok()) << st;
        st = s3_file_writer->append(Slice(buf, bytes_read));
        ASSERT_TRUE(st.ok()) << st;
        offset += bytes_read;
    }
    ASSERT_EQ(s3_file_writer->bytes_appended(), file_size);
    st = s3_file_writer->close(true);
    ASSERT_TRUE(st.ok()) << st;
    // The second part would fail uploading itself to s3
    // so the result of close should be not ok
    st = s3_file_writer->close();
    ASSERT_FALSE(st.ok()) << st;
}

namespace io {
/**
 * This class is for boundary test
 */
class SimpleMockObjStorageClient : public io::ObjStorageClientTestStub {
public:
    SimpleMockObjStorageClient() = default;
    ~SimpleMockObjStorageClient() override = default;

    ObjStorageResponse default_response {ObjStorageResponse::OK()};
    ObjStorageUploadResult default_upload_response {
            .resp = ObjStorageResponse::OK(), .upload_id = "mock-upload-id", .etag = "mock-etag"};
    ObjStorageHeadResult default_head_response {.resp = ObjStorageResponse::OK(),
                                                .file_size = 1024};
    std::string default_presigned_url = "https://mock-presigned-url.com";

    ObjStorageUploadResult create_multipart_upload(const ObjStoragePath& opts) override {
        std::lock_guard lock(_mutex);
        create_multipart_count++;
        create_multipart_params.push_back(opts);
        last_opts = opts;
        return default_upload_response;
    }

    ObjStorageResponse put_object(const ObjStoragePath& opts, std::string_view stream) override {
        std::lock_guard lock(_mutex);
        put_object_count++;
        put_object_params.emplace_back(opts, std::string(stream));
        last_opts = opts;
        last_stream = std::string(stream);
        objects.emplace(opts.path.native(), std::string(stream));
        uploaded_bytes += stream.size();
        return default_response;
    }

    ObjStorageUploadResult upload_part(const ObjStoragePath& opts, const std::string& upload_id,
                                       std::string_view stream, int part_num) override {
        std::lock_guard lock(_mutex);
        upload_part_count++;
        // upload_part_params.push_back({opts, std::string(stream), part_num});
        last_opts = opts;
        last_upload_id = upload_id;
        last_stream = std::string(stream);
        last_part_num = part_num;
        parts[_part_key(opts.path.native(), part_num)] = std::string(stream);
        uploaded_bytes += stream.size();
        return default_upload_response;
    }

    ObjStorageResponse complete_multipart_upload(
            const ObjStoragePath& opts, const std::string& upload_id,
            const std::vector<ObjStorageCompletedPart>& completed_parts) override {
        std::lock_guard lock(_mutex);
        complete_multipart_count++;
        complete_multipart_params.push_back({opts, completed_parts});
        last_opts = opts;
        last_upload_id = upload_id;
        last_completed_parts = completed_parts;
        std::string final_obj;
        final_obj.reserve(uploaded_bytes);
        for (const auto& part : completed_parts) {
            final_obj.append(parts.at(_part_key(opts.path.native(), part.part_num)));
        }
        complete[opts.path.native()] = final_obj;
        objects[opts.path.native()] = final_obj;
        return default_response;
    }

    ObjStorageHeadResult head_object(const ObjStoragePath& opts) override {
        std::lock_guard lock(_mutex);
        return {.resp = ObjStorageResponse::OK(),
                .file_size = static_cast<int64_t>(objects[opts.path.native()].size())};
    }

    ObjStorageResponse get_object(const ObjStoragePath& opts, void* buffer, size_t offset,
                                  size_t bytes_read, size_t* size_return) override {
        std::lock_guard lock(_mutex);
        last_opts = opts;
        last_offset = offset;
        last_bytes_read = bytes_read;
        if (size_return) {
            *size_return = bytes_read; // return default value
        }
        return default_response;
    }

    ObjStorageListPageResult list_objects_page(const ObjStoragePath& opts,
                                               std::string_view /*continuation_token*/) override {
        std::lock_guard lock(_mutex);
        last_opts = opts;
        return {.resp = default_response};
    }

    ObjStorageResponse delete_objects(const ObjStoragePath& opts,
                                      std::vector<std::string> objs) override {
        std::lock_guard lock(_mutex);
        last_opts = opts;
        last_deleted_objects = std::move(objs);
        return default_response;
    }

    ObjStorageResponse delete_object(const ObjStoragePath& opts) override {
        std::lock_guard lock(_mutex);
        last_opts = opts;
        return default_response;
    }

    std::string generate_presigned_url(const ObjStoragePath& opts,
                                       int64_t expiration_secs) override {
        std::lock_guard lock(_mutex);
        last_opts = opts;
        last_expiration_secs = expiration_secs;
        return default_presigned_url;
    }

    // Variables to store the last call
    ObjStoragePath last_opts;
    std::string last_upload_id;
    std::string last_stream;
    int last_part_num = 0;
    std::vector<ObjStorageCompletedPart> last_completed_parts;
    size_t last_offset = 0;
    size_t last_bytes_read = 0;
    std::vector<std::string> last_deleted_objects;
    int64_t last_expiration_secs = 0;
    std::vector<FileInfo> default_file_list;

    // Add counters for each function
    int create_multipart_count = 0;
    int put_object_count = 0;
    int upload_part_count = 0;
    int complete_multipart_count = 0;

    // Structures to store input parameters for each call
    struct UploadPartParams {
        ObjStoragePath opts;
        std::string stream;
        int part_num;
    };

    struct CompleteMultipartParams {
        ObjStoragePath opts;
        std::vector<ObjStorageCompletedPart> parts;
    };

    // Vectors to store parameters from each call
    std::vector<ObjStoragePath> create_multipart_params;
    std::vector<std::pair<ObjStoragePath, std::string>> put_object_params;
    // std::vector<UploadPartParams> upload_part_params;
    std::vector<CompleteMultipartParams> complete_multipart_params;
    std::map<std::string, std::string> objects;
    std::map<std::string, std::string> complete;
    std::map<std::string, std::string> parts;
    int64_t uploaded_bytes = 0;

    void reset() {
        std::lock_guard lock(_mutex);
        last_opts = ObjStoragePath {};
        last_upload_id.clear();
        last_stream.clear();
        last_part_num = 0;
        last_completed_parts.clear();
        last_offset = 0;
        last_bytes_read = 0;
        last_deleted_objects.clear();
        last_expiration_secs = 0;

        create_multipart_count = 0;
        put_object_count = 0;
        upload_part_count = 0;
        complete_multipart_count = 0;

        create_multipart_params.clear();
        put_object_params.clear();
        // upload_part_params.clear();
        complete_multipart_params.clear();
        objects.clear();
        complete.clear();
        parts.clear();
        uploaded_bytes = 0;
    }

private:
    static std::string _part_key(const std::string& path, int part_num) {
        std::stringstream ss;
        ss << path << "_" << std::setfill('0') << std::setw(3) << part_num;
        return ss.str();
    }

    std::mutex _mutex;
};

} // namespace io

/**
 * Create a mock S3 client and a ObjStorageFileWriter.
 * @return A tuple containing the mock S3 client and the ObjStorageFileWriter.
 */
std::tuple<std::shared_ptr<SimpleMockObjStorageClient>, std::shared_ptr<ObjStorageFileWriter>>
create_s3_client(const std::string& path) {
    doris::io::FileWriterOptions opts;
    io::FileWriterPtr file_writer;
    auto st = obj_fs->create_file(path, &file_writer, &opts);
    EXPECT_TRUE(st.ok()) << st;
    std::shared_ptr<ObjStorageFileWriter> s3_file_writer(
            static_cast<ObjStorageFileWriter*>(file_writer.release()));
    auto holder = std::make_shared<ObjStorageClientHolder>(ObjStorageClientConfig {});
    auto mock_client = std::make_shared<SimpleMockObjStorageClient>();
    holder->_client = mock_client;
    s3_file_writer->_obj_client = holder;
    return {mock_client, s3_file_writer};
}

/**
 * Generate test data for ObjStorageFileWriter boundary tests.
 * Returns a vector of sizes that we'll use to generate data on demand.
 * This way we don't need to hold all the data in memory at once.
 */
std::vector<size_t> generate_test_sizes(size_t num_samples = 20) {
    std::vector<size_t> sizes;
    const size_t MB = 1024 * 1024;
    const size_t MAX_SIZE = 256 * MB;

    // Add boundary cases
    sizes.push_back(0);      // Empty file
    sizes.push_back(1);      // Single byte
    sizes.push_back(MB - 1); // Just under 1MB
    sizes.push_back(MB);     // Exactly 1MB
    sizes.push_back(MB + 1); // Just over 1MB

    for (size_t i = 1; i <= 10; i++) { // Add buffer boundary cases
        sizes.push_back(i * config::s3_write_buffer_size - 1);
        sizes.push_back(i * config::s3_write_buffer_size);
        sizes.push_back(i * config::s3_write_buffer_size + 1);
    }

    // Add MB boundary cases up to 10MB
    for (size_t i = 2; i <= 20; i++) {
        sizes.push_back(i * MB - 1);
        sizes.push_back(i * MB);
        sizes.push_back(i * MB + 1);
    }

    // Add some larger MB boundaries
    for (size_t mb : {1, 2, 4, 8, 16, 32, 64, 128, 256}) {
        sizes.push_back(mb * MB - 1);
        sizes.push_back(mb * MB);
        sizes.push_back(mb * MB + 1);
    }

    // Add some random sizes
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<size_t> small_dist(
            2, config::s3_write_buffer_size); // Random sizes under s3_write_buffer_size
    std::uniform_int_distribution<size_t> large_dist(config::s3_write_buffer_size,
                                                     MAX_SIZE); // Random sizes up to 256MB
    for (int i = 0; i < 5; i++) {
        sizes.push_back(small_dist(gen));
    }
    for (int i = 0; i < 5; i++) { // sparse test
        sizes.push_back(large_dist(gen));
    }

    // Sort and remove duplicates
    std::sort(sizes.begin(), sizes.end());
    sizes.erase(std::unique(sizes.begin(), sizes.end()), sizes.end());
    std::shuffle(sizes.begin(), sizes.end(), gen);
    sizes.resize(std::min(sizes.size(), num_samples));
    return sizes;
}

/**
 * Generate a string of specified size efficiently.
 * The string will start and end with the magic character,
 * and have random content in between.
 */
std::string generate_test_string(char magic_char, size_t size) {
    if (size == 0) return "";
    std::string result;
    result.reserve(size);
    result.resize(size);
    result.front() = magic_char;
    result.back() = magic_char;
    return result;
}

// the internal implementation of s3_file_writer and obj_fs
std::string get_s3_path(std::string_view path) {
    return std::string("s3://") + obj_fs->bucket() + "/" + obj_fs->prefix() + "/" +
           std::string(path);
};

// put object
// create_multi_parts_upload + upload_part + complete_parts
TEST_F(S3FileWriterTest, write_buffer_boundary) {
    // The suite's mocks (SetUpTestSuite) answer put_object, upload_part and the other S3 calls
    // before a request reaches any client; this test counts what reaches its own mock_client, so
    // it takes them out and puts them back when it ends. It used to clear every callback for good,
    // and whenever gtest shuffled it first, the later tests sent their requests to real S3
    // (NoSuchBucket for fake_s3_bucket).
    auto sp = SyncPoint::get_instance();
    sp->enable_processing();
    for (const auto& mock : test_mock_callbacks) {
        sp->clear_call_back(mock.point_name);
    }
    Defer restore_mocks {[&]() {
        for (const auto& mock : test_mock_callbacks) {
            sp->set_call_back(mock.point_name, mock.callback);
        }
    }};

    // s3_file_writer is the interface to write to s3
    // mock_client is a SimpleMockObjStorageClient for testing, it holds the data in memory
    // we check the data in mock_client to make sure s3_file_writer is working as expected
    auto test = [](char magic_char, size_t data_size, const std::string& filename) {
        std::string content = generate_test_string(magic_char, data_size);
        auto [mock_client, s3_file_writer] = create_s3_client(filename);
        std::string expected_path = get_s3_path(filename);
        std::stringstream ss;
        ss << "filename: " << filename << ", data_size: " << data_size
           << ", magic_char: " << magic_char;
        std::string msg = ss.str();
        EXPECT_EQ(s3_file_writer->append(content), Status::OK()) << msg;
        EXPECT_EQ(s3_file_writer->close(), Status::OK()) << msg;
        if (content.size() < config::s3_write_buffer_size) {
            EXPECT_EQ(mock_client->put_object_count, 1) << msg;
            EXPECT_EQ(mock_client->create_multipart_count, 0) << msg;
            EXPECT_EQ(mock_client->complete_multipart_count, 0) << msg;
            EXPECT_EQ(mock_client->upload_part_count, 0) << msg;
        } else { // >= s3_write_buffer_size, use multipart
            int expected_num_parts = (content.size() / config::s3_write_buffer_size) +
                                     !!(content.size() % config::s3_write_buffer_size);
            EXPECT_EQ(mock_client->put_object_count, 0) << msg;
            EXPECT_EQ(mock_client->create_multipart_count, 1) << msg;
            EXPECT_EQ(mock_client->complete_multipart_count, 1) << msg;
            EXPECT_EQ(mock_client->upload_part_count, expected_num_parts) << msg;
        }
        EXPECT_EQ(mock_client->last_opts.path.native(), expected_path) << msg;
        EXPECT_EQ(mock_client->objects[expected_path].size(), content.size()) << msg;
        // EXPECT_EQ(mock_client->last_stream, content); // Will print too many if compare all content if failed
        if (content.size() > 0 && mock_client->objects[expected_path].size() > 0) {
            EXPECT_EQ(mock_client->objects[expected_path].front(), content.front()) << msg;
            EXPECT_EQ(mock_client->objects[expected_path].back(), content.back()) << msg;
        }
    };
    // fpath is a function to generate a file path for debug to locate line number if some tests failed
    auto fpath = [](const char* file, int line, std::string suffix) {
        std::stringstream ss;
        ss << file << ":" << line << "_" << suffix;
        std::string ret = ss.str();
        // return ret.substr(ret.rfind('/') + 1); // keep file name only
        return ret.substr(ret[0] == '/'); // remove the first '/'
    };

    // test all sizes in generate_test_sizes()
    for (auto& i : generate_test_sizes(20)) { // reduce number of cases if it spends too much time
        test(char('a' + (i % 26)), i, fpath(__FILE__, __LINE__, std::to_string(i) + ".dat"));
    }

    // clang-format off
    // some verbose tests
    test('a', 0, fpath(__FILE__, __LINE__, "0.dat"));
    test('b', 1, fpath(__FILE__, __LINE__, "1.dat"));
    test('c', 2, fpath(__FILE__, __LINE__, "2.dat"));
    test('d', 1024L, fpath(__FILE__, __LINE__, "1024.dat"));
    test('e', 4 * 1024L, fpath(__FILE__, __LINE__, "512K.dat"));
    test('f', 64 * 1024L, fpath(__FILE__, __LINE__, "1M.dat"));
    test('g', 512 * 1024L, fpath(__FILE__, __LINE__, "2M.dat"));
    test('h', 1 * 1024L * 1024L, fpath(__FILE__, __LINE__, "1M.dat"));
    test('i', 2 * 1024L * 1024L, fpath(__FILE__, __LINE__, "2M.dat"));
    test('j', 4 * 1024L * 1024L, fpath(__FILE__, __LINE__, "4M.dat"));
    test('k', 8 * 1024L * 1024L, fpath(__FILE__, __LINE__, "8M.dat"));
    test('l', 16 * 1024L * 1024L, fpath(__FILE__, __LINE__, "16M.dat"));
    test('m', 32 * 1024L * 1024L, fpath(__FILE__, __LINE__, "32M.dat"));
    test('n', 64 * 1024L * 1024L, fpath(__FILE__, __LINE__, "64M.dat"));
    test('o', 128 * 1024L * 1024L, fpath(__FILE__, __LINE__, "128M.dat"));
    test('p', 256 * 1024L * 1024L, fpath(__FILE__, __LINE__, "256M.dat"));
    // test('q', 512 * 1024L * 1024L, fpath(__FILE__, __LINE__, "512M.dat"));
    test('r', config::s3_write_buffer_size - 1, fpath(__FILE__, __LINE__, ".dat"));
    test('s', config::s3_write_buffer_size, fpath(__FILE__, __LINE__, ".dat"));
    test('t', config::s3_write_buffer_size + 1, fpath(__FILE__, __LINE__, ".dat"));
    test('u', 2 * config::s3_write_buffer_size - 1, fpath(__FILE__, __LINE__, ".dat"));
    test('v', 2 * config::s3_write_buffer_size, fpath(__FILE__, __LINE__, ".dat"));
    test('w', 2 * config::s3_write_buffer_size + 1, fpath(__FILE__, __LINE__, ".dat"));
    test('x', 3 * config::s3_write_buffer_size - 1, fpath(__FILE__, __LINE__, ".dat"));
    test('y', 3 * config::s3_write_buffer_size, fpath(__FILE__, __LINE__, ".dat"));
    test('z', 3 * config::s3_write_buffer_size + 1, fpath(__FILE__, __LINE__, ".dat"));
    // test with large buffer size
    test::set_config(config::s3_write_buffer_size, 8 * 1024L * 1024L);
    test('0', config::s3_write_buffer_size - 1, fpath(__FILE__, __LINE__, ".dat"));
    test('1', config::s3_write_buffer_size, fpath(__FILE__, __LINE__, ".dat"));
    test('2', config::s3_write_buffer_size + 1, fpath(__FILE__, __LINE__, ".dat"));
    test('0', 2 * config::s3_write_buffer_size - 1, fpath(__FILE__, __LINE__, ".dat"));
    test('1', 2 * config::s3_write_buffer_size, fpath(__FILE__, __LINE__, ".dat"));
    test('2', 2 * config::s3_write_buffer_size + 1, fpath(__FILE__, __LINE__, ".dat"));
    // test with small buffer size
    test::set_config(config::s3_write_buffer_size, 4 * 1024L * 1024L);
    test('0', config::s3_write_buffer_size - 1, fpath(__FILE__, __LINE__, ".dat"));
    test('1', config::s3_write_buffer_size, fpath(__FILE__, __LINE__, ".dat"));
    test('2', config::s3_write_buffer_size + 1, fpath(__FILE__, __LINE__, ".dat"));
    test('0', 2 * config::s3_write_buffer_size - 1, fpath(__FILE__, __LINE__, ".dat"));
    test('1', 2 * config::s3_write_buffer_size, fpath(__FILE__, __LINE__, ".dat"));
    test('2', 2 * config::s3_write_buffer_size + 1, fpath(__FILE__, __LINE__, ".dat"));
    // clang-format on
}

TEST_F(S3FileWriterTest, EncryptionFollowsEachWriterOnASharedClient) {
    auto holder = std::make_shared<ObjStorageClientHolder>(ObjStorageClientConfig {});
    auto raw = std::make_shared<SimpleMockObjStorageClient>();
    holder->_client = raw;
    const std::string multipart_data(config::s3_write_buffer_size, 'x');

    for (bool encrypt : {true, false}) {
        ObjStorageFileWriter single(holder, "bucket", "single", nullptr, encrypt);
        ASSERT_TRUE(single.append("x").ok());
        ASSERT_TRUE(single.close().ok());
        ASSERT_FALSE(raw->put_object_params.empty());
        EXPECT_EQ(raw->put_object_params.back().first.sse_enabled, encrypt);

        ObjStorageFileWriter multipart(holder, "bucket", "multipart", nullptr, encrypt);
        ASSERT_TRUE(multipart.append(multipart_data).ok());
        ASSERT_TRUE(multipart.close().ok());
        ASSERT_FALSE(raw->create_multipart_params.empty());
        EXPECT_EQ(raw->create_multipart_params.back().sse_enabled, encrypt);
    }
}

TEST_F(S3FileWriterTest, test_empty_file) {
    std::vector<StorePath> paths;
    paths.emplace_back(std::string("tmp_dir"), 1024000000);
    auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
    EXPECT_TRUE(tmp_file_dirs->init().ok());
    test::ScopedTmpFileDirs tmp_file_dirs_scope(std::move(tmp_file_dirs));
    doris::io::FileWriterOptions opts;
    io::FileWriterPtr file_writer;
    auto st = obj_fs->create_file("test_empty_file.idx", &file_writer, &opts);
    ASSERT_TRUE(st.ok()) << st;
    auto holder = std::make_shared<ObjStorageClientHolder>(ObjStorageClientConfig {});
    auto mock_client = std::make_shared<SimpleMockObjStorageClient>();
    holder->_client = mock_client;
    dynamic_cast<io::ObjStorageFileWriter*>(file_writer.get())->_obj_client = holder;
    auto* s3_writer = file_writer.get();
    const auto file_path = s3_writer->path().native();
    auto fs = io::global_local_filesystem();
    std::string index_path = "/tmp/empty_index_file_test";
    std::string rowset_id = "1234567890";
    int64_t seg_id = 1234567890;
    auto index_file_writer = std::make_unique<segment_v2::IndexFileWriter>(
            fs, index_path, rowset_id, seg_id, InvertedIndexStorageFormatPB::V2,
            std::move(file_writer), false);
    ASSERT_TRUE(index_file_writer->begin_close().ok());
    EXPECT_EQ(s3_writer->state(), io::FileWriter::State::ASYNC_CLOSING);
    ASSERT_TRUE(index_file_writer->finish_close().ok());
    EXPECT_EQ(s3_writer->state(), io::FileWriter::State::CLOSED);
    EXPECT_EQ(s3_writer->bytes_appended(), 0);
    // Idempotent: a retried finish must not PUT a second object.
    ASSERT_TRUE(index_file_writer->finish_close().ok());
    index_file_writer.reset();
    // An empty remote index file is one zero-byte object, not a multipart upload
    // and not a missing key.
    EXPECT_EQ(mock_client->put_object_count, 1);
    EXPECT_EQ(mock_client->upload_part_count, 0);
    ASSERT_EQ(mock_client->objects.count(file_path), 1);
    EXPECT_TRUE(mock_client->objects.at(file_path).empty());
}

namespace {

constexpr int kPoolThreads = 4;

std::string current_pool_thread_name() {
    auto* thread = Thread::current_thread();
    return thread == nullptr ? std::string("<none>") : thread->name();
}

template <typename Pred>
bool wait_until(Pred pred) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (!pred()) {
        if (std::chrono::steady_clock::now() > deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return true;
}

// Records the pool thread that serves every upload and complete call. An upload of a path
// that contains `gate_marker` blocks until release().
class PoolRecordingMockClient : public io::SimpleMockObjStorageClient {
public:
    ObjStorageResponse put_object(const ObjStoragePath& opts, std::string_view stream) override {
        _on_upload(opts);
        return SimpleMockObjStorageClient::put_object(opts, stream);
    }

    ObjStorageUploadResult upload_part(const ObjStoragePath& opts, const std::string& upload_id,
                                       std::string_view stream, int part_num) override {
        _on_upload(opts);
        if (fail_upload_part) {
            return {.resp = {.status = {TStatusCode::IO_ERROR, "injected upload_part error"},
                             .http_code = 500}};
        }
        return SimpleMockObjStorageClient::upload_part(opts, upload_id, stream, part_num);
    }

    ObjStorageResponse complete_multipart_upload(
            const ObjStoragePath& opts, const std::string& upload_id,
            const std::vector<ObjStorageCompletedPart>& completed_parts) override {
        {
            std::lock_guard lock(_record_mutex);
            _complete_threads.push_back(current_pool_thread_name());
        }
        return SimpleMockObjStorageClient::complete_multipart_upload(opts, upload_id,
                                                                     completed_parts);
    }

    void release() {
        {
            std::lock_guard lock(_record_mutex);
            _released = true;
        }
        _cv.notify_all();
    }

    std::vector<std::string> upload_threads() {
        std::lock_guard lock(_record_mutex);
        return _upload_threads;
    }
    std::vector<std::string> complete_threads() {
        std::lock_guard lock(_record_mutex);
        return _complete_threads;
    }

    std::string gate_marker;
    std::chrono::milliseconds upload_latency {0};
    std::atomic<bool> fail_upload_part {false};
    std::atomic<int> concurrent_uploads {0};
    std::atomic<int> peak_concurrent_uploads {0};
    std::atomic<int> blocked_uploads {0};

private:
    void _on_upload(const ObjStoragePath& opts) {
        {
            std::lock_guard lock(_record_mutex);
            _upload_threads.push_back(current_pool_thread_name());
        }
        int now = ++concurrent_uploads;
        int peak = peak_concurrent_uploads.load();
        while (now > peak && !peak_concurrent_uploads.compare_exchange_weak(peak, now)) {
        }
        if (upload_latency.count() > 0) {
            std::this_thread::sleep_for(upload_latency);
        }
        if (!gate_marker.empty() && opts.path.native().find(gate_marker) != std::string::npos) {
            ++blocked_uploads;
            std::unique_lock lock(_record_mutex);
            _cv.wait(lock, [this] { return _released; });
            --blocked_uploads;
        }
        --concurrent_uploads;
    }

    std::mutex _record_mutex;
    std::condition_variable _cv;
    bool _released = false;
    std::vector<std::string> _upload_threads;
    std::vector<std::string> _complete_threads;
};

std::unique_ptr<ObjStorageFileWriter> make_writer(const std::string& path, bool background,
                                                  const std::shared_ptr<ObjStorageClient>& client) {
    io::FileWriterOptions opts;
    opts.background_write = background;
    io::FileWriterPtr file_writer;
    auto st = obj_fs->create_file(path, &file_writer, &opts);
    EXPECT_TRUE(st.ok()) << st;
    std::unique_ptr<ObjStorageFileWriter> writer(
            static_cast<ObjStorageFileWriter*>(file_writer.release()));
    auto holder = std::make_shared<ObjStorageClientHolder>(ObjStorageClientConfig {});
    holder->_client = client;
    writer->_obj_client = holder;
    return writer;
}

bool all_start_with(const std::vector<std::string>& names, const std::string& prefix) {
    return !names.empty() && std::all_of(names.begin(), names.end(), [&](const auto& name) {
        return name.starts_with(prefix);
    });
}

std::unique_ptr<ThreadPool> build_pool(const std::string& name, int threads) {
    std::unique_ptr<ThreadPool> pool;
    EXPECT_TRUE(ThreadPoolBuilder(name)
                        .set_min_threads(threads)
                        .set_max_threads(threads)
                        .build(&pool)
                        .ok());
    return pool;
}

} // namespace

// Runs every test with load pools of kPoolThreads threads, so that a test can take all of them.
class S3FileWriterPoolTest : public S3FileWriterTest {
protected:
    void SetUp() override {
        _saved_enable_file_cache = config::enable_file_cache;
        _saved_enable_separate = config::enable_separate_compaction_s3_upload_pool;
        _saved_max_inflight = config::compaction_s3_upload_max_inflight_parts;
        config::enable_file_cache = false;
        config::enable_separate_compaction_s3_upload_pool = true;
        config::compaction_s3_upload_max_inflight_parts = 0;
        auto* env = ExecEnv::GetInstance();
        _saved_upload_pool = std::exchange(env->_obj_storage_upload_thread_pool,
                                           build_pool("TestLoadUpload", kPoolThreads));
        _saved_close_pool = std::exchange(env->_non_block_close_thread_pool,
                                          build_pool("TestLoadClose", kPoolThreads));
    }

    void TearDown() override {
        auto* env = ExecEnv::GetInstance();
        env->_compaction_obj_storage_upload_thread_pool.reset();
        env->_compaction_non_block_close_thread_pool.reset();
        env->_obj_storage_upload_thread_pool = std::move(_saved_upload_pool);
        env->_non_block_close_thread_pool = std::move(_saved_close_pool);
        config::enable_file_cache = _saved_enable_file_cache;
        config::enable_separate_compaction_s3_upload_pool = _saved_enable_separate;
        config::compaction_s3_upload_max_inflight_parts = _saved_max_inflight;
    }

    void install_compaction_pools(int upload_threads, int close_threads) {
        auto* env = ExecEnv::GetInstance();
        env->_compaction_obj_storage_upload_thread_pool =
                build_pool("TestCompactionUpload", upload_threads);
        env->_compaction_non_block_close_thread_pool =
                build_pool("TestCompactionClose", close_threads);
    }

    bool _saved_enable_file_cache = false;
    bool _saved_enable_separate = true;
    int64_t _saved_max_inflight = 0;
    std::unique_ptr<ThreadPool> _saved_upload_pool;
    std::unique_ptr<ThreadPool> _saved_close_pool;
};

TEST_F(S3FileWriterPoolTest, background_writers_use_compaction_pools) {
    install_compaction_pools(kPoolThreads, kPoolThreads);
    std::string part(config::s3_write_buffer_size, 'x');

    struct Result {
        bool background;
        std::vector<std::string> uploads;
        std::vector<std::string> completes;
    };
    // full_parts == 0 writes a small file with one PutObject, otherwise a multipart upload
    // whose last part is submitted by close.
    auto run = [&](const std::string& path, bool background, int full_parts) {
        auto client = std::make_shared<PoolRecordingMockClient>();
        auto writer = make_writer(path, background, client);
        for (int i = 0; i < full_parts; ++i) {
            EXPECT_TRUE(writer->append(part).ok());
        }
        EXPECT_TRUE(writer->append(Slice("tail", 4)).ok());
        EXPECT_TRUE(writer->close(true).ok());
        EXPECT_TRUE(writer->close().ok());
        EXPECT_EQ(client->put_object_count, full_parts == 0 ? 1 : 0);
        EXPECT_EQ(client->upload_part_count, full_parts == 0 ? 0 : full_parts + 1);
        return Result {writer->is_background_write(), client->upload_threads(),
                       client->complete_threads()};
    };

    auto load = run("load_seg.dat", false, 2);
    EXPECT_FALSE(load.background);
    EXPECT_TRUE(all_start_with(load.uploads, "TestLoadUpload"));
    EXPECT_TRUE(all_start_with(load.completes, "TestLoadClose"));
    auto small_load = run("load_small.dat", false, 0);
    EXPECT_TRUE(all_start_with(small_load.uploads, "TestLoadUpload"));

    auto compaction = run("compaction_seg.dat", true, 2);
    EXPECT_TRUE(compaction.background);
    EXPECT_TRUE(all_start_with(compaction.uploads, "TestCompactionUpload"));
    EXPECT_TRUE(all_start_with(compaction.completes, "TestCompactionClose"));
    auto small_compaction = run("compaction_small.dat", true, 0);
    EXPECT_TRUE(all_start_with(small_compaction.uploads, "TestCompactionUpload"));

    // Turned off: a background writer is an ordinary writer.
    config::enable_separate_compaction_s3_upload_pool = false;
    auto off = run("compaction_seg_off.dat", true, 2);
    EXPECT_FALSE(off.background);
    EXPECT_TRUE(all_start_with(off.uploads, "TestLoadUpload"));
    EXPECT_TRUE(all_start_with(off.completes, "TestLoadClose"));
}

// Tools and unit tests create only the load pools.
TEST_F(S3FileWriterPoolTest, background_writer_uses_load_pools_when_compaction_pools_absent) {
    config::compaction_s3_upload_max_inflight_parts = 1;
    auto client = std::make_shared<PoolRecordingMockClient>();
    auto writer = make_writer("compaction_no_pool.dat", true, client);
    std::string part(config::s3_write_buffer_size, 'y');
    EXPECT_TRUE(writer->append(part).ok());
    EXPECT_TRUE(writer->append(part).ok());
    EXPECT_TRUE(writer->append(Slice("tail", 4)).ok());
    EXPECT_TRUE(writer->close(true).ok());
    EXPECT_TRUE(writer->close().ok());
    EXPECT_TRUE(writer->is_background_write());
    EXPECT_EQ(client->upload_part_count, 3);
    EXPECT_TRUE(all_start_with(client->upload_threads(), "TestLoadUpload"));
    EXPECT_TRUE(all_start_with(client->complete_threads(), "TestLoadClose"));
    EXPECT_TRUE(wait_until(
            [] { return io::UploadBufferInflightLimiter::compaction()->inflight() == 0; }));
}

TEST_F(S3FileWriterPoolTest, rowset_writer_context_marks_background_writes) {
    auto options_for = [](DataWriteType type, FileType file_type) {
        RowsetWriterContext ctx;
        ctx.write_type = type;
        return ctx.get_file_writer_options(file_type);
    };
    bool saved_index_only = config::enable_file_cache_write_index_file_only;
    Defer restore {[&] { config::enable_file_cache_write_index_file_only = saved_index_only; }};
    for (bool index_only : {false, true}) {
        config::enable_file_cache_write_index_file_only = index_only;
        for (auto file_type : {FileType::SEGMENT_FILE, FileType::INVERTED_INDEX_FILE}) {
            EXPECT_TRUE(options_for(DataWriteType::TYPE_COMPACTION, file_type).background_write);
            EXPECT_TRUE(options_for(DataWriteType::TYPE_SCHEMA_CHANGE, file_type).background_write);
            EXPECT_FALSE(options_for(DataWriteType::TYPE_DIRECT, file_type).background_write);
        }
    }
}

TEST_F(S3FileWriterPoolTest, inflight_limiter_blocks_at_limit) {
    std::atomic<int64_t> limit {2};
    io::UploadBufferInflightLimiter limiter([&] { return limit.load(); });
    auto p1 = limiter.acquire();
    auto p2 = limiter.acquire();
    EXPECT_EQ(limiter.inflight(), 2);
    EXPECT_EQ(limiter.waiters(), 0);

    std::atomic<bool> acquired {false};
    int64_t wait_us = 0;
    std::thread t([&] {
        auto p3 = limiter.acquire(&wait_us);
        acquired = true;
    });
    ASSERT_TRUE(wait_until([&] { return limiter.waiters() == 1; }));
    EXPECT_FALSE(acquired.load());
    p1.reset();
    t.join();
    EXPECT_TRUE(acquired.load());
    EXPECT_GT(wait_us, 0);
    EXPECT_EQ(limiter.inflight(), 1);
    EXPECT_EQ(limiter.waiters(), 0);

    // A limit raised while a writer waits lets it go on without any release.
    limit = 1;
    std::atomic<bool> acquired2 {false};
    std::thread t2([&] {
        auto p = limiter.acquire();
        acquired2 = true;
    });
    ASSERT_TRUE(wait_until([&] { return limiter.waiters() == 1; }));
    EXPECT_FALSE(acquired2.load());
    limit = 0;
    t2.join();
    EXPECT_TRUE(acquired2.load());

    // A moved permit is released once.
    io::UploadBufferInflightLimiter::Permit moved = std::move(p2);
    EXPECT_EQ(limiter.inflight(), 1);
    moved.reset();
    moved.reset();
    EXPECT_EQ(limiter.inflight(), 0);
}

TEST_F(S3FileWriterPoolTest, inflight_limit_bounds_compaction_parts) {
    install_compaction_pools(8, 4);
    config::compaction_s3_upload_max_inflight_parts = 2;
    auto* limiter = io::UploadBufferInflightLimiter::compaction();
    auto client = std::make_shared<PoolRecordingMockClient>();
    client->upload_latency = std::chrono::milliseconds(20);
    std::string part(config::s3_write_buffer_size, 'z');

    constexpr int kWriters = 4;
    constexpr int kParts = 4;
    std::atomic<int64_t> peak_inflight {0};
    std::atomic<bool> stop_sampling {false};
    std::thread sampler([&] {
        while (!stop_sampling) {
            auto v = limiter->inflight();
            auto p = peak_inflight.load();
            while (v > p && !peak_inflight.compare_exchange_weak(p, v)) {
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    std::vector<std::thread> writers;
    std::atomic<int> ok {0};
    for (int w = 0; w < kWriters; ++w) {
        writers.emplace_back([&, w] {
            auto writer = make_writer(fmt::format("compaction_cap_{}.dat", w), true, client);
            bool good = true;
            for (int i = 0; i < kParts; ++i) {
                good &= writer->append(part).ok();
            }
            good &= writer->close(true).ok();
            good &= writer->close().ok();
            ok += good;
        });
    }
    for (auto& t : writers) {
        t.join();
    }
    stop_sampling = true;
    sampler.join();

    EXPECT_EQ(ok.load(), kWriters);
    EXPECT_EQ(client->upload_part_count, kWriters * kParts);
    EXPECT_EQ(client->peak_concurrent_uploads.load(), 2);
    EXPECT_EQ(peak_inflight.load(), 2);
    EXPECT_TRUE(wait_until([&] { return limiter->inflight() == 0; }));
}

// A permit is held by the part buffer, so it must come back when the upload fails and when
// the pool rejects the part. The writers below submit more parts than there are permits: a
// permit that is not returned blocks them forever.
TEST_F(S3FileWriterPoolTest, inflight_permit_is_released_on_failure) {
    install_compaction_pools(2, 2);
    config::compaction_s3_upload_max_inflight_parts = 2;
    auto* limiter = io::UploadBufferInflightLimiter::compaction();
    std::string part(config::s3_write_buffer_size, 'f');

    {
        auto client = std::make_shared<PoolRecordingMockClient>();
        client->fail_upload_part = true;
        auto writer = make_writer("compaction_upload_error.dat", true, client);
        for (int i = 0; i < 6; ++i) {
            std::ignore = writer->append(part);
        }
        EXPECT_FALSE(writer->close().ok());
    }
    EXPECT_TRUE(wait_until([&] { return limiter->inflight() == 0; }));

    ExecEnv::GetInstance()->compaction_obj_storage_upload_thread_pool()->shutdown();
    for (int i = 0; i < 3; ++i) {
        auto client = std::make_shared<PoolRecordingMockClient>();
        auto writer = make_writer(fmt::format("compaction_rejected_{}.dat", i), true, client);
        EXPECT_FALSE(writer->append(part).ok());
        EXPECT_EQ(client->upload_part_count, 0);
    }
    EXPECT_EQ(limiter->inflight(), 0);
}

// Compaction writers whose uploads hang take every thread of the pools they use. With the
// compaction pools a load file still uploads and closes meanwhile; with the pools shared, the
// load parts and the load close queue behind the compaction ones.
TEST_F(S3FileWriterPoolTest, saturated_compaction_pools_do_not_delay_load_close) {
    std::string part(config::s3_write_buffer_size, 'c');

    struct Result {
        bool pools_saturated;
        bool load_closed;
        bool compaction_pending;
    };
    auto run = [&](bool separate, std::chrono::seconds load_close_timeout) {
        config::enable_separate_compaction_s3_upload_pool = separate;
        install_compaction_pools(kPoolThreads, kPoolThreads);
        auto* env = ExecEnv::GetInstance();
        auto* upload_pool = separate ? env->compaction_obj_storage_upload_thread_pool()
                                     : env->obj_storage_upload_thread_pool();
        auto* close_pool = separate ? env->compaction_non_block_close_thread_pool()
                                    : env->non_block_close_thread_pool();
        auto client = std::make_shared<PoolRecordingMockClient>();
        client->gate_marker = "compaction_";
        Defer release {[&] { client->release(); }};

        // kPoolThreads closes run, each waiting for its own hung PutObject, and kPoolThreads
        // more closes wait in the queue.
        std::vector<std::unique_ptr<ObjStorageFileWriter>> compaction_writers;
        for (int i = 0; i < 2 * kPoolThreads; ++i) {
            auto writer =
                    make_writer(fmt::format("compaction_{}_{}.dat", separate, i), true, client);
            EXPECT_TRUE(writer->append(Slice("small", 5)).ok());
            EXPECT_TRUE(writer->close(true).ok());
            compaction_writers.push_back(std::move(writer));
        }
        Result result;
        result.pools_saturated = wait_until([&] {
            return client->blocked_uploads.load() == kPoolThreads &&
                   upload_pool->num_active_threads() == kPoolThreads &&
                   close_pool->num_active_threads() == kPoolThreads &&
                   close_pool->get_queue_size() == kPoolThreads;
        });

        // A multipart load file: two parts submitted by append, the last one by close.
        auto load_writer = make_writer(fmt::format("load_{}.dat", separate), false, client);
        EXPECT_TRUE(load_writer->append(part).ok());
        EXPECT_TRUE(load_writer->append(part).ok());
        EXPECT_TRUE(load_writer->append(Slice("tail", 4)).ok());
        EXPECT_TRUE(load_writer->close(true).ok());
        auto load_close = std::async(std::launch::async, [&] { return load_writer->close(); });
        result.load_closed = load_close.wait_for(load_close_timeout) == std::future_status::ready;
        result.compaction_pending =
                std::none_of(compaction_writers.begin(), compaction_writers.end(),
                             [](auto& writer) { return writer->try_finish_close().ok(); });

        client->release();
        EXPECT_TRUE(load_close.get().ok());
        for (auto& writer : compaction_writers) {
            EXPECT_TRUE(writer->close().ok());
        }
        return result;
    };

    auto separate = run(true, std::chrono::seconds(60));
    EXPECT_TRUE(separate.pools_saturated);
    EXPECT_TRUE(separate.load_closed);
    EXPECT_TRUE(separate.compaction_pending);

    auto shared = run(false, std::chrono::seconds(2));
    EXPECT_TRUE(shared.pools_saturated);
    EXPECT_FALSE(shared.load_closed);
    EXPECT_TRUE(shared.compaction_pending);
}

} // namespace doris
