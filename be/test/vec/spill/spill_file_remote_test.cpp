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

// Tests spill on object storage (spill_storage_type=remote) against an in-memory
// ObjStorageClient injected through ObjStorageClientFactory. Covers the write/read round trip,
// cleanup (file gc and its retry), the capacity limit, upload back pressure and request
// statistics.

#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/cloud.pb.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <any>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cloud/cloud_meta_mgr.h"
#include "cloud/cloud_storage_engine.h"
#include "cloud/config.h"
#include "common/config.h"
#include "common/metrics/metrics.h"
#include "common/object_pool.h"
#include "common/spill_storage_type.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "cpp/obj-storage/client/obj_storage_client_factory.h"
#include "cpp/sync_point.h"
#include "exec/operator/multi_cast_data_streamer.h"
#include "exec/pipeline/dependency.h"
#include "exec/spill/local_spill_data_dir.h"
#include "exec/spill/remote_spill_data_dir.h"
#include "exec/spill/spill_file.h"
#include "exec/spill/spill_file_manager.h"
#include "exec/spill/spill_file_reader.h"
#include "exec/spill/spill_file_writer.h"
#include "exec/spill/spill_remote_file_reader.h"
#include "exec/spill/spill_remote_file_writer.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "io/fs/obj_storage_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_management/io_context.h"
#include "runtime/workload_management/resource_context.h"
#include "service/backend_options.h"
#include "storage/options.h"
#include "storage/storage_policy.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/obj_storage_client_test_stub.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/stopwatch.hpp"
#include "util/threadpool.h"
#include "util/uid_util.h"
#include "vec/spill/spill_log_sink.h"

namespace doris::vectorized {

namespace {

// ── In-memory object storage ──────────────────────────────────────────────────

struct MockS3Store {
    struct UploadCtx {
        std::string bucket;
        std::string key;
        std::map<int, std::string> parts;
    };

    mutable std::mutex mutex;
    std::condition_variable cv;
    uint64_t next_upload_id {1};
    std::unordered_map<std::string, UploadCtx> uploads;
    std::map<std::string, std::string> objects; // ordered for deterministic listing

    // Fault injection
    std::atomic<bool> fail_uploads {false};
    // When > 0, every put/upload_part beyond this many successful ones fails.
    std::atomic<int64_t> fail_puts_after {0};
    // When > 0, the N-th put/upload_part (1-based) fails immediately, even while uploads are
    // blocked; the others behave normally.
    std::atomic<int64_t> fail_put_index {0};
    std::atomic<bool> fail_create_multipart {false};
    // CompleteMultipartUpload publishes the object but reports a failure, as when the response
    // of a committed request is lost.
    std::atomic<bool> fail_complete_after_publish {false};
    std::atomic<bool> fail_deletes {false};
    std::atomic<bool> fail_lists {false};
    std::function<void()> before_get;
    std::function<void()> before_delete;
    // Every delete request first sleeps this long, as against an unresponsive object store.
    std::atomic<int64_t> delete_delay_ms {0};
    // Guarded by mutex. Delete every other key, then report a per-key failure.
    std::string fail_delete_key;
    std::atomic<bool> block_uploads {false};
    std::atomic<int64_t> put_requests {0};
    std::atomic<int64_t> get_requests {0};
    // Bytes returned by each GET, in order. Guarded by mutex.
    std::vector<size_t> get_sizes;
    std::atomic<int64_t> head_requests {0};
    std::atomic<int64_t> list_requests {0};
    std::atomic<int64_t> delete_requests {0};
    std::atomic<int64_t> create_multipart_requests {0};
    std::atomic<int64_t> complete_multipart_requests {0};

    // True when this put/upload_part must fail (fail_uploads, or beyond fail_puts_after).
    bool should_fail_put() {
        if (fail_uploads) {
            return true;
        }
        int64_t limit = fail_puts_after.load();
        return limit > 0 && put_requests.load() > limit;
    }

    std::string make_key(std::string_view bucket, std::string_view key) const {
        return fmt::format("{}/{}", bucket, key);
    }

    void reset() {
        std::lock_guard lock(mutex);
        next_upload_id = 1;
        uploads.clear();
        objects.clear();
        fail_uploads = false;
        fail_puts_after = 0;
        fail_put_index = 0;
        fail_create_multipart = false;
        fail_complete_after_publish = false;
        fail_deletes = false;
        fail_lists = false;
        before_get = {};
        before_delete = {};
        delete_delay_ms = 0;
        fail_delete_key.clear();
        block_uploads = false;
        put_requests = 0;
        get_requests = 0;
        get_sizes.clear();
        head_requests = 0;
        list_requests = 0;
        delete_requests = 0;
        create_multipart_requests = 0;
        complete_multipart_requests = 0;
    }

    void wait_while_blocked() {
        std::unique_lock lock(mutex);
        cv.wait(lock, [&]() { return !block_uploads.load(); });
    }

    void set_block_uploads(bool block) {
        {
            std::lock_guard lock(mutex);
            block_uploads = block;
        }
        cv.notify_all();
    }

    std::vector<std::string> keys_with_prefix(const std::string& bucket,
                                              const std::string& prefix) const {
        std::lock_guard lock(mutex);
        std::vector<std::string> keys;
        auto full_prefix = make_key(bucket, prefix);
        for (const auto& [key, _] : objects) {
            if (key.rfind(full_prefix, 0) == 0) {
                keys.push_back(key.substr(bucket.size() + 1));
            }
        }
        return keys;
    }
};

MockS3Store& mock_store() {
    static MockS3Store store;
    return store;
}

class MockObjStorageClient : public io::ObjStorageClientTestStub {
public:
    explicit MockObjStorageClient(MockS3Store* store) : _store(store) {}

    io::ObjStorageUploadResult create_multipart_upload(const io::ObjStoragePath& opts) override {
        io::ObjStorageUploadResult resp;
        resp.resp = io::ObjStorageResponse::OK();
        _store->create_multipart_requests++;
        if (_store->fail_create_multipart) {
            resp.resp = make_error("injected create_multipart_upload failure");
            return resp;
        }
        std::lock_guard lock(_store->mutex);
        auto upload_id = fmt::format("upload-{}", _store->next_upload_id++);
        resp.upload_id = upload_id;
        _store->uploads[upload_id] = MockS3Store::UploadCtx {opts.bucket, opts.key, {}};
        return resp;
    }

    io::ObjStorageResponse put_object(const io::ObjStoragePath& opts,
                                      std::string_view stream) override {
        int64_t index = ++_store->put_requests;
        if (_store->fail_put_index > 0 && index == _store->fail_put_index) {
            return make_error("injected put_object failure");
        }
        _store->wait_while_blocked();
        if (_store->should_fail_put()) {
            return make_error("injected put_object failure");
        }
        std::lock_guard lock(_store->mutex);
        _store->objects[_store->make_key(opts.bucket, opts.key)] =
                std::string(stream.data(), stream.size());
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageUploadResult upload_part(const io::ObjStoragePath& opts,
                                           const std::string& upload_id, std::string_view stream,
                                           int part_num) override {
        io::ObjStorageUploadResult resp;
        int64_t index = ++_store->put_requests;
        if (_store->fail_put_index > 0 && index == _store->fail_put_index) {
            resp.resp = make_error("injected upload_part failure");
            return resp;
        }
        _store->wait_while_blocked();
        if (_store->should_fail_put()) {
            resp.resp = make_error("injected upload_part failure");
            return resp;
        }
        std::lock_guard lock(_store->mutex);
        auto ctx_it = _store->uploads.find(upload_id);
        if (ctx_it == _store->uploads.end()) {
            resp.resp = make_error("upload context not found");
            return resp;
        }
        ctx_it->second.parts[part_num] = std::string(stream.data(), stream.size());
        resp.resp = io::ObjStorageResponse::OK();
        resp.etag = fmt::format("\"mock-etag-{}\"", part_num);
        return resp;
    }

    io::ObjStorageResponse complete_multipart_upload(
            const io::ObjStoragePath& opts, const std::string& upload_id,
            const std::vector<io::ObjStorageCompletedPart>& completed_parts) override {
        _store->complete_multipart_requests++;
        std::lock_guard lock(_store->mutex);
        auto ctx_it = _store->uploads.find(upload_id);
        if (ctx_it == _store->uploads.end()) {
            return make_error("upload context not found");
        }
        std::string data;
        for (const auto& part : completed_parts) {
            auto part_it = ctx_it->second.parts.find(part.part_num);
            if (part_it == ctx_it->second.parts.end()) {
                return make_error("missing upload part");
            }
            data.append(part_it->second);
        }
        _store->objects[_store->make_key(ctx_it->second.bucket, ctx_it->second.key)] =
                std::move(data);
        _store->uploads.erase(ctx_it);
        if (_store->fail_complete_after_publish) {
            return make_error("injected complete_multipart_upload failure after publish");
        }
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageHeadResult head_object(const io::ObjStoragePath& opts) override {
        io::ObjStorageHeadResult resp;
        _store->head_requests++;
        std::lock_guard lock(_store->mutex);
        auto it = _store->objects.find(_store->make_key(opts.bucket, opts.key));
        if (it == _store->objects.end()) {
            resp.resp = make_error("object not found", 404);
            return resp;
        }
        resp.resp = io::ObjStorageResponse::OK();
        resp.file_size = static_cast<long long>(it->second.size());
        return resp;
    }

    io::ObjStorageResponse get_object(const io::ObjStoragePath& opts, void* buffer, size_t offset,
                                      size_t bytes_read, size_t* size_return) override {
        _store->get_requests++;
        if (_store->before_get) {
            _store->before_get();
        }
        std::lock_guard lock(_store->mutex);
        auto it = _store->objects.find(_store->make_key(opts.bucket, opts.key));
        if (it == _store->objects.end()) {
            return make_error("object not found", 404);
        }
        if (offset > it->second.size()) {
            return make_error("offset exceeds object size");
        }
        size_t to_copy = std::min(bytes_read, it->second.size() - offset);
        memcpy(buffer, it->second.data() + offset, to_copy);
        *size_return = to_copy;
        _store->get_sizes.push_back(to_copy);
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageListPageResult list_objects_page(const io::ObjStoragePath& opts,
                                                   std::string_view /*token*/) override {
        _store->list_requests++;
        if (_store->fail_lists) {
            return {.resp = make_error("injected list failure")};
        }
        std::lock_guard lock(_store->mutex);
        const auto& object_prefix = opts.prefix.empty() ? opts.key : opts.prefix;
        std::string prefix = _store->make_key(opts.bucket, object_prefix);
        io::ObjStorageListPageResult page {.resp = io::ObjStorageResponse::OK()};
        for (const auto& [key, data] : _store->objects) {
            if (key.rfind(prefix, 0) == 0) {
                page.objects.emplace_back(io::ObjectMeta {
                        .key = key.substr(opts.bucket.size() + 1),
                        .size = static_cast<int64_t>(data.size()),
                });
            }
        }
        return page;
    }

    io::ObjStorageResponse delete_objects(const io::ObjStoragePath& opts,
                                          std::vector<std::string> objs) override {
        _store->delete_requests++;
        if (_store->before_delete) {
            _store->before_delete();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(_store->delete_delay_ms.load()));
        if (_store->fail_deletes) {
            return make_error("injected delete failure");
        }
        std::lock_guard lock(_store->mutex);
        bool failed = false;
        for (const auto& obj : objs) {
            if (obj == _store->fail_delete_key) {
                failed = true;
            } else {
                _store->objects.erase(_store->make_key(opts.bucket, obj));
            }
        }
        return failed ? make_error("injected per-key delete failure")
                      : io::ObjStorageResponse::OK();
    }

    io::ObjStorageResponse delete_object(const io::ObjStoragePath& opts) override {
        _store->delete_requests++;
        if (_store->before_delete) {
            _store->before_delete();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(_store->delete_delay_ms.load()));
        if (_store->fail_deletes) {
            return make_error("injected delete failure");
        }
        std::lock_guard lock(_store->mutex);
        _store->objects.erase(_store->make_key(opts.bucket, opts.key));
        return io::ObjStorageResponse::OK();
    }

    std::string generate_presigned_url(const io::ObjStoragePath& opts,
                                       int64_t /*expiration_secs*/) override {
        return fmt::format("mock://{}/{}", opts.bucket, opts.key);
    }

private:
    static io::ObjStorageResponse make_error(std::string msg, int http_code = 500) {
        io::ObjStorageResponse resp;
        resp.status.code = http_code == 404 ? io::ObjStorageStatus::NOT_FOUND
                                            : static_cast<int>(ErrorCode::INTERNAL_ERROR);
        resp.status.msg = std::move(msg);
        resp.http_code = http_code;
        return resp;
    }

    MockS3Store* _store;
};

// Joins on destruction so that an early ASSERT return never leaves a joinable std::thread
// (which would std::terminate the test binary).
class ScopedThread {
public:
    template <typename F>
    explicit ScopedThread(F&& fn) : _thread(std::forward<F>(fn)) {}
    ~ScopedThread() { join(); }
    void join() {
        if (_thread.joinable()) {
            _thread.join();
        }
    }

private:
    std::thread _thread;
};

constexpr const char* kBucket = "spill-mock-bucket";
constexpr const char* kVaultPrefix = "spill_remote_test";
constexpr const char* kBackendUid = "0123456789abcdef-0123456789abcdef";

} // namespace

class SpillFileRemoteTest : public testing::Test {
public:
    static void SetUpTestSuite() {
        _owned_upload_pool = false;
        _owned_close_pool = false;
        auto& factory = ObjStorageClientFactory::instance();
        {
            std::lock_guard lock(factory._lock);
            _saved_client_creator = factory._test_client_creator;
        }
        _mock_client = std::make_shared<MockObjStorageClient>(&mock_store());
        std::shared_ptr<io::ObjStorageClient> client = _mock_client;
        ObjStorageClientFactory::instance().set_client_creator_for_test(
                [client](const ObjStorageClientConfig&) { return client; });

        auto* exec_env = ExecEnv::GetInstance();
        if (exec_env->obj_storage_upload_thread_pool() == nullptr) {
            std::unique_ptr<ThreadPool> pool;
            ASSERT_TRUE(ThreadPoolBuilder("s3_upload_file_thread_pool")
                                .set_min_threads(4)
                                .set_max_threads(8)
                                .build(&pool)
                                .ok());
            exec_env->set_obj_storage_upload_thread_pool(std::move(pool));
            _owned_upload_pool = true;
        }
        if (exec_env->non_block_close_thread_pool() == nullptr) {
            std::unique_ptr<ThreadPool> pool;
            ASSERT_TRUE(ThreadPoolBuilder("NonBlockCloseThreadPool")
                                .set_min_threads(4)
                                .set_max_threads(8)
                                .build(&pool)
                                .ok());
            exec_env->set_non_block_close_thread_pool(std::move(pool));
            _owned_close_pool = true;
        }

        ObjStorageResourceConfig s3_conf {
                .bucket = kBucket,
                .prefix = kVaultPrefix,
                .client = AwsObjStorageConfig {
                        .connection = {.endpoint = "http://spill-mock-endpoint"},
                        .auth = {.source = AccessKeyObjStorageAuth {.access_key = "ak",
                                                                    .secret_key = "sk"}},
                        .region = "region"}};
        auto fs_or = io::ObjStorageFileSystem::create(s3_conf, "spill_remote_test_vault");
        ASSERT_TRUE(fs_or.has_value()) << fs_or.error();
        _s3_fs = fs_or.value();
    }

    static void TearDownTestSuite() {
        _s3_fs.reset();
        ObjStorageClientFactory::instance().set_client_creator_for_test(
                std::move(_saved_client_creator));
        _mock_client.reset();
        auto* exec_env = ExecEnv::GetInstance();
        if (_owned_upload_pool) {
            exec_env->set_obj_storage_upload_thread_pool(nullptr);
        }
        if (_owned_close_pool) {
            exec_env->set_non_block_close_thread_pool(nullptr);
        }
    }

protected:
    void SetUp() override {
        _saved_spill_file_manager = ExecEnv::GetInstance()->_spill_file_mgr;
        mock_store().reset();
        _saved_part_size = config::spill_file_part_size_bytes;
        _saved_buffer_size = config::s3_write_buffer_size;
        _saved_limit = config::spill_storage_limit_bytes;
        _saved_inflight = config::spill_remote_max_inflight_upload_bytes;
        _saved_check_after_upload = config::enable_s3_object_check_after_upload;
        _saved_read_coalesce = config::spill_remote_read_coalesce_bytes;
        _saved_enable_file_cache = config::enable_file_cache;
        // The manager talks to meta-service through the cloud storage engine only in cloud
        // mode; there is no engine in this test, so pin the mode regardless of earlier tests.
        _saved_deploy_mode = config::deploy_mode;
        _saved_cloud_unique_id = config::cloud_unique_id;
        config::deploy_mode = "";
        config::cloud_unique_id = "";
        // Tests bind the filesystem explicitly; no cloud storage engine is initialized here.
        _saved_localhost = BackendOptions::get_localhost();
        BackendOptions::set_localhost("");
        // Small buffers so that a few KB of data exercise multipart uploads and part rotation.
        config::s3_write_buffer_size = 8 * 1024;
        config::spill_file_part_size_bytes = 32 * 1024;
        config::spill_storage_limit_bytes = 0;
        // The mock S3 fixture has no FileCacheFactory; S3 spill explicitly bypasses file cache.
        config::enable_file_cache = false;

        _runtime_state = std::make_unique<MockRuntimeState>();
        _profile = std::make_unique<RuntimeProfile>("test");
        _custom_profile = std::make_unique<RuntimeProfile>("CustomCounters");
        _common_profile = std::make_unique<RuntimeProfile>("CommonCounters");
        _common_profile->AddHighWaterMarkCounter("MemoryUsage", TUnit::BYTES, "", 1);
        ADD_TIMER_WITH_LEVEL(_common_profile.get(), "ExecTime", 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillWriteTime", 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteTaskWaitInQueueCount", TUnit::UNIT,
                               1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteTaskCount", TUnit::UNIT, 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillWriteTaskWaitInQueueTime", 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillWriteFileTime", 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillWriteSerializeBlockTime", 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteBlockCount", TUnit::UNIT, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteBlockBytes", TUnit::BYTES, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteRows", TUnit::UNIT, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillRemoteUploadBytes", TUnit::BYTES, 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillRemoteUploadTime", 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillRemoteUploadWaitTime", 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillRecoverTime", 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillReadTaskWaitInQueueCount", TUnit::UNIT,
                               1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillReadTaskCount", TUnit::UNIT, 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillReadTaskWaitInQueueTime", 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillReadFileTime", 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillReadDeserializeBlockTime", 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillReadBlockCount", TUnit::UNIT, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillReadBlockBytes", TUnit::BYTES, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillReadFileBytes", TUnit::BYTES, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillReadRows", TUnit::UNIT, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillReadFileCount", TUnit::UNIT, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillRemoteReadRequests", TUnit::UNIT, 1);
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), "SpillTotalTime", 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteFileBytes", TUnit::BYTES, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteFileTotalCount", TUnit::UNIT, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), "SpillWriteFileCurrentBytes", TUnit::BYTES,
                               1);
        _profile->add_child(_custom_profile.get(), true);
        _profile->add_child(_common_profile.get(), true);
    }

    void TearDown() override {
        // An early assertion must not leave an upload blocked while owners are drained.
        mock_store().set_block_uploads(false);
        _runtime_state.reset();
        _destroy_manager();
        if (!_local_test_path.empty()) {
            static_cast<void>(io::global_local_filesystem()->delete_directory(_local_test_path));
            _local_test_path.clear();
        }
        config::spill_file_part_size_bytes = _saved_part_size;
        config::s3_write_buffer_size = _saved_buffer_size;
        config::spill_storage_limit_bytes = _saved_limit;
        config::spill_remote_max_inflight_upload_bytes = _saved_inflight;
        config::enable_s3_object_check_after_upload = _saved_check_after_upload;
        config::spill_remote_read_coalesce_bytes = _saved_read_coalesce;
        config::enable_file_cache = _saved_enable_file_cache;
        config::deploy_mode = _saved_deploy_mode;
        config::cloud_unique_id = _saved_cloud_unique_id;
        BackendOptions::set_localhost(_saved_localhost);
    }

    void _bind_fs(RemoteSpillDataDir& store, const io::FileSystemSPtr& fs) {
        std::lock_guard<std::mutex> lock(store._init_mutex);
        store._bind_fs_unlocked(fs, lock);
    }

    // Build a manager with one remote store and, optionally, a local root for external writers.
    void _create_manager(bool bind_fs = true, std::string vault_id = "vault-1",
                         std::string local_path = "", bool run_background_gc = false,
                         bool add_hdd = false) {
        auto store = std::make_unique<RemoteSpillDataDir>(std::move(vault_id));
        if (bind_fs) {
            if (store->_vault_id.empty()) {
                store->_vault_id = "test-bound-vault";
            }
            store->_spill_root = fmt::format("spill/{}", kBackendUid);
            _bind_fs(*store, _s3_fs);
        }
        _data_dir = store.get();
        std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> data_map;
        data_map.emplace("s3", std::move(store));
        if (!local_path.empty()) {
            _local_test_path = std::move(local_path);
            auto st = io::global_local_filesystem()->create_directory(_local_test_path, false);
            ASSERT_TRUE(st.ok()) << st;
            data_map.emplace(_local_test_path,
                             std::make_unique<LocalSpillDataDir>(
                                     _local_test_path, 128L * 1024 * 1024, TStorageMedium::SSD));
            if (add_hdd) {
                const auto hdd = _local_test_path + "/hdd";
                ASSERT_TRUE(io::global_local_filesystem()->create_directory(hdd).ok());
                data_map.emplace(hdd, std::make_unique<LocalSpillDataDir>(hdd, 128L * 1024 * 1024,
                                                                          TStorageMedium::HDD));
            }
        }
        _manager = new SpillFileManager(std::move(data_map));
        ExecEnv::GetInstance()->_spill_file_mgr = _manager;
        auto st = _manager->init();
        ASSERT_TRUE(st.ok()) << st;
        if (!run_background_gc) {
            _manager->stop(0); // Most tests drive GC explicitly.
        }
    }

    void _destroy_manager() {
        if (_manager == nullptr) {
            return;
        }
        _manager->stop(0);
        _manager->gc(10000);
        SAFE_DELETE(_manager);
        ExecEnv::GetInstance()->_spill_file_mgr = _saved_spill_file_manager;
        _data_dir = nullptr;
    }

    void _expect_file_counts(int64_t created, int64_t deleted) {
        EXPECT_EQ(_data_dir->spill_data_dir_metric_entity->get_metric("spill_file_created_total"),
                  _data_dir->spill_file_created_total);
        EXPECT_EQ(_data_dir->spill_data_dir_metric_entity->get_metric("spill_file_deleted_total"),
                  _data_dir->spill_file_deleted_total);
        EXPECT_EQ(_data_dir->spill_file_created_total->value(), created);
        EXPECT_EQ(_data_dir->spill_file_deleted_total->value(), deleted);
    }

    void _check_remote_admission_while_delete_is_stalled(bool cancel);
    void _check_fast_exit_while_delete_is_stalled(bool already_running);

    void _check_merged_lifecycle_retry(bool ancestor_first) {
        ASSERT_NO_FATAL_FAILURE(_create_manager());
        _manager->stop(0);
        SpillLogSink logs;
        const int64_t created = _data_dir->spill_file_created_total->value();
        const int64_t deleted = _data_dir->spill_file_deleted_total->value();
        const auto query_id = fmt::format("query_lifecycle_retry_{}", ancestor_first);
        const auto query_path = _data_dir->get_spill_data_path(query_id);
        std::mt19937 rng(137);
        Status status;
        auto first =
                _write_blocks(query_id + "/sort-1", {_random_string_block(rng, 16, 100)}, &status);
        ASSERT_TRUE(status.ok()) << status;
        auto second =
                _write_blocks(query_id + "/sort-2", {_random_string_block(rng, 16, 100)}, &status);
        ASSERT_TRUE(status.ok()) << status;
        mock_store().fail_deletes = true;
        auto queue_ancestor = [&]() {
            // A directory entry has no logical-file count of its own, but must retain the
            // individual file contexts when it absorbs children (or children join it).
            _manager->queue_spill_directory_deletion(_data_dir, _s3_fs, query_path, 0, 0, query_id);
        };
        if (ancestor_first) {
            queue_ancestor();
        }
        first.reset();
        second.reset();
        if (!ancestor_first) {
            queue_ancestor();
        }
        EXPECT_EQ(_manager->pending_delete_dir_count(), 3); // Coalescing is deferred to GC.
        for (int i = 0; i < 10; ++i) {
            _manager->gc(1000);
        }
        EXPECT_EQ(_manager->pending_delete_dir_count(), 1);
        _expect_file_counts(created + 2, deleted);
        EXPECT_EQ(logs.count(google::WARNING, "[spill][delete] query_id=" + query_id + ','), 0);
        EXPECT_LE(logs.count(google::WARNING, "[spill][delete_retry] query_id=" + query_id + ','),
                  1);
        mock_store().fail_deletes = false;
        _manager->gc(1000);
        _expect_file_counts(created + 2, deleted + 2);
        EXPECT_EQ(_manager->pending_delete_dir_count(), 0);
        const auto prefix = fmt::format(
                "[spill][delete] query_id={}, storage=remote, fs_id={}, path=s3://{}/{}/{}/",
                query_id, _s3_fs->id(), kBucket, kVaultPrefix, query_path);
        EXPECT_EQ(logs.count(google::INFO, prefix + "sort-1,"), 1);
        EXPECT_EQ(logs.count(google::INFO, prefix + "sort-2,"), 1);
        _manager->gc(1000);
        _expect_file_counts(created + 2, deleted + 2);
    }

    // Vault-prefixed keys of the mock store: {vault}/spill/{backend_uid}/{query_id}/...
    static std::string spill_root() {
        return fmt::format("{}/spill/{}", kVaultPrefix, kBackendUid);
    }

    // Keys of the objects a query left under the spill root, relative to its query directory.
    static std::vector<std::string> _query_objects(const std::string& query_id) {
        const std::string prefix = spill_root() + "/" + query_id + "/";
        std::vector<std::string> keys;
        for (auto& key : mock_store().keys_with_prefix(kBucket, prefix)) {
            keys.push_back(key.substr(prefix.size()));
        }
        return keys;
    }

    // The part objects {spill_file}/0 .. {spill_file}/{parts - 1} in key order.
    static std::vector<std::string> _part_keys(const std::string& spill_file, size_t parts) {
        std::vector<std::string> keys;
        for (size_t i = 0; i < parts; ++i) {
            keys.push_back(fmt::format("{}/{}", spill_file, i));
        }
        std::ranges::sort(keys);
        return keys;
    }

    static bool _no_open_multipart_uploads() {
        std::lock_guard lock(mock_store().mutex);
        return mock_store().uploads.empty();
    }

    // Wait until no upload is queued or running.
    static void _wait_uploads_idle() {
        auto* pool = ExecEnv::GetInstance()->obj_storage_upload_thread_pool();
        for (int i = 0; i < 500 && (pool->get_queue_size() > 0 || pool->num_active_threads() > 0);
             ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    static Block _random_string_block(std::mt19937& rng, size_t rows, size_t len) {
        std::vector<std::string> values;
        values.reserve(rows);
        std::uniform_int_distribution<int> dist('a', 'z');
        for (size_t i = 0; i < rows; ++i) {
            std::string s(len, ' ');
            for (auto& c : s) {
                c = static_cast<char>(dist(rng));
            }
            values.emplace_back(std::move(s));
        }
        return ColumnHelper::create_block<DataTypeString>(values);
    }

    static std::vector<std::string> _column_values(const Block& block) {
        std::vector<std::string> out;
        const auto& col = block.get_by_position(0).column;
        for (size_t i = 0; i < col->size(); ++i) {
            out.emplace_back(col->get_data_at(i).to_string());
        }
        return out;
    }

    SpillFileSPtr _write_blocks(const std::string& relative_path, const std::vector<Block>& blocks,
                                Status* close_status) {
        SpillFileSPtr spill_file;
        auto st = _manager->create_spill_file(relative_path, spill_file);
        EXPECT_TRUE(st.ok()) << st;
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        EXPECT_TRUE(st.ok()) << st;
        for (const auto& block : blocks) {
            st = writer->write_block(_runtime_state.get(), block);
            if (!st.ok()) {
                break;
            }
        }
        if (st.ok()) {
            st = writer->close();
        } else {
            (void)writer->close();
        }
        *close_status = st;
        return spill_file;
    }

    // Read the whole spill file and return the values of its first column.
    std::vector<std::string> _read_all(const SpillFileSPtr& spill_file) {
        auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
        auto st = reader->open();
        EXPECT_TRUE(st.ok()) << st;
        std::vector<std::string> values;
        bool eos = false;
        while (st.ok() && !eos) {
            Block block;
            st = reader->read(&block, &eos);
            EXPECT_TRUE(st.ok()) << st;
            if (block.rows() > 0) {
                auto block_values = _column_values(block);
                values.insert(values.end(), block_values.begin(), block_values.end());
            }
        }
        EXPECT_TRUE(reader->close().ok());
        return values;
    }

    static std::vector<std::string> _values_of(const std::vector<Block>& blocks) {
        std::vector<std::string> values;
        for (const auto& block : blocks) {
            auto block_values = _column_values(block);
            values.insert(values.end(), block_values.begin(), block_values.end());
        }
        return values;
    }

    static std::string _object(const std::string& key) {
        std::lock_guard lock(mock_store().mutex);
        return mock_store().objects.at(mock_store().make_key(kBucket, key));
    }

    // Block start offsets of a part object, followed by the offset where its footer starts.
    static std::vector<size_t> _block_offsets(const std::string& object) {
        size_t block_count = 0;
        memcpy(&block_count, object.data() + object.size() - sizeof(size_t), sizeof(size_t));
        size_t footer_start = object.size() - (block_count + 2) * sizeof(size_t);
        std::vector<size_t> offsets(block_count + 1);
        for (size_t i = 0; i < block_count; ++i) {
            memcpy(&offsets[i], object.data() + footer_start + i * sizeof(size_t), sizeof(size_t));
        }
        offsets[block_count] = footer_start;
        return offsets;
    }

    // Sizes of the reads that cover the blocks in order when adjacent blocks are coalesced
    // up to `window` bytes; a block larger than the window is read alone.
    static std::vector<size_t> _coalesced_reads(const std::vector<size_t>& offsets, size_t window) {
        std::vector<size_t> reads;
        const size_t block_count = offsets.size() - 1;
        for (size_t i = 0; i < block_count;) {
            size_t last = i + 1;
            while (last < block_count && offsets[last + 1] - offsets[i] <= window) {
                ++last;
            }
            reads.push_back(offsets[last] - offsets[i]);
            i = last;
        }
        return reads;
    }

    static std::vector<size_t> _get_sizes() {
        std::lock_guard lock(mock_store().mutex);
        return mock_store().get_sizes;
    }

    static void _reset_get_stats() {
        std::lock_guard lock(mock_store().mutex);
        mock_store().get_requests = 0;
        mock_store().get_sizes.clear();
    }

    int64_t _counter(const char* name) {
        auto* counter = _custom_profile->get_counter(name);
        EXPECT_NE(counter, nullptr) << name;
        return counter == nullptr ? -1 : counter->value();
    }

    static inline std::shared_ptr<MockObjStorageClient> _mock_client;
    static inline std::shared_ptr<io::ObjStorageFileSystem> _s3_fs;
    static inline std::function<std::shared_ptr<io::ObjStorageClient>(
            const ObjStorageClientConfig&)>
            _saved_client_creator;
    static inline bool _owned_upload_pool = false;
    static inline bool _owned_close_pool = false;

    std::unique_ptr<MockRuntimeState> _runtime_state;
    std::unique_ptr<RuntimeProfile> _profile;
    std::unique_ptr<RuntimeProfile> _custom_profile;
    std::unique_ptr<RuntimeProfile> _common_profile;
    SpillFileManager* _manager = nullptr;
    RemoteSpillDataDir* _data_dir = nullptr;
    std::string _local_test_path;
    SpillFileManager* _saved_spill_file_manager = nullptr;
    int64_t _saved_part_size = 0;
    int64_t _saved_buffer_size = 0;
    int64_t _saved_limit = 0;
    int64_t _saved_inflight = 0;
    bool _saved_check_after_upload = true;
    int64_t _saved_read_coalesce = 0;
    bool _saved_enable_file_cache = true;
    std::string _saved_deploy_mode;
    std::string _saved_cloud_unique_id;
    std::string _saved_localhost;
};

TEST_F(SpillFileRemoteTest, WriterFactoryUsesRemoteSubclass) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    SpillFileSPtr spill_file;
    ASSERT_TRUE(_manager->create_spill_file("query_factory/sort-1", spill_file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    ASSERT_NE(dynamic_cast<SpillRemoteFileWriter*>(writer.get()), nullptr);
    ASSERT_TRUE(writer->close().ok());
    writer.reset();
    spill_file.reset();
    _manager->gc(10000);
}

TEST_F(SpillFileRemoteTest, ReaderFactoryUsesRemoteSubclass) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    Status st;
    auto spill_file = _write_blocks("query_reader_factory/sort-1", {}, &st);
    ASSERT_TRUE(st.ok()) << st;
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    ASSERT_NE(dynamic_cast<SpillRemoteFileReader*>(reader.get()), nullptr);
    ASSERT_TRUE(reader->open().ok());
    Block block;
    bool eos = false;
    ASSERT_TRUE(reader->read(&block, &eos).ok());
    ASSERT_TRUE(eos);
    ASSERT_TRUE(reader->close().ok());
    ASSERT_EQ(mock_store().get_requests, 0);
    ASSERT_EQ(_counter("SpillRemoteReadRequests"), 0);
}

TEST_F(SpillFileRemoteTest, ImplicitClosePreservesRemoteAccounting) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    SpillFileSPtr spill_file;
    ASSERT_TRUE(_manager->create_spill_file("query_implicit/sort-1", spill_file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    std::mt19937 rng(42);
    auto block = _random_string_block(rng, 8, 100);
    ASSERT_TRUE(writer->write_block(_runtime_state.get(), block).ok());

    // Destruction must dispatch the S3 footer, upload and accounting hooks before the
    // base destructor runs; no explicit close is issued here.
    writer.reset();
    ASSERT_TRUE(spill_file->ready_for_reading());
    const auto object_bytes =
            static_cast<int64_t>(_object(spill_root() + "/query_implicit/sort-1/0").size());
    ASSERT_GT(object_bytes, 0);
    ASSERT_EQ(_counter("SpillRemoteUploadBytes"), object_bytes);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), object_bytes);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), object_bytes);
    ASSERT_EQ(_read_all(spill_file), _column_values(block));
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

TEST_F(SpillFileRemoteTest, RemoteRootsAreOpaqueAndStableAcrossVaultRebinding) {
    BackendOptions::set_localhost("192.0.2.10");
    RemoteSpillDataDir first("vault-1");
    RemoteSpillDataDir second("vault-2");
    _bind_fs(first, _s3_fs);
    _bind_fs(second, _s3_fs);
    EXPECT_TRUE(first.ready());
    EXPECT_TRUE(first.is_remote());
    EXPECT_EQ(first.storage_medium(), TStorageMedium::S3);
    EXPECT_EQ(first.fs().get(), _s3_fs.get());
    EXPECT_FALSE(first.reach_capacity_limit(1LL << 40)); // Unlimited by default.
    const auto root = first.get_spill_data_path();
    EXPECT_EQ(first.get_spill_data_path("q1"), root + "/q1");
    EXPECT_NE(root, second.get_spill_data_path());
    EXPECT_TRUE(root.starts_with("spill/"));
    EXPECT_EQ(root.find(BackendOptions::get_localhost()), std::string::npos);
    _bind_fs(first, _s3_fs);
    EXPECT_EQ(first.get_spill_data_path(), root);
}

TEST_F(SpillFileRemoteTest, RemoteStorageTypeSelectsRemoteBackend) {
    const auto saved_type = config::spill_storage_type;
    Defer restore_type {[&]() { config::spill_storage_type = saved_type; }};
    config::deploy_mode = "cloud";
    config::cloud_unique_id = "";
    config::spill_storage_type = spill_storage_type::REMOTE;
    _manager = new SpillFileManager(std::vector<StorePath> {});
    ExecEnv::GetInstance()->_spill_file_mgr = _manager;
    ASSERT_TRUE(_manager->init().ok());
    _manager->stop(0);
    _data_dir = _manager->_remote_store;
    ASSERT_NE(_data_dir, nullptr);
    EXPECT_TRUE(_manager->_local_stores.empty());
    EXPECT_FALSE(_data_dir->ready()); // Vault binding remains lazy.
}

TEST_F(SpillFileRemoteTest, RemoteConfigRegistrationAndValidation) {
    const auto& fields = *config::Register::_s_field_map;
    const auto& vault = fields.at("spill_remote_storage_vault_id");
    EXPECT_EQ(vault.storage, &config::spill_remote_storage_vault_id);
    EXPECT_STREQ(vault.defval, "");
    EXPECT_FALSE(vault.valmutable);

    const auto& inflight = fields.at("spill_remote_max_inflight_upload_bytes");
    EXPECT_EQ(inflight.storage, &config::spill_remote_max_inflight_upload_bytes);
    EXPECT_STREQ(inflight.defval, "268435456");
    EXPECT_TRUE(inflight.valmutable);
    EXPECT_TRUE(config::set_config("spill_remote_max_inflight_upload_bytes", "1").ok());
    EXPECT_EQ(config::spill_remote_max_inflight_upload_bytes, 1);
    EXPECT_FALSE(config::set_config("spill_remote_max_inflight_upload_bytes", "0").ok());
    EXPECT_FALSE(config::set_config("spill_remote_max_inflight_upload_bytes", "-1").ok());
    EXPECT_EQ(config::spill_remote_max_inflight_upload_bytes, 1);

    const auto& coalesce = fields.at("spill_remote_read_coalesce_bytes");
    EXPECT_EQ(coalesce.storage, &config::spill_remote_read_coalesce_bytes);
    EXPECT_STREQ(coalesce.defval, "8388608");
    EXPECT_TRUE(coalesce.valmutable);
    EXPECT_TRUE(config::set_config("spill_remote_read_coalesce_bytes", "0").ok());
    EXPECT_EQ(config::spill_remote_read_coalesce_bytes, 0);
    EXPECT_FALSE(config::set_config("spill_remote_read_coalesce_bytes", "-1").ok());
    EXPECT_EQ(config::spill_remote_read_coalesce_bytes, 0);
    EXPECT_TRUE(config::set_config("spill_remote_read_coalesce_bytes", "8192").ok());
    EXPECT_EQ(config::spill_remote_read_coalesce_bytes, 8192);
}

TEST_F(SpillFileRemoteTest, StorageTypeValidatorAcceptsOnlyLocalAndRemote) {
    const auto saved_type = config::spill_storage_type;
    Defer restore_type {[&]() { config::spill_storage_type = saved_type; }};
    const auto& validate =
            config::RegisterConfValidator::_s_field_validator->at("spill_storage_type");
    config::spill_storage_type = spill_storage_type::LOCAL;
    EXPECT_TRUE(validate());
    EXPECT_FALSE(spill_storage_type::is_remote(config::spill_storage_type));
    config::spill_storage_type = spill_storage_type::REMOTE;
    EXPECT_TRUE(validate());
    EXPECT_TRUE(spill_storage_type::is_remote(config::spill_storage_type));
    // Remote spill has not been released; there is no legacy "s3" value to support.
    config::spill_storage_type = "s3";
    EXPECT_FALSE(validate());
    EXPECT_FALSE(spill_storage_type::is_remote(config::spill_storage_type));
}

// Without spill_remote_storage_vault_id an instance without storage vaults spills to its latest
// file system and an instance with storage vaults to the S3 vault with the largest ID, the
// newest one. A configured ID always wins.
TEST_F(SpillFileRemoteTest, SelectVaultFileSystem) {
    // Other suites may retain resources with larger IDs. Control this selector's complete input
    // and restore every pre-existing filesystem and version before returning.
    std::map<std::string, std::pair<StorageResource, int64_t>> saved_resources;
    for (const auto& id_and_version : get_storage_resource_ids()) {
        const auto& id = id_and_version.first;
        auto resource = get_storage_resource(id);
        ASSERT_TRUE(resource.has_value());
        saved_resources.emplace(id, *resource);
    }
    Defer restore_resources {[&]() {
        clear_storage_resource();
        for (const auto& [id, resource] : saved_resources) {
            put_storage_resource(id, resource.first, resource.second);
        }
    }};
    clear_storage_resource();
    auto make_fs = [](const std::string& id) {
        ObjStorageResourceConfig conf {
                .bucket = kBucket,
                .prefix = "vault_" + id,
                .client = AwsObjStorageConfig {
                        .connection = {.endpoint = "http://spill-mock-endpoint"},
                        .auth = {.source = AccessKeyObjStorageAuth {.access_key = "ak",
                                                                    .secret_key = "sk"}},
                        .region = "region"}};
        auto fs = io::ObjStorageFileSystem::create(conf, id);
        EXPECT_TRUE(fs.has_value()) << fs.error();
        return io::RemoteFileSystemSPtr(fs.value());
    };
    const std::vector<int64_t> ids {10, 9, 100};
    std::map<int64_t, io::RemoteFileSystemSPtr> vaults;
    for (int64_t id : ids) {
        vaults[id] = make_fs(std::to_string(id));
        put_storage_resource(id, StorageResource {vaults[id]}, 1);
    }
    Defer remove_vaults {[&]() {
        for (int64_t id : ids) {
            delete_storage_resource(id);
        }
    }};
    auto latest = make_fs("latest");

    // Storage vault mode: largest numeric ID, not the lexicographically largest one ("9").
    EXPECT_EQ(RemoteSpillDataDir::select_vault_fs("", nullptr), vaults[100]);
    // A newer vault, which has a larger ID, is selected once it is added.
    auto newer = make_fs("101");
    put_storage_resource(int64_t {101}, StorageResource {newer}, 1);
    EXPECT_EQ(RemoteSpillDataDir::select_vault_fs("", nullptr), newer);
    delete_storage_resource(101);
    EXPECT_EQ(RemoteSpillDataDir::select_vault_fs("", nullptr), vaults[100]);
    // An instance without storage vaults has a latest file system.
    EXPECT_EQ(RemoteSpillDataDir::select_vault_fs("", latest), latest);
    // A configured ID wins over both, and an unknown one selects nothing.
    EXPECT_EQ(RemoteSpillDataDir::select_vault_fs("100", latest), vaults[100]);
    EXPECT_EQ(RemoteSpillDataDir::select_vault_fs("100", nullptr), vaults[100]);
    EXPECT_EQ(RemoteSpillDataDir::select_vault_fs("404", latest), nullptr);

    // A metadata refresh may remove an ID between the snapshot and lookup. Keep one stable
    // vault, and require every concurrent selection to retain one of the known filesystems.
    auto changing = make_fs("201");
    std::mutex start_mutex;
    std::condition_variable start_cv;
    bool start = false;
    std::atomic<int> failures = 0;
    auto await_start = [&]() {
        std::unique_lock lock(start_mutex);
        return start_cv.wait_for(lock, std::chrono::seconds(30), [&]() { return start; });
    };
    ScopedThread refresh([&]() {
        if (!await_start()) {
            ++failures;
            return;
        }
        for (int i = 0; i < 500; ++i) {
            put_storage_resource(int64_t {201}, StorageResource {changing}, i);
            delete_storage_resource(201);
        }
    });
    ScopedThread select([&]() {
        if (!await_start()) {
            ++failures;
            return;
        }
        for (int i = 0; i < 500; ++i) {
            auto selected = RemoteSpillDataDir::select_vault_fs("", nullptr);
            if (selected != vaults[100] && selected != changing) {
                ++failures;
            }
        }
    });
    {
        std::lock_guard lock(start_mutex);
        start = true;
    }
    start_cv.notify_all();
    refresh.join();
    select.join();
    EXPECT_EQ(failures.load(), 0);
}

TEST_F(SpillFileRemoteTest, VaultChangeKeepsExistingFilesAndPendingDeletesPinned) {
    ASSERT_NO_FATAL_FAILURE(_create_manager(true, ""));
    std::mt19937 rng(123);
    const auto first_block = _random_string_block(rng, 16, 100);
    Status status;
    auto first = _write_blocks("query_rotate/sort-1", {first_block}, &status);
    ASSERT_TRUE(status.ok()) << status;
    const auto first_values = _read_all(first);

    ObjStorageResourceConfig second_conf {
            .bucket = kBucket,
            .prefix = "spill_remote_second_vault",
            .client = AwsObjStorageConfig {
                    .connection = {.endpoint = "http://spill-mock-endpoint"},
                    .auth = {.source = AccessKeyObjStorageAuth {.access_key = "ak",
                                                                .secret_key = "sk"}},
                    .region = "region"}};
    auto second_fs_or = io::ObjStorageFileSystem::create(second_conf, "spill_remote_second_vault");
    ASSERT_TRUE(second_fs_or.has_value()) << second_fs_or.error();
    _bind_fs(*_data_dir, second_fs_or.value());

    const auto second_block = _random_string_block(rng, 16, 100);
    auto second = _write_blocks("query_rotate/sort-1", {second_block}, &status);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(_read_all(first), first_values);
    ASSERT_EQ(_read_all(second), _values_of({second_block}));
    ASSERT_EQ(mock_store().keys_with_prefix(kBucket, spill_root() + "/query_rotate/").size(), 1);
    ASSERT_EQ(
            mock_store()
                    .keys_with_prefix(kBucket, "spill_remote_second_vault/spill/" +
                                                       std::string(kBackendUid) + "/query_rotate/")
                    .size(),
            1);

    _manager->stop(0);
    mock_store().fail_deletes = true;
    first.reset();
    second.reset();
    _manager->gc(10000);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 2);
    ASSERT_GT(_manager->remote_spill_data_bytes(), 0);
    mock_store().fail_deletes = false;
    _manager->gc(1000);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    ASSERT_TRUE(mock_store().keys_with_prefix(kBucket, spill_root() + "/query_rotate/").empty());
    ASSERT_TRUE(mock_store()
                        .keys_with_prefix(kBucket, "spill_remote_second_vault/spill/" +
                                                           std::string(kBackendUid) +
                                                           "/query_rotate/")
                        .empty());
}

TEST_F(SpillFileRemoteTest, RemoteBillingExcludesOpenPartReservations) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    SpillFileSPtr file;
    ASSERT_TRUE(_manager->create_spill_file("query_open/sort-1", file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    std::mt19937 rng(124);
    ASSERT_TRUE(writer->write_block(_runtime_state.get(), _random_string_block(rng, 16, 100)).ok());
    ASSERT_GT(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);

    ASSERT_TRUE(writer->close().ok());
    ASSERT_EQ(_manager->remote_spill_data_bytes(), _data_dir->get_spill_data_bytes());
    writer.reset();
    file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
}

// CompleteMultipartUpload committed the part but its response was lost: close() fails, yet the
// object exists. It stays billable and is deleted with its spill file, also when that deletion
// first fails and is retried by the GC.
TEST_F(SpillFileRemoteTest, PublishedPartRemainsBillableWhenCloseAndCleanupFail) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    mock_store().fail_complete_after_publish = true;
    std::mt19937 rng(126);
    Status close_status;
    // One block larger than an upload buffer: a multipart upload.
    auto file = _write_blocks("query_failed_complete/sort-1", {_random_string_block(rng, 64, 200)},
                              &close_status);
    ASSERT_FALSE(close_status.ok());
    ASSERT_FALSE(file->ready_for_reading());
    // After the failed close: the object was published anyway and stays charged.
    ASSERT_EQ(_query_objects("query_failed_complete"), _part_keys("sort-1", 1));
    const auto object_bytes =
            static_cast<int64_t>(_object(spill_root() + "/query_failed_complete/sort-1/0").size());
    ASSERT_EQ(_manager->remote_spill_data_bytes(), object_bytes);
    mock_store().fail_complete_after_publish = false;

    _manager->stop(0);
    mock_store().fail_deletes = true;
    file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 1);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), object_bytes);
    // After the failed deletion: still there, retried by the GC.
    ASSERT_EQ(_query_objects("query_failed_complete"), _part_keys("sort-1", 1));
    mock_store().fail_deletes = false;
    _manager->gc(1000);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    ASSERT_TRUE(_query_objects("query_failed_complete").empty());
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

// Retrying failed remote deletions is bounded by the GC work time: with a slow object store one
// round tries one directory and keeps the others queued for the next round, ahead of the one
// that failed, so a directory that keeps failing slowly does not starve the others.
TEST_F(SpillFileRemoteTest, PendingRemoteDeletesAreBoundedByGcWorkTime) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(128);
    std::vector<SpillFileSPtr> files;
    for (int i = 0; i < 3; ++i) {
        Status status;
        files.push_back(_write_blocks(fmt::format("query_slow_delete_{}/sort-1", i),
                                      {_random_string_block(rng, 16, 100)}, &status));
        ASSERT_TRUE(status.ok()) << status;
    }
    _manager->stop(0);
    mock_store().fail_deletes = true;
    // Released in order, so the queue order is known.
    for (auto& file : files) {
        file.reset();
    }
    files.clear();
    ASSERT_EQ(_manager->pending_delete_dir_count(), 3);

    // A zero-budget stop is explicitly used to pause GC without draining its backlog.
    const auto deletes_before_stop = mock_store().delete_requests.load();
    _manager->stop(0);
    ASSERT_EQ(mock_store().delete_requests.load(), deletes_before_stop);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 3);

    // A slow object store where the first directory keeps failing: every round tries one
    // directory, and the first one does not block the other two.
    mock_store().fail_deletes = false;
    {
        auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_slow_delete_0/");
        ASSERT_EQ(keys.size(), 1);
        std::lock_guard lock(mock_store().mutex);
        mock_store().fail_delete_key = keys[0];
    }
    mock_store().delete_delay_ms = 20;
    _manager->gc(1);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 3);
    _manager->gc(1);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 2);
    _manager->gc(1);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 1);
    ASSERT_FALSE(_query_objects("query_slow_delete_0").empty());
    ASSERT_TRUE(_query_objects("query_slow_delete_1").empty());
    ASSERT_TRUE(_query_objects("query_slow_delete_2").empty());

    {
        std::lock_guard lock(mock_store().mutex);
        mock_store().fail_delete_key.clear();
    }
    mock_store().delete_delay_ms = 0;
    _manager->gc(1000);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(_query_objects(fmt::format("query_slow_delete_{}", i)).empty());
    }
}

// The directories a time-sliced pass did not get to are queued again as one batch, in order,
// and requests queued while the pass ran remain untouched until the next GC batch. A duplicate
// is merged only after the next drain, without scanning the producer queue.
TEST_F(SpillFileRemoteTest, PendingRemoteDeleteBacklogIsRequeuedInBulk) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(129);
    constexpr int kFiles = 16;
    std::vector<SpillFileSPtr> files;
    for (int i = 0; i < kFiles; ++i) {
        Status status;
        files.push_back(_write_blocks(fmt::format("query_bulk_requeue_{}/sort-1", i),
                                      {_random_string_block(rng, 16, 100)}, &status));
        ASSERT_TRUE(status.ok()) << status;
    }
    _manager->stop(0);
    mock_store().fail_deletes = true;
    // Released in order, so the queue order is known.
    for (auto& file : files) {
        file.reset();
    }
    files.clear();
    ASSERT_EQ(_manager->pending_delete_dir_count(), kFiles);

    // While the pass runs, a queued directory is queued once more and a new one arrives.
    const bool previous_enable_debug_points = config::enable_debug_points;
    constexpr auto after_drain_debug_point_name =
            "fault_inject::spill_file_manager::retry_pending_spill_directories_after_drain";
    Defer restore_debug_points([&] {
        DebugPoints::instance()->remove(after_drain_debug_point_name);
        config::enable_debug_points = previous_enable_debug_points;
    });
    config::enable_debug_points = true;
    auto after_drain_debug_point = std::make_shared<DebugPoint>();
    after_drain_debug_point->execute_limit = 1;
    after_drain_debug_point->callback = std::function<void()>([&]() {
        const std::string spill_path = _data_dir->get_spill_data_path();
        _manager->queue_spill_directory_deletion(_data_dir, _data_dir->fs(),
                                                 spill_path + "/query_bulk_requeue_5/sort-1", 0, 0,
                                                 "query_bulk_requeue_5");
        _manager->queue_spill_directory_deletion(_data_dir, _data_dir->fs(),
                                                 spill_path + "/query_bulk_requeue_new/sort-1", 0,
                                                 0, "query_bulk_requeue_new");
    });
    DebugPoints::instance()->add(after_drain_debug_point_name, after_drain_debug_point);

    // A slow, failing object store: the pass tries the first directory only.
    mock_store().delete_delay_ms = 20;
    _manager->gc(1);
    ASSERT_EQ(after_drain_debug_point->execute_num.load(), 1);
    ASSERT_EQ(_manager->pending_delete_dir_count(), kFiles + 2);
    for (int i = 0; i < kFiles; ++i) {
        ASSERT_FALSE(_query_objects(fmt::format("query_bulk_requeue_{}", i)).empty());
    }
    DebugPoints::instance()->remove(after_drain_debug_point_name);

    // The order is kept: the untried directories come before the one that failed.
    mock_store().fail_deletes = false;
    _manager->gc(1);
    ASSERT_EQ(_manager->pending_delete_dir_count(), kFiles);
    ASSERT_FALSE(_query_objects("query_bulk_requeue_0").empty());
    ASSERT_TRUE(_query_objects("query_bulk_requeue_1").empty());

    mock_store().delete_delay_ms = 0;
    _manager->gc(1000);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    for (int i = 0; i < kFiles; ++i) {
        ASSERT_TRUE(_query_objects(fmt::format("query_bulk_requeue_{}", i)).empty());
    }
}

TEST_F(SpillFileRemoteTest, PartialDeleteReconcilesOnlyRemainingObjectBytes) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(127);
    std::vector<Block> blocks;
    for (int i = 0; i < 8; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status close_status;
    auto file = _write_blocks("query_partial_delete/sort-1", blocks, &close_status);
    ASSERT_TRUE(close_status.ok()) << close_status;
    auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_partial_delete/");
    ASSERT_GT(keys.size(), 1);
    int64_t remaining_bytes = 0;
    for (size_t i = 1; i < keys.size(); ++i) {
        remaining_bytes += _object(keys[i]).size();
    }
    {
        std::lock_guard lock(mock_store().mutex);
        // The mock client deletes one key per batch. Let the first batch succeed and
        // the second fail, leaving a genuine partially deleted prefix to reconcile.
        mock_store().fail_delete_key = keys[1];
    }
    _manager->stop(0);
    const int64_t original_charge = _data_dir->get_spill_data_bytes();
    const int64_t original_persisted = _manager->remote_spill_data_bytes();
    file.reset();
    _manager->gc(10000);
    const int64_t expected_charge = original_charge - (original_persisted - remaining_bytes);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), expected_charge);
    ASSERT_EQ(_manager->_pending_remote_spill_directories.front().charged_bytes, expected_charge);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 1);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), remaining_bytes);
    ASSERT_EQ(
            mock_store().keys_with_prefix(kBucket, spill_root() + "/query_partial_delete/").size(),
            keys.size() - 1);

    config::spill_storage_limit_bytes = original_charge;
    ASSERT_TRUE(_data_dir->update_capacity().ok());
    const auto reclaimed = original_charge - expected_charge;
    ASSERT_GT(reclaimed, 0);
    ASSERT_TRUE(_data_dir->try_reserve(reclaimed).ok());
    _data_dir->release(reclaimed);
    mock_store().fail_lists = true;
    _manager->gc(1000);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), expected_charge);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), remaining_bytes);
    mock_store().fail_lists = false;
    _manager->gc(1000);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), expected_charge);
    {
        std::lock_guard lock(mock_store().mutex);
        mock_store().fail_delete_key.clear();
    }
    _manager->gc(1000);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    ASSERT_TRUE(_query_objects("query_partial_delete").empty());
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

TEST_F(SpillFileRemoteTest, ExternalSpillSessionUsesLocalRootWhileQuerySpillUsesS3) {
    ASSERT_NO_FATAL_FAILURE(_create_manager(true, "vault-1", "./ut_dir/spill_file_remote_paimon"));
    TUniqueId query_id;
    query_id.hi = 41;
    query_id.lo = 42;
    auto query_ctx = MockQueryContext::create(query_id);
    std::unique_ptr<ExternalSpillSession> spill_session;
    auto st = _manager->create_external_spill_session("paimon", query_ctx.get(), &spill_session);
    ASSERT_TRUE(st.ok()) << st.to_string();

    std::vector<std::string> paths;
    st = spill_session->get_paths(&paths);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(paths.size(), 1);
    ASSERT_TRUE(paths.front().starts_with(_local_test_path + "/spill/"));
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(paths.front()).ok());
    auto temp_file = paths.front() + "/paimon-temp";
    ASSERT_TRUE(spill_session->reserve(temp_file, 4).ok());
    io::FileWriterPtr local_writer;
    ASSERT_TRUE(io::global_local_filesystem()->create_file(temp_file, &local_writer).ok());
    ASSERT_TRUE(local_writer->append(Slice("temp", 4)).ok());
    ASSERT_TRUE(local_writer->close().ok());
    spill_session->update_accounting(temp_file, 0, 4, 0);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);

    std::mt19937 rng(125);
    Status write_status;
    auto query_spill = _write_blocks("query_s3_with_paimon/sort-1",
                                     {_random_string_block(rng, 16, 100)}, &write_status);
    ASSERT_TRUE(write_status.ok()) << write_status;
    ASSERT_FALSE(mock_store()
                         .keys_with_prefix(kBucket, spill_root() + "/query_s3_with_paimon/")
                         .empty());
    query_spill.reset();
    spill_session.reset();
    query_ctx.reset();
}

TEST_F(SpillFileRemoteTest, LocalAdmissionDoesNotWaitForRemoteDelete) {
    ASSERT_NO_FATAL_FAILURE(
            _create_manager(true, "vault-1", "./ut_dir/spill_remote_and_local", false, true));
    auto* ssd = _manager->_local_stores.front();
    if (ssd->storage_medium() != TStorageMedium::SSD) {
        ssd = _manager->_local_stores.back();
    }
    ssd->_spill_data_limit_bytes = 100;
    ssd->reserve(101);
    const auto consumed = ssd->get_spill_data_path("consumed");
    ASSERT_TRUE(ssd->fs()->create_directory(consumed).ok());
    _manager->queue_spill_directory_deletion(ssd, ssd->fs(), consumed, 101, 0, "consumed");

    Status status;
    std::mt19937 rng(370);
    auto file =
            _write_blocks("query_slow_vault/sort", {_random_string_block(rng, 16, 100)}, &status);
    ASSERT_TRUE(status.ok()) << status;
    file.reset();

    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto release_future = release.get_future();
    mock_store().before_delete = [&] {
        entered.set_value();
        release_future.wait();
    };
    // Skip the periodic local pass so both local admission paths run under remote pressure.
    auto gc = std::async(std::launch::async, [&] {
        MonotonicStopWatch watch;
        watch.start();
        _manager->_retry_pending_spill_directories(watch, 1000000000, true);
    });
    EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    auto admission = std::async(std::launch::async, [&] {
        auto query_ctx = MockQueryContext::create(TUniqueId {});
        std::unique_ptr<ExternalSpillSession> session;
        RETURN_IF_ERROR(
                _manager->create_external_spill_session("paimon", query_ctx.get(), &session));
        std::vector<std::string> paths;
        RETURN_IF_ERROR(session->get_paths(&paths));
        EXPECT_EQ(paths.size(), 1);
        EXPECT_TRUE(paths.front().starts_with(_local_test_path + "/hdd/spill/"));
        EXPECT_EQ(ssd->get_spill_data_bytes(), 101); // Healthy HDD did not cause SSD cleanup.
        RETURN_IF_ERROR(ssd->try_reserve(100));
        ssd->release(100);
        bool exists = true;
        RETURN_IF_ERROR(ssd->fs()->exists(consumed, &exists));
        EXPECT_FALSE(exists);
        return Status::OK();
    });
    EXPECT_EQ(admission.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    release.set_value();
    gc.get();
    EXPECT_TRUE(admission.get().ok());
    mock_store().before_delete = {};
}

TEST_F(SpillFileRemoteTest, NotReadyUntilVaultResolved) {
    constexpr int64_t vault_id = 824991;
    const auto vault_name = std::to_string(vault_id);
    ASSERT_NO_FATAL_FAILURE(_create_manager(/*bind_fs=*/false, vault_name));
    ASSERT_FALSE(_data_dir->ready());
    ASSERT_EQ(_data_dir->fs(), nullptr);

    // Not in cloud mode: the store cannot resolve its vault and spill must fail with a clear
    // error instead of touching a null file system.
    SpillFileSPtr spill_file;
    auto st = _manager->create_spill_file("q/not_ready", spill_file);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.to_string().find("only supported in cloud mode") != std::string::npos) << st;
    ASSERT_EQ(spill_file, nullptr);

    // Simulate a cold cache after a failed metadata refresh, with no background refresh.
    ASSERT_EQ(get_filesystem(vault_name), nullptr);
    auto* env = ExecEnv::GetInstance();
    auto saved_engine = std::exchange(env->_storage_engine,
                                      std::make_unique<CloudStorageEngine>(EngineOptions {}));
    Defer restore([&] {
        env->set_storage_engine(std::move(saved_engine));
        delete_storage_resource(vault_id);
    });
    config::deploy_mode = "cloud";
    auto* sync = SyncPoint::get_instance();
    const bool was_enabled = sync->get_enable();
    sync->enable_processing();
    Defer restore_sync([&] {
        if (!was_enabled) {
            sync->disable_processing();
        }
    });
    SyncPoint::CallbackGuard guard;
    int refreshes = 0;
    sync->set_call_back(
            "CloudMetaMgr::get_storage_vault_info",
            [&](std::vector<std::any>&& args) {
                auto* result = try_any_cast_ret<Status>(args);
                result->second = true;
                if (++refreshes == 1) {
                    result->first = Status::InternalError("metadata unavailable");
                    return;
                }
                cloud::ObjectStoreInfoPB info;
                info.set_id(vault_name);
                info.set_provider(cloud::ObjectStoreInfoPB::S3);
                info.set_bucket(kBucket);
                info.set_prefix(kVaultPrefix);
                info.set_endpoint("http://spill-mock-endpoint");
                info.set_region("region");
                info.set_ak("ak");
                info.set_sk("sk");
                try_any_cast<cloud::StorageVaultInfos*>(args[0])->emplace_back(
                        vault_name, std::move(info), cloud::StorageVaultPB_PathFormat {});
                *try_any_cast<bool*>(args[1]) = true;
            },
            &guard);

    st = _manager->create_spill_file("q/not_ready", spill_file);
    ASSERT_FALSE(st.ok());
    ASSERT_NE(st.to_string().find(fmt::format("storage vault '{}' not found", vault_name)),
              std::string::npos)
            << st;
    ASSERT_EQ(spill_file, nullptr);
    ASSERT_FALSE(_data_dir->ready());
    ASSERT_EQ(refreshes, 1);

    st = _manager->create_spill_file("q/recovered", spill_file);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_NE(spill_file, nullptr);
    ASSERT_TRUE(_data_dir->ready());
    EXPECT_EQ(spill_file->_fs, get_filesystem(vault_name));
    EXPECT_NE(spill_file->_fs, nullptr);
    EXPECT_EQ(refreshes, 2);

    SpillFileSPtr next_file;
    ASSERT_TRUE(_manager->create_spill_file("q/ready", next_file).ok());
    EXPECT_EQ(next_file->_fs, spill_file->_fs);
    EXPECT_EQ(refreshes, 2);
}

// Keep the S3 write/read and both accounting layers in one end-to-end scenario.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SpillFileRemoteTest, RoundtripAcrossParts) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(42);
    std::vector<Block> blocks;
    for (int i = 0; i < 12; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200)); // ~12 KB serialized each
    }

    Status st;
    auto spill_file = _write_blocks("query_1/sort-1-0-1", blocks, &st);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(spill_file->ready_for_reading());

    // Objects live under
    // {vault prefix}/spill/{ip}_{port}/{relative_path}/{part}.
    auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_1/sort-1-0-1/");
    ASSERT_GT(keys.size(), 1) << "expected several parts";
    int64_t object_bytes = 0;
    {
        std::lock_guard lock(mock_store().mutex);
        for (const auto& key : keys) {
            object_bytes += mock_store().objects.at(mock_store().make_key(kBucket, key)).size();
        }
    }
    ASSERT_EQ(object_bytes, _counter("SpillWriteFileBytes"));
    ASSERT_EQ(object_bytes, _data_dir->get_spill_data_bytes());
    ASSERT_EQ(object_bytes, _counter("SpillRemoteUploadBytes"));
    EXPECT_EQ(_custom_profile->get_counter("SpillRemoteWriteRequests"), nullptr);
    EXPECT_EQ(_custom_profile->get_counter("SpillRemoteUploadPartRequests"), nullptr);
    // Every completed spill part uses a multipart upload here.
    ASSERT_EQ(mock_store().create_multipart_requests, static_cast<int64_t>(keys.size()));
    // After writing: exactly the parts of the file, no multipart upload left open.
    ASSERT_EQ(_query_objects("query_1"), _part_keys("sort-1-0-1", keys.size()));
    ASSERT_TRUE(_no_open_multipart_uploads());

    auto* io_ctx = _runtime_state->get_query_ctx()->resource_ctx()->io_context();
    ASSERT_EQ(io_ctx->spill_write_bytes_to_remote_storage(), object_bytes);
    ASSERT_EQ(io_ctx->spill_write_bytes_to_local_storage(), 0);

    // HEADs so far come from check_after_upload on the write path; reading must add none.
    int64_t heads_after_write = mock_store().head_requests;
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok()) << st;
    std::vector<std::string> expected;
    for (const auto& block : blocks) {
        auto values = _column_values(block);
        expected.insert(expected.end(), values.begin(), values.end());
    }
    std::vector<std::string> actual;
    bool eos = false;
    while (!eos) {
        Block block;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok()) << st;
        if (block.rows() > 0) {
            auto values = _column_values(block);
            actual.insert(actual.end(), values.begin(), values.end());
        }
    }
    ASSERT_EQ(actual, expected);
    st = reader->close();
    ASSERT_TRUE(st.ok());

    // Every part fits in one coalesced read, so it is fetched whole with a single GET.
    auto expected_gets = static_cast<int64_t>(keys.size());
    ASSERT_EQ(_counter("SpillRemoteReadRequests"), expected_gets);
    ASSERT_EQ(mock_store().get_requests, expected_gets);
    ASSERT_EQ(io_ctx->spill_remote_read_requests(), expected_gets);
    ASSERT_EQ(io_ctx->spill_read_bytes_from_remote_storage(), object_bytes);
    ASSERT_EQ(io_ctx->spill_read_bytes_from_local_storage(), 0);
    // The query statistics sent to FE (audit log and profile) must carry the remote counters,
    // without misreporting them as local spill traffic.
    TQueryStatistics statistics;
    _runtime_state->get_query_ctx()->resource_ctx()->to_thrift_query_statistics(&statistics);
    ASSERT_TRUE(statistics.__isset.spill_write_bytes_to_remote_storage);
    ASSERT_TRUE(statistics.__isset.spill_read_bytes_from_remote_storage);
    ASSERT_EQ(statistics.spill_write_bytes_to_remote_storage, object_bytes);
    ASSERT_EQ(statistics.spill_read_bytes_from_remote_storage, object_bytes);
    ASSERT_EQ(statistics.spill_write_bytes_to_local_storage, 0);
    ASSERT_EQ(statistics.spill_read_bytes_from_local_storage, 0);
    // Part sizes come from the writer: the reader never asks the store for them.
    ASSERT_EQ(mock_store().head_requests, heads_after_write);

    // After deleting: nothing is left of the query.
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_TRUE(_query_objects("query_1").empty());
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
}

// A part smaller than one upload buffer is a single PutObject (no multipart upload), checked
// with a HEAD when enable_s3_object_check_after_upload is set.
TEST_F(SpillFileRemoteTest, SmallPartIsOnePutObject) {
    for (bool check_after_upload : {true, false}) {
        config::enable_s3_object_check_after_upload = check_after_upload;
        ASSERT_NO_FATAL_FAILURE(_create_manager());
        mock_store().reset();
        const int64_t bytes_before = _counter("SpillRemoteUploadBytes");
        std::mt19937 rng(7);
        Status st;
        auto spill_file =
                _write_blocks("query_small/sort-1", {_random_string_block(rng, 8, 100)}, &st);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(_query_objects("query_small"), _part_keys("sort-1", 1));
        const auto object_bytes =
                static_cast<int64_t>(_object(spill_root() + "/query_small/sort-1/0").size());
        ASSERT_LT(object_bytes, config::s3_write_buffer_size);
        ASSERT_EQ(mock_store().put_requests, 1);
        ASSERT_EQ(mock_store().create_multipart_requests, 0);
        ASSERT_EQ(mock_store().head_requests, check_after_upload ? 1 : 0);
        ASSERT_EQ(_counter("SpillRemoteUploadBytes") - bytes_before, object_bytes);
        spill_file.reset();
        _manager->gc(10000);
        ASSERT_TRUE(_query_objects("query_small").empty());
        _destroy_manager();
    }
}

TEST_F(SpillFileRemoteTest, SeekAcrossParts) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(7);
    std::vector<Block> blocks;
    for (int i = 0; i < 10; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status st;
    auto spill_file = _write_blocks("query_2/agg-1-0-1", blocks, &st);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_GT(mock_store().keys_with_prefix(kBucket, spill_root() + "/query_2/").size(), 1);

    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    ASSERT_TRUE(reader->open().ok());
    for (size_t target : {7UL, 2UL, 9UL}) {
        st = reader->seek(target);
        ASSERT_TRUE(st.ok()) << st;
        Block block;
        bool eos = false;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_FALSE(eos);
        ASSERT_EQ(_column_values(block), _column_values(blocks[target]));
    }
    st = reader->seek(blocks.size());
    ASSERT_TRUE(st.ok());
    Block block;
    bool eos = false;
    ASSERT_TRUE(reader->read(&block, &eos).ok());
    ASSERT_TRUE(eos);
}

// One part larger than the footer probe: the footer takes one GET, then adjacent blocks are
// coalesced into reads of at most spill_remote_read_coalesce_bytes, a block larger than that is
// read alone, and a window covering the whole part fetches it in one GET.
TEST_F(SpillFileRemoteTest, ReadCoalescesAdjacentBlocks) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(11);
    std::vector<Block> blocks;
    for (int i = 0; i < 12; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status st;
    auto spill_file = _write_blocks("query_5/join-1-0-1", blocks, &st);
    ASSERT_TRUE(st.ok()) << st;
    auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_5/");
    ASSERT_EQ(keys.size(), 1);
    const std::string object = _object(keys[0]);
    const auto offsets = _block_offsets(object);
    ASSERT_EQ(offsets.size(), blocks.size() + 1);
    const size_t footer_size = object.size() - offsets.back();
    constexpr size_t kFooterProbe = 64 * 1024;
    ASSERT_GT(object.size(), kFooterProbe);
    size_t min_block = SIZE_MAX;
    for (size_t i = 0; i + 1 < offsets.size(); ++i) {
        min_block = std::min(min_block, offsets[i + 1] - offsets[i]);
    }
    ASSERT_GT(min_block, 1024);

    auto* io_ctx = _runtime_state->get_query_ctx()->resource_ctx()->io_context();
    const auto expected_values = _values_of(blocks);
    for (int64_t window : {int64_t(1024), int64_t(40 * 1024), int64_t(object.size())}) {
        SCOPED_TRACE(fmt::format("window {}", window));
        config::spill_remote_read_coalesce_bytes = window;
        _reset_get_stats();
        int64_t read_bytes_before = io_ctx->spill_read_bytes_from_remote_storage();
        int64_t requests_before = io_ctx->spill_remote_read_requests();

        ASSERT_EQ(_read_all(spill_file), expected_values);

        // The footer probe is bounded by the coalesced read size too.
        const size_t probe = std::min(kFooterProbe, static_cast<size_t>(window));
        std::vector<size_t> expected_gets;
        if (static_cast<size_t>(window) >= object.size()) {
            expected_gets.push_back(object.size());
        } else {
            expected_gets.push_back(probe);
            auto reads = _coalesced_reads(offsets, window);
            expected_gets.insert(expected_gets.end(), reads.begin(), reads.end());
        }
        ASSERT_EQ(_get_sizes(), expected_gets);
        ASSERT_EQ(io_ctx->spill_remote_read_requests() - requests_before,
                  static_cast<int64_t>(expected_gets.size()));
        size_t total = 0;
        for (size_t size : expected_gets) {
            total += size;
        }
        ASSERT_EQ(io_ctx->spill_read_bytes_from_remote_storage() - read_bytes_before, total);
        if (window == 1024) {
            // Every block is larger than the window, so each is read alone.
            ASSERT_EQ(expected_gets.size(), 1 + blocks.size());
            // A window smaller than the default probe also caps the footer read.
            ASSERT_EQ(expected_gets.front(), 1024);
            ASSERT_EQ(total, object.size() + probe - footer_size);
        } else if (static_cast<size_t>(window) < object.size()) {
            ASSERT_LT(expected_gets.size(), 1 + blocks.size());
            // The probe re-reads only the tail blocks in front of the footer.
            ASSERT_EQ(total, object.size() + probe - footer_size);
        }
    }
}

TEST_F(SpillFileRemoteTest, ReadCoalesceClampedBySpillBufferSize) {
    constexpr int64_t kWindow = 1024 * 1024;
    config::spill_file_part_size_bytes = 8 * kWindow;
    config::spill_remote_read_coalesce_bytes = 8 * kWindow;
    auto query_options = _runtime_state->query_options();
    query_options.__set_spill_buffer_size_bytes(kWindow);
    _runtime_state->set_query_options(query_options);
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(61);
    std::vector<Block> blocks;
    for (int i = 0; i < 8; ++i) {
        blocks.push_back(_random_string_block(rng, 256, 1024));
    }
    Status st;
    auto spill_file = _write_blocks("query_read_buffer_limit/sort-1", blocks, &st);
    ASSERT_TRUE(st.ok()) << st;
    auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_read_buffer_limit/");
    ASSERT_EQ(keys.size(), 1);
    const std::string object = _object(keys[0]);
    ASSERT_GT(object.size(), kWindow);
    const auto offsets = _block_offsets(object);
    std::vector<size_t> expected_gets {64 * 1024};
    auto reads = _coalesced_reads(offsets, kWindow);
    expected_gets.insert(expected_gets.end(), reads.begin(), reads.end());

    _reset_get_stats();
    ASSERT_EQ(_read_all(spill_file), _values_of(blocks));
    ASSERT_EQ(_get_sizes(), expected_gets);
    ASSERT_EQ(_counter("SpillRemoteReadRequests"), expected_gets.size());
    auto* io_ctx = _runtime_state->get_query_ctx()->resource_ctx()->io_context();
    ASSERT_EQ(io_ctx->spill_read_bytes_from_local_storage(), 0);
}

// A read size smaller than the block offset array: the probe reads only its tail and one
// more GET fetches the rest of the footer, then every block is read alone.
TEST_F(SpillFileRemoteTest, FooterLargerThanProbe) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(59);
    std::vector<Block> blocks;
    for (int i = 0; i < 12; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status st;
    auto spill_file = _write_blocks("query_18/join-1-0-1", blocks, &st);
    ASSERT_TRUE(st.ok()) << st;
    auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_18/");
    ASSERT_EQ(keys.size(), 1);
    const std::string object = _object(keys[0]);
    const auto offsets = _block_offsets(object);
    const size_t footer_size = object.size() - offsets.back();
    constexpr size_t kWindow = 64;
    ASSERT_GT(footer_size, kWindow);

    config::spill_remote_read_coalesce_bytes = kWindow;
    _reset_get_stats();
    ASSERT_EQ(_read_all(spill_file), _values_of(blocks));
    std::vector<size_t> expected_gets {kWindow, footer_size - kWindow};
    for (size_t i = 0; i + 1 < offsets.size(); ++i) {
        expected_gets.push_back(offsets[i + 1] - offsets[i]);
    }
    ASSERT_EQ(_get_sizes(), expected_gets);
}

// spill_remote_read_coalesce_bytes = 0 falls back to exact reads: the footer of every part (block
// count and max sub block size, then the offsets) and one GET per block.
TEST_F(SpillFileRemoteTest, ReadCoalesceDisabled) {
    config::spill_remote_read_coalesce_bytes = 0;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(13);
    std::vector<Block> blocks;
    for (int i = 0; i < 10; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status st;
    auto spill_file = _write_blocks("query_6/agg-1-0-1", blocks, &st);
    ASSERT_TRUE(st.ok()) << st;
    auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_6/");
    ASSERT_GT(keys.size(), 1);
    // Parts are read in index order; the listing is lexicographic.
    auto part_index = [](const std::string& key) {
        return std::stoul(key.substr(key.rfind('/') + 1));
    };
    std::sort(keys.begin(), keys.end(), [&](const std::string& a, const std::string& b) {
        return part_index(a) < part_index(b);
    });
    std::vector<size_t> expected_gets;
    int64_t object_bytes = 0;
    for (const auto& key : keys) {
        const std::string object = _object(key);
        object_bytes += object.size();
        const auto offsets = _block_offsets(object);
        expected_gets.push_back(2 * sizeof(size_t));
        expected_gets.push_back((offsets.size() - 1) * sizeof(size_t));
        for (size_t i = 0; i + 1 < offsets.size(); ++i) {
            expected_gets.push_back(offsets[i + 1] - offsets[i]);
        }
    }

    _reset_get_stats();
    ASSERT_EQ(_read_all(spill_file), _values_of(blocks));
    ASSERT_EQ(_get_sizes(), expected_gets);
    auto* io_ctx = _runtime_state->get_query_ctx()->resource_ctx()->io_context();
    ASSERT_EQ(io_ctx->spill_read_bytes_from_remote_storage(), object_bytes);
}

// Seeking inside the part that is already buffered issues no request.
TEST_F(SpillFileRemoteTest, SeekWithinBufferedPart) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(17);
    std::vector<Block> blocks;
    for (int i = 0; i < 10; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status st;
    auto spill_file = _write_blocks("query_7/sort-1-0-1", blocks, &st);
    ASSERT_TRUE(st.ok()) << st;
    auto keys = mock_store().keys_with_prefix(kBucket, spill_root() + "/query_7/");
    ASSERT_EQ(keys.size(), 1);

    _reset_get_stats();
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    ASSERT_TRUE(reader->open().ok());
    ASSERT_EQ(_get_sizes(), std::vector<size_t> {_object(keys[0]).size()});
    for (size_t target : {7UL, 2UL, 9UL, 0UL}) {
        st = reader->seek(target);
        ASSERT_TRUE(st.ok()) << st;
        Block block;
        bool eos = false;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_FALSE(eos);
        ASSERT_EQ(_column_values(block), _column_values(blocks[target]));
    }
    ASSERT_EQ(mock_store().get_requests, 1);
    ASSERT_TRUE(reader->close().ok());
}

TEST_F(SpillFileRemoteTest, GcDeletesObjects) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(1);
    Status st;
    int64_t heads_after_write = 0;
    {
        auto spill_file =
                _write_blocks("query_3/join-1-0-1", {_random_string_block(rng, 64, 200)}, &st);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_FALSE(mock_store().keys_with_prefix(kBucket, spill_root() + "/query_3/").empty());
        ASSERT_GT(_data_dir->get_spill_data_bytes(), 0);
        heads_after_write = mock_store().head_requests;
    }
    _manager->gc(10000);
    // No exists() probe is needed: the prefix is deleted directly (LIST + DELETE, no HEAD).
    ASSERT_TRUE(mock_store().keys_with_prefix(kBucket, spill_root() + "/query_3/").empty());
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(mock_store().head_requests, heads_after_write);
    ASSERT_GE(mock_store().list_requests, 1);
    ASSERT_GE(mock_store().delete_requests, 1);

    // A file that was never written has nothing to delete and issues no request.
    int64_t lists_before = mock_store().list_requests;
    int64_t deletes_before = mock_store().delete_requests;
    SpillFileSPtr empty_file;
    ASSERT_TRUE(_manager->create_spill_file("query_3/never_written", empty_file).ok());
    empty_file.reset();
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(mock_store().list_requests, lists_before);
    ASSERT_EQ(mock_store().delete_requests, deletes_before);
}

// A spill file whose deletion fails keeps its bytes charged until a retry of the GC thread
// deletes the objects: an outage cannot free capacity that is still used, and the spill size
// reported to SHOW DATA does not drop. The query directory is never deleted on object storage.
TEST_F(SpillFileRemoteTest, FailedDeletionKeepsCapacityCharged) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    _manager->stop(0);

    std::mt19937 rng(19);
    Status st;
    auto spill_file =
            _write_blocks("query_8/sort-1-0-1", {_random_string_block(rng, 64, 200)}, &st);
    ASSERT_TRUE(st.ok()) << st;
    const int64_t charged = _data_dir->get_spill_data_bytes();
    ASSERT_GT(charged, 0);
    const auto written = _query_objects("query_8");
    ASSERT_EQ(written, _part_keys("sort-1-0-1", written.size()));

    mock_store().fail_deletes = true;
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_query_objects("query_8"), written);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), charged);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), charged);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 1);

    // The limit still counts the retained objects.
    config::spill_storage_limit_bytes = charged;
    ASSERT_TRUE(_data_dir->update_capacity().ok());
    ASSERT_TRUE(_data_dir->reach_capacity_limit(1));

    // The query teardown issues no request on object storage; the pending file stays.
    const int64_t lists_before = mock_store().list_requests;
    const int64_t deletes_before = mock_store().delete_requests;
    _manager->delete_query_spill_directory("query_8", _data_dir);
    ASSERT_EQ(mock_store().list_requests, lists_before);
    ASSERT_EQ(mock_store().delete_requests, deletes_before);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 1);
    _manager->gc(1000);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 1);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), charged);

    mock_store().fail_deletes = false;
    _manager->gc(1000);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 0);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    ASSERT_FALSE(_data_dir->reach_capacity_limit(1));
    ASSERT_TRUE(mock_store().keys_with_prefix(kBucket, spill_root() + "/query_8/").empty());
}

TEST_F(SpillFileRemoteTest, StorageLimitIsEnforced) {
    config::spill_storage_limit_bytes = 4 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    ASSERT_TRUE(_data_dir->reach_capacity_limit(8 * 1024));
    ASSERT_FALSE(_data_dir->reach_capacity_limit(1024));

    std::mt19937 rng(5);
    Status st;
    auto spill_file =
            _write_blocks("query_5/sort-1-0-1", {_random_string_block(rng, 64, 200)}, &st);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is<ErrorCode::DISK_REACH_CAPACITY_LIMIT>()) << st;
    // Nothing was accounted for the rejected block; the store is still usable. Closing the
    // writer published a part without blocks, deleted with its file.
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_TRUE(_query_objects("query_5").empty());
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);

    config::spill_storage_limit_bytes = 0;
    ASSERT_TRUE(_data_dir->update_capacity().ok());
    spill_file = _write_blocks("query_5/sort-1-0-2", {_random_string_block(rng, 64, 200)}, &st);
    ASSERT_TRUE(st.ok()) << st;
}

TEST_F(SpillFileRemoteTest, RemoteAdmissionReclaimsConsumedInputWithoutWaitingForPeriodicGc) {
    const auto saved_interval = config::spill_gc_interval_ms;
    config::spill_gc_interval_ms = 60000;
    Defer restore([&] {
        if (_manager != nullptr) {
            _manager->stop(0);
        }
        config::spill_gc_interval_ms = saved_interval;
    });
    ASSERT_NO_FATAL_FAILURE(_create_manager(true, "vault-1", "", true));
    std::mt19937 rng(372);
    auto block = _random_string_block(rng, 16, 100);
    Status status;
    auto input = _write_blocks("query_remote_pressure/input", {block}, &status);
    ASSERT_TRUE(status.ok()) << status;
    const auto charge = _data_dir->get_spill_data_bytes();
    ASSERT_GT(charge, 1);
    // Also exercise creation while the existing charge exceeds a newly lowered cap.
    config::spill_storage_limit_bytes = charge - 1;
    ASSERT_TRUE(_data_dir->update_capacity().ok());
    ASSERT_TRUE(_data_dir->reach_capacity_limit(0));
    input.reset();

    auto output = _write_blocks("query_remote_pressure/output", {block}, &status);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(_query_objects("query_remote_pressure"), _part_keys("output", 1));
    EXPECT_EQ(_data_dir->get_spill_data_bytes(), charge);
}

void SpillFileRemoteTest::_check_remote_admission_while_delete_is_stalled(bool cancel) {
    const auto saved_interval = config::spill_gc_interval_ms;
    config::spill_gc_interval_ms = 60000;
    Defer restore([&] {
        if (_manager != nullptr) {
            _manager->stop(0);
        }
        config::spill_gc_interval_ms = saved_interval;
    });
    ASSERT_NO_FATAL_FAILURE(_create_manager(true, "vault-1", "", true));
    std::mt19937 rng(373);
    Status status;
    auto input = _write_blocks("query_remote_cancel/input", {_random_string_block(rng, 16, 100)},
                               &status);
    ASSERT_TRUE(status.ok()) << status;
    const auto charge = _data_dir->get_spill_data_bytes();
    config::spill_storage_limit_bytes = charge;
    ASSERT_TRUE(_data_dir->update_capacity().ok());
    input.reset();

    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto release_future = release.get_future();
    mock_store().before_delete = [&] {
        entered.set_value();
        release_future.wait();
    };
    auto reservation = std::async(std::launch::async, [&] {
        SCOPED_ATTACH_TASK(_runtime_state.get());
        return _data_dir->try_reserve(1, _runtime_state.get());
    });
    EXPECT_EQ(entered_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    if (cancel) {
        _runtime_state->get_query_ctx()->cancel(Status::Cancelled("cancel admission"));
        EXPECT_EQ(reservation.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    } else {
        EXPECT_EQ(reservation.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    }
    EXPECT_EQ(_data_dir->get_spill_data_bytes(), charge);
    release.set_value();
    auto result = reservation.get();
    if (cancel) {
        EXPECT_TRUE(result.is<ErrorCode::CANCELLED>()) << result;
    } else {
        EXPECT_TRUE(result.is<ErrorCode::DISK_REACH_CAPACITY_LIMIT>()) << result;
    }
    _manager->stop(0);
    mock_store().before_delete = {};
}

TEST_F(SpillFileRemoteTest, RemoteAdmissionCanCancelDuringDelete) {
    _check_remote_admission_while_delete_is_stalled(true);
}

TEST_F(SpillFileRemoteTest, RemoteAdmissionTimesOutDuringDelete) {
    _check_remote_admission_while_delete_is_stalled(false);
}

TEST_F(SpillFileRemoteTest, TryReserveIsAtomic) {
    config::spill_storage_limit_bytes = 1000;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::atomic<int> granted {0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) {
        threads.emplace_back([&]() {
            for (int j = 0; j < 100; ++j) {
                if (_data_dir->try_reserve(10).ok()) {
                    granted++;
                }
            }
        });
    }
    for (auto& t : threads) {
        t.join();
    }
    ASSERT_EQ(granted.load(), 100);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 1000);
    _data_dir->reserve(16);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 1016);
    _data_dir->release(1016);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

// With uploads stuck, a writer pauses before appending another block to object storage once the
// S3 upload queue holds spill_remote_max_inflight_upload_bytes of buffers, and goes on when the
// queue drains.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SpillFileRemoteTest, UploadQueueBoundsWriter) {
    config::spill_remote_max_inflight_upload_bytes = 2 * config::s3_write_buffer_size;
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    auto* upload_pool = ExecEnv::GetInstance()->obj_storage_upload_thread_pool();

    std::mt19937 rng(11);
    std::vector<Block> blocks;
    for (int i = 0; i < 20; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200)); // ~12 KB each, ~240 KB total
    }

    mock_store().set_block_uploads(true);
    Status write_status;
    SpillFileSPtr spill_file;
    std::atomic<bool> finished {false};
    std::atomic<int> max_queue {0};
    std::atomic<bool> sampling {true};
    ScopedThread sampler([&]() {
        while (sampling.load()) {
            max_queue = std::max(max_queue.load(), upload_pool->get_queue_size());
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    ScopedThread writer_thread([&]() {
        spill_file = _write_blocks("query_6/sort-1-0-1", blocks, &write_status);
        finished = true;
    });
    // Declared after the threads so that it runs before they are joined: an early ASSERT
    // return must not leave the writer stuck behind blocked uploads.
    Defer release_writer {[&]() {
        sampling = false;
        mock_store().set_block_uploads(false);
        _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test teardown"));
    }};

    // The blocked uploads occupy the pool; the writer stalls once two buffers are queued.
    for (int i = 0; i < 250 && upload_pool->get_queue_size() < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_GE(upload_pool->get_queue_size(), 2);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    ASSERT_FALSE(finished.load());
    // The queue is checked before every block. A block (~12 KB) plus a partly filled pending
    // buffer (< 8 KB) fills at most two 8 KB buffers, so an append that passed the check with
    // one queued buffer leaves at most three.
    ASSERT_LE(upload_pool->get_queue_size(), 3);

    mock_store().set_block_uploads(false);
    writer_thread.join();
    sampling = false;
    sampler.join();
    ASSERT_TRUE(write_status.ok()) << write_status;
    ASSERT_LE(max_queue.load(), 3);
    ASSERT_GT(_counter("SpillRemoteUploadWaitTime"), 0);
    ASSERT_EQ(_query_objects("query_6"), _part_keys("sort-1-0-1", 1));
    ASSERT_TRUE(_no_open_multipart_uploads());
    ASSERT_EQ(_read_all(spill_file), _values_of(blocks));
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_TRUE(_query_objects("query_6").empty());
}

// Regression test for the BE-wide hang: bytes sitting in a writer's not-yet-full pending
// buffer must not count against the limit, otherwise a handful of idle open writers could
// hold all of it and block every other writer forever.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SpillFileRemoteTest, PendingBuffersDoNotBlockWriters) {
    config::spill_remote_max_inflight_upload_bytes = 3 * config::s3_write_buffer_size;
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());

    std::mt19937 rng(23);
    // Six idle writers, each holding ~6 KB in a pending buffer (36 KB > limit in total).
    // Written on a deadline thread, and the query is cancelled below, so that a regression
    // fails instead of hanging the binary.
    std::vector<SpillFileSPtr> idle_files;
    std::vector<SpillFileWriterSPtr> idle_writers;
    Status idle_status;
    std::atomic<bool> idle_done {false};
    {
        ScopedThread idle_thread([&]() {
            for (int i = 0; i < 6 && idle_status.ok(); ++i) {
                SpillFileSPtr spill_file;
                idle_status =
                        _manager->create_spill_file(fmt::format("query_10/idle-{}", i), spill_file);
                if (!idle_status.ok()) {
                    break;
                }
                SpillFileWriterSPtr writer;
                idle_status =
                        spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
                if (!idle_status.ok()) {
                    break;
                }
                idle_status = writer->write_block(_runtime_state.get(),
                                                  _random_string_block(rng, 32, 200));
                idle_files.push_back(std::move(spill_file));
                idle_writers.push_back(std::move(writer));
            }
            idle_done = true;
        });
        for (int i = 0; i < 500 && !idle_done.load(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        if (!idle_done.load()) {
            _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test deadline"));
        }
        idle_thread.join();
    }
    ASSERT_TRUE(idle_done.load() && idle_status.ok())
            << "idle writers blocked each other: " << idle_status;

    // A seventh writer streams several full buffers; it must finish.
    std::vector<Block> blocks;
    for (int i = 0; i < 10; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status write_status;
    SpillFileSPtr active_file;
    std::atomic<bool> finished {false};
    ScopedThread writer_thread([&]() {
        active_file = _write_blocks("query_10/active", blocks, &write_status);
        finished = true;
    });
    // Declared after writer_thread so that it runs before the join: an early ASSERT return
    // must not leave it stuck.
    Defer release_writer {
            [&]() { _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test teardown")); }};
    for (int i = 0; i < 500 && !finished.load(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    if (!finished.load()) {
        _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test deadline"));
    }
    writer_thread.join();
    ASSERT_TRUE(finished.load() && write_status.ok())
            << "writer blocked by idle pending buffers: " << write_status;

    for (auto& writer : idle_writers) {
        ASSERT_TRUE(writer->close().ok());
    }
    idle_writers.clear();
    std::vector<std::string> expected {"active/0"};
    for (int i = 0; i < 6; ++i) {
        expected.push_back(fmt::format("idle-{}/0", i));
    }
    ASSERT_EQ(_query_objects("query_10"), expected);
    idle_files.clear();
    active_file.reset();
    _manager->gc(10000);
    ASSERT_TRUE(_query_objects("query_10").empty());
}

// A writer waiting for the upload queue observes the cancellation of its query; the part is
// not published and its incomplete multipart upload is left to the bucket lifecycle rule.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SpillFileRemoteTest, UploadQueueWaitIsCancellable) {
    config::spill_remote_max_inflight_upload_bytes = 2 * config::s3_write_buffer_size;
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    auto* upload_pool = ExecEnv::GetInstance()->obj_storage_upload_thread_pool();

    std::mt19937 rng(13);
    std::vector<Block> blocks;
    for (int i = 0; i < 20; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }

    mock_store().set_block_uploads(true);
    SpillFileSPtr spill_file;
    ASSERT_TRUE(_manager->create_spill_file("query_7/sort-1-0-1", spill_file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());

    Status write_status;
    Status close_status;
    std::atomic<bool> writes_done {false};
    ScopedThread writer_thread([&]() {
        for (const auto& block : blocks) {
            write_status = writer->write_block(_runtime_state.get(), block);
            if (!write_status.ok()) {
                break;
            }
        }
        writes_done = true;
        // Destroying the part waits for the stuck uploads; the test releases them below.
        close_status = writer->close();
    });
    // Declared after writer_thread so that it runs before the join: an early ASSERT return
    // must not leave the writer stuck behind blocked uploads.
    Defer release_writer {[&]() {
        mock_store().set_block_uploads(false);
        _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test teardown"));
    }};
    for (int i = 0; i < 250 && upload_pool->get_queue_size() < 2; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_GE(upload_pool->get_queue_size(), 2);
    ASSERT_FALSE(writes_done.load());
    // Cancellation is observed through the query's task controller, not the RuntimeState.
    _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test cancel"));
    ASSERT_TRUE(_runtime_state->get_query_ctx()->resource_ctx()->task_controller()->is_cancelled());
    for (int i = 0; i < 100 && !writes_done.load(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(writes_done.load()) << "writer did not observe the cancellation";
    ASSERT_TRUE(write_status.is<ErrorCode::CANCELLED>()) << write_status;

    mock_store().set_block_uploads(false);
    writer_thread.join();
    ASSERT_TRUE(close_status.is<ErrorCode::CANCELLED>()) << close_status;
    ASSERT_FALSE(spill_file->ready_for_reading());
    // Nothing is published; the incomplete multipart upload is left for lifecycle cleanup.
    ASSERT_TRUE(_query_objects("query_7").empty());
    ASSERT_FALSE(_no_open_multipart_uploads());
    ASSERT_EQ(mock_store().complete_multipart_requests, 0);
    writer.reset();
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

// A query cancelled while a multipart upload is open: the last buffer is not uploaded, the
// object is not published, and the incomplete upload is left to the bucket lifecycle rule.
// GoogleTest assertions inflate the metric; retain the checks across the upload lifecycle.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SpillFileRemoteTest, CancelledQueryCloseLeavesIncompleteMultipart) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(43);
    SpillFileSPtr spill_file;
    ASSERT_TRUE(_manager->create_spill_file("query_14/sort-1-0-1", spill_file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    // Several 8 KiB buffers: the multipart upload is created and parts are uploaded before
    // close().
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(writer->write_block(_runtime_state.get(), _random_string_block(rng, 100, 100))
                            .ok());
    }
    ASSERT_EQ(mock_store().create_multipart_requests, 1);
    ASSERT_GT(mock_store().put_requests, 0);
    // Let the submitted uploads finish so that the count below is stable: only the pending
    // partial buffer is left, and that one must not be uploaded after the cancellation.
    _wait_uploads_idle();
    const int64_t puts_before_close = mock_store().put_requests;

    _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test cancel"));
    auto st = writer->close();
    ASSERT_TRUE(st.is<ErrorCode::CANCELLED>()) << st;
    ASSERT_EQ(mock_store().put_requests, puts_before_close);
    ASSERT_EQ(mock_store().complete_multipart_requests, 0);
    ASSERT_FALSE(spill_file->ready_for_reading());
    ASSERT_TRUE(_query_objects("query_14").empty());
    ASSERT_FALSE(_no_open_multipart_uploads());
    writer.reset();
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

// A writer can outlive its SpillFile when an error unwinds the owner of the file first (the
// repartitioner keeps its writers while the output files live in the caller). Destroying the
// file discards the unfinished part: uploads are drained, no footer is charged,
// and destroying the writer afterwards publishes nothing under the deleted prefix.
// GoogleTest assertions inflate the metric; retain the checks across file and writer teardown.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SpillFileRemoteTest, SpillFileDestroyedBeforeWriterDiscardsPart) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(47);
    SpillFileSPtr spill_file;
    ASSERT_TRUE(_manager->create_spill_file("query_16/join-1-0-1", spill_file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(writer->write_block(_runtime_state.get(), _random_string_block(rng, 100, 100))
                            .ok());
    }
    ASSERT_EQ(mock_store().create_multipart_requests, 1);
    ASSERT_GT(_data_dir->get_spill_data_bytes(), 0);

    spill_file.reset();

    _manager->gc(10000);
    ASSERT_EQ(mock_store().complete_multipart_requests, 0);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_FALSE(_no_open_multipart_uploads());

    const int64_t puts_before = mock_store().put_requests;
    ASSERT_TRUE(writer->close().ok());
    writer.reset();
    ASSERT_EQ(mock_store().put_requests, puts_before);
    ASSERT_TRUE(mock_store().keys_with_prefix(kBucket, spill_root() + "/query_16/").empty());
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

// A writer whose close() failed stays registered with its SpillFile; destroying the file
// afterwards must neither touch the writer's (already reconciled) state nor leak capacity, and
// the writer destroyed first must not leave a dangling registration behind.
TEST_F(SpillFileRemoteTest, FailedCloseThenSpillFileDestroyed) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(53);
    for (bool writer_first : {false, true}) {
        SpillFileSPtr spill_file;
        ASSERT_TRUE(_manager->create_spill_file(fmt::format("query_17/sort-1-0-{}", writer_first),
                                                spill_file)
                            .ok());
        SpillFileWriterSPtr writer;
        ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
        ASSERT_TRUE(writer->write_block(_runtime_state.get(), _random_string_block(rng, 100, 100))
                            .ok());
        mock_store().fail_uploads = true;
        ASSERT_FALSE(writer->close().ok());
        mock_store().fail_uploads = false;
        ASSERT_FALSE(spill_file->ready_for_reading());
        if (writer_first) {
            writer.reset();
            spill_file.reset();
            _manager->gc(10000);
        } else {
            spill_file.reset();
            _manager->gc(10000);
            writer.reset();
        }
        ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
        ASSERT_TRUE(_query_objects("query_17").empty());
        ASSERT_TRUE(_no_open_multipart_uploads());
    }
}

// A query cancelled before close() must not start a new upload for its last buffer: the part
// is refused and nothing is put.
TEST_F(SpillFileRemoteTest, CancelledQueryCloseIssuesNoUpload) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(37);
    SpillFileSPtr spill_file;
    ASSERT_TRUE(_manager->create_spill_file("query_13/sort-1-0-1", spill_file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    auto tracker = _runtime_state->get_query_ctx()->resource_ctx()->memory_context()->mem_tracker();
    const auto before = tracker->consumption();
    // Well below one 8 KiB buffer: nothing is submitted before close().
    ASSERT_TRUE(writer->write_block(_runtime_state.get(), _random_string_block(rng, 8, 100)).ok());
    ASSERT_EQ(mock_store().put_requests, 0);
    EXPECT_EQ(tracker->consumption() - before, config::s3_write_buffer_size);

    _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test cancel"));
    auto st = writer->close();
    ASSERT_TRUE(st.is<ErrorCode::CANCELLED>()) << st;
    ASSERT_EQ(mock_store().put_requests, 0);
    ASSERT_EQ(mock_store().create_multipart_requests, 0);
    EXPECT_EQ(tracker->consumption(), before);
    ASSERT_FALSE(spill_file->ready_for_reading());
    ASSERT_TRUE(_query_objects("query_13").empty());
    writer.reset();
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

TEST_F(SpillFileRemoteTest, PendingAndInFlightUploadBuffersCountAgainstWorkloadGroup) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    auto* state = _runtime_state.get();
    auto ctx = state->get_query_ctx()->resource_ctx();
    auto tracker = ctx->memory_context()->mem_tracker();
    auto wg = std::make_shared<WorkloadGroup>(WorkloadGroupInfo {.id = 902, .name = "spill"});
    ctx->set_workload_group(wg);
    ASSERT_TRUE(wg->add_resource_ctx(state->query_id(), ctx).ok());
    const int64_t before = wg->memory_used();
    const int64_t capacity = config::s3_write_buffer_size;

    SpillFileSPtr file;
    ASSERT_TRUE(_manager->create_spill_file("query_owner/sort", file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(state, _profile.get(), writer).ok());
    std::mt19937 rng(172);
    ASSERT_TRUE(writer->write_block(state, _random_string_block(rng, 8, 100)).ok());
    EXPECT_EQ(wg->memory_used() - before, capacity);
    EXPECT_EQ(mock_store().put_requests, 0);

    mock_store().set_block_uploads(true);
    auto close = std::async(std::launch::async, [&] { return writer->close(); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (mock_store().put_requests == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(mock_store().put_requests, 1);
    EXPECT_EQ(tracker->consumption() - before, capacity);
    EXPECT_EQ(wg->memory_used() - before, capacity);
    mock_store().set_block_uploads(false);
    ASSERT_TRUE(close.get().ok());
    _wait_uploads_idle();
    EXPECT_EQ(wg->memory_used(), before);
}

TEST_F(SpillFileRemoteTest, UploadBufferHonorsQueryMemoryLimit) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    auto* state = _runtime_state.get();
    auto tracker = state->get_query_ctx()->resource_ctx()->memory_context()->mem_tracker();
    const auto before = tracker->consumption();
    tracker->set_enable_check_limit(true);
    tracker->set_limit(before + config::s3_write_buffer_size - 1);
    SpillFileSPtr file;
    ASSERT_TRUE(_manager->create_spill_file("query_buffer_limit/sort", file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(state, _profile.get(), writer).ok());
    std::mt19937 rng(181);
    auto status = writer->write_block(state, _random_string_block(rng, 8, 100));
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_EQ(tracker->consumption(), before);
    EXPECT_EQ(mock_store().put_requests, 0);
    EXPECT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

TEST_F(SpillFileRemoteTest, UploadFailureIsReportedAndReconciled) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    mock_store().fail_uploads = true;
    std::mt19937 rng(17);
    std::vector<Block> blocks;
    for (int i = 0; i < 6; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status st;
    auto spill_file = _write_blocks("query_8/sort-1-0-1", blocks, &st);
    ASSERT_FALSE(st.ok());
    ASSERT_FALSE(spill_file->ready_for_reading());
    ASSERT_EQ(_counter("SpillRemoteUploadBytes"), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    // Failed uploads remain incomplete for the bucket lifecycle rule to reclaim.
    ASSERT_GE(mock_store().create_multipart_requests, 1);
    ASSERT_EQ(mock_store().complete_multipart_requests, 0);
    ASSERT_FALSE(_no_open_multipart_uploads());
    ASSERT_TRUE(_query_objects("query_8").empty());
    mock_store().fail_uploads = false;
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

// A part fails when it is rotated out: write_block() reports it, and the file must not be
// finished by a later close() (also the one of the destructor), which has no part of its own
// to fail. The objects the failed part may have published are deleted with the file.
TEST_F(SpillFileRemoteTest, FailedRotationDoesNotFinishFile) {
    ASSERT_NO_FATAL_FAILURE(_create_manager()); // 32 KB parts of 8 KB upload buffers
    std::mt19937 rng(59);
    SpillFileSPtr spill_file;
    ASSERT_TRUE(_manager->create_spill_file("query_18/sort-1-0-1", spill_file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(spill_file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    mock_store().fail_complete_after_publish = true;
    Status write_status;
    int written = 0;
    // The block that fills the part closes it, and that close fails.
    while (write_status.ok() && written < 10) {
        write_status =
                writer->write_block(_runtime_state.get(), _random_string_block(rng, 64, 200));
        ++written;
    }
    mock_store().fail_complete_after_publish = false;
    ASSERT_FALSE(write_status.ok());
    ASSERT_GT(written, 1);
    // Later writes and close() report the same failure; the file is not finished.
    ASSERT_FALSE(writer->write_block(_runtime_state.get(), _random_string_block(rng, 8, 100)).ok());
    ASSERT_EQ(writer->close().code(), write_status.code());
    ASSERT_FALSE(spill_file->ready_for_reading());
    // After the failure: the published part 0 is still charged until the file is deleted.
    ASSERT_EQ(_query_objects("query_18"), _part_keys("sort-1-0-1", 1));
    ASSERT_TRUE(_no_open_multipart_uploads());
    writer.reset();
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_TRUE(_query_objects("query_18").empty());
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
}

// One upload fails while earlier buffers of the same part are still in flight: the writer
// turns failed, the footer write is refused, and destruction drains the uploads in flight
// without publishing the part. The incomplete upload is left to the bucket lifecycle rule.
TEST_F(SpillFileRemoteTest, LateUploadFailureDrainsPart) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    // Uploads 1 and 2 hang in the mock; upload 3 fails immediately while they are in flight.
    mock_store().fail_put_index = 3;
    mock_store().set_block_uploads(true);

    std::mt19937 rng(29);
    std::vector<Block> blocks;
    for (int i = 0; i < 8; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200)); // ~12 KB each -> ~12 buffers
    }
    Status write_status;
    SpillFileSPtr spill_file;
    ScopedThread writer_thread(
            [&]() { spill_file = _write_blocks("query_11/sort-1-0-1", blocks, &write_status); });
    // Declared after writer_thread so that it runs before the join: an early ASSERT return
    // must not leave the writer stuck behind blocked uploads.
    Defer release_writer {[&]() {
        mock_store().set_block_uploads(false);
        _runtime_state->get_query_ctx()->cancel(Status::Cancelled("test teardown"));
    }};
    for (int i = 0; i < 250 && mock_store().put_requests < 3; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_GE(mock_store().put_requests, 3);
    // Give the writer time to observe the failure and enter close() with buffers in flight.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    mock_store().set_block_uploads(false);
    writer_thread.join();
    ASSERT_FALSE(write_status.ok());
    ASSERT_GE(mock_store().create_multipart_requests, 1);
    ASSERT_EQ(mock_store().complete_multipart_requests, 0);
    ASSERT_FALSE(_no_open_multipart_uploads());
    ASSERT_TRUE(_query_objects("query_11").empty());
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

// CreateMultipartUpload fails after the first buffer filled. ObjStorageFileWriter keeps that full buffer
// without counting it, so another append (the footer of close()) would overflow it: the part
// must refuse every append after a failed one, and no upload may be issued.
TEST_F(SpillFileRemoteTest, CreateMultipartFailureIsSafe) {
    config::spill_file_part_size_bytes = 1024 * 1024;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    mock_store().fail_create_multipart = true;

    std::mt19937 rng(31);
    std::vector<Block> blocks;
    for (int i = 0; i < 3; ++i) {
        blocks.push_back(_random_string_block(rng, 64, 200));
    }
    Status st;
    auto spill_file = _write_blocks("query_12/sort-1-0-1", blocks, &st);
    ASSERT_FALSE(st.ok());
    ASSERT_FALSE(spill_file->ready_for_reading());
    ASSERT_EQ(mock_store().put_requests, 0);
    ASSERT_GE(mock_store().create_multipart_requests, 1);
    ASSERT_TRUE(_query_objects("query_12").empty());
    spill_file.reset();
    _manager->gc(10000);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

TEST_F(SpillFileRemoteTest, LifecycleLogsCountLogicalFilesNotParts) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    _manager->stop(0);
    SpillLogSink logs;
    const int64_t created = _data_dir->spill_file_created_total->value();
    const int64_t deleted = _data_dir->spill_file_deleted_total->value();
    SpillFileSPtr file;
    ASSERT_TRUE(_manager->create_spill_file("query_lifecycle/sort-1", file).ok());
    _expect_file_counts(created + 1, deleted);
    EXPECT_EQ(logs.count(google::INFO, "[spill][create] query_id=query_lifecycle,"), 1);
    EXPECT_EQ(logs.count(google::INFO, "[spill][close] query_id=query_lifecycle,"), 0);
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    std::mt19937 rng(139);
    ASSERT_TRUE(
            writer->write_block(_runtime_state.get(), _random_string_block(rng, 400, 200)).ok());
    ASSERT_TRUE(
            writer->write_block(_runtime_state.get(), _random_string_block(rng, 400, 200)).ok());
    // Part rotation is not the end of the logical file and emits no logical close event.
    EXPECT_EQ(logs.count(google::INFO, "[spill][close] query_id=query_lifecycle,"), 0);
    ASSERT_TRUE(writer->close().ok());
    EXPECT_EQ(logs.count(google::INFO, "[spill][close] query_id=query_lifecycle,"), 1);
    const auto close_prefix = fmt::format(
            "[spill][close] query_id=query_lifecycle, storage=remote, fs_id={}, "
            "path=s3://{}/{}/{}/query_lifecycle/sort-1, bytes={}, parts=2, status=",
            _s3_fs->id(), kBucket, kVaultPrefix, _data_dir->get_spill_data_path(),
            _counter("SpillRemoteUploadBytes"));
    EXPECT_EQ(logs.count(google::INFO, close_prefix), 1);
    ASSERT_TRUE(writer->close().ok());
    file->gc();
    file->gc();
    file.reset();
    _manager->gc(10000);
    writer.reset();
    _expect_file_counts(created + 1, deleted + 1);
    EXPECT_EQ(logs.count(google::INFO, "[spill][delete] query_id=query_lifecycle,"), 1);
    EXPECT_EQ(logs.count(google::INFO, "[spill][close] query_id=query_lifecycle,"), 1);
}

TEST_F(SpillFileRemoteTest, FailedCloseHasWarningLifecycleLog) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    _manager->stop(0);
    SpillLogSink logs;
    const int64_t created = _data_dir->spill_file_created_total->value();
    const int64_t deleted = _data_dir->spill_file_deleted_total->value();
    mock_store().fail_uploads = true;
    std::mt19937 rng(149);
    Status status;
    auto file = _write_blocks("query_lifecycle_failed/sort-1", {_random_string_block(rng, 64, 200)},
                              &status);
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(logs.count(google::INFO, "[spill][close] query_id=query_lifecycle_failed,"), 0);
    EXPECT_EQ(logs.count(google::WARNING, "[spill][close] query_id=query_lifecycle_failed,"), 1);
    EXPECT_EQ(_counter("SpillRemoteUploadBytes"), 0);
    _expect_file_counts(created + 1, deleted);
    file.reset();
    _manager->gc(10000);
    _expect_file_counts(created + 1, deleted + 1);
    EXPECT_EQ(logs.count(google::INFO, "[spill][delete] query_id=query_lifecycle_failed,"), 1);
}

TEST_F(SpillFileRemoteTest, FailedCreateHasWarningWithoutLifecycleCount) {
    ASSERT_NO_FATAL_FAILURE(_create_manager(false));
    _manager->stop(0);
    SpillLogSink logs;
    const int64_t created = _data_dir->spill_file_created_total->value();
    const int64_t deleted = _data_dir->spill_file_deleted_total->value();
    SpillFileSPtr file;
    EXPECT_FALSE(_manager->create_spill_file("query_lifecycle_create_failed/sort-1", file).ok());
    EXPECT_EQ(file, nullptr);
    _expect_file_counts(created, deleted);
    EXPECT_EQ(
            logs.count(google::WARNING, "[spill][create] query_id=query_lifecycle_create_failed,"),
            1);
    EXPECT_EQ(logs.count(google::INFO, "[spill][create] query_id=query_lifecycle_create_failed,"),
              0);
}

TEST_F(SpillFileRemoteTest, DeleteRetryRetainsContextsWhenParentAlreadyQueued) {
    _check_merged_lifecycle_retry(true);
}

TEST_F(SpillFileRemoteTest, DeleteRetryRetainsContextsWhenParentAbsorbsChildren) {
    _check_merged_lifecycle_retry(false);
}

TEST_F(SpillFileRemoteTest, ManagerMetrics) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(19);
    Status st;
    auto spill_file =
            _write_blocks("query_9/sort-1-0-1", {_random_string_block(rng, 64, 200)}, &st);
    ASSERT_TRUE(st.ok()) << st;
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    ASSERT_TRUE(reader->open().ok());
    bool eos = false;
    while (!eos) {
        Block block;
        ASSERT_TRUE(reader->read(&block, &eos).ok());
    }
    ASSERT_TRUE(reader->close().ok());
    ASSERT_EQ(_manager->pending_delete_dir_count(), 0);
    ASSERT_EQ(_counter("SpillRemoteReadRequests"), mock_store().get_requests);
    ASSERT_EQ(_manager->_spill_remote_write_bytes_counter->value(),
              _counter("SpillRemoteUploadBytes"));
    ASSERT_EQ(_manager->_entity->get_metric("spill_remote_put_requests"), nullptr);
}

TEST_F(SpillFileRemoteTest, GracefulStopDrainsCompletedRemoteSpill) {
    ASSERT_NO_FATAL_FAILURE(_create_manager(true, "vault-1", "", true));
    std::mt19937 rng(271);
    for (int i = 0; i < 3; ++i) {
        Status status;
        auto file = _write_blocks(fmt::format("query_stop_{}/sort", i),
                                  {_random_string_block(rng, 16, 100)}, &status);
        ASSERT_TRUE(status.ok()) << status;
    }
    ASSERT_EQ(_manager->pending_delete_dir_count(), 3);
    ASSERT_GT(_data_dir->get_spill_data_bytes(), 0);
    _manager->prepare_for_fast_exit(std::chrono::seconds(2));
    _manager->stop(0); // Join before teardown; the BE's fast-exit caller uses _exit instead.
    ASSERT_EQ(_manager->pending_delete_dir_count(), 0);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(_manager->remote_spill_data_bytes(), 0);
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(_query_objects(fmt::format("query_stop_{}", i)).empty());
    }
}

void SpillFileRemoteTest::_check_fast_exit_while_delete_is_stalled(bool already_running) {
    using namespace std::chrono_literals;
    const auto saved_interval = std::exchange(config::spill_gc_interval_ms, 60'000);
    Defer restore([&] {
        if (_manager != nullptr) {
            _manager->stop(0);
        }
        config::spill_gc_interval_ms = saved_interval;
    });
    ASSERT_NO_FATAL_FAILURE(_create_manager(true, "vault-1", "", true));
    Status status;
    std::mt19937 rng(281);
    auto file =
            _write_blocks("query_stalled_exit/sort", {_random_string_block(rng, 16, 100)}, &status);
    ASSERT_TRUE(status.ok()) << status;
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto release_future = release.get_future();
    mock_store().before_delete = [&] {
        entered.set_value();
        release_future.wait();
    };
    file.reset();
    if (already_running) {
        {
            std::lock_guard lock(_manager->_pending_spill_directories_mutex);
            _manager->_remote_gc_requested = true;
        }
        _manager->_spill_gc_cv.notify_all();
        EXPECT_EQ(entered_future.wait_for(5s), std::future_status::ready);
    }
    auto fast_exit = std::async(std::launch::async, [&] { _manager->prepare_for_fast_exit(1s); });
    EXPECT_EQ(entered_future.wait_for(5s), std::future_status::ready);
    EXPECT_EQ(fast_exit.wait_for(2s), std::future_status::ready);
    // Even after the fast-exit wait has ended, proper teardown must still join the worker.
    EXPECT_GT(_manager->remote_spill_data_bytes(), 0);
    release.set_value();
    fast_exit.get();
    _manager->stop(0);
    mock_store().before_delete = {};
    EXPECT_EQ(_manager->remote_spill_data_bytes(), 0);
}

TEST_F(SpillFileRemoteTest, FastExitDoesNotWaitOutFinalDelete) {
    _check_fast_exit_while_delete_is_stalled(false);
}

TEST_F(SpillFileRemoteTest, FastExitDoesNotWaitOutInFlightDelete) {
    _check_fast_exit_while_delete_is_stalled(true);
}

TEST_F(SpillFileRemoteTest, GracefulStopRetainsUnfinishedDeletesAtDeadline) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    _manager->stop(0);
    std::mt19937 rng(272);
    for (int i = 0; i < 3; ++i) {
        Status status;
        auto file = _write_blocks(fmt::format("query_stop_budget_{}/sort", i),
                                  {_random_string_block(rng, 16, 100)}, &status);
        ASSERT_TRUE(status.ok()) << status;
    }
    mock_store().delete_delay_ms = 20;
    const auto before = mock_store().delete_requests.load();
    _manager->stop(1);
    ASSERT_EQ(mock_store().delete_requests.load(), before + 1);
    ASSERT_EQ(_manager->pending_delete_dir_count(), 2);
    mock_store().delete_delay_ms = 0;
    _manager->stop();
    ASSERT_EQ(_manager->pending_delete_dir_count(), 0);
    ASSERT_EQ(_data_dir->get_spill_data_bytes(), 0);
}

TEST_F(SpillFileRemoteTest, ReaderSnapshotsCoalescingAfterRejectedUpdate) {
    using namespace std::chrono_literals;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    constexpr int64_t kWindow = 8 * 1024 * 1024;
    config::spill_remote_read_coalesce_bytes = kWindow;
    std::mt19937 rng(282);
    auto input = _random_string_block(rng, 8, 100);
    Status status;
    auto file = _write_blocks("query_read_config/sort", {input, input}, &status);
    ASSERT_TRUE(status.ok()) << status;

    auto& validator = config::RegisterConfValidator::_s_field_validator->at(
            "spill_remote_read_coalesce_bytes");
    auto saved_validator = validator;
    auto saved_dir = std::exchange(config::custom_config_dir, "/dev/null");
    Defer restore([&] {
        validator = std::move(saved_validator);
        config::custom_config_dir = std::move(saved_dir);
    });
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto release_future = release.get_future();
    validator = [&] {
        entered.set_value();
        release_future.wait();
        return true;
    };
    auto update = std::async(std::launch::async, [&] {
        return config::set_config("spill_remote_read_coalesce_bytes", "0", true);
    });
    entered_future.wait();
    auto reader = std::async(std::launch::async, [&] {
        return file->create_reader(_runtime_state.get(), _profile.get());
    });
    EXPECT_EQ(reader.wait_for(100ms), std::future_status::timeout);
    release.set_value();
    EXPECT_FALSE(update.get().ok());
    EXPECT_EQ(config::spill_remote_read_coalesce_bytes, kWindow);
    auto opened = reader.get();
    ASSERT_TRUE(opened->open().ok());
    Block output;
    bool eos = false;
    ASSERT_TRUE(opened->read(&output, &eos).ok());
    EXPECT_EQ(output.rows(), input.rows());
    EXPECT_EQ(mock_store().get_requests, 1);
}

TEST_F(SpillFileRemoteTest, CapacityRefreshWaitsForFailedConfigPersistence) {
    ASSERT_NO_FATAL_FAILURE(_create_manager(true, "vault-1", "./ut_dir/spill_config_snapshot"));
    auto* local = _manager->_local_stores.front();
    config::spill_storage_limit_bytes = 4096;
    ASSERT_TRUE(local->update_capacity().ok());
    ASSERT_TRUE(_data_dir->update_capacity().ok());
    auto& validator =
            config::RegisterConfValidator::_s_field_validator->at("spill_storage_limit_bytes");
    auto saved_validator = validator;
    auto saved_dir = std::exchange(config::custom_config_dir, "/dev/null");
    Defer restore([&] {
        validator = std::move(saved_validator);
        config::custom_config_dir = std::move(saved_dir);
    });
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto release_future = release.get_future();
    validator = [&] {
        entered.set_value();
        release_future.wait();
        return true;
    };
    auto writer = std::async(std::launch::async, [&] {
        return config::set_config("spill_storage_limit_bytes", "1", true);
    });
    entered_future.wait();
    auto local_refresh = std::async(std::launch::async, [&] { return local->update_capacity(); });
    auto remote_refresh =
            std::async(std::launch::async, [&] { return _data_dir->update_capacity(); });
    EXPECT_EQ(local_refresh.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
    EXPECT_EQ(remote_refresh.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
    release.set_value();
    EXPECT_FALSE(writer.get().ok());
    EXPECT_TRUE(local_refresh.get().ok());
    EXPECT_TRUE(remote_refresh.get().ok());
    EXPECT_EQ(config::spill_storage_limit_bytes, 4096);
    EXPECT_EQ(local->get_spill_data_limit(), 4096);
    EXPECT_EQ(_data_dir->get_spill_data_limit(), 4096);
}

TEST_F(SpillFileRemoteTest, UploadQueueDoesNotUseUncommittedLimit) {
    using namespace std::chrono_literals;
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    auto* env = ExecEnv::GetInstance();
    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("SpillConfigTest").set_max_threads(1).build(&pool).ok());
    auto saved_pool = std::exchange(env->_obj_storage_upload_thread_pool, std::move(pool));
    Defer restore_pool([&] { env->set_obj_storage_upload_thread_pool(std::move(saved_pool)); });
    auto* upload_pool = env->obj_storage_upload_thread_pool();
    std::promise<void> release_task;
    auto task_gate = release_task.get_future();
    std::promise<void> task_entered;
    bool released = false;
    auto drain_pool = [&] {
        if (!released) {
            released = true;
            release_task.set_value();
            upload_pool->wait();
        }
    };
    Defer release_pool(drain_pool);
    ASSERT_TRUE(upload_pool
                        ->submit_func([&] {
                            task_entered.set_value();
                            task_gate.wait();
                        })
                        .ok());
    ASSERT_EQ(task_entered.get_future().wait_for(5s), std::future_status::ready);
    ASSERT_TRUE(upload_pool->submit_func([] {}).ok());
    ASSERT_EQ(upload_pool->get_queue_size(), 1);

    constexpr auto key = "spill_remote_max_inflight_upload_bytes";
    auto old_limit = std::to_string(config::spill_remote_max_inflight_upload_bytes);
    auto new_limit = std::to_string(2 * config::s3_write_buffer_size);
    ASSERT_TRUE(config::set_config(key, std::to_string(config::s3_write_buffer_size)).ok());
    Defer restore_limit([&] { EXPECT_TRUE(config::set_config(key, old_limit).ok()); });
    auto& validator = config::RegisterConfValidator::_s_field_validator->at(key);

    SpillFileSPtr file;
    ASSERT_TRUE(_manager->create_spill_file("q/upload_config", file).ok());
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    std::mt19937 rng(284);
    auto block = _random_string_block(rng, 8, 100);
    std::promise<void> write_started;
    std::future<Status> write;
    {
        std::promise<void> validator_entered;
        std::promise<void> release_validator;
        auto validator_gate = release_validator.get_future();
        auto saved_dir = std::exchange(config::custom_config_dir, "/dev/null");
        auto saved_validator = std::exchange(validator, [&] {
            validator_entered.set_value();
            validator_gate.wait();
            return true;
        });
        Defer restore_config([&] {
            validator = std::move(saved_validator);
            config::custom_config_dir = std::move(saved_dir);
        });
        auto update = std::async(std::launch::async,
                                 [&] { return config::set_config(key, new_limit, true); });
        EXPECT_EQ(validator_entered.get_future().wait_for(5s), std::future_status::ready);
        write = std::async(std::launch::async, [&] {
            SCOPED_ATTACH_TASK(_runtime_state.get());
            write_started.set_value();
            return writer->write_block(_runtime_state.get(), block);
        });
        EXPECT_EQ(write_started.get_future().wait_for(5s), std::future_status::ready);
        EXPECT_EQ(write.wait_for(100ms), std::future_status::timeout);
        release_validator.set_value();
        EXPECT_FALSE(update.get().ok());
    }
    EXPECT_EQ(write.wait_for(100ms), std::future_status::timeout);
    // Only a committed increase should let the writer pass the still-full single-buffer queue.
    EXPECT_TRUE(config::set_config(key, new_limit).ok());
    EXPECT_EQ(write.wait_for(5s), std::future_status::ready);
    drain_pool();
    auto status = write.get();
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(writer->close().ok());
}

TEST_F(SpillFileRemoteTest, MulticastRemoteInitializationDoesNotBlockSiblingOrProducer) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    std::mt19937 rng(273);
    auto input = _random_string_block(rng, 16, 100);
    Status status;
    auto file = _write_blocks("query_multicast_read/sort", {input, input}, &status);
    ASSERT_TRUE(status.ok()) << status;
    ObjectPool pool;
    MultiCastDataStreamer streamer(&pool, 2, 0);
    auto dep0 = Dependency::create_shared(1, 1, "consumer0", true);
    auto dep1 = Dependency::create_shared(1, 1, "consumer1", true);
    auto write_dep = Dependency::create_shared(1, 1, "producer", true);
    streamer.set_dep_by_sender_idx(0, dep0.get());
    streamer.set_dep_by_sender_idx(1, dep1.get());
    streamer.set_write_dependency(write_dep.get());
    {
        LockGuard lock(streamer._mutex);
        streamer._spill_readers[0].push_back(std::make_shared<SpillingReader>(
                file->create_reader(_runtime_state.get(), _profile.get()), file, 1, false));
        streamer._cached_blocks[1].push_back(input);
    }
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> release;
    auto release_future = release.get_future().share();
    std::atomic<bool> first {true};
    mock_store().before_get = [&] {
        if (first.exchange(false)) {
            entered.set_value();
            release_future.wait();
        }
    };
    auto slow = std::async(std::launch::async, [&] {
        SCOPED_ATTACH_TASK(_runtime_state.get());
        Block block;
        bool eos = false;
        return streamer.pull(_runtime_state.get(), 0, &block, &eos);
    });
    // Release the mock even if the GET never starts, to avoid blocking future teardown.
    auto entered_status = entered_future.wait_for(std::chrono::seconds(10));
    EXPECT_EQ(entered_status, std::future_status::ready);
    auto sibling = std::async(std::launch::async, [&] {
        Block block;
        bool eos = false;
        auto st = streamer.pull(_runtime_state.get(), 1, &block, &eos);
        EXPECT_EQ(block.rows(), input.rows());
        return st;
    });
    auto producer = std::async(std::launch::async, [&] {
        auto block = input;
        return streamer.push(_runtime_state.get(), &block, true);
    });
    EXPECT_EQ(sibling.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    EXPECT_EQ(producer.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    release.set_value();
    EXPECT_TRUE(slow.get().ok());
    EXPECT_TRUE(sibling.get().ok());
    EXPECT_TRUE(producer.get().ok());
    mock_store().before_get = {};
    LockGuard lock(streamer._mutex);
    EXPECT_EQ(streamer._spill_readers[0].front()->block_offset, 0);
    ASSERT_EQ(streamer._cached_blocks[0].size(), 1);
    EXPECT_EQ(streamer._cached_blocks[0].front().rows(), input.rows());
}

TEST_F(SpillFileRemoteTest, MulticastDrainsCachedBlocksDuringRemoteClose) {
    ASSERT_NO_FATAL_FAILURE(_create_manager());
    const auto old_threshold = config::exchg_node_buffer_size_bytes;
    Defer restore([&] { config::exchg_node_buffer_size_bytes = old_threshold; });
    config::exchg_node_buffer_size_bytes = 1024 * 1024;

    auto options = _runtime_state->query_options();
    options.__set_enable_spill(true);
    _runtime_state->set_query_options(options);
    ObjectPool pool;
    MultiCastDataStreamer streamer(&pool, 2, 0);
    auto fast = Dependency::create_shared(1, 1, "fast", true);
    auto slow = Dependency::create_shared(1, 1, "slow", true);
    auto producer = Dependency::create_shared(1, 1, "producer", true);
    streamer.set_dep_by_sender_idx(0, fast.get());
    streamer.set_dep_by_sender_idx(1, slow.get());
    streamer.set_write_dependency(producer.get());
    streamer.set_sink_profile(_profile.get());
    streamer.set_source_profile(0, _profile.get());
    streamer.set_source_profile(1, _profile.get());

    for (int i = 0; i < 4; ++i) {
        auto block = ColumnHelper::create_block<DataTypeString>({std::to_string(i)});
        ASSERT_TRUE(streamer.push(_runtime_state.get(), &block, false).ok());
        bool eos = false;
        ASSERT_TRUE(streamer.pull(_runtime_state.get(), 0, &block, &eos).ok());
        ASSERT_EQ(_column_values(block), std::vector<std::string> {std::to_string(i)});
    }
    {
        LockGuard lock(streamer._mutex);
        streamer._cached_blocks[1].push_back(ColumnHelper::create_block<DataTypeString>({"older"}));
    }

    config::exchg_node_buffer_size_bytes = 1;
    mock_store().set_block_uploads(true);
    auto pushing = std::async(std::launch::async, [&] {
        SCOPED_ATTACH_TASK(_runtime_state.get());
        auto block = ColumnHelper::create_block<DataTypeString>({"newer"});
        return streamer.push(_runtime_state.get(), &block, false);
    });
    for (int i = 0; i < 500 && mock_store().put_requests == 0; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_GT(mock_store().put_requests, 0);
    EXPECT_FALSE(producer->ready());
    EXPECT_TRUE(slow->ready());

    auto pulling = std::async(std::launch::async, [&] {
        SCOPED_ATTACH_TASK(_runtime_state.get());
        Block block;
        bool eos = false;
        RETURN_IF_ERROR(streamer.pull(_runtime_state.get(), 1, &block, &eos));
        EXPECT_FALSE(eos);
        EXPECT_FALSE(block.empty());
        if (!block.empty()) {
            EXPECT_EQ(_column_values(block), std::vector<std::string> {"older"});
        }
        block.clear();
        RETURN_IF_ERROR(streamer.pull(_runtime_state.get(), 1, &block, &eos));
        EXPECT_FALSE(eos);
        EXPECT_TRUE(block.empty()); // Staged "newer" cannot overtake the detached batch.
        EXPECT_FALSE(slow->ready());
        return Status::OK();
    });
    EXPECT_EQ(pulling.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    mock_store().set_block_uploads(false);
    ASSERT_TRUE(pushing.get().ok());
    ASSERT_TRUE(pulling.get().ok());
    Block eos_block;
    ASSERT_TRUE(streamer.push(_runtime_state.get(), &eos_block, true).ok());
    std::vector<std::string> seen;
    bool eos = false;
    for (int i = 0; i < 10 && !eos; ++i) {
        Block block;
        ASSERT_TRUE(streamer.pull(_runtime_state.get(), 1, &block, &eos).ok());
        if (!block.empty()) {
            seen.push_back(_column_values(block).front());
        }
    }
    EXPECT_TRUE(eos);
    EXPECT_EQ(seen, (std::vector<std::string> {"0", "1", "2", "3", "newer"}));
}

} // namespace doris::vectorized
