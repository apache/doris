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

#include <brpc/details/server_private_accessor.h>
#include <brpc/server.h>
#include <butil/endpoint.h>
#include <butil/iobuf.h>
#include <bvar/bvar.h>
#include <gen_cpp/internal_service.pb.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "block_file_cache_test_common.h"
#include "cloud/cloud_warm_up_manager.h"
#include "cloud/config.h"
#include "exec/pipeline/task_scheduler.h"
#include "exec/scan/scanner_scheduler.h"
#include "io/cache/async_cache_write_manager.h"
#include "io/cache/inflight_write_buffer_index.h"
#include "io/cache/peer_file_cache_reader.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_metrics.h"
#include "runtime/workload_management/io_throttle.h"
#include "util/brpc_client_cache.h"
#include "util/debug/leak_annotations.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/dns_cache.h"

namespace doris {
extern bvar::Adder<uint64_t> g_file_cache_get_by_peer_queue_timeout_num;
extern bvar::Adder<uint64_t> g_file_cache_get_by_peer_get_or_set_calls;

Status test_handle_peer_file_cache_block_request(const PFetchPeerDataRequest* request,
                                                 PFetchPeerDataResponse* response,
                                                 brpc::Controller* cntl);
bool test_try_reject_if_queue_timed_out(std::chrono::steady_clock::time_point enqueue_ts,
                                        PFetchPeerDataResponse* response);
} // namespace doris

namespace doris::io {

extern bvar::Adder<uint64_t> peer_cache_reader_read_counter;
extern bvar::Adder<uint64_t> s3_read_counter;
extern bvar::Adder<uint64_t> g_peer_race_peer_win;
extern bvar::Adder<uint64_t> g_peer_race_s3_skipped_after_queue;
extern bvar::Adder<uint64_t> g_async_peer_eligible_span_count;
extern bvar::Adder<uint64_t> g_async_peer_bypass_span_count;
extern bvar::Adder<uint64_t> g_async_peer_no_candidate_span_count;
extern bvar::Adder<uint64_t> g_peer_lazy_fetch_triggered;

namespace {

constexpr size_t kPeerTestBlockSize = 4;
constexpr int64_t kPeerTestTabletId = 10001;
constexpr int64_t kCrossTabletId = 12345;

std::shared_ptr<WorkloadGroup> create_peer_test_workload_group(int remote_read_bytes_per_second) {
    static std::atomic<uint64_t> next_workload_group_id {90000};
    const uint64_t workload_group_id = next_workload_group_id.fetch_add(1);
    WorkloadGroupInfo info {.id = workload_group_id,
                            .name = "peer_read_test_wg_" + std::to_string(workload_group_id),
                            .version = 1,
                            .remote_read_bytes_per_second = remote_read_bytes_per_second};
    auto workload_group = std::make_shared<WorkloadGroup>(info);
    workload_group->upsert_scan_io_throttle(&info);
    return workload_group;
}

std::shared_ptr<ResourceContext> create_peer_test_resource_context(
        const std::shared_ptr<MemTrackerLimiter>& mem_tracker,
        const std::shared_ptr<WorkloadGroup>& workload_group) {
    auto resource_context = ResourceContext::create_shared();
    resource_context->memory_context()->set_mem_tracker(mem_tracker);
    resource_context->task_controller()->set_task_id(TUniqueId());
    resource_context->set_workload_group(workload_group);
    return resource_context;
}

FileCacheSettings create_peer_test_settings(size_t block_size, std::string storage = "disk") {
    FileCacheSettings settings;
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

BlockFileCache* create_peer_test_cache(const fs::path& cache_path, size_t block_size,
                                       std::string storage = "disk") {
    std::error_code ec;
    fs::remove_all(cache_path, ec);
    if (storage != "memory") {
        fs::create_directories(cache_path);
    }
    const std::string cache_base_path = storage == "memory" ? "memory" : cache_path.string();
    auto st = FileCacheFactory::instance()->create_file_cache(
            cache_base_path, create_peer_test_settings(block_size, std::move(storage)));
    CHECK(st.ok()) << st;
    auto* cache = FileCacheFactory::instance()->_path_to_cache[cache_base_path];
    CHECK(cache != nullptr) << cache_base_path;
    wait_until_cache_ready(*cache);
    return cache;
}

fs::path create_peer_test_file(const std::string& name, std::string_view content) {
    fs::path file_path = caches_dir / name;
    std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
    CHECK(out.is_open()) << file_path;
    out.write(content.data(), static_cast<std::streamsize>(content.size()));
    out.close();
    return file_path;
}

void populate_cache_block_with_content(BlockFileCache* cache, const fs::path& file_path,
                                       size_t offset, size_t size, std::string_view content,
                                       int64_t tablet_id = 0) {
    ReadStatistics stats;
    CacheContext context;
    context.stats = &stats;
    context.tablet_id = tablet_id;
    auto hash = BlockFileCache::hash(file_path.filename().native());
    auto holder = cache->get_or_set(hash, offset, size, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    ASSERT_EQ(blocks[0]->state(), FileBlock::State::EMPTY);
    ASSERT_EQ(blocks[0]->get_or_set_downloader(), FileBlock::get_caller_id());
    ASSERT_TRUE(blocks[0]->append(Slice(content.data() + offset, size)).ok());
    ASSERT_TRUE(blocks[0]->finalize().ok());
}

PFetchPeerDataRequest create_peer_cache_block_request(const fs::path& file_path, size_t offset,
                                                      size_t size, size_t file_size) {
    PFetchPeerDataRequest request;
    request.set_type(PFetchPeerDataRequest_Type_PEER_FILE_CACHE_BLOCK);
    request.set_path(file_path.filename().native());
    request.set_file_size(static_cast<int64_t>(file_size));
    request.set_support_attachment(false);
    auto* cache_req = request.add_cache_req();
    cache_req->set_block_offset(offset);
    cache_req->set_block_size(size);
    return request;
}

FileBlockSPtr create_manual_peer_test_block(const fs::path& file_path, size_t offset, size_t size,
                                            BlockFileCache* cache = nullptr) {
    FileCacheKey key;
    key.hash = BlockFileCache::hash(file_path.filename().native());
    key.offset = offset;
    key.meta = KeyMeta {.expiration_time = 0, .lru_queue_type = FileCacheType::NORMAL};
    return std::make_shared<FileBlock>(key, size, cache, FileBlock::State::EMPTY);
}

std::vector<FileBlock::Range> to_ranges(const std::vector<FileBlockSPtr>& blocks) {
    std::vector<FileBlock::Range> ranges;
    ranges.reserve(blocks.size());
    for (const auto& block : blocks) {
        ranges.push_back(block->range());
    }
    return ranges;
}

butil::EndPoint start_peer_test_server(brpc::Server* server, google::protobuf::Service* service) {
    CHECK(server != nullptr);
    CHECK(service != nullptr);
    CHECK_EQ(server->AddService(service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    brpc::ServerOptions options;
    options.num_threads = 1;
    {
        // BRPC leaves a small shutdown-only allocation from StartInternal() in this UT harness.
        // Disable LSAN only for server bootstrap so the peer-path assertions stay meaningful.
        doris::debug::ScopedLSANDisabler lsan_disabler;
        CHECK_EQ(server->Start(0, &options), 0);
    }

    auto* acceptor = brpc::ServerPrivateAccessor(server).acceptor();
    if (acceptor != nullptr) {
        ANNOTATE_LEAKING_OBJECT_PTR(acceptor);
    }
    return server->listen_address();
}

void stop_peer_test_server(brpc::Server* server) {
    ASSERT_NE(server, nullptr);
    ASSERT_EQ(server->Stop(1000), 0);
    ASSERT_EQ(server->Join(), 0);
    server->ClearServices();
}

struct MockPeerCacheServiceOptions {
    bool use_attachment = false;
    bool drop_last_block = false;
    bool reverse_response_order = false;
    bool duplicate_first_block = false;
    bool negative_block_offset = false;
    bool fail_status = false;
    // Fail the first N RPCs with brpc::EOVERCROWDED (E1011) to simulate single-socket backpressure.
    int fail_overcrowded_count = 0;
    bool append_trailing_attachment = false;
    size_t truncate_trailing_attachment_bytes = 0;
    int64_t response_offset_delta = 0;
    // Return TStatusCode::NOT_FOUND to simulate a server-side cache miss.
    // Distinct from fail_status (INTERNAL_ERROR): the client must rotate the candidate
    // on NOT_FOUND, not increment the RPC-failure eviction counter.
    bool cache_miss_status = false;
    // When non-empty, respond with exactly these (file offset, size) pieces in this order instead
    // of one piece per requested block; the attachment follows the same order.
    // Required by -Wmissing-designated-field-initializers for partial aggregate options.
    // NOLINTNEXTLINE(readability-redundant-member-init)
    std::vector<std::pair<size_t, size_t>> response_pieces {};
};

class MockPeerCacheService : public PBackendService {
public:
    explicit MockPeerCacheService(std::string content, MockPeerCacheServiceOptions options = {})
            : _content(std::move(content)),
              _options(options),
              _overcrowded_remaining(options.fail_overcrowded_count) {}

    size_t unique_client_port_count() const {
        std::lock_guard lock(_request_mu);
        return _client_ports.size();
    }

    bool wait_for_rpc_count_at_least(int expected_count, std::chrono::milliseconds timeout) {
        std::unique_lock lock(_rpc_mu);
        return _rpc_cv.wait_for(lock, timeout, [&] {
            return rpc_count.load(std::memory_order_acquire) >= expected_count;
        });
    }

    // Keep the existing malformed-response fixture together when adding fragmented peer replies.
    // NOLINTNEXTLINE(readability-function-cognitive-complexity)
    void fetch_peer_data(google::protobuf::RpcController* controller,
                         const PFetchPeerDataRequest* request, PFetchPeerDataResponse* response,
                         google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        auto* cntl = static_cast<brpc::Controller*>(controller);
        ++rpc_count;
        _rpc_cv.notify_all();
        request_block_count = request->cache_req_size();
        support_attachment = request->has_support_attachment() && request->support_attachment();
        request_fill = request->has_request_cache_fill() && request->request_cache_fill();
        {
            std::lock_guard lock(_request_mu);
            _client_ports.insert(cntl->remote_side().port);
            last_fill_resource_id =
                    request->has_rowset_meta() && request->rowset_meta().has_resource_id()
                            ? request->rowset_meta().resource_id()
                            : "";
        }

        if (before_response) {
            before_response();
        }
        if (_overcrowded_remaining.fetch_sub(1, std::memory_order_acq_rel) > 0) {
            cntl->SetFailed(brpc::EOVERCROWDED, "Connection is overcrowded");
            return;
        }
        if (_options.fail_status) {
            response->mutable_status()->set_status_code(TStatusCode::INTERNAL_ERROR);
            return;
        }
        if (_options.cache_miss_status) {
            // Simulate server-side cache miss (EMPTY block, no fill):
            // server returns NOT_FOUND so client rotates the candidate instead of evicting.
            response->mutable_status()->add_error_msgs("cache block not downloaded");
            response->mutable_status()->set_status_code(TStatusCode::NOT_FOUND);
            return;
        }
        response->mutable_status()->set_status_code(TStatusCode::OK);
        EXPECT_EQ(request->type(), PFetchPeerDataRequest_Type_PEER_FILE_CACHE_BLOCK);
        EXPECT_FALSE(request->path().empty());
        const bool use_attachment = _options.use_attachment && support_attachment.load();
        response->set_data_in_attachment(use_attachment);

        std::vector<int> request_indexes(request->cache_req_size());
        for (int idx = 0; idx < request->cache_req_size(); ++idx) {
            request_indexes[idx] = idx;
        }
        if (_options.reverse_response_order) {
            std::reverse(request_indexes.begin(), request_indexes.end());
        }

        const size_t file_size =
                request->has_file_size()
                        ? static_cast<size_t>(std::max<int64_t>(0, request->file_size()))
                        : _content.size();
        auto append_response = [&](int64_t response_block_offset, size_t block_offset,
                                   size_t readable_size) {
            auto* data = response->add_datas();
            data->set_block_offset(response_block_offset);
            data->set_block_size(readable_size);
            if (readable_size == 0) {
                return;
            }
            if (use_attachment) {
                cntl->response_attachment().append(_content.data() + block_offset, readable_size);
            } else {
                data->set_data(_content.substr(block_offset, readable_size));
            }
        };
        if (!_options.response_pieces.empty()) {
            for (const auto& [offset, size] : _options.response_pieces) {
                ASSERT_LE(offset + size, _content.size());
                append_response(static_cast<int64_t>(offset), offset, size);
            }
            return;
        }
        for (int order_idx = 0; order_idx < request->cache_req_size(); ++order_idx) {
            const int idx = request_indexes[order_idx];
            const auto& block_req = request->cache_req(idx);
            EXPECT_GE(block_req.block_offset(), 0);
            EXPECT_GE(block_req.block_size(), 0);
            size_t block_offset = static_cast<size_t>(block_req.block_offset());
            size_t block_size = static_cast<size_t>(block_req.block_size());
            const size_t readable_size =
                    block_offset >= file_size ? 0 : std::min(block_size, file_size - block_offset);
            if (readable_size > 0) {
                ASSERT_LE(block_offset + readable_size, _content.size());
            }
            if (_options.drop_last_block && idx == request->cache_req_size() - 1) {
                continue;
            }

            const int64_t response_block_offset =
                    _options.negative_block_offset
                            ? -1
                            : block_req.block_offset() + _options.response_offset_delta;
            append_response(response_block_offset, block_offset, readable_size);
        }
        if (_options.duplicate_first_block && request->cache_req_size() > 0) {
            const auto& first_req = request->cache_req(0);
            EXPECT_GE(first_req.block_offset(), 0);
            EXPECT_GE(first_req.block_size(), 0);
            const size_t block_offset = static_cast<size_t>(first_req.block_offset());
            const size_t block_size = static_cast<size_t>(first_req.block_size());
            const size_t readable_size =
                    block_offset >= file_size ? 0 : std::min(block_size, file_size - block_offset);
            if (readable_size > 0) {
                ASSERT_LE(block_offset + readable_size, _content.size());
            }
            append_response(first_req.block_offset(), block_offset, readable_size);
        }
        if (use_attachment && _options.append_trailing_attachment) {
            cntl->response_attachment().append("x", 1);
        }
        if (use_attachment && _options.truncate_trailing_attachment_bytes != 0) {
            const size_t attachment_size = cntl->response_attachment().length();
            ASSERT_GE(attachment_size, _options.truncate_trailing_attachment_bytes);
            butil::IOBuf trimmed_attachment;
            const size_t kept_size = attachment_size - _options.truncate_trailing_attachment_bytes;
            ASSERT_EQ(cntl->response_attachment().cutn(&trimmed_attachment, kept_size), kept_size);
            cntl->response_attachment().swap(trimmed_attachment);
        }
    }

    std::atomic<int> rpc_count {0};
    std::atomic<int> request_block_count {0};
    std::atomic<bool> support_attachment {false};
    std::atomic<bool> request_fill {false};
    // Runs on the RPC thread before the response is built; tests use it to order the peer reply.
    std::function<void()> before_response;
    std::string get_last_fill_resource_id() const {
        std::lock_guard lock(_request_mu);
        return last_fill_resource_id;
    }

private:
    std::string _content;
    MockPeerCacheServiceOptions _options;
    std::mutex _rpc_mu;
    std::condition_variable _rpc_cv;
    std::atomic<int> _overcrowded_remaining {0};
    std::set<int> _client_ports;
    mutable std::mutex _request_mu;
    std::string last_fill_resource_id;
};

class InspectingRemoteFileReader final : public FileReader {
public:
    InspectingRemoteFileReader(std::string content, Path path,
                               std::shared_ptr<WorkloadGroup> expected_workload_group)
            : _content(std::move(content)),
              _path(std::move(path)),
              _expected_workload_group(std::move(expected_workload_group)) {}

    void set_expected_thread_id(std::thread::id thread_id) { _expected_thread_id = thread_id; }

    bool observed_expected_workload_group() const {
        return _observed_expected_workload_group.load(std::memory_order_acquire);
    }

    bool observed_non_orphan_tracker() const {
        return _observed_non_orphan_tracker.load(std::memory_order_acquire);
    }

    bool ran_on_expected_thread() const {
        return _ran_on_expected_thread.load(std::memory_order_acquire);
    }

    int read_call_count() const { return _read_call_count.load(std::memory_order_acquire); }

    int64_t throttle_wait_ms() const { return _throttle_wait_ms.load(std::memory_order_acquire); }

    Status close() override {
        _closed = true;
        return Status::OK();
    }

    const Path& path() const override { return _path; }

    size_t size() const override { return _content.size(); }

    bool closed() const override { return _closed; }

    int64_t mtime() const override { return 0; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const IOContext* /*io_ctx*/) override {
        ++_read_call_count;

        auto* current_thread_context = thread_context();
        std::shared_ptr<WorkloadGroup> workload_group =
                current_thread_context->resource_ctx()->workload_group();
        _observed_expected_workload_group.store(
                workload_group != nullptr && workload_group.get() == _expected_workload_group.get(),
                std::memory_order_release);
        _observed_non_orphan_tracker.store(
                current_thread_context->thread_mem_tracker_mgr->limiter_mem_tracker()->label() !=
                        "Orphan",
                std::memory_order_release);
        _ran_on_expected_thread.store(std::this_thread::get_id() == _expected_thread_id,
                                      std::memory_order_release);

        if (offset > _content.size()) {
            return Status::InternalError("offset exceeds file size(offset: {}, file size: {})",
                                         offset, _content.size());
        }

        const size_t readable_size = std::min(result.size, _content.size() - offset);
        const auto start = std::chrono::steady_clock::now();
        LIMIT_REMOTE_SCAN_IO(bytes_read);
        std::copy_n(_content.data() + offset, readable_size, result.data);
        *bytes_read = readable_size;
        _throttle_wait_ms.store(std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::steady_clock::now() - start)
                                        .count(),
                                std::memory_order_release);
        return Status::OK();
    }

private:
    std::string _content;
    Path _path;
    std::shared_ptr<WorkloadGroup> _expected_workload_group;
    std::thread::id _expected_thread_id;
    std::atomic<bool> _observed_expected_workload_group {false};
    std::atomic<bool> _observed_non_orphan_tracker {false};
    std::atomic<bool> _ran_on_expected_thread {false};
    std::atomic<int> _read_call_count {0};
    std::atomic<int64_t> _throttle_wait_ms {0};
    bool _closed = false;
};

class RealPeerCacheService : public PBackendService {
public:
    void fetch_peer_data(google::protobuf::RpcController* controller,
                         const PFetchPeerDataRequest* request, PFetchPeerDataResponse* response,
                         google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        auto* cntl = static_cast<brpc::Controller*>(controller);
        ++rpc_count;
        request_block_count = request->cache_req_size();
        support_attachment = request->has_support_attachment() && request->support_attachment();
        response->mutable_status()->set_status_code(TStatusCode::OK);
        std::thread worker([&]() {
            auto st = doris::test_handle_peer_file_cache_block_request(request, response, cntl);
            if (!st.ok()) {
                response->mutable_status()->clear_error_msgs();
                response->mutable_status()->add_error_msgs(st.to_string());
                response->mutable_status()->set_status_code(TStatusCode::INTERNAL_ERROR);
            }
        });
        worker.join();
    }

    std::atomic<int> rpc_count {0};
    std::atomic<int> request_block_count {0};
    std::atomic<bool> support_attachment {false};
};

class SlowFailingPeerCacheService : public PBackendService {
public:
    explicit SlowFailingPeerCacheService(int delay_ms) : _delay_ms(delay_ms) {}

    void fetch_peer_data(google::protobuf::RpcController* /*controller*/,
                         const PFetchPeerDataRequest* request, PFetchPeerDataResponse* response,
                         google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        ++rpc_count;
        request_block_count = request->cache_req_size();
        started.store(true, std::memory_order_release);
        std::this_thread::sleep_for(std::chrono::milliseconds(_delay_ms));
        response->mutable_status()->set_status_code(TStatusCode::INTERNAL_ERROR);
        finished.store(true, std::memory_order_release);
    }

    std::atomic<int> rpc_count {0};
    std::atomic<int> request_block_count {0};
    std::atomic<bool> started {false};
    std::atomic<bool> finished {false};

private:
    int _delay_ms;
};

class CachedRemoteFileReaderPeerTest : public BlockFileCacheTest {
protected:
    void SetUp() override {
        _old_deploy_mode = config::deploy_mode;
        _old_cloud_unique_id = config::cloud_unique_id;
        _old_enable_cache_read_from_peer = config::enable_cache_read_from_peer;
        _old_enable_debug_points = config::enable_debug_points;
        _old_file_cache_each_block_size = config::file_cache_each_block_size;
        _old_internal_client_cache = ExecEnv::GetInstance()->_internal_client_cache;

        config::deploy_mode = "cloud";
        config::cloud_unique_id.clear();
        config::enable_cache_read_from_peer = true;
        config::enable_debug_points = true;
        config::file_cache_each_block_size = kPeerTestBlockSize;
        DebugPoints::instance()->clear();

        if (ExecEnv::GetInstance()->_internal_client_cache == nullptr) {
            ExecEnv::GetInstance()->_internal_client_cache =
                    new BrpcClientCache<PBackendService_Stub>();
            _owned_internal_client_cache = true;
        }
    }

    void TearDown() override {
        DebugPoints::instance()->clear();
        clear_cached_remote_reader_factory();

        if (_owned_internal_client_cache) {
            delete ExecEnv::GetInstance()->_internal_client_cache;
            ExecEnv::GetInstance()->_internal_client_cache = nullptr;
        } else {
            ExecEnv::GetInstance()->_internal_client_cache = _old_internal_client_cache;
        }

        config::deploy_mode = _old_deploy_mode;
        config::cloud_unique_id = _old_cloud_unique_id;
        config::enable_cache_read_from_peer = _old_enable_cache_read_from_peer;
        config::enable_debug_points = _old_enable_debug_points;
        config::file_cache_each_block_size = _old_file_cache_each_block_size;
    }

private:
    std::string _old_deploy_mode;
    std::string _old_cloud_unique_id;
    bool _old_enable_cache_read_from_peer = false;
    bool _old_enable_debug_points = false;
    int64_t _old_file_cache_each_block_size = 0;
    BrpcClientCache<PBackendService_Stub>* _old_internal_client_cache = nullptr;
    bool _owned_internal_client_cache = false;
};

class PeerFileCacheLazyRestoreTest : public CachedRemoteFileReaderPeerTest,
                                     public testing::WithParamInterface<bool> {};

// The remote file holds lowercase bytes and async-write mock peers serve uppercase bytes, so a
// result shows which source served each byte.
constexpr std::string_view kRemoteContent = "abcdefghijklmnop";
constexpr std::string_view kPeerContent = "ABCDEFGHIJKLMNOP";

// Enable async cache writes for one test. Workers start only when async write is enabled at cache
// initialization, so create the cache while this guard is alive.
class AsyncWriteConfigGuard {
public:
    AsyncWriteConfigGuard()
            : _old_enable_async(config::enable_async_file_cache_write),
              _old_enable_inflight(
                      config::enable_async_file_cache_write_inflight_write_buffer_index),
              _old_enable_direct(config::enable_read_cache_file_directly) {
        config::enable_async_file_cache_write = true;
        config::enable_async_file_cache_write_inflight_write_buffer_index = true;
        config::enable_read_cache_file_directly = false;
    }

    ~AsyncWriteConfigGuard() {
        config::enable_async_file_cache_write = _old_enable_async;
        config::enable_async_file_cache_write_inflight_write_buffer_index = _old_enable_inflight;
        config::enable_read_cache_file_directly = _old_enable_direct;
    }

private:
    bool _old_enable_async;
    bool _old_enable_inflight;
    bool _old_enable_direct;
};

// Wait until accepted writes and their inflight payload entries have both been finalized.
void wait_for_async_writes(BlockFileCache* cache) {
    for (int attempt = 0; attempt < 5000 && (cache->async_write_manager()->pending_count() != 0 ||
                                             cache->inflight_write_buffer_index()->count() != 0);
         ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(cache->async_write_manager()->pending_count(), 0);
    ASSERT_EQ(cache->inflight_write_buffer_index()->count(), 0);
}

// Peer reads on the async write path, with the peer injected through a debug point.
class CachedRemoteFileReaderAsyncPeerTest : public CachedRemoteFileReaderPeerTest {
protected:
    void SetUp() override {
        CachedRemoteFileReaderPeerTest::SetUp();
        _async_config.emplace();
    }

    void TearDown() override {
        if (_server_started) {
            stop_peer_test_server(&_server);
        }
        clear_cached_remote_reader_factory();
        std::error_code ec;
        fs::remove_all(_cache_path, ec);
        fs::remove(_file_path, ec);
        _async_config.reset();
        CachedRemoteFileReaderPeerTest::TearDown();
    }

    // Create the remote file, the cache and an async-write reader whose peer is `service`.
    void start(const std::string& name, google::protobuf::Service* service) {
        _file_path = create_peer_test_file(name + ".dat", kRemoteContent);
        _cache_path = caches_dir / (name + "_cache");
        clear_cached_remote_reader_factory();
        _cache = create_peer_test_cache(_cache_path, kPeerTestBlockSize);
        auto addr = start_peer_test_server(&_server, service);
        _server_started = true;
        DebugPoints::instance()->add_with_params(
                "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
                {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(_file_path.string(), &local_reader).ok());
        FileReaderOptions opts;
        opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
        opts.is_doris_table = true;
        opts.mtime = 1;
        opts.tablet_id = kPeerTestTabletId;
        opts.cache_write_mode = CacheWriteMode::ASYNC_WRITE;
        _reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
    }

    std::string read(size_t offset, size_t size, FileCacheStatistics* stats) {
        std::string buffer(size, '#');
        size_t bytes_read = 0;
        IOContext io_ctx;
        io_ctx.file_cache_stats = stats;
        EXPECT_TRUE(
                _reader->read_at(offset, Slice(buffer.data(), size), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(bytes_read, size);
        return buffer;
    }

    // Delete the on-disk file of the downloaded cache block at `offset`, so reading it hits NOT_FOUND.
    void remove_cached_block_file(size_t offset) {
        ReadStatistics probe_stats;
        CacheContext probe_context;
        probe_context.stats = &probe_stats;
        auto probe_result = _cache->probe(BlockFileCache::hash(_file_path.filename().native()),
                                          offset, kPeerTestBlockSize, probe_context);
        ASSERT_EQ(probe_result.file_blocks.size(), 1);
        ASSERT_NE(probe_result.file_blocks[0], nullptr);
        std::error_code ec;
        ASSERT_TRUE(fs::remove(probe_result.file_blocks[0]->get_cache_file(), ec));
    }

    // Read one downloaded cache block straight from the cache, bypassing the reader.
    std::string read_cached_block(size_t offset) {
        ReadStatistics probe_stats;
        CacheContext probe_context;
        probe_context.stats = &probe_stats;
        auto probe_result = _cache->probe(BlockFileCache::hash(_file_path.filename().native()),
                                          offset, kPeerTestBlockSize, probe_context);
        EXPECT_EQ(probe_result.file_blocks.size(), 1);
        if (probe_result.file_blocks.size() != 1 || probe_result.file_blocks[0] == nullptr ||
            probe_result.file_blocks[0]->state() != FileBlock::State::DOWNLOADED) {
            ADD_FAILURE() << "cache block at " << offset << " is not downloaded";
            return {};
        }
        std::string content(kPeerTestBlockSize, '\0');
        EXPECT_TRUE(
                probe_result.file_blocks[0]->read(Slice(content.data(), content.size()), 0).ok());
        return content;
    }

    // Peer splits every requested block into unevenly sized pieces and returns them interleaved and
    // out of order. Copying into the result places each piece by its file offset, so only the
    // per-block reassembly order decides what is written to the cache; check the blocks directly.
    void expect_sparse_split_reordered_chunks(bool use_attachment) {
        MockPeerCacheService service(std::string(kPeerContent),
                                     {.use_attachment = use_attachment,
                                      .response_pieces = {{11, 1}, {0, 1}, {8, 3}, {1, 3}}});
        start(use_attachment ? "async_peer_sparse_split_attachment"
                             : "async_peer_sparse_split_bytes",
              &service);
        populate_cache_block_with_content(_cache, _file_path, 4, 4, kRemoteContent);

        FileCacheStatistics stats;
        EXPECT_EQ(read(0, 12, &stats), "ABCDefghIJKL");
        EXPECT_EQ(service.request_block_count.load(), 2);
        EXPECT_EQ(stats.bytes_read_from_peer, 8);
        EXPECT_EQ(stats.bytes_read_from_local, 4);
        EXPECT_EQ(stats.bytes_read_from_remote, 0);
        EXPECT_EQ(stats.async_cache_write_submitted, 2);
        wait_for_async_writes(_cache);
        EXPECT_EQ(read_cached_block(0), "ABCD");
        EXPECT_EQ(read_cached_block(8), "IJKL");
    }

    // The same split and reordered response for a span made only of misses.
    void expect_all_miss_split_reordered_chunks(bool use_attachment) {
        MockPeerCacheService service(
                std::string(kPeerContent),
                {.use_attachment = use_attachment,
                 .response_pieces = {{10, 2}, {0, 3}, {6, 2}, {8, 2}, {3, 1}, {4, 2}}});
        start(use_attachment ? "async_peer_split_attachment" : "async_peer_split_bytes", &service);

        FileCacheStatistics stats;
        EXPECT_EQ(read(0, 12, &stats), "ABCDEFGHIJKL");
        EXPECT_EQ(service.request_block_count.load(), 3);
        EXPECT_EQ(stats.bytes_read_from_peer, 12);
        EXPECT_EQ(stats.bytes_read_from_local, 0);
        EXPECT_EQ(stats.bytes_read_from_remote, 0);
        EXPECT_EQ(stats.async_cache_write_submitted, 3);
        wait_for_async_writes(_cache);
        EXPECT_EQ(read_cached_block(0), "ABCD");
        EXPECT_EQ(read_cached_block(4), "EFGH");
        EXPECT_EQ(read_cached_block(8), "IJKL");
    }

    // Snapshot of the async peer span counters; deltas are taken against it.
    struct PeerSpanCounters {
        uint64_t eligible = g_async_peer_eligible_span_count.get_value();
        uint64_t bypass = g_async_peer_bypass_span_count.get_value();

        void expect_delta(uint64_t eligible_delta, uint64_t bypass_delta) const {
            EXPECT_EQ(g_async_peer_eligible_span_count.get_value() - eligible, eligible_delta);
            EXPECT_EQ(g_async_peer_bypass_span_count.get_value() - bypass, bypass_delta);
        }
    };

    // Read every byte through the async path and expect it to come from remote storage.
    void expect_remote_fallback(const MockPeerCacheService& service) {
        FileCacheStatistics stats;
        EXPECT_EQ(read(0, kRemoteContent.size(), &stats), kRemoteContent);
        EXPECT_EQ(service.rpc_count.load(), 1);
        EXPECT_EQ(stats.bytes_read_from_peer, 0);
        EXPECT_EQ(stats.bytes_read_from_remote, kRemoteContent.size());
        EXPECT_EQ(stats.async_cache_write_submitted, 4);
        wait_for_async_writes(_cache);
    }

    BlockFileCache* _cache = nullptr;
    std::shared_ptr<CachedRemoteFileReader> _reader;
    fs::path _file_path;
    fs::path _cache_path;

private:
    brpc::Server _server;
    bool _server_started = false;
    std::optional<AsyncWriteConfigGuard> _async_config;
};

} // namespace

TEST_F(CachedRemoteFileReaderPeerTest, read_at_uses_peer_cache_when_available) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_success.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_success_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 3);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 0);
    EXPECT_EQ(cache_stats.num_peer_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 10);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_peer_dryrun_downloads_cache_without_copying_result) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_dryrun.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_dryrun_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string dryrun_buffer(10, '#');
    size_t dryrun_bytes_read = 0;
    IOContext dryrun_ctx;
    dryrun_ctx.is_dryrun = true;

    ASSERT_TRUE(reader.read_at(1, Slice(dryrun_buffer.data(), dryrun_buffer.size()),
                               &dryrun_bytes_read, &dryrun_ctx)
                        .ok());

    EXPECT_EQ(dryrun_buffer, std::string(10, '#'));
    EXPECT_EQ(dryrun_bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 3);
    EXPECT_TRUE(service.support_attachment.load());

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(cache_stats.num_local_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 10);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_warmup_skips_peer_attempt) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_warmup_skip_peer.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_warmup_skip_peer_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    io_ctx.is_warmup = true;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 0);
    EXPECT_EQ(cache_stats.num_local_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 0);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(cache_stats.num_remote_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 10);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_bypass_peer_skips_peer_attempt) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_bypass_peer.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_bypass_peer_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.tablet_id = kCrossTabletId;
    opts.mtime = 1;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    io_ctx.bypass_peer_read = true;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 0);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(cache_stats.num_remote_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 10);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_fill_request_waits_for_concurrent_download_beyond_block_wait_timeout) {
    const bool old_enable_file_cache = config::enable_file_cache;
    const int64_t old_block_wait_timeout_ms = config::block_cache_wait_timeout_ms;
    const int32_t old_peer_fill_timeout_ms = config::peer_server_cache_fill_timeout_ms;
    const bool old_enable_peer_server_cache_fill = config::enable_peer_server_cache_fill;
    Defer restore_config {[&]() {
        config::enable_file_cache = old_enable_file_cache;
        config::block_cache_wait_timeout_ms = old_block_wait_timeout_ms;
        config::peer_server_cache_fill_timeout_ms = old_peer_fill_timeout_ms;
        config::enable_peer_server_cache_fill = old_enable_peer_server_cache_fill;
    }};
    config::enable_file_cache = true;
    config::block_cache_wait_timeout_ms = 100;
    config::peer_server_cache_fill_timeout_ms = 1500;
    config::enable_peer_server_cache_fill = true;

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_waits_for_downloading.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_peer_waits_for_downloading_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);

    ReadStatistics stats;
    CacheContext context;
    context.stats = &stats;
    auto hash = BlockFileCache::hash(file_path.filename().native());
    auto holder = cache->get_or_set(hash, 0, kPeerTestBlockSize, context);
    auto cached_blocks = fromHolder(holder);
    ASSERT_EQ(cached_blocks.size(), 1);
    ASSERT_EQ(cached_blocks[0]->state(), FileBlock::State::EMPTY);
    ASSERT_EQ(cached_blocks[0]->get_or_set_downloader(), FileBlock::get_caller_id());

    PFetchPeerDataRequest request;
    request.set_type(PFetchPeerDataRequest_Type_PEER_FILE_CACHE_BLOCK);
    request.set_path(file_path.filename().native());
    request.set_file_size(static_cast<int64_t>(content.size()));
    request.set_support_attachment(false);
    request.set_request_cache_fill(true);
    auto* fill_meta = request.mutable_rowset_meta();
    fill_meta->set_resource_id("peer_fill_resource");
    fill_meta->set_tablet_id(kCrossTabletId);
    auto* cache_req = request.add_cache_req();
    cache_req->set_block_offset(0);
    cache_req->set_block_size(kPeerTestBlockSize);

    PFetchPeerDataResponse response;
    brpc::Controller cntl;
    Status request_status = Status::OK();
    std::thread request_thread([&]() {
        request_status =
                doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    ASSERT_TRUE(cached_blocks[0]->append(Slice(content.data(), kPeerTestBlockSize)).ok());
    ASSERT_TRUE(cached_blocks[0]->finalize().ok());

    request_thread.join();

    ASSERT_TRUE(request_status.ok()) << request_status;
    ASSERT_EQ(response.datas_size(), 1);
    EXPECT_EQ(response.datas(0).block_offset(), 0);
    EXPECT_EQ(response.datas(0).data(), content.substr(0, kPeerTestBlockSize));
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_file_cache_reader_fill_request_includes_remote_path_and_resource_id) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_fill_request_fields.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_fill_request_fields_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block(file_path, 0, kPeerTestBlockSize)};

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;
    const std::string resource_id = "peer_fill_resource";

    ASSERT_TRUE(peer_reader
                        .fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx,
                                      /*request_fill=*/true, kCrossTabletId, resource_id)
                        .ok());
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_TRUE(service.request_fill.load());
    EXPECT_EQ(service.get_last_fill_resource_id(), resource_id);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_fill_returns_not_found_when_resource_id_is_unknown_without_tablet_lookup) {
    const bool old_enable_file_cache = config::enable_file_cache;
    const bool old_enable_peer_server_cache_fill = config::enable_peer_server_cache_fill;
    Defer restore_config {[&]() {
        config::enable_file_cache = old_enable_file_cache;
        config::enable_peer_server_cache_fill = old_enable_peer_server_cache_fill;
    }};
    config::enable_file_cache = true;
    config::enable_peer_server_cache_fill = true;

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_fill_unknown_resource.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_peer_fill_unknown_resource_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);

    ReadStatistics stats;
    CacheContext context;
    context.stats = &stats;
    auto hash = BlockFileCache::hash(file_path.filename().native());
    auto holder = cache->get_or_set(hash, 0, kPeerTestBlockSize, context);
    auto cached_blocks = fromHolder(holder);
    ASSERT_EQ(cached_blocks.size(), 1);
    ASSERT_EQ(cached_blocks[0]->state(), FileBlock::State::EMPTY);

    PFetchPeerDataRequest request;
    request.set_type(PFetchPeerDataRequest_Type_PEER_FILE_CACHE_BLOCK);
    request.set_path(file_path.filename().native());
    request.set_file_size(static_cast<int64_t>(content.size()));
    request.set_support_attachment(false);
    request.set_request_cache_fill(true);
    auto* fill_meta = request.mutable_rowset_meta();
    fill_meta->set_resource_id("missing_peer_fill_resource");
    fill_meta->set_tablet_id(kCrossTabletId);
    auto* cache_req = request.add_cache_req();
    cache_req->set_block_offset(0);
    cache_req->set_block_size(kPeerTestBlockSize);

    PFetchPeerDataResponse response;
    brpc::Controller cntl;
    auto st = doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.is<ErrorCode::NOT_FOUND>());
    EXPECT_EQ(response.status().status_code(), TStatusCode::NOT_FOUND);
    ASSERT_GE(response.status().error_msgs_size(), 1);
    EXPECT_NE(response.status().error_msgs(0).find("storage resource not found"),
              std::string::npos);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_handler_allows_cached_block_read) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_cached_block_read.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_cached_block_read_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 0, kPeerTestBlockSize, content);

    auto request =
            create_peer_cache_block_request(file_path, 0, kPeerTestBlockSize, content.size());
    PFetchPeerDataResponse response;
    brpc::Controller cntl;
    const uint64_t get_or_set_before = doris::g_file_cache_get_by_peer_get_or_set_calls.get_value();

    auto st = doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);

    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(response.status().status_code(), TStatusCode::OK);
    ASSERT_EQ(response.datas_size(), 1);
    EXPECT_EQ(response.datas(0).block_offset(), 0);
    EXPECT_EQ(response.datas(0).data(), content.substr(0, kPeerTestBlockSize));
    // A plain peer read is served by the read-only lookup and never reaches get_or_set().
    EXPECT_EQ(doris::g_file_cache_get_by_peer_get_or_set_calls.get_value() - get_or_set_before, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_handler_serves_fragmented_cached_layout) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_fragmented_layout.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_fragmented_layout_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    // A pull-through fill from a client with a smaller cache block size leaves short cells inside
    // one of this cache's blocks. A block-sized plain peer read must still be served.
    populate_cache_block_with_content(cache, file_path, 0, kPeerTestBlockSize / 2, content);
    populate_cache_block_with_content(cache, file_path, kPeerTestBlockSize / 2,
                                      kPeerTestBlockSize / 2, content);

    auto request =
            create_peer_cache_block_request(file_path, 0, kPeerTestBlockSize, content.size());
    PFetchPeerDataResponse response;
    brpc::Controller cntl;

    auto st = doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);

    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(response.status().status_code(), TStatusCode::OK);
    ASSERT_EQ(response.datas_size(), 2);
    EXPECT_EQ(response.datas(0).block_offset(), 0);
    EXPECT_EQ(response.datas(0).data(), content.substr(0, kPeerTestBlockSize / 2));
    EXPECT_EQ(response.datas(1).block_offset(), kPeerTestBlockSize / 2);
    EXPECT_EQ(response.datas(1).data(),
              content.substr(kPeerTestBlockSize / 2, kPeerTestBlockSize / 2));
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_handler_queues_async_lru_touch) {
    const bool old_async_touch = config::enable_file_cache_async_touch_on_get_or_set;
    const int64_t old_update_interval_ms =
            config::file_cache_background_block_lru_update_interval_ms;
    Defer restore_config {[&]() {
        config::enable_file_cache_async_touch_on_get_or_set = old_async_touch;
        config::file_cache_background_block_lru_update_interval_ms = old_update_interval_ms;
    }};
    config::enable_file_cache_async_touch_on_get_or_set = true;
    // Keep the background LRU worker from draining the queue before it is inspected.
    config::file_cache_background_block_lru_update_interval_ms = 60 * 60 * 1000;

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_async_lru_touch.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_async_lru_touch_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 0, kPeerTestBlockSize, content);

    auto request =
            create_peer_cache_block_request(file_path, 0, kPeerTestBlockSize, content.size());
    PFetchPeerDataResponse response;
    brpc::Controller cntl;
    const size_t pending_before = cache->need_update_lru_blocks_size_unsafe();

    auto st = doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);

    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(response.datas_size(), 1);
    // Async touch defers the LRU move, so a served hit must be queued like a get_or_set() hit.
    EXPECT_EQ(cache->need_update_lru_blocks_size_unsafe(), pending_before + 1);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_handler_miss_returns_not_found) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_peer_test_file("cached_remote_reader_peer_miss.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_miss_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    const auto hash = BlockFileCache::hash(file_path.filename().native());

    auto request =
            create_peer_cache_block_request(file_path, 0, kPeerTestBlockSize, content.size());
    PFetchPeerDataResponse response;
    brpc::Controller cntl;
    const uint64_t get_or_set_before = doris::g_file_cache_get_by_peer_get_or_set_calls.get_value();

    auto st = doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);

    ASSERT_TRUE(st.is<ErrorCode::NOT_FOUND>()) << st;
    EXPECT_EQ(response.status().status_code(), TStatusCode::NOT_FOUND);
    ASSERT_GE(response.status().error_msgs_size(), 1);
    EXPECT_NE(response.status().error_msgs(0).find("cache block not fully downloaded"),
              std::string::npos);
    EXPECT_EQ(response.datas_size(), 0);
    EXPECT_EQ(doris::g_file_cache_get_by_peer_get_or_set_calls.get_value() - get_or_set_before, 0);
    EXPECT_FALSE(cache->_files.contains(hash));
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_handler_serves_offset_inside_cached_block) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_offset_inside_block.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_offset_inside_block_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 0, kPeerTestBlockSize, content);

    // A client with a smaller cache block size can request a range that starts inside one of this
    // cache's blocks. The server returns the covering block whole. This checks the server only:
    // the current client rejects a response block outside its requested ranges, as with
    // get_or_set().
    auto request = create_peer_cache_block_request(file_path, kPeerTestBlockSize / 2,
                                                   kPeerTestBlockSize / 2, content.size());
    PFetchPeerDataResponse response;
    brpc::Controller cntl;

    auto st = doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);

    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(response.status().status_code(), TStatusCode::OK);
    ASSERT_EQ(response.datas_size(), 1);
    EXPECT_EQ(response.datas(0).block_offset(), 0);
    EXPECT_EQ(response.datas(0).data(), content.substr(0, kPeerTestBlockSize));
}

TEST_P(PeerFileCacheLazyRestoreTest, RestoreBlocksDuringStartup) {
    const bool has_rowset_meta = GetParam();
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = "peer_lazy_restore.dat";
    const auto hash = BlockFileCache::hash(file_path.filename().native());
    const fs::path cache_path = caches_dir / "peer_lazy_restore_cache";
    clear_cached_remote_reader_factory();
    Defer cleanup_cache {[&]() {
        clear_cached_remote_reader_factory();
        fs::remove_all(cache_path);
    }};
    auto* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    const int64_t tablet_id = has_rowset_meta ? kPeerTestTabletId : 0;
    populate_cache_block_with_content(cache, file_path, kPeerTestBlockSize, kPeerTestBlockSize,
                                      content, tablet_id);
    populate_cache_block_with_content(cache, file_path, 2 * kPeerTestBlockSize, kPeerTestBlockSize,
                                      content, tablet_id);
    // Closing the cache drains metadata writes before the restarted instance opens it.
    clear_cached_remote_reader_factory();

    std::mutex mutex;
    std::condition_variable cv;
    bool background_paused = false;
    bool resume_background = false;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "BlockFileCache::TmpFile1",
            [&](auto&&) {
                std::unique_lock lock(mutex);
                background_paused = true;
                cv.notify_all();
                cv.wait(lock, [&] { return resume_background; });
            },
            &guard);
    Defer resume_and_close {[&]() {
        {
            std::lock_guard lock(mutex);
            resume_background = true;
        }
        cv.notify_all();
        clear_cached_remote_reader_factory();
        sync_point->disable_processing();
    }};
    sync_point->enable_processing();
    ASSERT_TRUE(FileCacheFactory::instance()
                        ->create_file_cache(cache_path.string(),
                                            create_peer_test_settings(kPeerTestBlockSize))
                        .ok());
    cache = FileCacheFactory::instance()->get_by_path(hash);
    {
        std::unique_lock lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(10), [&] { return background_paused; }));
    }
    ASSERT_FALSE(cache->get_async_open_success());
    ASSERT_FALSE(cache->_files.contains(hash));

    auto request = create_peer_cache_block_request(file_path, kPeerTestBlockSize,
                                                   kPeerTestBlockSize, content.size());
    if (has_rowset_meta) {
        request.mutable_rowset_meta()->set_rowset_id(0);
        request.mutable_rowset_meta()->set_tablet_id(kPeerTestTabletId);
    }
    PFetchPeerDataResponse response;
    brpc::Controller cntl;
    const auto st = doris::test_handle_peer_file_cache_block_request(&request, &response, &cntl);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(response.datas_size(), 1);
    EXPECT_EQ(response.datas(0).data(), content.substr(kPeerTestBlockSize, kPeerTestBlockSize));
    // A request for one block must also restore the other persisted offset of this file.
    ASSERT_EQ(cache->_files.at(hash).size(), 2);
    EXPECT_EQ(cache->_files.at(hash).at(2 * kPeerTestBlockSize).file_block->state(),
              FileBlock::State::DOWNLOADED);
}

INSTANTIATE_TEST_SUITE_P(Startup, PeerFileCacheLazyRestoreTest, testing::Bool());

TEST_F(CachedRemoteFileReaderPeerTest, peer_fetch_queue_timeout_rejects_expired_request) {
    const int32_t old_peer_fetch_queue_timeout_ms = config::peer_fetch_queue_timeout_ms;
    Defer restore_config {
            [&]() { config::peer_fetch_queue_timeout_ms = old_peer_fetch_queue_timeout_ms; }};
    config::peer_fetch_queue_timeout_ms = 500;

    PFetchPeerDataResponse response;
    const uint64_t before_queue_timeout =
            doris::g_file_cache_get_by_peer_queue_timeout_num.get_value();

    bool rejected = doris::test_try_reject_if_queue_timed_out(
            std::chrono::steady_clock::now() - std::chrono::seconds(2), &response);

    ASSERT_TRUE(rejected);
    EXPECT_EQ(response.status().status_code(), TStatusCode::TOO_MANY_TASKS);
    EXPECT_EQ(doris::g_file_cache_get_by_peer_queue_timeout_num.get_value() - before_queue_timeout,
              1);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_fetch_queue_timeout_allows_fresh_request) {
    const int32_t old_peer_fetch_queue_timeout_ms = config::peer_fetch_queue_timeout_ms;
    Defer restore_config {
            [&]() { config::peer_fetch_queue_timeout_ms = old_peer_fetch_queue_timeout_ms; }};
    config::peer_fetch_queue_timeout_ms = 500;

    PFetchPeerDataResponse response;
    const uint64_t before_queue_timeout =
            doris::g_file_cache_get_by_peer_queue_timeout_num.get_value();

    bool rejected =
            doris::test_try_reject_if_queue_timed_out(std::chrono::steady_clock::now(), &response);

    ASSERT_FALSE(rejected);
    EXPECT_EQ(response.status().status_code(), TStatusCode::OK);
    EXPECT_EQ(response.status().error_msgs_size(), 0);
    EXPECT_EQ(doris::g_file_cache_get_by_peer_queue_timeout_num.get_value() - before_queue_timeout,
              0);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_reader_clips_tail_block_by_file_size) {
    const std::string content = "abcdefghijklmn";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_tail_clip.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_tail_clip_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);

    ReadStatistics stats;
    CacheContext context;
    context.stats = &stats;
    auto hash = BlockFileCache::hash(file_path.filename().native());
    auto holder = cache->get_or_set(hash, 12, 4, context);
    auto blocks = fromHolder(holder);
    ASSERT_EQ(blocks.size(), 1);
    EXPECT_EQ(blocks[0]->range().left, 12);
    EXPECT_EQ(blocks[0]->range().right, 15);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx).ok());

    ASSERT_EQ(result.chunks.size(), 1);
    EXPECT_EQ(result.bytes_read, 2);
    EXPECT_EQ(result.chunks[0].block_index, 0);
    EXPECT_EQ(result.chunks[0].block_offset, 12);
    std::string payload(2, '#');
    ASSERT_EQ(result.chunks[0].payload.copy_to(payload.data(), payload.size()), payload.size());
    EXPECT_EQ(payload, content.substr(12, 2));
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 1);
    EXPECT_TRUE(service.support_attachment.load());
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_reader_returns_ok_for_empty_blocks) {
    PeerFileCacheReader peer_reader(Path("unused"), true, "127.0.0.1", 0);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(peer_reader.fetch_blocks({}, &result, 0, &io_ctx).ok());
    EXPECT_EQ(result.bytes_read, 0);
    EXPECT_TRUE(result.chunks.empty());
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_reader_rejects_non_doris_table_segments) {
    const std::string content = "abcd";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_not_supported.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_not_supported_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 0, 4)};

    PeerFileCacheReader peer_reader(Path(file_path.string()), false, "127.0.0.1", 0);
    PeerFetchResult result;
    IOContext io_ctx;

    auto st = peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx);
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.msg().find("supports doris table"), std::string::npos);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_file_cache_reader_returns_ok_when_all_blocks_are_clipped_by_file_size) {
    const std::string content = "abcdefghijklmn";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_all_clipped.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_all_clipped_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> clipped_blocks {create_manual_peer_test_block(file_path, 16, 4)};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", 0);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(
            peer_reader.fetch_blocks(to_ranges(clipped_blocks), &result, content.size(), &io_ctx)
                    .ok());

    EXPECT_EQ(result.bytes_read, 0);
    EXPECT_TRUE(result.chunks.empty());
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_reader_ignores_zero_sized_response_blocks) {
    const std::string content = "abcdefghijklmn";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_zero_sized_tail.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_zero_sized_tail_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 12, 4),
                                       create_manual_peer_test_block(file_path, 16, 4)};

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx).ok());

    ASSERT_EQ(result.chunks.size(), 1);
    EXPECT_EQ(result.bytes_read, 2);
    EXPECT_EQ(result.chunks[0].block_index, 0);
    EXPECT_EQ(result.chunks[0].block_offset, 12);
    std::string payload(2, '#');
    ASSERT_EQ(result.chunks[0].payload.copy_to(payload.data(), payload.size()), payload.size());
    EXPECT_EQ(payload, content.substr(12, 2));
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_reader_rejects_negative_block_metadata) {
    const std::string content = "abcdefgh";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_negative_metadata.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_negative_metadata_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 0, 4)};

    MockPeerCacheServiceOptions options;
    options.negative_block_offset = true;
    MockPeerCacheService service(content, options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    auto st = peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx);
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.msg().find("invalid block metadata"), std::string::npos);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_file_cache_reader_rejects_response_out_of_requested_ranges) {
    const std::string content = "abcdefgh";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_out_of_range.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_out_of_range_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 0, 4)};

    MockPeerCacheServiceOptions options;
    options.response_offset_delta = 1;
    MockPeerCacheService service(content, options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    auto st = peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx);
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.msg().find("out of requested ranges"), std::string::npos);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_reader_rejects_duplicate_ranges) {
    const std::string content = "abcdefgh";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_duplicate_range.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_duplicate_range_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 0, 4)};

    MockPeerCacheServiceOptions options;
    options.duplicate_first_block = true;
    MockPeerCacheService service(content, options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    auto st = peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx);
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.msg().find("unexpected block range"), std::string::npos);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_file_cache_reader_propagates_peer_error_status) {
    const std::string content = "abcdefgh";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_error_status.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_error_status_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);
    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 0, 4)};

    MockPeerCacheServiceOptions options;
    options.fail_status = true;
    MockPeerCacheService service(content, options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    auto st = peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx);
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(service.rpc_count.load(), 1);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_file_cache_reader_reads_attachment_payload_from_cloud_internal_service_disk_cache) {
    const bool old_enable_file_cache = config::enable_file_cache;
    Defer restore_file_cache {[&]() { config::enable_file_cache = old_enable_file_cache; }};
    config::enable_file_cache = true;

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_real_peer_attachment_disk.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_real_peer_attachment_disk_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 0, kPeerTestBlockSize, content);
    populate_cache_block_with_content(cache, file_path, 8, kPeerTestBlockSize, content);

    RealPeerCacheService service;
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block(file_path, 0, kPeerTestBlockSize),
            create_manual_peer_test_block(file_path, 8, kPeerTestBlockSize)};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx).ok());

    ASSERT_EQ(result.chunks.size(), 2);
    EXPECT_EQ(result.bytes_read, 8);
    EXPECT_EQ(result.chunks[0].block_index, 0);
    EXPECT_EQ(result.chunks[0].block_offset, 0);
    EXPECT_EQ(result.chunks[1].block_index, 1);
    EXPECT_EQ(result.chunks[1].block_offset, 8);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());

    std::string first(4, '#');
    ASSERT_EQ(result.chunks[0].payload.copy_to(first.data(), first.size()), first.size());
    EXPECT_EQ(first, content.substr(0, 4));

    std::string second(4, '#');
    ASSERT_EQ(result.chunks[1].payload.copy_to(second.data(), second.size()), second.size());
    EXPECT_EQ(second, content.substr(8, 4));
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_file_cache_reader_reads_attachment_payload_from_cloud_internal_service_memory_cache) {
    const bool old_enable_file_cache = config::enable_file_cache;
    Defer restore_file_cache {[&]() { config::enable_file_cache = old_enable_file_cache; }};
    config::enable_file_cache = true;

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_real_peer_attachment_memory.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_real_peer_attachment_memory_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize, "memory");
    populate_cache_block_with_content(cache, file_path, 0, kPeerTestBlockSize, content);
    populate_cache_block_with_content(cache, file_path, 8, kPeerTestBlockSize, content);

    RealPeerCacheService service;
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block(file_path, 0, kPeerTestBlockSize),
            create_manual_peer_test_block(file_path, 8, kPeerTestBlockSize)};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx).ok());

    ASSERT_EQ(result.chunks.size(), 2);
    EXPECT_EQ(result.bytes_read, 8);
    EXPECT_EQ(result.chunks[0].block_index, 0);
    EXPECT_EQ(result.chunks[0].block_offset, 0);
    EXPECT_EQ(result.chunks[1].block_index, 1);
    EXPECT_EQ(result.chunks[1].block_offset, 8);

    std::string first(4, '#');
    ASSERT_EQ(result.chunks[0].payload.copy_to(first.data(), first.size()), first.size());
    EXPECT_EQ(first, content.substr(0, 4));

    std::string second(4, '#');
    ASSERT_EQ(result.chunks[1].payload.copy_to(second.data(), second.size()), second.size());
    EXPECT_EQ(second, content.substr(8, 4));
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_file_cache_reader_accepts_split_attachment_ranges_from_cloud_internal_service) {
    const bool old_enable_file_cache = config::enable_file_cache;
    Defer restore_file_cache {[&]() { config::enable_file_cache = old_enable_file_cache; }};
    config::enable_file_cache = true;

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_real_peer_attachment_split.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_real_peer_attachment_split_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 0, kPeerTestBlockSize, content);
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    RealPeerCacheService service;
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 0, 8)};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx).ok());

    ASSERT_EQ(result.chunks.size(), 2);
    EXPECT_EQ(result.bytes_read, 8);
    EXPECT_EQ(result.chunks[0].block_index, 0);
    EXPECT_EQ(result.chunks[0].block_offset, 0);
    EXPECT_EQ(result.chunks[1].block_index, 0);
    EXPECT_EQ(result.chunks[1].block_offset, 4);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 1);
    EXPECT_TRUE(service.support_attachment.load());

    std::string first(4, '#');
    ASSERT_EQ(result.chunks[0].payload.copy_to(first.data(), first.size()), first.size());
    EXPECT_EQ(first, content.substr(0, 4));

    std::string second(4, '#');
    ASSERT_EQ(result.chunks[1].payload.copy_to(second.data(), second.size()), second.size());
    EXPECT_EQ(second, content.substr(4, 4));
}

TEST_F(CachedRemoteFileReaderPeerTest,
       peer_file_cache_reader_clips_tail_request_before_cloud_internal_service_get_or_set) {
    const bool old_enable_file_cache = config::enable_file_cache;
    Defer restore_file_cache {[&]() { config::enable_file_cache = old_enable_file_cache; }};
    config::enable_file_cache = true;

    const std::string content = "abcdefghijklmn";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_real_peer_tail_clip.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_real_peer_tail_clip_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);

    ReadStatistics stats;
    CacheContext context;
    context.stats = &stats;
    auto hash = BlockFileCache::hash(file_path.filename().native());
    auto holder = cache->get_or_set(hash, 12, 4, context);
    auto cached_blocks = fromHolder(holder);
    ASSERT_EQ(cached_blocks.size(), 1);
    ASSERT_EQ(cached_blocks[0]->state(), FileBlock::State::EMPTY);
    ASSERT_EQ(cached_blocks[0]->get_or_set_downloader(), FileBlock::get_caller_id());
    ASSERT_TRUE(cached_blocks[0]->append(Slice(content.data() + 12, 2)).ok());
    ASSERT_TRUE(cached_blocks[0]->finalize().ok());
    EXPECT_EQ(cached_blocks[0]->range().left, 12);
    EXPECT_EQ(cached_blocks[0]->range().right, 13);

    RealPeerCacheService service;
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    std::vector<FileBlockSPtr> blocks {create_manual_peer_test_block(file_path, 12, 4)};

    PeerFileCacheReader peer_reader(Path(file_path.string()), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    IOContext io_ctx;

    ASSERT_TRUE(peer_reader.fetch_blocks(to_ranges(blocks), &result, content.size(), &io_ctx).ok());

    ASSERT_EQ(result.chunks.size(), 1);
    EXPECT_EQ(result.bytes_read, 2);
    EXPECT_EQ(result.chunks[0].block_index, 0);
    EXPECT_EQ(result.chunks[0].block_offset, 12);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 1);
    EXPECT_TRUE(service.support_attachment.load());

    std::string tail(2, '#');
    ASSERT_EQ(result.chunks[0].payload.copy_to(tail.data(), tail.size()), tail.size());
    EXPECT_EQ(tail, content.substr(12, 2));
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_uses_single_peer_rpc_for_sparse_blocks_pb_payload) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_sparse_pb.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_sparse_pb_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 4);
    EXPECT_EQ(cache_stats.num_peer_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 6);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       read_at_uses_single_peer_rpc_for_sparse_blocks_pb_payload_memory_cache) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_sparse_pb_memory.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_sparse_pb_memory_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize, "memory");
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(12, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(0, 12));
    EXPECT_EQ(bytes_read, 12);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 4);
    EXPECT_EQ(cache_stats.num_peer_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 8);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_accepts_reordered_attachment_response_blocks) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_attachment_reorder.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_attachment_reorder_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheServiceOptions reorder_options;
    reorder_options.use_attachment = true;
    reorder_options.reverse_response_order = true;
    MockPeerCacheService service(content, reorder_options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 4);
    EXPECT_EQ(cache_stats.num_peer_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 6);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       read_at_uses_single_peer_rpc_for_sparse_blocks_attachment_payload_memory_cache) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_peer_test_file(
            "cached_remote_reader_peer_sparse_attachment_memory.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path =
            caches_dir / "cached_remote_reader_peer_sparse_attachment_memory_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize, "memory");
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheServiceOptions attachment_options;
    attachment_options.use_attachment = true;
    MockPeerCacheService service(content, attachment_options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(12, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(0, 12));
    EXPECT_EQ(bytes_read, 12);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 4);
    EXPECT_EQ(cache_stats.num_peer_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 8);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest,
       read_at_uses_single_peer_rpc_for_sparse_blocks_attachment_payload) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_sparse_attachment.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_sparse_attachment_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheServiceOptions attachment_options;
    attachment_options.use_attachment = true;
    MockPeerCacheService service(content, attachment_options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(12, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(0, 12));
    EXPECT_EQ(bytes_read, 12);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 4);
    EXPECT_EQ(cache_stats.num_peer_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 8);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 0);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_falls_back_when_attachment_payload_is_truncated) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_attachment_truncated.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_attachment_truncated_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheServiceOptions attachment_options;
    attachment_options.use_attachment = true;
    attachment_options.truncate_trailing_attachment_bytes = 1;
    MockPeerCacheService service(content, attachment_options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 0);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(cache_stats.num_remote_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 10);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_falls_back_when_attachment_has_trailing_bytes) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_attachment_trailing.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_attachment_trailing_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheServiceOptions attachment_options;
    attachment_options.use_attachment = true;
    attachment_options.append_trailing_attachment = true;
    MockPeerCacheService service(content, attachment_options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 0);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(cache_stats.num_remote_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 10);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_falls_back_when_peer_response_is_incomplete) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_incomplete.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_incomplete_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    BlockFileCache* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 4, kPeerTestBlockSize, content);

    MockPeerCacheServiceOptions incomplete_options;
    incomplete_options.use_attachment = true;
    incomplete_options.drop_last_block = true;
    MockPeerCacheService service(content, incomplete_options);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    DebugPoints::instance()->add_with_params(
            "PeerFileCacheReader::_fetch_from_peer_cache_blocks",
            {{"host", "127.0.0.1"}, {"port", std::to_string(addr.port)}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_TRUE(service.support_attachment.load());
    EXPECT_EQ(cache_stats.num_local_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_local, 0);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(cache_stats.num_remote_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 10);
}

TEST_F(CachedRemoteFileReaderPeerTest, read_at_falls_back_to_remote_when_peer_read_fails) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path =
            create_peer_test_file("cached_remote_reader_peer_fallback.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cached_remote_reader_peer_fallback_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    DebugPoints::instance()->add_with_params("PeerFileCacheReader::_fetch_from_peer_cache_blocks",
                                             {{"host", "127.0.0.1"}, {"port", "1"}});

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kPeerTestTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(cache_stats.num_remote_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 10);
}

} // namespace doris::io

// ============================================================
// Part 2 – Cross-CG winner race tests
// ============================================================
// These tests exercise _execute_winner_race() by populating CloudWarmUpManager
// with cross-CG candidates so that the winner race path is triggered.
//
// Requirements:
//   * ExecEnv must hold a CloudStorageEngine (so to_cloud() works).
//   * ExecEnv must hold a CloudClusterInfo whose compute_group_id differs
//     from the candidates' compute_group_id.
//   * The file path used for CachedRemoteFileReader must be parseable by
//     extract_tablet_id() – format: "...data/{tablet_id}/{rowset}_{seg}.dat"
//   * config::enable_peer_s3_race must be true.

#include "cloud/cloud_cluster_info.h"
#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_warm_up_manager.h"
#include "io/cache/cached_remote_file_reader.h"
#include "util/threadpool.h"

namespace doris::io {
namespace {

constexpr auto kPeerRpcWaitTimeout = std::chrono::seconds(2);

// Create an actual file at a path parseable by extract_tablet_id():
// Format: caches_dir/data/{tablet_id}/{name}
// extract_tablet_id() uses "data/" prefix + 1 slash → version-0 format.
fs::path create_cross_cg_test_file(const std::string& name, std::string_view content) {
    fs::path dir = caches_dir / "data" / std::to_string(kCrossTabletId);
    std::error_code ec;
    fs::create_directories(dir, ec);
    fs::path file_path = dir / name;
    std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
    CHECK(out.is_open()) << file_path;
    out.write(content.data(), static_cast<std::streamsize>(content.size()));
    out.close();
    return file_path;
}

// One-shot cross-thread signal used to order the two legs of the winner race.
struct RaceSignal {
    std::mutex mu;
    std::condition_variable cv;
    bool fired = false;

    void fire() {
        {
            std::lock_guard lock(mu);
            fired = true;
        }
        cv.notify_all();
    }

    bool wait() {
        std::unique_lock lock(mu);
        return cv.wait_for(lock, std::chrono::seconds(5), [this] { return fired; });
    }
};

// ----------------------------------------------------------------
// Fixture: extends base peer fixture and adds CloudStorageEngine +
// CloudClusterInfo in ExecEnv so winner-race path is fully reachable.
// ----------------------------------------------------------------
class CrossCGWinnerRaceTest : public CachedRemoteFileReaderPeerTest {
protected:
    void SetUp() override {
        // Base SetUp (sets deploy_mode=cloud, enable_cache_read_from_peer, etc.)
        CachedRemoteFileReaderPeerTest::SetUp();

        // Save old values.
        _old_enable_peer_s3_race = config::enable_peer_s3_race;
        _old_max_concurrent_peer_races = config::max_concurrent_peer_races;
        _old_cluster_info = ExecEnv::GetInstance()->cluster_info();

        // Enable winner race.
        config::enable_peer_s3_race = true;
        config::max_concurrent_peer_races = 1024;

        // Install CloudStorageEngine into ExecEnv so to_cloud() works.
        // Use set_storage_engine so ExecEnv takes ownership (old value nullptr).
        ExecEnv::GetInstance()->set_storage_engine(
                std::make_unique<CloudStorageEngine>(EngineOptions {}));
        auto& cloud_engine = ExecEnv::GetInstance()->storage_engine().to_cloud();
        cloud_engine.set_cloud_warm_up_manager(std::make_unique<CloudWarmUpManager>(cloud_engine));

        // Install CloudClusterInfo with a self compute_group_id that differs
        // from the cross-CG candidate compute_group_id "cg_remote".
        _cluster_info = std::make_unique<CloudClusterInfo>();
        _cluster_info->set_cloud_compute_group_id("cg_self");
        ExecEnv::GetInstance()->set_cluster_info(_cluster_info.get());

        // Install peer_race_s3_thread_pool so the winner race exercises the real pool path
        // (without this, peer_race_s3_thread_pool() returns null and S3 falls back to inline).
        static_cast<void>(ThreadPoolBuilder("PeerRaceS3ThreadPool")
                                  .set_min_threads(0)
                                  .set_max_threads(4)
                                  .build(&_peer_race_s3_pool));
        ExecEnv::GetInstance()->_peer_race_s3_thread_pool = std::move(_peer_race_s3_pool);
    }

    void TearDown() override {
        SyncPoint::get_instance()->disable_processing();
        // Restore ExecEnv cluster info.
        ExecEnv::GetInstance()->set_cluster_info(_old_cluster_info);

        // Destroy the CloudStorageEngine installed in SetUp.
        ExecEnv::GetInstance()->set_storage_engine(nullptr);

        // Tear down peer_race_s3_thread_pool.
        if (ExecEnv::GetInstance()->_peer_race_s3_thread_pool) {
            ExecEnv::GetInstance()->_peer_race_s3_thread_pool->shutdown();
            ExecEnv::GetInstance()->_peer_race_s3_thread_pool.reset(nullptr);
        }

        // Restore race configs.
        config::enable_peer_s3_race = _old_enable_peer_s3_race;
        config::max_concurrent_peer_races = _old_max_concurrent_peer_races;

        CachedRemoteFileReaderPeerTest::TearDown();
    }

    // Register a cross-CG candidate pointing at brpc addr for kCrossTabletId.
    void register_cross_cg_candidate(const std::string& host, int32_t port) {
        ExecEnv::GetInstance()
                ->storage_engine()
                .to_cloud()
                .cloud_warm_up_manager()
                .record_balanced_tablet(kCrossTabletId, host, port, "cg_remote");
    }

    // Register a same-CG candidate (compute_group_id == "cg_self").
    void register_same_cg_candidate(const std::string& host, int32_t port) {
        ExecEnv::GetInstance()
                ->storage_engine()
                .to_cloud()
                .cloud_warm_up_manager()
                .record_balanced_tablet(kCrossTabletId, host, port, "cg_self");
    }

    // Register a second cross-CG candidate from a different remote CG.
    void register_cross_cg_candidate2(const std::string& host, int32_t port) {
        ExecEnv::GetInstance()
                ->storage_engine()
                .to_cloud()
                .cloud_warm_up_manager()
                .record_balanced_tablet(kCrossTabletId, host, port, "cg_remote2");
    }

    // Make a peer win deterministic: hold the S3 leg until the peer leg has published a successful
    // result. The callbacks own the signal because a background leg may run them after the test.
    void hold_s3_until_peer_succeeds() {
        auto signal = std::make_shared<RaceSignal>();
        auto* sp = SyncPoint::get_instance();
        sp->set_call_back(
                "run_peer_race::peer_succeeded", [signal](auto&&) { signal->fire(); },
                &_peer_signal_guard);
        sp->set_call_back(
                "CachedRemoteFileReader::_execute_winner_race::s3_before_read",
                [signal](auto&&) { EXPECT_TRUE(signal->wait()) << "peer leg did not succeed"; },
                &_s3_wait_guard);
        sp->enable_processing();
    }

    // Make an S3 win deterministic: hold the peer leg between candidates until the S3 leg has
    // published its result.
    void hold_peer_until_s3_published() {
        auto signal = std::make_shared<RaceSignal>();
        auto* sp = SyncPoint::get_instance();
        sp->set_call_back(
                "CachedRemoteFileReader::_execute_winner_race::s3_published",
                [signal](auto&&) { signal->fire(); }, &_s3_signal_guard);
        sp->set_call_back(
                "run_peer_race::between_candidates",
                [signal](auto&&) { EXPECT_TRUE(signal->wait()) << "S3 leg did not finish"; },
                &_peer_wait_guard);
        sp->enable_processing();
    }

    // Inspect the current candidate list for kCrossTabletId.
    std::vector<doris::PeerCandidate> get_candidates() {
        return ExecEnv::GetInstance()
                ->storage_engine()
                .to_cloud()
                .cloud_warm_up_manager()
                .get_peer_candidates(kCrossTabletId);
    }

    // Let the peer win while the S3 task is held at `s3_sync_point`, wait for the S3 task to
    // finish, and report how many S3 reads and queue skips it recorded. With
    // `peer_waits_for_s3_hold`, the peer replies only after S3 reaches the sync point, so the
    // peer cannot win before the S3 task starts.
    void run_peer_win_with_s3_held_at(const std::string& name, const std::string& s3_sync_point,
                                      bool peer_waits_for_s3_hold, uint64_t* s3_reads,
                                      uint64_t* s3_skips) {
        const std::string content = "abcdefghijklmnop";
        const fs::path file_path = create_cross_cg_test_file(name + "_0.dat", content);
        Defer cleanup_file {[&]() {
            std::error_code ec;
            fs::remove(file_path, ec);
        }};

        const fs::path cache_path = caches_dir / (name + "_cache");
        Defer cleanup_cache {[&]() {
            std::error_code ec;
            fs::remove_all(cache_path, ec);
        }};

        clear_cached_remote_reader_factory();
        create_peer_test_cache(cache_path, kPeerTestBlockSize);

        // Submit S3 immediately so only the S3 task itself can observe the peer win.
        const int32_t old_hedge_delay_ms = config::peer_race_hedge_delay_ms;
        Defer restore_hedge_delay {
                [&]() { config::peer_race_hedge_delay_ms = old_hedge_delay_ms; }};
        config::peer_race_hedge_delay_ms = 0;

        std::mutex s3_hold_mutex;
        std::condition_variable s3_hold_cv;
        bool s3_held = false;
        MockPeerCacheService service(content);
        if (peer_waits_for_s3_hold) {
            service.before_response = [&]() {
                std::unique_lock lock(s3_hold_mutex);
                s3_hold_cv.wait_for(lock, kPeerRpcWaitTimeout, [&] { return s3_held; });
            };
        }
        brpc::Server server;
        auto addr = start_peer_test_server(&server, &service);
        Defer stop_server {[&]() { stop_peer_test_server(&server); }};
        register_cross_cg_candidate("127.0.0.1", addr.port);

        const uint64_t peer_wins_before = g_peer_race_peer_win.get_value();
        const uint64_t s3_reads_before = s3_read_counter.get_value();
        const uint64_t s3_skips_before = g_peer_race_s3_skipped_after_queue.get_value();

        auto* sp = SyncPoint::get_instance();
        sp->clear_all_call_backs();
        sp->enable_processing();
        SyncPoint::CallbackGuard s3_hold_guard;
        sp->set_call_back(
                s3_sync_point,
                [&](auto&&) {
                    {
                        std::lock_guard lock(s3_hold_mutex);
                        s3_held = true;
                    }
                    s3_hold_cv.notify_all();
                    // collect_race_result counts the peer win only after winner == 0 is set.
                    const auto deadline = std::chrono::steady_clock::now() + kPeerRpcWaitTimeout;
                    while (g_peer_race_peer_win.get_value() == peer_wins_before &&
                           std::chrono::steady_clock::now() < deadline) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    }
                },
                &s3_hold_guard);
        Defer disable_sp {[&]() {
            sp->disable_processing();
            sp->clear_all_call_backs();
        }};

        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

        FileReaderOptions opts;
        opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
        opts.is_doris_table = true;
        opts.mtime = 1;
        opts.tablet_id = kCrossTabletId;
        auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

        std::string buffer(10, '#');
        size_t bytes_read = 0;
        IOContext io_ctx;
        FileCacheStatistics cache_stats;
        io_ctx.file_cache_stats = &cache_stats;

        ASSERT_TRUE(
                reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(buffer, content.substr(1, 10));
        EXPECT_EQ(bytes_read, 10);
        EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);

        // The losing S3 task outlives read_at(); wait for it before reading its counters.
        ExecEnv::GetInstance()->peer_race_s3_thread_pool()->wait();
        *s3_reads = s3_read_counter.get_value() - s3_reads_before;
        *s3_skips = g_peer_race_s3_skipped_after_queue.get_value() - s3_skips_before;
    }

private:
    bool _old_enable_peer_s3_race = false;
    int32_t _old_max_concurrent_peer_races = 64;
    ClusterInfo* _old_cluster_info = nullptr;

    std::unique_ptr<CloudClusterInfo> _cluster_info;
    std::unique_ptr<ThreadPool> _peer_race_s3_pool;
    SyncPoint::CallbackGuard _peer_signal_guard;
    SyncPoint::CallbackGuard _s3_wait_guard;
    SyncPoint::CallbackGuard _s3_signal_guard;
    SyncPoint::CallbackGuard _peer_wait_guard;
};

// Async-write reads through the default peer/S3 winner race.
class CrossCGAsyncWinnerRaceTest : public CrossCGWinnerRaceTest {
protected:
    void SetUp() override {
        CrossCGWinnerRaceTest::SetUp();
        _async_config.emplace();
    }

    void TearDown() override {
        clear_cached_remote_reader_factory();
        std::error_code ec;
        fs::remove_all(_cache_path, ec);
        fs::remove(_file_path, ec);
        _async_config.reset();
        CrossCGWinnerRaceTest::TearDown();
    }

    // Create the remote file, the cache and an async-write reader for kCrossTabletId.
    void create_reader(const std::string& name) {
        _file_path = create_cross_cg_test_file(name + "_0.dat", kRemoteContent);
        _cache_path = caches_dir / (name + "_cache");
        clear_cached_remote_reader_factory();
        _cache = create_peer_test_cache(_cache_path, kPeerTestBlockSize);

        FileReaderSPtr local_reader;
        ASSERT_TRUE(global_local_filesystem()->open_file(_file_path.string(), &local_reader).ok());
        FileReaderOptions opts;
        opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
        opts.is_doris_table = true;
        opts.mtime = 1;
        opts.tablet_id = kCrossTabletId;
        opts.cache_write_mode = CacheWriteMode::ASYNC_WRITE;
        _reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
    }

    std::string read(size_t offset, size_t size, FileCacheStatistics* stats) {
        std::string buffer(size, '#');
        size_t bytes_read = 0;
        IOContext io_ctx;
        io_ctx.file_cache_stats = stats;
        EXPECT_TRUE(
                _reader->read_at(offset, Slice(buffer.data(), size), &bytes_read, &io_ctx).ok());
        EXPECT_EQ(bytes_read, size);
        return buffer;
    }

    CloudWarmUpManager& warm_up_manager() {
        return ExecEnv::GetInstance()->storage_engine().to_cloud().cloud_warm_up_manager();
    }

    // Wait until the background candidate fetch for kCrossTabletId has run. The fixture has no
    // master FE address, so the fetch only creates the tablet entry and returns; waiting keeps it
    // from reading ExecEnv's cluster info after TearDown restores it.
    void wait_for_candidate_fetch() {
        for (int i = 0; i < 500; ++i) {
            auto info = warm_up_manager().get_tablet_peer_info(kCrossTabletId);
            if (info.has_value() && !info->fetching_from_fe) {
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ADD_FAILURE() << "candidate fetch for tablet " << kCrossTabletId << " did not finish";
    }

    // Snapshot of the async peer span counters; deltas are taken against it.
    struct SpanCounters {
        uint64_t eligible = g_async_peer_eligible_span_count.get_value();
        uint64_t bypass = g_async_peer_bypass_span_count.get_value();
        uint64_t no_candidate = g_async_peer_no_candidate_span_count.get_value();

        void expect_delta(uint64_t eligible_delta, uint64_t bypass_delta,
                          uint64_t no_candidate_delta) const {
            EXPECT_EQ(g_async_peer_eligible_span_count.get_value() - eligible, eligible_delta);
            EXPECT_EQ(g_async_peer_bypass_span_count.get_value() - bypass, bypass_delta);
            EXPECT_EQ(g_async_peer_no_candidate_span_count.get_value() - no_candidate,
                      no_candidate_delta);
        }
    };

    // After an S3 win, the persisted blocks hold remote bytes and serve the next read locally.
    void expect_s3_win_persisted(FileCacheStatistics* stats) {
        EXPECT_EQ(stats->num_peer_race_s3_win, 1);
        EXPECT_EQ(stats->bytes_read_from_peer, 0);
        EXPECT_EQ(stats->async_cache_write_submitted, 3);
        wait_for_async_writes(_cache);

        FileCacheStatistics second_stats;
        EXPECT_EQ(read(1, 10, &second_stats), kRemoteContent.substr(1, 10));
        EXPECT_EQ(second_stats.bytes_read_from_local, 10);
    }

    BlockFileCache* _cache = nullptr;
    std::shared_ptr<CachedRemoteFileReader> _reader;
    fs::path _file_path;
    fs::path _cache_path;

private:
    std::optional<AsyncWriteConfigGuard> _async_config;
};

} // namespace

// ----------------------------------------------------------------
// Test 1: cross-CG peer wins when it has the data (DOWNLOADED block).
//
// hold_s3_until_peer_succeeds() holds the S3 leg before its read_at() call until the peer leg has
// published its result, so the peer always wins regardless of local I/O speed.
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, cross_cg_peer_wins_race) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("peer_wins_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cross_cg_peer_wins_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // Start a mock peer server that serves all blocks successfully.
    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    // Register candidate pointing at the mock peer server.
    register_cross_cg_candidate("127.0.0.1", addr.port);

    hold_s3_until_peer_succeeds();

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    // Peer should have been contacted at least once.
    EXPECT_GE(service.rpc_count.load(), 1);
    // Data came from peer (cross-CG race: peer won).
    EXPECT_GE(cache_stats.num_cross_cg_peer_io_total, 1);
    EXPECT_GE(cache_stats.bytes_read_from_cross_cg_peer, 10u);
    // Race winner=0 means peer data was returned.
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);
}

TEST_F(CrossCGWinnerRaceTest, cross_cg_peer_race_updates_workload_group_remote_scan_metrics) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("peer_wg_remote_scan_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cross_cg_peer_wg_remote_scan_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    auto workload_group = create_peer_test_workload_group(1024);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    register_cross_cg_candidate("127.0.0.1", addr.port);

    hold_s3_until_peer_succeeds();

    FileCacheStatistics cache_stats;
    std::string buffer(10, '#');
    size_t bytes_read = 0;
    Status read_status = Status::OK();
    std::thread read_thread {[&]() {
        auto query_mem_tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                                  "CrossCGWinnerRaceWGPeerRead");
        AttachTask attach_task(
                create_peer_test_resource_context(query_mem_tracker, workload_group));

        FileReaderSPtr local_reader;
        read_status = global_local_filesystem()->open_file(file_path.string(), &local_reader);
        if (!read_status.ok()) {
            return;
        }

        FileReaderOptions opts;
        opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
        opts.is_doris_table = true;
        opts.mtime = 1;
        opts.tablet_id = kCrossTabletId;
        auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

        IOContext io_ctx;
        io_ctx.file_cache_stats = &cache_stats;
        read_status = reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx);
    }};
    read_thread.join();

    ASSERT_TRUE(read_status.ok()) << read_status;

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);
    EXPECT_GE(cache_stats.num_cross_cg_peer_io_total, 1);
    EXPECT_GE(cache_stats.bytes_read_from_cross_cg_peer, 10u);
}

TEST_F(CrossCGWinnerRaceTest, cross_cg_peer_race_respects_workload_group_remote_scan_throttle) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("peer_wg_throttle_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cross_cg_peer_wg_throttle_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    auto workload_group = create_peer_test_workload_group(20);
    auto remote_scan_io_throttle = workload_group->get_remote_scan_io_throttle();
    ASSERT_NE(remote_scan_io_throttle, nullptr);
    // IOThrottle gates reads in two phases:
    //   1. acquire() runs before the read and waits until now > next_io_time.
    //   2. update_next_io_time(bytes) runs after the read and pushes next_io_time forward by
    //      bytes / remote_read_bytes_per_second.
    //
    // Timeline with remote_read_bytes_per_second = 20 B/s:
    //   t0: next_io_time = 0, so a first read would pass acquire() immediately.
    //   t1: seed update_next_io_time(10), which records 10 / 20 s = 0.5 s of throttle debt.
    //       next_io_time becomes about t1 + 500 ms.
    //   t2: this test's peer read starts right after t1, so acquire() waits until next_io_time,
    //       i.e. about 500 ms, before issuing the RPC.
    remote_scan_io_throttle->update_next_io_time(10);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    register_cross_cg_candidate("127.0.0.1", addr.port);

    hold_s3_until_peer_succeeds();

    FileCacheStatistics cache_stats;
    std::string buffer(10, '#');
    size_t bytes_read = 0;
    Status read_status = Status::OK();
    int64_t elapsed_ms = 0;
    std::thread read_thread {[&]() {
        auto query_mem_tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                                  "CrossCGWinnerRaceWGThrottle");
        AttachTask attach_task(
                create_peer_test_resource_context(query_mem_tracker, workload_group));

        FileReaderSPtr local_reader;
        read_status = global_local_filesystem()->open_file(file_path.string(), &local_reader);
        if (!read_status.ok()) {
            return;
        }

        FileReaderOptions opts;
        opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
        opts.is_doris_table = true;
        opts.mtime = 1;
        opts.tablet_id = kCrossTabletId;
        auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

        IOContext io_ctx;
        io_ctx.file_cache_stats = &cache_stats;
        const auto start = std::chrono::steady_clock::now();
        read_status = reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx);
        elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    }};
    read_thread.join();

    ASSERT_TRUE(read_status.ok()) << read_status;
    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);
    EXPECT_GE(service.rpc_count.load(), 1);
    // Timing rationale: 10 bytes / 20 B/s = 500 ms of throttle debt seeded before the read.
    // The peer bthread must wait ~500 ms in IOThrottle::acquire() before issuing the RPC.
    // The S3 sync point blocks until the peer RPC fires, so S3 also finishes after ~500 ms.
    // 400 ms is a conservative lower bound (80% of expected) to tolerate scheduling jitter.
    EXPECT_GE(elapsed_ms, 400);
}

TEST_F(CrossCGWinnerRaceTest,
       cross_cg_s3_inline_fallback_inherits_workload_group_context_when_pool_unavailable) {
    const std::string content = "abcdefghijklmnop";
    const fs::path cache_path = caches_dir / "cross_cg_s3_inline_fallback_wg_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    auto workload_group = create_peer_test_workload_group(20);
    auto remote_scan_io_throttle = workload_group->get_remote_scan_io_throttle();
    ASSERT_NE(remote_scan_io_throttle, nullptr);
    remote_scan_io_throttle->update_next_io_time(10);

    MockPeerCacheServiceOptions fail_opts;
    fail_opts.fail_status = true;
    MockPeerCacheService fail_service(content, fail_opts);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &fail_service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    register_cross_cg_candidate("127.0.0.1", addr.port);

    auto saved_s3_pool = std::move(ExecEnv::GetInstance()->_peer_race_s3_thread_pool);
    Defer restore_s3_pool {[&]() {
        ExecEnv::GetInstance()->_peer_race_s3_thread_pool = std::move(saved_s3_pool);
    }};
    ASSERT_EQ(ExecEnv::GetInstance()->peer_race_s3_thread_pool(), nullptr);

    auto remote_reader = std::make_shared<InspectingRemoteFileReader>(
            content,
            caches_dir / "data" / std::to_string(kCrossTabletId) /
                    "cross_cg_s3_inline_fallback_wg.dat",
            workload_group);

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(remote_reader, opts);

    FileCacheStatistics cache_stats;
    std::string buffer(10, '#');
    size_t bytes_read = 0;
    Status read_status = Status::OK();
    int64_t elapsed_ms = 0;
    std::thread read_thread {[&]() {
        auto query_mem_tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                                  "CrossCGWinnerRaceS3InlineWG");
        AttachTask attach_task(
                create_peer_test_resource_context(query_mem_tracker, workload_group));
        remote_reader->set_expected_thread_id(std::this_thread::get_id());

        IOContext io_ctx;
        io_ctx.file_cache_stats = &cache_stats;
        const auto start = std::chrono::steady_clock::now();
        read_status = reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx);
        elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    }};
    read_thread.join();

    ASSERT_TRUE(read_status.ok()) << read_status;
    EXPECT_TRUE(fail_service.wait_for_rpc_count_at_least(1, kPeerRpcWaitTimeout));

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_GE(fail_service.rpc_count.load(), 1);
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 1);
    EXPECT_EQ(cache_stats.num_cross_cg_peer_io_total, 0);
    EXPECT_EQ(remote_reader->read_call_count(), 1);
    EXPECT_TRUE(remote_reader->observed_expected_workload_group());
    EXPECT_TRUE(remote_reader->observed_non_orphan_tracker());
    EXPECT_TRUE(remote_reader->ran_on_expected_thread());
    EXPECT_GE(remote_reader->throttle_wait_ms(), 400);
    EXPECT_GE(elapsed_ms, 400);
}

// ----------------------------------------------------------------
// Test 2: S3 wins when peer mock returns an error.
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, cross_cg_s3_wins_when_peer_fails) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("s3_wins_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cross_cg_s3_wins_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // Start a mock peer server that always returns INTERNAL_ERROR.
    MockPeerCacheServiceOptions fail_opts;
    fail_opts.fail_status = true;
    MockPeerCacheService fail_service(content, fail_opts);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &fail_service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    // Register the failing cross-CG candidate.
    register_cross_cg_candidate("127.0.0.1", addr.port);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    // Read should still succeed via S3 fallback.
    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    // Peer was contacted but failed.
    EXPECT_GE(fail_service.rpc_count.load(), 1);
    // S3 won the race.
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 1);
    EXPECT_EQ(cache_stats.num_cross_cg_peer_io_total, 0);
}

TEST_F(CrossCGWinnerRaceTest, cross_cg_s3_win_does_not_wait_for_peer_done) {
    const int delay_ms = 1500;
    const int32_t old_hedge_delay_ms = config::peer_race_hedge_delay_ms;
    Defer restore_hedge_delay {[&]() { config::peer_race_hedge_delay_ms = old_hedge_delay_ms; }};
    config::peer_race_hedge_delay_ms = 0;

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("s3_no_wait_peer_done_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cross_cg_s3_no_wait_peer_done_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    SlowFailingPeerCacheService slow_service(delay_ms);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &slow_service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    register_cross_cg_candidate("127.0.0.1", addr.port);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    MonotonicStopWatch sw;
    sw.start();
    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    const int64_t elapsed_ms = sw.elapsed_time() / 1000000;

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 1);
    EXPECT_LT(elapsed_ms, delay_ms / 2);

    for (int i = 0; i < 40 && !slow_service.finished.load(std::memory_order_acquire); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    EXPECT_TRUE(slow_service.started.load(std::memory_order_acquire));
    EXPECT_TRUE(slow_service.finished.load(std::memory_order_acquire));
}

TEST_F(CrossCGWinnerRaceTest, fill_not_found_does_not_retry_same_compute_group_candidates) {
    const int32_t old_hedge_delay_ms = config::peer_race_hedge_delay_ms;
    const std::string old_fill_cg = config::peer_cache_fill_compute_group_id;
    Defer restore_config {[&]() {
        config::peer_race_hedge_delay_ms = old_hedge_delay_ms;
        config::peer_cache_fill_compute_group_id = old_fill_cg;
    }};
    config::peer_race_hedge_delay_ms = 500;
    config::peer_cache_fill_compute_group_id = "cg_fill";

    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("fill_not_found_no_retry_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "fill_not_found_no_retry_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheServiceOptions miss_opts;
    miss_opts.cache_miss_status = true;
    MockPeerCacheService miss_service1(content, miss_opts);
    MockPeerCacheService miss_service2(content, miss_opts);

    brpc::Server server1, server2;
    auto addr1 = start_peer_test_server(&server1, &miss_service1);
    auto addr2 = start_peer_test_server(&server2, &miss_service2);
    Defer stop_servers {[&]() {
        stop_peer_test_server(&server1);
        stop_peer_test_server(&server2);
    }};

    TabletPeerCandidates candidates;
    candidates.candidates = {
            PeerCandidate {
                    .host = "127.0.0.1", .brpc_port = addr1.port, .compute_group_id = "cg_fill"},
            PeerCandidate {
                    .host = "127.0.0.1", .brpc_port = addr2.port, .compute_group_id = "cg_fill"}};
    ExecEnv::GetInstance()
            ->storage_engine()
            .to_cloud()
            .cloud_warm_up_manager()
            .set_tablet_peer_candidates(kCrossTabletId, std::move(candidates));

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    opts.storage_resource_id = "peer_fill_test_resource";
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_TRUE(miss_service1.request_fill.load());
    EXPECT_EQ(miss_service1.rpc_count.load(), 1);
    EXPECT_EQ(miss_service2.rpc_count.load(), 0);
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 1);
}

// ----------------------------------------------------------------
// Test 3: same-CG candidate goes through winner race, peer wins, no cross-CG stats.
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, same_cg_candidate_peer_wins_race_no_cross_cg_stats) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("same_cg_race_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "same_cg_race_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // Start a successful peer server.
    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    // Register a SAME-CG candidate (compute_group_id == "cg_self").
    register_same_cg_candidate("127.0.0.1", addr.port);

    hold_s3_until_peer_succeeds();

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    // Same-CG candidate wins race — peer_race_peer_win counted, but NOT cross-CG.
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);
    EXPECT_EQ(cache_stats.num_cross_cg_peer_io_total, 0)
            << "same-CG peer win must NOT increment cross-CG counter";
    EXPECT_GE(cache_stats.num_peer_io_total, 1);
    EXPECT_GE(cache_stats.bytes_read_from_peer, 10u);
}

// ----------------------------------------------------------------
// Test: mixed same-CG + cross-CG candidates → peer bthread retries through cross-CG miss
// to reach same-CG hit; winner reports same-CG (no cross-CG stats).
// ----------------------------------------------------------------
// Storage order: [cg_remote@portB (cache miss), cg_self@portA (has data)].
// Peer bthread tries cg_remote first → NOT_FOUND → retries cg_self → hit → peer wins.
// After success, last_successful_compute_group_id is set to "cg_self", so subsequent
// reads try cg_self first (affinity).
TEST_F(CrossCGWinnerRaceTest, mixed_candidates_peer_retries_to_same_cg_hit) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("mixed_cg_retry_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "mixed_cg_retry_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // Same-CG server: has the data.
    MockPeerCacheService same_cg_service(content);
    brpc::Server same_cg_server;
    auto same_cg_addr = start_peer_test_server(&same_cg_server, &same_cg_service);
    Defer stop_same {[&]() { stop_peer_test_server(&same_cg_server); }};

    // Cross-CG server: simulates a cache miss (EMPTY block on that BE).
    MockPeerCacheServiceOptions cross_opts;
    cross_opts.cache_miss_status = true;
    MockPeerCacheService cross_cg_service(content, cross_opts);
    brpc::Server cross_cg_server;
    auto cross_cg_addr = start_peer_test_server(&cross_cg_server, &cross_cg_service);
    Defer stop_cross {[&]() { stop_peer_test_server(&cross_cg_server); }};

    // Register same-CG FIRST so it lands at index 1 in storage after cross-CG is pushed to front.
    // storage: [cg_remote@cross_cg_port, cg_self@same_cg_port]
    register_same_cg_candidate("127.0.0.1", same_cg_addr.port);
    register_cross_cg_candidate("127.0.0.1", cross_cg_addr.port);

    auto cands = get_candidates();
    ASSERT_GE(cands.size(), 2u);
    ASSERT_EQ(cands[0].compute_group_id, "cg_remote")
            << "cross-CG candidate must be at index 0 (registered last → inserted at front)";

    hold_s3_until_peer_succeeds();

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    // Peer won the race via same-CG candidate (after retrying past cross-CG miss).
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);
    EXPECT_EQ(cache_stats.num_cross_cg_peer_io_total, 0)
            << "winner was same-CG — cross-CG counter must stay 0";
    EXPECT_GE(cache_stats.num_peer_io_total, 1);
    EXPECT_GE(cache_stats.bytes_read_from_peer, 10u);
    // Cross-CG server was contacted (cache miss), then same-CG server was contacted (hit).
    EXPECT_GE(cross_cg_service.rpc_count.load(), 1)
            << "cross-CG candidate at index 0 should have been tried first";
    EXPECT_GE(same_cg_service.rpc_count.load(), 1)
            << "same-CG candidate should have been tried after cross-CG miss";
}

// ----------------------------------------------------------------
// Test: cross-CG cache miss (NOT_FOUND) rotates candidate, does NOT evict it.
//
// Before fix: server returned INTERNAL_ERROR for EMPTY blocks; client checked
// ENTRY_NOT_FOUND (-7002) which never matched TStatusCode::INTERNAL_ERROR.
// Both eviction and rotate paths were dead. Fix: server returns NOT_FOUND, client
// checks NOT_FOUND → eviction counter stays 0, candidate is rotated to end.
//
// Scenario: two cross-CG candidates.
//   - cg_remote  (at back after insert order) → mock returns NOT_FOUND (cache miss)
//   - cg_remote2 (at front) → mock returns actual data
//   Peer bthread tries cg_remote2 first (hits), reads succeed.
//   Then on the second read_at we expect cg_remote to appear at the back,
//   meaning it was rotated or stayed put (and was NOT evicted).
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, cross_cg_cache_miss_rotates_not_evicts_candidate) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("cache_miss_rotate_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cache_miss_rotate_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // cg_remote mock: returns NOT_FOUND (server-side cache miss).
    MockPeerCacheServiceOptions miss_opts;
    miss_opts.cache_miss_status = true;
    MockPeerCacheService miss_service(content, miss_opts);
    brpc::Server miss_server;
    auto miss_addr = start_peer_test_server(&miss_server, &miss_service);
    Defer stop_miss {[&]() { stop_peer_test_server(&miss_server); }};

    // cg_remote2 mock: returns actual data.
    MockPeerCacheService hit_service(content);
    brpc::Server hit_server;
    auto hit_addr = start_peer_test_server(&hit_server, &hit_service);
    Defer stop_hit {[&]() { stop_peer_test_server(&hit_server); }};

    // Register cg_remote2 first, then cg_remote. record_balanced_tablet inserts at front,
    // so the last registration becomes index 0:
    //   after register_cross_cg_candidate2(hit):  [cg_remote2]
    //   after register_cross_cg_candidate(miss):  [cg_remote, cg_remote2]
    // cg_remote is at index 0 → peer bthread tries it first → NOT_FOUND → rotate → cg_remote2.
    // Note: re-registering the same CG does in-place update (no reorder), so we must register
    // in the correct final order from the start.
    register_cross_cg_candidate2("127.0.0.1", hit_addr.port); // cg_remote2 → index 0
    register_cross_cg_candidate("127.0.0.1", miss_addr.port); // cg_remote  → index 0 (front)
    // storage: [cg_remote, cg_remote2]

    auto candidates_before = get_candidates();
    ASSERT_EQ(candidates_before.size(), 2);
    EXPECT_EQ(candidates_before[0].compute_group_id, "cg_remote");
    EXPECT_EQ(candidates_before[1].compute_group_id, "cg_remote2");

    hold_s3_until_peer_succeeds();

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    // read_at: peer tries cg_remote (front, cache miss NOT_FOUND) → rotates to back,
    // then tries cg_remote2 (now front, data available) → peer wins race.
    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    // miss_service must have been called at least once (cg_remote was tried first).
    EXPECT_GE(miss_service.rpc_count.load(), 1) << "cg_remote mock should have been contacted";

    // Key assertion: cg_remote must still be in the candidate list (NOT evicted).
    auto candidates_after = get_candidates();
    bool miss_cand_found = false;
    for (const auto& c : candidates_after) {
        if (c.compute_group_id == "cg_remote") {
            miss_cand_found = true;
            EXPECT_EQ(c.consecutive_rpc_failures, 0)
                    << "NOT_FOUND (cache miss) must NOT increment consecutive_rpc_failures";
        }
    }
    EXPECT_TRUE(miss_cand_found)
            << "cg_remote candidate must survive after cache miss: rotate, not evict";
}

// ----------------------------------------------------------------
// Test: tablet cooldown — after N consecutive all-miss races, peer is skipped and S3 wins
// directly without peer RPC overhead.
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, cooldown_skips_peer_after_consecutive_all_miss) {
    const std::string content = "abcdefghijklmnopqrstuvwxyz0123456789ABCD";
    const fs::path file_path = create_cross_cg_test_file("cooldown_test_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cooldown_test_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // Mock peer server: always returns cache miss (NOT_FOUND).
    MockPeerCacheServiceOptions miss_opts;
    miss_opts.cache_miss_status = true;
    MockPeerCacheService miss_service(content, miss_opts);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &miss_service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    register_cross_cg_candidate("127.0.0.1", addr.port);

    // Set cooldown threshold to 2 for faster test.
    const int old_threshold = config::peer_all_miss_cooldown_threshold;
    const int64_t old_duration = config::peer_all_miss_cooldown_duration_s;
    const int old_hedge_delay_ms = config::peer_race_hedge_delay_ms;
    config::peer_all_miss_cooldown_threshold = 2;
    config::peer_all_miss_cooldown_duration_s = 600; // long enough to not expire during test
    config::peer_race_hedge_delay_ms = 50;
    Defer restore_config {[old_threshold, old_duration, old_hedge_delay_ms]() {
        config::peer_all_miss_cooldown_threshold = old_threshold;
        config::peer_all_miss_cooldown_duration_s = old_duration;
        config::peer_race_hedge_delay_ms = old_hedge_delay_ms;
    }};

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    // Read uncached ranges so each read forces a fresh peer-vs-S3 decision for the same tablet.
    // The hedge delay gives the peer path a head start, making the all-miss accounting
    // deterministic instead of racing with the local-reader S3 path.
    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 1);
    int rpc_count_after_read1 = miss_service.rpc_count.load();
    EXPECT_GE(rpc_count_after_read1, 1) << "peer was tried in read 1";

    // Read 2: peer miss again → S3 wins. consecutive_all_miss becomes 2 → cooldown triggered.
    cache_stats = {};
    ASSERT_TRUE(
            reader->read_at(13, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(buffer, content.substr(13, 10));
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 1);
    int rpc_count_after_read2 = miss_service.rpc_count.load();
    EXPECT_GE(rpc_count_after_read2, rpc_count_after_read1 + 1) << "peer was tried in read 2";

    // Verify cooldown is active.
    auto& manager = ExecEnv::GetInstance()->storage_engine().to_cloud().cloud_warm_up_manager();
    EXPECT_TRUE(manager.is_peer_cooldown(kCrossTabletId));

    // Read 3: cooldown active → candidates empty → S3 directly, NO peer RPC.
    cache_stats = {};
    ASSERT_TRUE(
            reader->read_at(25, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(buffer, content.substr(25, 10));
    // No race entered — S3 was called directly via the empty-candidates path.
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 0);
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 0);
    // No additional peer RPCs were made during cooldown.
    EXPECT_EQ(miss_service.rpc_count.load(), rpc_count_after_read2)
            << "peer server must NOT be contacted during cooldown";
}

// ----------------------------------------------------------------
// Test: sequential peer read with empty candidates falls back directly to S3.
// (Covers the _execute_sequential_peer_read empty-candidates path.)
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, sequential_peer_read_falls_back_to_s3_on_empty_candidates) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("seq_empty_cands_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "seq_empty_cands_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // Disable race so the sequential path is used.
    const bool old_race = config::enable_peer_s3_race;
    config::enable_peer_s3_race = false;
    Defer restore_race {[old_race]() { config::enable_peer_s3_race = old_race; }};

    // Do NOT register any candidates — get_peer_candidates will return empty.
    // But we still need to avoid the "cold miss" bthread fetch, which calls
    // fetch_candidates_from_fe (unimplemented in test). So set cooldown active.
    auto& manager = ExecEnv::GetInstance()->storage_engine().to_cloud().cloud_warm_up_manager();
    const int old_threshold = config::peer_all_miss_cooldown_threshold;
    config::peer_all_miss_cooldown_threshold = 1;
    Defer restore_threshold {
            [old_threshold]() { config::peer_all_miss_cooldown_threshold = old_threshold; }};
    // Record one all-miss to trigger cooldown.
    manager.record_peer_all_miss(kCrossTabletId);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    // S3 was used (no peer, no race).
    EXPECT_EQ(cache_stats.num_remote_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_remote, 10);
    EXPECT_EQ(cache_stats.num_peer_io_total, 0);
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 0);
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 0);
}

// ----------------------------------------------------------------
// Test: sequential peer read success updates affinity (last_successful_compute_group_id).
// (Covers the _execute_sequential_peer_read success path with affinity tracking.)
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, sequential_peer_read_updates_affinity_on_success) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("seq_affinity_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "seq_affinity_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    // Disable race so the sequential path is used.
    const bool old_race = config::enable_peer_s3_race;
    config::enable_peer_s3_race = false;
    Defer restore_race {[old_race]() { config::enable_peer_s3_race = old_race; }};

    // Start a mock peer server that serves all blocks successfully.
    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    register_cross_cg_candidate("127.0.0.1", addr.port);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    CachedRemoteFileReader reader(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader.read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    EXPECT_EQ(service.rpc_count.load(), 1);

    // Peer read was used (sequential path, not race).
    EXPECT_EQ(cache_stats.num_peer_io_total, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_peer, 10);
    EXPECT_EQ(cache_stats.num_remote_io_total, 0);

    // Verify affinity was updated: the successful candidate's CG should be
    // recorded as last_successful_compute_group_id, placing it at index 0
    // after a fresh get_peer_candidates call.
    auto candidates = get_candidates();
    ASSERT_FALSE(candidates.empty());
    EXPECT_EQ(candidates[0].compute_group_id, "cg_remote");
}

// ----------------------------------------------------------------
// Test: in a race, when S3 wins quickly, the peer bthread stops trying
// further candidates (no unnecessary RPCs after S3 victory).
// (Covers the race->winner check in run_peer_race.)
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, race_peer_stops_when_s3_wins) {
    // Verifies that run_peer_race stops trying further candidates once S3 wins.
    // Strategy: use sync points to guarantee ordering:
    //   1. Peer tries candidate 1 → cache miss
    //   2. Sync point blocks peer between candidates
    //   3. S3 completes (wins the race)
    //   4. Release peer → peer sees S3 won → skips candidate 2
    //   5. Assert: candidate 2 received 0 RPCs
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("peer_stops_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "peer_stops_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheServiceOptions miss_opts;
    miss_opts.cache_miss_status = true;
    MockPeerCacheService miss_service1(content, miss_opts);
    MockPeerCacheService miss_service2(content, miss_opts);

    brpc::Server server1, server2;
    auto addr1 = start_peer_test_server(&server1, &miss_service1);
    auto addr2 = start_peer_test_server(&server2, &miss_service2);
    Defer stop_servers {[&]() {
        stop_peer_test_server(&server1);
        stop_peer_test_server(&server2);
    }};

    // record_balanced_tablet prepends new compute groups, so register candidate 2 first
    // to make candidate 1 the front entry tried by the race.
    register_cross_cg_candidate2("127.0.0.1", addr2.port);
    register_cross_cg_candidate("127.0.0.1", addr1.port);

    auto candidates = get_candidates();
    ASSERT_EQ(candidates.size(), 2);
    EXPECT_EQ(candidates[0].compute_group_id, "cg_remote");
    EXPECT_EQ(candidates[1].compute_group_id, "cg_remote2");

    // After candidate 1 misses, hold the peer leg until the S3 leg has published its result.
    hold_peer_until_s3_published();

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());
    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);

    // S3 won.
    EXPECT_EQ(cache_stats.num_peer_race_s3_win, 1);

    // Candidate 1 was tried (cache miss), candidate 2 was NOT tried (S3 already won).
    EXPECT_EQ(miss_service1.rpc_count.load(), 1) << "candidate 1 should have been tried";
    EXPECT_EQ(miss_service2.rpc_count.load(), 0) << "candidate 2 should be skipped (S3 won)";
}

// ----------------------------------------------------------------
// Test: an S3 task that starts after the peer has won skips its GET.
//
// Holding S3 at s3_task_start models a task that waited in PeerRaceS3ThreadPool while the peer
// won. The task must return before counting or issuing the S3 read.
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, s3_task_skips_read_when_peer_won_while_queued) {
    uint64_t s3_reads = 0;
    uint64_t s3_skips = 0;
    run_peer_win_with_s3_held_at("s3_skip_queued",
                                 "CachedRemoteFileReader::_execute_winner_race::s3_task_start",
                                 /*peer_waits_for_s3_hold=*/false, &s3_reads, &s3_skips);
    EXPECT_EQ(s3_reads, 0);
    EXPECT_EQ(s3_skips, 1);
}

// ----------------------------------------------------------------
// Test: an S3 task that started before the peer won still reads.
//
// s3_before_read is after the queue check. The peer replies only once S3 is held there, so the
// task has passed the check before the peer wins and keeps the read-then-discard behavior.
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, s3_task_reads_when_started_before_peer_won) {
    uint64_t s3_reads = 0;
    uint64_t s3_skips = 0;
    run_peer_win_with_s3_held_at("s3_read_started",
                                 "CachedRemoteFileReader::_execute_winner_race::s3_before_read",
                                 /*peer_waits_for_s3_hold=*/true, &s3_reads, &s3_skips);
    EXPECT_EQ(s3_reads, 1);
    EXPECT_EQ(s3_skips, 0);
}

// ----------------------------------------------------------------
// Test: cross-CG peer wins race and timer metrics are non-zero.
//
// Verifies that peer_io_timer and cross_cg_peer_io_timer are populated
// when peer wins the race — regression test for the bug where both
// timers were always 0 in race mode.
// ----------------------------------------------------------------
TEST_F(CrossCGWinnerRaceTest, cross_cg_peer_wins_race_records_timer_metrics) {
    const std::string content = "abcdefghijklmnop";
    const fs::path file_path = create_cross_cg_test_file("peer_timer_0.dat", content);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};

    const fs::path cache_path = caches_dir / "cross_cg_peer_timer_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};

    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheService service(content);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    register_cross_cg_candidate("127.0.0.1", addr.port);

    hold_s3_until_peer_succeeds();

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());

    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    // Use shared_ptr because _execute_winner_race calls shared_from_this().
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(10, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;

    ASSERT_TRUE(reader->read_at(1, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, content.substr(1, 10));
    EXPECT_EQ(bytes_read, 10);
    // Peer won the race.
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);
    EXPECT_GE(cache_stats.num_cross_cg_peer_io_total, 1);
    // Timer metrics must be non-zero when peer read actually occurred.
    EXPECT_GT(cache_stats.peer_io_timer, 0) << "peer_io_timer should be non-zero after peer win";
    EXPECT_GT(cache_stats.cross_cg_peer_io_timer, 0)
            << "cross_cg_peer_io_timer should be non-zero after cross-CG peer win";
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_connection_failures_open_address_circuit) {
    MockPeerCacheService service("abcd");
    brpc::Server server;
    const auto addr = start_peer_test_server(&server, &service);
    stop_peer_test_server(&server);

    const std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block("peer_connection_failure", 0, kPeerTestBlockSize)};
    const uint64_t rpc_count_before = peer_cache_reader_read_counter.get_value();

    for (int i = 0; i < 4; ++i) {
        PeerFileCacheReader peer_reader(Path("peer_connection_failure"), true, "127.0.0.1",
                                        addr.port);
        PeerFetchResult result;
        const auto st =
                peer_reader.fetch_blocks(to_ranges(blocks), &result, kPeerTestBlockSize, nullptr);
        EXPECT_TRUE(st.is<ErrorCode::THRIFT_RPC_ERROR>()) << st;
    }

    EXPECT_EQ(peer_cache_reader_read_counter.get_value() - rpc_count_before, 3);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_sharded_single_connections_are_reused) {
    const int32_t old_pool_size = config::peer_read_brpc_connection_pool_size;
    Defer restore_pool_size {
            [&]() { config::peer_read_brpc_connection_pool_size = old_pool_size; }};
    config::peer_read_brpc_connection_pool_size = 4;

    MockPeerCacheService service("abcd", {.use_attachment = true});
    brpc::Server server;
    const auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    const std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block("peer_sharded_reuse", 0, kPeerTestBlockSize)};
    for (int i = 0; i < 24; ++i) {
        PeerFileCacheReader peer_reader(Path("peer_sharded_reuse"), true, "127.0.0.1", addr.port);
        PeerFetchResult result;
        const auto st =
                peer_reader.fetch_blocks(to_ranges(blocks), &result, kPeerTestBlockSize, nullptr);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(result.bytes_read, kPeerTestBlockSize);
    }

    EXPECT_EQ(service.rpc_count.load(), 24);
    EXPECT_EQ(service.unique_client_port_count(), 4);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_overcrowded_does_not_open_address_circuit) {
    const int32_t old_threshold = config::cache_peer_read_failure_threshold;
    Defer restore_threshold {[&]() { config::cache_peer_read_failure_threshold = old_threshold; }};
    config::cache_peer_read_failure_threshold = 3;

    // Return EOVERCROWDED (E1011) 5 times (> threshold 3), then succeed on the 6th call.
    MockPeerCacheService service("abcd", {.use_attachment = true, .fail_overcrowded_count = 5});
    brpc::Server server;
    const auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};

    const std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block("peer_overcrowded_cb", 0, kPeerTestBlockSize)};
    for (int i = 0; i < 5; ++i) {
        PeerFileCacheReader peer_reader(Path("peer_overcrowded_cb"), true, "127.0.0.1", addr.port);
        PeerFetchResult result;
        const auto st =
                peer_reader.fetch_blocks(to_ranges(blocks), &result, kPeerTestBlockSize, nullptr);
        EXPECT_TRUE(st.is<ErrorCode::TOO_MANY_TASKS>()) << st;
    }

    // All 5 attempts must reach the peer (circuit never opened), and the 6th must succeed.
    EXPECT_EQ(service.rpc_count.load(), 5);
    PeerFileCacheReader peer_reader(Path("peer_overcrowded_cb"), true, "127.0.0.1", addr.port);
    PeerFetchResult result;
    const auto st =
            peer_reader.fetch_blocks(to_ranges(blocks), &result, kPeerTestBlockSize, nullptr);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(result.bytes_read, kPeerTestBlockSize);
    EXPECT_EQ(service.rpc_count.load(), 6);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_idle_connections_are_evicted_and_released) {
    const int32_t old_pool_size = config::peer_read_brpc_connection_pool_size;
    Defer restore_pool_size {
            [&]() { config::peer_read_brpc_connection_pool_size = old_pool_size; }};
    config::peer_read_brpc_connection_pool_size = 4;

    PeerFileCacheReader::evict_idle_connections(0);
    ASSERT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 0);

    MockPeerCacheService service("abcd", {.use_attachment = true});
    brpc::Server server;
    const auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() {
        PeerFileCacheReader::evict_idle_connections(0);
        stop_peer_test_server(&server);
    }};

    const std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block("peer_idle_evict", 0, kPeerTestBlockSize)};
    auto run_reads = [&](int count) {
        for (int i = 0; i < count; ++i) {
            PeerFileCacheReader peer_reader(Path("peer_idle_evict"), true, "127.0.0.1", addr.port);
            PeerFetchResult result;
            const auto st = peer_reader.fetch_blocks(to_ranges(blocks), &result, kPeerTestBlockSize,
                                                     nullptr);
            ASSERT_TRUE(st.ok()) << st;
            EXPECT_EQ(result.bytes_read, kPeerTestBlockSize);
        }
    };

    run_reads(12);
    EXPECT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 1);
    EXPECT_EQ(service.unique_client_port_count(), 4);

    // A large idle threshold must keep the active pool intact and keep reusing the 4 sockets.
    EXPECT_EQ(PeerFileCacheReader::evict_idle_connections(60000), 0);
    run_reads(8);
    EXPECT_EQ(service.unique_client_port_count(), 4);

    // Once idle exceeds the threshold, eviction drops the pool without requiring another request
    // to the retired address; subsequent requests open fresh connections.
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    EXPECT_EQ(PeerFileCacheReader::evict_idle_connections(1), 1);
    EXPECT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 0);

    run_reads(8);
    EXPECT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 1);
    EXPECT_EQ(service.unique_client_port_count(), 8);
}

TEST_F(CachedRemoteFileReaderPeerTest, peer_dns_rotation_and_lookup_failure_evict_stale_pool) {
    const int32_t old_pool_size = config::peer_read_brpc_connection_pool_size;
    Defer restore_pool_size {
            [&]() { config::peer_read_brpc_connection_pool_size = old_pool_size; }};
    config::peer_read_brpc_connection_pool_size = 2;

    PeerFileCacheReader::evict_idle_connections(0);
    ASSERT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 0);

    // Start two peer servers bound to two loopback IPs on the same port so a single hostname:port
    // can rotate across distinct resolved IP endpoints.
    MockPeerCacheService service1("aaaa", {.use_attachment = true});
    MockPeerCacheService service2("bbbb", {.use_attachment = true});
    brpc::Server server1;
    brpc::Server server2;
    ASSERT_EQ(server1.AddService(&service1, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server2.AddService(&service2, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    brpc::ServerOptions opts;
    opts.num_threads = 1;
    {
        doris::debug::ScopedLSANDisabler lsan_disabler;
        ASSERT_EQ(server1.Start("127.0.0.1:0", &opts), 0);
    }
    if (auto* acceptor = brpc::ServerPrivateAccessor(&server1).acceptor(); acceptor != nullptr) {
        ANNOTATE_LEAKING_OBJECT_PTR(acceptor);
    }
    const int port = server1.listen_address().port;
    const std::string addr2_str = "127.0.0.2:" + std::to_string(port);
    {
        doris::debug::ScopedLSANDisabler lsan_disabler;
        ASSERT_EQ(server2.Start(addr2_str.c_str(), &opts), 0);
    }
    if (auto* acceptor = brpc::ServerPrivateAccessor(&server2).acceptor(); acceptor != nullptr) {
        ANNOTATE_LEAKING_OBJECT_PTR(acceptor);
    }
    Defer stop_servers {[&]() {
        PeerFileCacheReader::evict_idle_connections(0);
        stop_peer_test_server(&server2);
        stop_peer_test_server(&server1);
    }};

    std::string target_ip = "127.0.0.1";
    DNSCache custom_dns([&](const std::string&, std::string& out_ip, bool) {
        out_ip = target_ip;
        return Status::OK();
    });
    DNSCache failing_dns([](const std::string&, std::string&, bool) {
        return Status::InternalError("simulated DNS lookup failure");
    });
    auto* orig_dns = ExecEnv::GetInstance()->_dns_cache;
    ExecEnv::GetInstance()->_dns_cache = &custom_dns;
    Defer restore_dns {[&]() { ExecEnv::GetInstance()->_dns_cache = orig_dns; }};

    const std::string peer_host = "peer-dns-rotate.test";
    const std::vector<FileBlockSPtr> blocks {
            create_manual_peer_test_block("peer_dns_rotate", 0, kPeerTestBlockSize)};
    auto fetch_payload = [&](std::string* out) -> Status {
        PeerFileCacheReader peer_reader(Path("peer_dns_rotate"), true, peer_host, port);
        PeerFetchResult result;
        RETURN_IF_ERROR(
                peer_reader.fetch_blocks(to_ranges(blocks), &result, kPeerTestBlockSize, nullptr));
        EXPECT_EQ(result.chunks.size(), 1);
        out->assign(result.chunks[0].payload.to_string());
        return Status::OK();
    };

    // 1. Resolve to 127.0.0.1 -> populates one pool entry.
    for (int i = 0; i < 4; ++i) {
        std::string data;
        ASSERT_TRUE(fetch_payload(&data).ok());
        EXPECT_EQ(data, "aaaa");
    }
    EXPECT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 1);
    EXPECT_EQ(service1.unique_client_port_count(), 2);

    // 2. Rotate DNS to 127.0.0.2 -> replaces old pool in-place instead of accumulating 2 pools.
    target_ip = "127.0.0.2";
    custom_dns.refresh_async(peer_host);
    custom_dns.refresh_pending_for_test();
    for (int i = 0; i < 4; ++i) {
        std::string data;
        ASSERT_TRUE(fetch_payload(&data).ok());
        EXPECT_EQ(data, "bbbb");
    }
    EXPECT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 1);
    EXPECT_EQ(service2.unique_client_port_count(), 2);

    // 4.2 retains the last good IP on refresh failure. Use a cold resolver to exercise
    // the DNSCache::get error path while the peer pool still holds the previous endpoint.
    ExecEnv::GetInstance()->_dns_cache = &failing_dns;
    std::string ignored;
    EXPECT_FALSE(fetch_payload(&ignored).ok());
    EXPECT_EQ(PeerFileCacheReader::cached_peer_pool_count(), 0);
}

TEST_F(CrossCGWinnerRaceTest, overcrowded_falls_back_to_s3_without_evicting_or_circuit_opening) {
    const auto old_cb_threshold = config::cache_peer_read_failure_threshold;
    const auto old_evict_threshold = config::peer_rpc_failure_eviction_threshold;
    const auto old_cooldown_threshold = config::peer_all_miss_cooldown_threshold;
    const auto old_delay = config::peer_race_hedge_delay_ms;
    Defer restore_config {[&]() {
        config::cache_peer_read_failure_threshold = old_cb_threshold;
        config::peer_rpc_failure_eviction_threshold = old_evict_threshold;
        config::peer_all_miss_cooldown_threshold = old_cooldown_threshold;
        config::peer_race_hedge_delay_ms = old_delay;
    }};
    config::cache_peer_read_failure_threshold = 3;
    config::peer_rpc_failure_eviction_threshold = 3;
    config::peer_all_miss_cooldown_threshold = 5;
    // The hedge wakes on peer completion, including failures. Give the recovery RPC a head start.
    config::peer_race_hedge_delay_ms = 2000;

    constexpr int kOvercrowdedAttempts = 6;
    constexpr size_t kReadSize = 3 * kPeerTestBlockSize;
    const std::string remote_content((kOvercrowdedAttempts + 1) * kReadSize, 'r');
    const std::string peer_content(remote_content.size(), 'p');
    const auto file_path = create_cross_cg_test_file("overcrowded_0.dat", remote_content);
    const auto cache_path = caches_dir / "overcrowded_cache";
    Defer cleanup {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
        fs::remove_all(cache_path, ec);
    }};
    clear_cached_remote_reader_factory();
    create_peer_test_cache(cache_path, kPeerTestBlockSize);

    MockPeerCacheService service(
            peer_content, {.use_attachment = true, .fail_overcrowded_count = kOvercrowdedAttempts});
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};
    register_cross_cg_candidate("127.0.0.1", addr.port);

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer disable_sp {[&]() { sp->disable_processing(); }};

    // Each read covers new blocks on the same tablet. S3 can win before the peer bthread
    // finishes accounting for the failure, so wait for both legs before the next read.
    std::string buffer(kReadSize, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics stats;
    io_ctx.file_cache_stats = &stats;
    for (int i = 0; i < kOvercrowdedAttempts; ++i) {
        auto peer_done = std::make_shared<std::promise<void>>();
        auto done = peer_done->get_future();
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "run_peer_race::peer_failed", [peer_done](auto&&) { peer_done->set_value(); },
                &guard);
        stats = {};
        ASSERT_TRUE(reader->read_at(i * kReadSize, Slice(buffer.data(), buffer.size()), &bytes_read,
                                    &io_ctx)
                            .ok());
        EXPECT_EQ(bytes_read, kReadSize);
        EXPECT_EQ(buffer, remote_content.substr(i * kReadSize, kReadSize));
        EXPECT_EQ(stats.num_peer_race_s3_win, 1);
        ASSERT_EQ(done.wait_for(kPeerRpcWaitTimeout), std::future_status::ready);
    }
    EXPECT_EQ(service.rpc_count.load(), kOvercrowdedAttempts);
    ASSERT_EQ(get_candidates().size(), 1);

    stats = {};
    ASSERT_TRUE(reader->read_at(kOvercrowdedAttempts * kReadSize,
                                Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx)
                        .ok());
    EXPECT_EQ(bytes_read, kReadSize);
    EXPECT_EQ(buffer, peer_content.substr(kOvercrowdedAttempts * kReadSize, kReadSize));
    EXPECT_EQ(service.rpc_count.load(), kOvercrowdedAttempts + 1);
    EXPECT_EQ(stats.num_peer_race_peer_win, 1);
    EXPECT_EQ(stats.bytes_read_from_cross_cg_peer, kReadSize);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_reads_peer_and_persists_iobuf_payload) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    start("async_peer_success", &service);

    const PeerSpanCounters counters;
    FileCacheStatistics stats;
    EXPECT_EQ(read(1, 10, &stats), kPeerContent.substr(1, 10));
    counters.expect_delta(1, 0);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 3);
    EXPECT_EQ(stats.num_peer_io_total, 1);
    EXPECT_EQ(stats.bytes_read_from_peer, 10);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 3);
    EXPECT_GT(stats.async_copy_to_user_timer, 0);
    EXPECT_GT(stats.async_submit_write_timer, 0);
    wait_for_async_writes(_cache);

    // The peer payload was persisted as is: the second read is local and still peer-sourced.
    FileCacheStatistics second_stats;
    EXPECT_EQ(read(1, 10, &second_stats), kPeerContent.substr(1, 10));
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(second_stats.bytes_read_from_local, 10);
    EXPECT_EQ(second_stats.bytes_read_from_peer, 0);
    EXPECT_EQ(second_stats.async_copy_to_user_timer, 0);
    EXPECT_EQ(second_stats.async_submit_write_timer, 0);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, no_write_reads_pending_peer_iobuf) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    start("async_peer_no_write_inflight", &service);

    // Hold writeback before it creates a cache block so the second read must use the IOBuf.
    auto release_write = std::make_shared<RaceSignal>();
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "AsyncCacheWriteManager::_persist_task:before_get_or_set",
            [release_write](auto&&) { EXPECT_TRUE(release_write->wait()); }, &guard);
    sync_point->enable_processing();
    Defer unblock_write {[&]() {
        release_write->fire();
        sync_point->disable_processing();
    }};

    FileCacheStatistics first_stats;
    EXPECT_EQ(read(0, kPeerTestBlockSize, &first_stats), "ABCD");
    ASSERT_EQ(first_stats.bytes_read_from_peer, kPeerTestBlockSize);
    ASSERT_EQ(first_stats.async_cache_write_submitted, 1);

    FileCacheStatistics no_write_stats;
    IOContext no_write_context;
    no_write_context.cache_write_mode_override = CacheWriteMode::NO_WRITE;
    no_write_context.file_cache_stats = &no_write_stats;
    std::string result(2, '\0');
    size_t bytes_read = 0;
    ASSERT_TRUE(
            _reader->read_at(1, Slice(result.data(), result.size()), &bytes_read, &no_write_context)
                    .ok());
    EXPECT_EQ(bytes_read, result.size());
    EXPECT_EQ(result, "BC");
    EXPECT_EQ(no_write_stats.inflight_write_buffer_index_hit, 1);
    EXPECT_EQ(no_write_stats.bytes_read_from_remote, 0);
    EXPECT_EQ(no_write_stats.async_cache_write_submitted, 0);
    EXPECT_EQ(service.rpc_count.load(), 1);

    release_write->fire();
    wait_for_async_writes(_cache);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_peer_handles_reordered_attachment) {
    MockPeerCacheService service(std::string(kPeerContent),
                                 {.use_attachment = true, .reverse_response_order = true});
    start("async_peer_reordered", &service);

    FileCacheStatistics stats;
    EXPECT_EQ(read(0, kPeerContent.size(), &stats), kPeerContent);
    EXPECT_EQ(service.request_block_count.load(), 4);
    EXPECT_EQ(stats.bytes_read_from_peer, kPeerContent.size());
    EXPECT_EQ(stats.async_cache_write_submitted, 4);
    wait_for_async_writes(_cache);

    FileCacheStatistics second_stats;
    EXPECT_EQ(read(0, kPeerContent.size(), &second_stats), kPeerContent);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(second_stats.bytes_read_from_local, kPeerContent.size());
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_sparse_peer_reads_around_cached_block) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    start("async_peer_sparse_cached", &service);
    populate_cache_block_with_content(_cache, _file_path, 4, 4, kRemoteContent);

    // miss-hit-miss: peer serves only the two misses; the cached middle block is read locally.
    const PeerSpanCounters counters;
    const auto hits = _cache->_num_hit_blocks->get_value();
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), "ABCDefghIJKL");
    EXPECT_EQ(_cache->_num_hit_blocks->get_value(), hits + 1);
    counters.expect_delta(1, 0);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_EQ(stats.bytes_read_from_peer, 8);
    EXPECT_EQ(stats.bytes_read_from_local, 4);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 2);
    wait_for_async_writes(_cache);

    FileCacheStatistics second_stats;
    EXPECT_EQ(read(0, 12, &second_stats), "ABCDefghIJKL");
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(second_stats.bytes_read_from_local, 12);

    // A partial disk read still counts the complete cache block.
    const auto hit_bytes = _cache->_total_hit_size_metrics->get_value();
    FileCacheStatistics partial_stats;
    EXPECT_EQ(read(5, 2, &partial_stats), "fg");
    EXPECT_EQ(_cache->_total_hit_size_metrics->get_value(), hit_bytes + kPeerTestBlockSize);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest,
       async_write_sparse_peer_reassembles_split_reordered_attachment) {
    expect_sparse_split_reordered_chunks(true);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest,
       async_write_sparse_peer_reassembles_split_reordered_protobuf_bytes) {
    expect_sparse_split_reordered_chunks(false);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest,
       async_write_peer_reassembles_split_reordered_attachment) {
    expect_all_miss_split_reordered_chunks(true);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest,
       async_write_peer_reassembles_split_reordered_protobuf_bytes) {
    expect_all_miss_split_reordered_chunks(false);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_sparse_peer_failure_copies_only_misses) {
    MockPeerCacheService service(std::string(kPeerContent), {.fail_status = true});
    start("async_peer_sparse_fail", &service);
    populate_cache_block_with_content(_cache, _file_path, 4, 4, kRemoteContent);

    // Peer fails and storage returns the whole span; only the misses are taken from it.
    const PeerSpanCounters counters;
    const auto hits = _cache->_num_hit_blocks->get_value();
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), kRemoteContent.substr(0, 12));
    EXPECT_EQ(_cache->_num_hit_blocks->get_value(), hits + 1);
    counters.expect_delta(1, 0);
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_EQ(stats.bytes_read_from_peer, 0);
    EXPECT_EQ(stats.bytes_read_from_local, 4);
    EXPECT_EQ(stats.bytes_read_from_remote, 8);
    EXPECT_EQ(stats.async_cache_write_submitted, 2);
    wait_for_async_writes(_cache);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_sparse_peer_reads_around_inflight_block) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    start("async_peer_sparse_inflight", &service);

    // Publish an inflight payload for the middle block with bytes no other source has.
    auto* manager = _cache->async_write_manager();
    auto* index = _cache->inflight_write_buffer_index();
    const auto hash = BlockFileCache::hash(_file_path.filename().native());
    AsyncCacheWriteBufferPtr buffer;
    ASSERT_TRUE(manager->allocate_tracked_buffer(kPeerTestBlockSize, &buffer).ok());
    memcpy(buffer->data(), "WXYZ", kPeerTestBlockSize);
    auto entry = std::make_shared<InflightWriteBufferEntry>(buffer, 4, kPeerTestBlockSize,
                                                            MonotonicMicros());
    ASSERT_EQ(index->insert_if_absent(hash, 4, entry), nullptr);
    Defer remove_entry {[&]() { index->remove_if(hash, 4, entry); }};

    const PeerSpanCounters counters;
    const auto hits = _cache->_num_hit_blocks->get_value();
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), "ABCDWXYZIJKL");
    EXPECT_EQ(_cache->_num_hit_blocks->get_value(), hits);
    counters.expect_delta(1, 0);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_EQ(stats.bytes_read_from_peer, 8);
    EXPECT_EQ(stats.bytes_read_from_local, 4);
    EXPECT_EQ(stats.async_cache_write_submitted, 2);
    index->remove_if(hash, 4, entry);
    wait_for_async_writes(_cache);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_middle_block_failure_rereads_span) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    start("async_peer_sparse_middle_not_found", &service);
    populate_cache_block_with_content(_cache, _file_path, 4, 4, kRemoteContent);
    populate_cache_block_with_content(_cache, _file_path, 8, 4, kRemoteContent);
    remove_cached_block_file(8);

    // The second middle block fails. Storage overwrites the first local copy too.
    const PeerSpanCounters counters;
    const auto hits = _cache->_num_hit_blocks->get_value();
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 16, &stats), kRemoteContent);
    EXPECT_EQ(_cache->_num_hit_blocks->get_value(), hits);
    counters.expect_delta(1, 1);
    EXPECT_EQ(service.rpc_count.load(), 0);
    EXPECT_EQ(stats.bytes_read_from_remote, 16);
    EXPECT_EQ(stats.bytes_read_from_local, 0);
    // Self-heal invalidated the write epoch captured before it, so no write is persisted.
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
    EXPECT_EQ(stats.async_cache_write_drop_stale_epoch, 2);
    wait_for_async_writes(_cache);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest,
       async_write_bypasses_peer_for_downloading_middle_block) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    start("async_peer_downloading_middle", &service);

    // Keep the middle cell DOWNLOADING for the whole read; the async path must not wait on it.
    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto holder = _cache->get_or_set(BlockFileCache::hash(_file_path.filename().native()), 4, 4,
                                     cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    ASSERT_EQ(holder.file_blocks.front()->get_or_set_downloader(), FileBlock::get_caller_id());

    const PeerSpanCounters counters;
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), kRemoteContent.substr(0, 12));
    counters.expect_delta(1, 1);
    EXPECT_EQ(service.rpc_count.load(), 0);
    EXPECT_EQ(stats.bytes_read_from_remote, 12);
    EXPECT_EQ(stats.block_wait_success + stats.block_wait_timeout, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 2);
    wait_for_async_writes(_cache);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_whole_range_fallback_bypasses_peer) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    start("async_peer_whole_range_fallback", &service);
    populate_cache_block_with_content(_cache, _file_path, 0, 4, kRemoteContent);
    populate_cache_block_with_content(_cache, _file_path, 8, 4, kRemoteContent);
    remove_cached_block_file(8);

    // A suffix failure forces a full reread, discarding the successful prefix hit.
    const PeerSpanCounters counters;
    const auto hits = _cache->_num_hit_blocks->get_value();
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), kRemoteContent.substr(0, 12));
    EXPECT_EQ(_cache->_num_hit_blocks->get_value(), hits);
    counters.expect_delta(1, 1);
    EXPECT_EQ(service.rpc_count.load(), 0);
    EXPECT_EQ(stats.bytes_read_from_remote, 12);
    EXPECT_EQ(stats.bytes_read_from_local, 0);
    // Self-heal invalidated the write epoch captured before it, so no write is persisted.
    EXPECT_EQ(stats.async_cache_write_submitted, 0);
    wait_for_async_writes(_cache);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_falls_back_to_remote_on_peer_cache_miss) {
    MockPeerCacheService service(std::string(kPeerContent), {.cache_miss_status = true});
    start("async_peer_cache_miss", &service);
    expect_remote_fallback(service);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest, async_write_falls_back_to_remote_on_peer_error) {
    MockPeerCacheService service(std::string(kPeerContent), {.fail_status = true});
    start("async_peer_error", &service);
    expect_remote_fallback(service);
}

TEST_F(CachedRemoteFileReaderAsyncPeerTest,
       async_write_falls_back_to_remote_when_peer_response_incomplete) {
    MockPeerCacheService service(std::string(kPeerContent),
                                 {.use_attachment = true, .drop_last_block = true});
    start("async_peer_incomplete", &service);
    expect_remote_fallback(service);
}

// Sync path: EMPTY/DOWNLOADED/EMPTY requests only the two empty blocks from peer, so the cross-CG
// byte count must not include the downloaded block between them.
TEST_F(CrossCGWinnerRaceTest, sync_peer_wins_counts_only_empty_block_bytes) {
    const fs::path file_path = create_cross_cg_test_file("sync_sparse_peer_0.dat", kRemoteContent);
    Defer cleanup_file {[&]() {
        std::error_code ec;
        fs::remove(file_path, ec);
    }};
    const fs::path cache_path = caches_dir / "sync_sparse_peer_cache";
    Defer cleanup_cache {[&]() {
        std::error_code ec;
        fs::remove_all(cache_path, ec);
    }};
    clear_cached_remote_reader_factory();
    auto* cache = create_peer_test_cache(cache_path, kPeerTestBlockSize);
    populate_cache_block_with_content(cache, file_path, 4, 4, kRemoteContent);

    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};
    register_cross_cg_candidate("127.0.0.1", addr.port);

    hold_s3_until_peer_succeeds();

    FileReaderSPtr local_reader;
    ASSERT_TRUE(global_local_filesystem()->open_file(file_path.string(), &local_reader).ok());
    FileReaderOptions opts;
    opts.cache_type = FileCachePolicy::FILE_BLOCK_CACHE;
    opts.is_doris_table = true;
    opts.mtime = 1;
    opts.tablet_id = kCrossTabletId;
    opts.cache_write_mode = CacheWriteMode::SYNC_WRITE;
    auto reader = std::make_shared<CachedRemoteFileReader>(local_reader, opts);

    std::string buffer(12, '#');
    size_t bytes_read = 0;
    IOContext io_ctx;
    FileCacheStatistics cache_stats;
    io_ctx.file_cache_stats = &cache_stats;
    ASSERT_TRUE(reader->read_at(0, Slice(buffer.data(), buffer.size()), &bytes_read, &io_ctx).ok());

    EXPECT_EQ(buffer, "ABCDefghIJKL");
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_EQ(cache_stats.num_peer_race_peer_win, 1);
    EXPECT_EQ(cache_stats.bytes_read_from_cross_cg_peer, 8);
    EXPECT_EQ(cache_stats.bytes_read_from_same_cg_peer, 0);

    // Release the S3 leg and wait until it drops its reference to the reader, so it never touches
    // the reader, the cache or the sync point after this test tears them down.
    SyncPoint::get_instance()->disable_processing();
    for (int i = 0; i < 500 && reader.use_count() > 1; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(reader.use_count(), 1);
}

TEST_F(CrossCGAsyncWinnerRaceTest, async_race_peer_wins_and_persists_iobuf_payload) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};
    register_cross_cg_candidate("127.0.0.1", addr.port);
    create_reader("async_race_peer_wins");

    hold_s3_until_peer_succeeds();

    FileCacheStatistics stats;
    EXPECT_EQ(read(1, 10, &stats), kPeerContent.substr(1, 10));
    EXPECT_EQ(stats.num_peer_race_peer_win, 1);
    EXPECT_EQ(service.request_block_count.load(), 3);
    EXPECT_EQ(stats.bytes_read_from_peer, 10);
    // All three blocks are misses, so the peer bytes equal the whole span.
    EXPECT_EQ(stats.bytes_read_from_cross_cg_peer, 12);
    EXPECT_EQ(stats.bytes_read_from_remote, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 3);
    wait_for_async_writes(_cache);

    FileCacheStatistics second_stats;
    EXPECT_EQ(read(1, 10, &second_stats), kPeerContent.substr(1, 10));
    EXPECT_EQ(service.rpc_count.load(), 1);
    EXPECT_EQ(second_stats.bytes_read_from_local, 10);
}

TEST_F(CrossCGAsyncWinnerRaceTest, async_race_sparse_peer_wins_around_cached_block) {
    MockPeerCacheService service(std::string(kPeerContent), {.use_attachment = true});
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};
    register_cross_cg_candidate("127.0.0.1", addr.port);
    create_reader("async_race_sparse_peer_wins");
    populate_cache_block_with_content(_cache, _file_path, 4, 4, kRemoteContent);

    hold_s3_until_peer_succeeds();

    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), "ABCDefghIJKL");
    EXPECT_EQ(stats.num_peer_race_peer_win, 1);
    EXPECT_EQ(service.request_block_count.load(), 2);
    EXPECT_EQ(stats.bytes_read_from_peer, 8);
    EXPECT_EQ(stats.bytes_read_from_local, 4);
    // The cross-CG candidate served only the two missing blocks, not the 12-byte span.
    EXPECT_EQ(stats.bytes_read_from_cross_cg_peer, 8);
    EXPECT_EQ(stats.bytes_read_from_same_cg_peer, 0);
    EXPECT_EQ(stats.async_cache_write_submitted, 2);
    wait_for_async_writes(_cache);
}

// Peer is eligible but the tablet has no candidate yet: the span is not read sparsely, so the middle
// block is reread from storage with the rest of the span, and the candidate fetch is still started.
TEST_F(CrossCGAsyncWinnerRaceTest, async_sparse_span_without_candidate_reads_storage_and_fetches) {
    create_reader("async_sparse_no_candidate");
    populate_cache_block_with_content(_cache, _file_path, 4, 4, kRemoteContent);

    const SpanCounters counters;
    const uint64_t fetch_before = g_peer_lazy_fetch_triggered.get_value();
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), kRemoteContent.substr(0, 12));
    counters.expect_delta(/*eligible=*/1, /*bypass=*/0, /*no_candidate=*/1);
    EXPECT_EQ(g_peer_lazy_fetch_triggered.get_value() - fetch_before, 1);
    EXPECT_EQ(stats.num_peer_io_total, 0);
    EXPECT_EQ(stats.bytes_read_from_local, 0);
    EXPECT_EQ(stats.bytes_read_from_remote, 12);
    EXPECT_EQ(stats.async_cache_write_submitted, 2);
    wait_for_async_writes(_cache);
    wait_for_candidate_fetch();
}

// A tablet in peer cooldown counts as having no candidate, and no candidate fetch is started.
TEST_F(CrossCGAsyncWinnerRaceTest, async_sparse_span_in_cooldown_skips_sparse_read) {
    create_reader("async_sparse_cooldown");
    populate_cache_block_with_content(_cache, _file_path, 4, 4, kRemoteContent);
    TabletPeerCandidates cooling;
    cooling.candidates.push_back(
            PeerCandidate {.host = "127.0.0.1", .brpc_port = 1, .compute_group_id = "cg_remote"});
    cooling.cooldown_until_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::system_clock::now().time_since_epoch())
                                        .count() +
                                60000;
    warm_up_manager().set_tablet_peer_candidates(kCrossTabletId, cooling);

    const SpanCounters counters;
    const uint64_t fetch_before = g_peer_lazy_fetch_triggered.get_value();
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), kRemoteContent.substr(0, 12));
    counters.expect_delta(/*eligible=*/1, /*bypass=*/0, /*no_candidate=*/1);
    EXPECT_EQ(g_peer_lazy_fetch_triggered.get_value() - fetch_before, 0);
    EXPECT_EQ(stats.bytes_read_from_local, 0);
    EXPECT_EQ(stats.bytes_read_from_remote, 12);
    wait_for_async_writes(_cache);
}

// No candidate takes precedence over the span shape: a DOWNLOADING middle block without candidates
// counts as no_candidate, not bypass.
TEST_F(CrossCGAsyncWinnerRaceTest, async_downloading_span_without_candidate_counts_no_candidate) {
    create_reader("async_downloading_no_candidate");
    ReadStatistics cache_stats;
    CacheContext cache_context;
    cache_context.stats = &cache_stats;
    auto holder = _cache->get_or_set(BlockFileCache::hash(_file_path.filename().native()), 4, 4,
                                     cache_context);
    ASSERT_EQ(holder.file_blocks.size(), 1);
    ASSERT_EQ(holder.file_blocks.front()->get_or_set_downloader(), FileBlock::get_caller_id());

    const SpanCounters counters;
    FileCacheStatistics stats;
    EXPECT_EQ(read(0, 12, &stats), kRemoteContent.substr(0, 12));
    counters.expect_delta(/*eligible=*/1, /*bypass=*/0, /*no_candidate=*/1);
    EXPECT_EQ(stats.bytes_read_from_remote, 12);
    wait_for_async_writes(_cache);
    wait_for_candidate_fetch();
}

TEST_F(CrossCGAsyncWinnerRaceTest, async_race_s3_wins_when_peer_fails) {
    MockPeerCacheService service(std::string(kPeerContent), {.fail_status = true});
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};
    register_cross_cg_candidate("127.0.0.1", addr.port);
    create_reader("async_race_peer_fails");

    FileCacheStatistics stats;
    EXPECT_EQ(read(1, 10, &stats), kRemoteContent.substr(1, 10));
    EXPECT_GE(service.rpc_count.load(), 1);
    expect_s3_win_persisted(&stats);
}

TEST_F(CrossCGAsyncWinnerRaceTest, async_race_s3_wins_before_slow_peer_returns) {
    const int delay_ms = 1000;
    const int32_t old_hedge_delay_ms = config::peer_race_hedge_delay_ms;
    Defer restore_hedge_delay {[&]() { config::peer_race_hedge_delay_ms = old_hedge_delay_ms; }};
    config::peer_race_hedge_delay_ms = 0;

    SlowFailingPeerCacheService slow_service(delay_ms);
    brpc::Server server;
    auto addr = start_peer_test_server(&server, &slow_service);
    Defer stop_server {[&]() { stop_peer_test_server(&server); }};
    register_cross_cg_candidate("127.0.0.1", addr.port);
    create_reader("async_race_slow_peer");

    // The peer bthread still holds its request ranges after this read returns.
    FileCacheStatistics stats;
    EXPECT_EQ(read(1, 10, &stats), kRemoteContent.substr(1, 10));
    expect_s3_win_persisted(&stats);
    for (int i = 0; i < 40 && !slow_service.finished.load(std::memory_order_acquire); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    EXPECT_TRUE(slow_service.finished.load(std::memory_order_acquire));
    EXPECT_EQ(slow_service.request_block_count.load(), 3);
}

} // namespace doris::io
