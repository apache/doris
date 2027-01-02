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

#include <brpc/controller.h>
#include <gen_cpp/DataSinks_types.h>
#include <google/protobuf/stubs/callback.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "common/config.h"
#include "load/channel/load_stream_mgr.h"
#include "runtime/exec_env.h"
#include "service/internal_service.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/thrift_util.h"
#include "util/uid_util.h"

namespace doris {
namespace {

// Hold every worker so routing and queue rejection can be checked without running
// storage handlers. Discard queued RPCs before releasing the worker at teardown.
class PausedLoadRpcPool {
public:
    explicit PausedLoadRpcPool(FifoThreadPool& pool) : _pool(pool) {
        auto resume = _resume.get_future().share();
        for (size_t i = 0; i < _pool._threads.size(); ++i) {
            auto started = std::make_shared<std::promise<void>>();
            auto ready = started->get_future();
            CHECK(_pool.try_offer([started, resume]() {
                started->set_value();
                resume.wait();
            }));
            ready.wait();
        }
    }

    ~PausedLoadRpcPool() {
        _pool.shutdown();
        _resume.set_value();
        _pool.join();
    }

private:
    FifoThreadPool& _pool;
    std::promise<void> _resume;
};

class LoadRpcCountingClosure : public google::protobuf::Closure {
public:
    void Run() override { ++calls; }
    std::atomic<int> calls {0};
};

} // namespace

class InternalServiceLoadWorkPoolTest : public testing::TestWithParam<int> {
protected:
    void SetUp() override {
        _exec_env._load_stream_mgr = std::make_unique<LoadStreamMgr>(1);
        _service = std::make_unique<PInternalService>(&_exec_env);
    }

    void pause_work_pools() {
        for (auto* pool : {&_service->_heavy_work_pool, &_service->_light_work_pool,
                           &_service->_load_light_work_pool}) {
            _paused_pools.push_back(std::make_unique<PausedLoadRpcPool>(*pool));
        }
    }

    void TearDown() override {
        _paused_pools.clear();
        _exec_env.load_stream_mgr()->clear_heavy_work_pool(&_service->_heavy_work_pool);
        _service.reset();
        _exec_env._load_stream_mgr.reset();
    }

    ExecEnv _exec_env;
    std::unique_ptr<PInternalService> _service;
    std::vector<std::unique_ptr<PausedLoadRpcPool>> _paused_pools;
};

// Keeps the service's pools and queues small. The load light pool gets a size other than the
// others' and the default, to verify that the cancellation pool honors configuration.
DORIS_TEST_SUITE_CONFIG(InternalServiceLoadWorkPoolTest) {
    config::brpc_heavy_work_pool_threads = 1;
    config::brpc_heavy_work_pool_max_queue_size = 1;
    config::brpc_light_work_pool_threads = 1;
    config::brpc_light_work_pool_max_queue_size = 1;
    config::brpc_peer_fetch_pool_threads = 1;
    config::brpc_peer_fetch_pool_max_queue_size = 1;
    config::brpc_arrow_flight_work_pool_threads = 1;
    config::brpc_arrow_flight_work_pool_max_queue_size = 1;
    config::brpc_load_light_work_pool_threads = 3;
    config::brpc_load_light_work_pool_max_queue_size = 1;
}

TEST_F(InternalServiceLoadWorkPoolTest, CancelBypassesFullHeavyPool) {
    pause_work_pools();
    EXPECT_EQ(_service->_load_light_work_pool.get_active_threads(), 3);
    ASSERT_TRUE(_service->_heavy_work_pool.try_offer([] {}));

    PTabletWriterCancelRequest request;
    PTabletWriterCancelResult response;
    LoadRpcCountingClosure done;
    _service->tablet_writer_cancel(nullptr, &request, &response, &done);
    EXPECT_EQ(done.calls.load(), 0);
    EXPECT_EQ(_service->_load_light_work_pool.get_queue_size(), 1);
    EXPECT_EQ(_service->_light_work_pool.get_queue_size(), 0);

    // Cancel's protobuf response is empty; queue rejection must still run the closure once.
    _service->tablet_writer_cancel(nullptr, &request, &response, &done);
    EXPECT_EQ(done.calls.load(), 1);
}

TEST_P(InternalServiceLoadWorkPoolTest, OpenAndAddBlockKeepUsingHeavyPool) {
    pause_work_pools();
    ASSERT_TRUE(_service->_load_light_work_pool.try_offer([] {}));

    PTabletWriterOpenRequest open_request;
    PTabletWriterOpenResult open_response;
    POpenLoadStreamRequest stream_request;
    POpenLoadStreamResponse stream_response;
    PTabletWriterAddBlockRequest block_request;
    PTabletWriterAddBlockResult block_response;
    LoadRpcCountingClosure done;
    auto submit = [&]() {
        switch (GetParam()) {
        case 0:
            _service->tablet_writer_open(nullptr, &open_request, &open_response, &done);
            break;
        case 1:
            _service->open_load_stream(nullptr, &stream_request, &stream_response, &done);
            break;
        case 2:
            _service->tablet_writer_add_block(nullptr, &block_request, &block_response, &done);
            break;
        }
    };

    submit();
    EXPECT_EQ(done.calls.load(), 0);
    EXPECT_EQ(_service->_heavy_work_pool.get_queue_size(), 1);
    EXPECT_EQ(_service->_light_work_pool.get_queue_size(), 0);

    submit();
    EXPECT_EQ(done.calls.load(), 1);
    const auto& status = GetParam() == 0   ? open_response.status()
                         : GetParam() == 1 ? stream_response.status()
                                           : block_response.status();
    EXPECT_EQ(status.status_code(), TStatusCode::CANCELLED);
    ASSERT_EQ(status.error_msgs_size(), 1);
    EXPECT_NE(status.error_msgs(0).find("brpc_heavy"), std::string::npos);
}

INSTANTIATE_TEST_SUITE_P(HeavyLoadRequests, InternalServiceLoadWorkPoolTest,
                         testing::Values(0, 1, 2));

TEST_F(InternalServiceLoadWorkPoolTest, StreamingCloseKeepsUsingHeavyPool) {
    EXPECT_EQ(_exec_env.load_stream_mgr()->_heavy_work_pool, &_service->_heavy_work_pool);
    EXPECT_NE(_exec_env.load_stream_mgr()->_heavy_work_pool, &_service->_load_light_work_pool);
}

TEST_F(InternalServiceLoadWorkPoolTest, OpenLoadStreamFailsControllerWhenClosing) {
    auto* mgr = _exec_env.load_stream_mgr();
    UniqueId closing_id(42, 7);
    {
        std::lock_guard<std::mutex> lock(mgr->_lock);
        mgr->_closing_loads.insert(closing_id);
    }
    struct ClosingGuard {
        LoadStreamMgr* mgr;
        UniqueId id;
        ~ClosingGuard() {
            std::lock_guard<std::mutex> lock(mgr->_lock);
            mgr->_closing_loads.erase(id);
            mgr->_closing_cv.notify_all();
        }
    } closing_guard {mgr, closing_id};

    POpenLoadStreamRequest request;
    request.mutable_load_id()->set_hi(closing_id.hi);
    request.mutable_load_id()->set_lo(closing_id.lo);
    request.set_src_id(0);
    request.set_total_streams(1);

    POpenLoadStreamResponse response;
    brpc::Controller cntl;
    std::promise<void> completed;
    auto done = completed.get_future();
    _service->open_load_stream(
            &cntl, &request, &response,
            google::protobuf::NewCallback(&completed, &std::promise<void>::set_value));
    ASSERT_EQ(done.wait_for(std::chrono::seconds(10)), std::future_status::ready);

    EXPECT_TRUE(cntl.Failed());
    EXPECT_NE(cntl.ErrorText().find("is closing"), std::string::npos) << cntl.ErrorText();
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(response.status().status_code(), TStatusCode::INTERNAL_ERROR);
    ASSERT_GE(response.status().error_msgs_size(), 1);
    EXPECT_NE(response.status().error_msgs(0).find("is closing"), std::string::npos);
}

TEST_F(InternalServiceLoadWorkPoolTest, RejectsLegacyLocalOutfileMarker) {
    test::ScopedTempDirectory directory("outfile-marker");
    TResultFileSinkOptions options;
    options.__set_file_path(directory.path().string() + "/");
    options.__set_file_format(TFileFormatType::FORMAT_CSV_PLAIN);
    options.__set_success_file_name("_SUCCESS");
    TResultFileSink sink;
    sink.__set_file_options(options);
    sink.__set_storage_backend_type(TStorageBackendType::LOCAL);

    ThriftSerializer serializer(false, 128);
    POutfileWriteSuccessRequest request;
    ASSERT_TRUE(serializer.serialize(&sink, request.mutable_result_file_sink()).ok());
    POutfileWriteSuccessResult response;
    std::promise<void> completed;
    auto done = completed.get_future();
    _service->outfile_write_success(
            nullptr, &request, &response,
            google::protobuf::NewCallback(&completed, &std::promise<void>::set_value));
    done.get();

    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(response.status().status_code(), TStatusCode::NOT_IMPLEMENTED_ERROR);
    EXPECT_TRUE(std::filesystem::is_empty(directory.path()));
}

} // namespace doris
