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

#include <arrow/type.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/internal_service.pb.h>
#include <google/protobuf/stubs/callback.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>

#include "common/config.h"
#include "common/status.h"
#include "exec/sink/writer/vmysql_result_writer.h"
#include "load/channel/load_stream_mgr.h"
#include "runtime/exec_env.h"
#include "runtime/result_block_buffer.h"
#include "runtime/result_buffer_mgr.h"
#include "service/internal_service.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"

namespace doris {
namespace {

// The FE waits for the reply to fetch_data until the query timeout, and a brpc closure deletes
// itself when it runs. So every RPC has to run its closure exactly once.
class FetchDataCountingClosure : public google::protobuf::Closure {
public:
    void Run() override { ++calls; }
    int calls = 0;
};

} // namespace

class InternalServiceFetchDataTest : public testing::Test {
protected:
    void SetUp() override {
        _previous_mgr = std::exchange(ExecEnv::GetInstance()->_result_mgr, &_mgr);
        _exec_env._load_stream_mgr = std::make_unique<LoadStreamMgr>(1);
        _service = std::make_unique<PInternalService>(&_exec_env);
        _id.hi = 1;
        _id.lo = 2;
    }

    void TearDown() override {
        _exec_env.load_stream_mgr()->set_heavy_work_pool(nullptr);
        _service.reset();
        _exec_env._load_stream_mgr.reset();
        ExecEnv::GetInstance()->_result_mgr = _previous_mgr;
        // Deregisters the metric hook that captures the manager.
        _mgr.stop();
    }

    std::shared_ptr<ResultBlockBufferBase> create_buffer(bool arrow_flight) {
        std::shared_ptr<ResultBlockBufferBase> buffer;
        auto schema = arrow_flight ? arrow::schema({arrow::field("value", arrow::int64())})
                                   : std::shared_ptr<arrow::Schema>();
        const auto status = _mgr.create_sender(_id, 16, &buffer, &_state, arrow_flight, schema);
        EXPECT_TRUE(status.ok()) << status;
        return buffer;
    }

    void fetch() {
        PFetchDataRequest request;
        request.mutable_finst_id()->set_hi(_id.hi);
        request.mutable_finst_id()->set_lo(_id.lo);
        _service->fetch_data(nullptr, &request, &_result, &_done);
    }

    void expect_no_result_reply() {
        EXPECT_EQ(_done.calls, 1);
        EXPECT_EQ(_result.status().status_code(), ErrorCode::INTERNAL_ERROR);
        ASSERT_EQ(_result.status().error_msgs_size(), 1);
        EXPECT_NE(_result.status().error_msgs(0).find("no result for this query"),
                  std::string::npos)
                << _result.status().error_msgs(0);
    }

    MockRuntimeState _state;
    ResultBufferMgr _mgr;
    ResultBufferMgr* _previous_mgr = nullptr;
    ExecEnv _exec_env;
    std::unique_ptr<PInternalService> _service;
    TUniqueId _id;
    PFetchDataResult _result;
    FetchDataCountingClosure _done;
};

// fetch_data runs on the thread of its caller, so the service needs no more than its smallest pools.
DORIS_TEST_SUITE_CONFIG(InternalServiceFetchDataTest) {
    config::brpc_heavy_work_pool_threads = 1;
    config::brpc_heavy_work_pool_max_queue_size = 1;
    config::brpc_light_work_pool_threads = 1;
    config::brpc_light_work_pool_max_queue_size = 1;
    config::brpc_peer_fetch_pool_threads = 1;
    config::brpc_peer_fetch_pool_max_queue_size = 1;
    config::brpc_arrow_flight_work_pool_threads = 1;
    config::brpc_arrow_flight_work_pool_max_queue_size = 1;
    config::brpc_load_light_work_pool_threads = 1;
    config::brpc_load_light_work_pool_max_queue_size = 1;
}

TEST_F(InternalServiceFetchDataTest, UnknownQueryGetsAnError) {
    fetch();
    expect_no_result_reply();
}

// A client that reads its result too slowly: the cleanup has dropped the unread rows.
TEST_F(InternalServiceFetchDataTest, ExpiredResultGetsAnError) {
    auto buffer = std::dynamic_pointer_cast<MySQLResultBlockBuffer>(create_buffer(false));
    auto rows = std::make_shared<TFetchDataResult>();
    rows->result_batch.rows.emplace_back("unread");
    ASSERT_TRUE(buffer->add_batch(&_state, rows).ok());
    ASSERT_TRUE(_mgr.cancel(_id, Status::Cancelled("expired result")));
    fetch();
    expect_no_result_reply();
}

// The rows of an Arrow Flight SQL query are not in the MySQL format.
TEST_F(InternalServiceFetchDataTest, ArrowFlightResultGetsAnError) {
    create_buffer(true);
    fetch();
    expect_no_result_reply();
}

// A failed query keeps its buffer for a while. The buffer answers the RPC with the error of the
// query, and the service must not answer it again.
TEST_F(InternalServiceFetchDataTest, FailedQueryGetsItsErrorOnce) {
    create_buffer(false)->cancel(Status::InvalidArgument("original execution failure"));
    fetch();
    EXPECT_EQ(_done.calls, 1);
    EXPECT_EQ(_result.status().status_code(), ErrorCode::INVALID_ARGUMENT);
    ASSERT_EQ(_result.status().error_msgs_size(), 1);
    EXPECT_NE(_result.status().error_msgs(0).find("original execution failure"), std::string::npos)
            << _result.status().error_msgs(0);
}

// The reply to a fetch that arrives before the rows comes with the rows.
TEST_F(InternalServiceFetchDataTest, WaitingFetchGetsTheRows) {
    auto buffer = std::dynamic_pointer_cast<MySQLResultBlockBuffer>(create_buffer(false));
    fetch();
    EXPECT_EQ(_done.calls, 0);
    auto rows = std::make_shared<TFetchDataResult>();
    rows->result_batch.rows.emplace_back("value");
    ASSERT_TRUE(buffer->add_batch(&_state, rows).ok());
    EXPECT_EQ(_done.calls, 1);
    EXPECT_EQ(_result.status().status_code(), ErrorCode::OK);
    EXPECT_NE(_result.row_batch().find("value"), std::string::npos);
}

} // namespace doris
