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

#include <future>
#include <memory>
#include <string>
#include <utility>

#include "common/config.h"
#include "common/status.h"
#include "exec/pipeline/dependency.h"
#include "load/channel/load_stream_mgr.h"
#include "runtime/arrow_flight_result_block_buffer.h"
#include "runtime/exec_env.h"
#include "runtime/mysql_result_block_buffer.h"
#include "runtime/result_buffer_mgr.h"
#include "service/internal_service.h"
#include "testutil/mock/mock_fragment_manager.h"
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

class FetchDataCancelClosure : public google::protobuf::Closure {
public:
    void Run() override { finished.set_value(); }
    std::promise<void> finished;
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
        if (arrow_flight) {
            auto schema = arrow::schema({arrow::field("value", arrow::int64())});
            buffer = std::make_shared<ArrowFlightResultBlockBuffer>(_id, &_state, schema, 16);
        } else {
            buffer = std::make_shared<MySQLResultBlockBuffer>(_id, &_state, 16);
        }
        const auto status = _mgr.register_buffer(buffer, _state.execution_timeout());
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

// fetch_data runs on the thread of its caller, and a cancel needs one thread.
static void set_smallest_internal_service_pools() {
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

DORIS_TEST_SUITE_CONFIG(InternalServiceFetchDataTest) {
    set_smallest_internal_service_pools();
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

// The FE cancels a query on every BE that runs it.
class InternalServiceCancelResultTest : public InternalServiceFetchDataTest {
protected:
    void SetUp() override {
        InternalServiceFetchDataTest::SetUp();
        _fragment_mgr = std::make_unique<MockFragmentManager>(_query_status, &_exec_env);
        _fragment_mgr->stop();
        _exec_env._fragment_mgr = _fragment_mgr.get();
        _exec_env._result_mgr = &_mgr;
        _buffer = std::dynamic_pointer_cast<MySQLResultBlockBuffer>(create_buffer(false));
        _buffer->set_dependency(_state.fragment_instance_id(),
                                Dependency::create_shared(0, 0, "Result", true));
    }

    void TearDown() override {
        InternalServiceFetchDataTest::TearDown();
        _exec_env._result_mgr = nullptr;
        _exec_env._fragment_mgr = nullptr;
    }

    void add_row() {
        auto rows = std::make_shared<TFetchDataResult>();
        rows->result_batch.rows.emplace_back("value");
        ASSERT_TRUE(_buffer->add_batch(&_state, rows).ok());
    }

    void cancel_query(const Status& reason) {
        PCancelPlanFragmentRequest request;
        request.mutable_finst_id()->set_hi(0);
        request.mutable_finst_id()->set_lo(0);
        request.mutable_query_id()->set_hi(_state.query_id().hi);
        request.mutable_query_id()->set_lo(_state.query_id().lo);
        reason.to_protobuf(request.mutable_cancel_status());
        PCancelPlanFragmentResult result;
        FetchDataCancelClosure done;
        _service->cancel_plan_fragment(nullptr, &request, &result, &done);
        done.finished.get_future().wait();
        EXPECT_EQ(result.status().status_code(), ErrorCode::OK);
        EXPECT_EQ(_query_status.code(), reason.code());
    }

    void expect_original_error() {
        EXPECT_EQ(_done.calls, 1);
        EXPECT_EQ(_result.status().status_code(), ErrorCode::INVALID_ARGUMENT);
        ASSERT_EQ(_result.status().error_msgs_size(), 1);
        EXPECT_NE(_result.status().error_msgs(0).find("original execution failure"),
                  std::string::npos)
                << _result.status().error_msgs(0);
    }

    const Status _failure = Status::InvalidArgument("original execution failure");
    Status _query_status;
    std::unique_ptr<MockFragmentManager> _fragment_mgr;
    std::shared_ptr<MySQLResultBlockBuffer> _buffer;
};

DORIS_TEST_SUITE_CONFIG(InternalServiceCancelResultTest) {
    set_smallest_internal_service_pools();
    config::fragment_mgr_async_work_pool_thread_num_min = 1;
}

// Nobody reads the rows of an aborted query. A fetch that comes later still gets the reason.
TEST_F(InternalServiceCancelResultTest, AbortDropsUnreadRows) {
    ASSERT_NO_FATAL_FAILURE(add_row());
    cancel_query(_failure);
    EXPECT_TRUE(_buffer->_result_batch_queue.empty());
    EXPECT_TRUE(_mgr._buffer_map.empty());
    fetch();
    expect_original_error();
}

TEST_F(InternalServiceCancelResultTest, AbortAnswersAWaitingFetchOnce) {
    fetch();
    EXPECT_EQ(_done.calls, 0);
    cancel_query(_failure);
    expect_original_error();
    // The sink closes after the query has been cancelled.
    bool is_fully_closed = false;
    EXPECT_FALSE(_buffer->close(_state.fragment_instance_id(), _failure, 0, is_fully_closed).ok());
    EXPECT_TRUE(is_fully_closed);
    EXPECT_EQ(_done.calls, 1);
}

// The FE also cancels a query that has produced all the rows it needs.
TEST_F(InternalServiceCancelResultTest, SuccessfulStopKeepsUnreadRows) {
    ASSERT_NO_FATAL_FAILURE(add_row());
    cancel_query(Status::Error<ErrorCode::LIMIT_REACH>("limit reached"));
    cancel_query(Status::Error<ErrorCode::FINISHED>("finished"));
    fetch();
    EXPECT_EQ(_done.calls, 1);
    EXPECT_EQ(_result.status().status_code(), ErrorCode::OK);
    EXPECT_NE(_result.row_batch().find("value"), std::string::npos);
}

} // namespace doris
