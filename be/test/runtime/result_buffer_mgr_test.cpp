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

#include "runtime/result_buffer_mgr.h"

#include <arrow/type.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gtest/gtest.h>

#include <ctime>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "runtime/arrow_flight_result_block_buffer.h"
#include "runtime/mysql_result_block_buffer.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

class ResultBufferMgrTest : public testing::Test {
protected:
    // Deregisters the metric hook that captures the manager.
    void TearDown() override { _mgr.stop(); }

    static TUniqueId id(int64_t lo) {
        TUniqueId id;
        id.hi = 100;
        id.lo = lo;
        return id;
    }

    std::shared_ptr<MySQLResultBlockBuffer> register_mysql_buffer(const TUniqueId& buffer_id,
                                                                  const TUniqueId& query_id) {
        _state._query_id = query_id;
        auto buffer = std::make_shared<MySQLResultBlockBuffer>(buffer_id, &_state, 1024);
        const auto status = _mgr.register_buffer(buffer, 100);
        EXPECT_TRUE(status.ok()) << status;
        return buffer;
    }

    void add_row(MySQLResultBlockBuffer& buffer) {
        auto rows = std::make_shared<TFetchDataResult>();
        rows->result_batch.rows.emplace_back("unread");
        const auto status = buffer.add_batch(&_state, rows);
        ASSERT_TRUE(status.ok()) << status;
    }

    Status find_status(const TUniqueId& buffer_id) {
        std::shared_ptr<MySQLResultBlockBuffer> buffer;
        return _mgr.find_buffer(buffer_id, buffer);
    }

    // The rows are gone, and a client that asks for them is told why.
    void expect_cancelled(const MySQLResultBlockBuffer& buffer, const Status& reason) {
        EXPECT_TRUE(buffer._result_batch_queue.empty());
        const auto status = find_status(buffer.buffer_id());
        EXPECT_EQ(status.code(), reason.code());
        EXPECT_EQ(status.msg(), reason.msg());
    }

    MockRuntimeState _state;
    ResultBufferMgr _mgr;
};

TEST_F(ResultBufferMgrTest, find_registered_buffer) {
    const auto registered = register_mysql_buffer(id(10), id(1));
    std::shared_ptr<MySQLResultBlockBuffer> buffer;
    EXPECT_TRUE(_mgr.find_buffer(id(10), buffer).ok());
    EXPECT_EQ(buffer, registered);
    // The rows of this buffer are not in the Arrow format.
    std::shared_ptr<ArrowFlightResultBlockBuffer> arrow_buffer;
    EXPECT_FALSE(_mgr.find_buffer(id(10), arrow_buffer).ok());
}

TEST_F(ResultBufferMgrTest, register_arrow_flight_buffer) {
    auto registered = std::make_shared<ArrowFlightResultBlockBuffer>(
            id(10), &_state, arrow::schema(arrow::FieldVector {}), 1024);
    EXPECT_TRUE(_mgr.register_buffer(registered, 100).ok());
    std::shared_ptr<ArrowFlightResultBlockBuffer> buffer;
    EXPECT_TRUE(_mgr.find_buffer(id(10), buffer).ok());
    EXPECT_EQ(buffer, registered);
}

TEST_F(ResultBufferMgrTest, reject_taken_id) {
    const auto registered = register_mysql_buffer(id(10), id(1));
    _state._query_id = id(2);
    const auto status = _mgr.register_buffer(
            std::make_shared<MySQLResultBlockBuffer>(id(10), &_state, 1024), 100);
    EXPECT_NE(status.msg().find("ResultBlockBuffer already exist"), std::string::npos) << status;
    // The first buffer stays, and nothing of the second one.
    std::shared_ptr<MySQLResultBlockBuffer> buffer;
    EXPECT_TRUE(_mgr.find_buffer(id(10), buffer).ok());
    EXPECT_EQ(buffer, registered);
    _mgr.cancel_query_buffers(id(2), Status::Cancelled("second query"));
    EXPECT_TRUE(find_status(id(10)).ok());
}

// The FE gives up on a result at the execution timeout. A buffer that nobody closes goes 5 seconds
// later.
TEST_F(ResultBufferMgrTest, abandoned_buffer_expires) {
    const auto earliest = time(nullptr) + 105;
    register_mysql_buffer(id(10), id(1));
    const auto latest = time(nullptr) + 105;
    ASSERT_EQ(_mgr._timeout_map.size(), 1);
    const auto& [cancel_time, ids] = *_mgr._timeout_map.begin();
    EXPECT_GE(cancel_time, earliest);
    EXPECT_LE(cancel_time, latest);
    EXPECT_EQ(ids, std::vector<TUniqueId> {id(10)});
}

TEST_F(ResultBufferMgrTest, cancel_one_buffer) {
    const auto buffer = register_mysql_buffer(id(10), id(1));
    ASSERT_NO_FATAL_FAILURE(add_row(*buffer));
    EXPECT_TRUE(_mgr.cancel(id(10), Status::InternalError("")));
    EXPECT_TRUE(buffer->_result_batch_queue.empty());
    EXPECT_NE(find_status(id(10)).msg().find("no result for this query"), std::string::npos);
    EXPECT_FALSE(_mgr.cancel(id(10), Status::InternalError("")));
}

TEST_F(ResultBufferMgrTest, cancel_unknown_buffer) {
    EXPECT_FALSE(_mgr.cancel(id(10), Status::InternalError("")));
}

// Without a parallel result sink a query has one buffer for each instance of its sink.
TEST_F(ResultBufferMgrTest, cancel_query_drops_all_its_buffers) {
    const auto first = register_mysql_buffer(id(10), id(1));
    const auto second = register_mysql_buffer(id(11), id(1));
    const auto other = register_mysql_buffer(id(12), id(2));
    for (const auto& buffer : {first, second, other}) {
        ASSERT_NO_FATAL_FAILURE(add_row(*buffer));
    }
    const auto failure = Status::InvalidArgument("original failure");
    _mgr.cancel_query_buffers(id(1), failure);
    _mgr.cancel_query_buffers(id(1), Status::Cancelled("later cancel"));
    expect_cancelled(*first, failure);
    expect_cancelled(*second, failure);
    EXPECT_FALSE(other->_result_batch_queue.empty());
    EXPECT_TRUE(find_status(id(12)).ok());
    // The cleanup that forgets the failure.
    EXPECT_FALSE(_mgr.cancel(id(10), Status::Cancelled("expired result")));
    EXPECT_NE(find_status(id(10)).msg().find("no result for this query"), std::string::npos);
}

TEST_F(ResultBufferMgrTest, cancel_query_after_a_buffer_has_expired) {
    register_mysql_buffer(id(10), id(1));
    const auto second = register_mysql_buffer(id(11), id(1));
    ASSERT_NO_FATAL_FAILURE(add_row(*second));
    EXPECT_TRUE(_mgr.cancel(id(10), Status::Cancelled("expired result")));
    _mgr.cancel_query_buffers(id(1), Status::InvalidArgument("original failure"));
    EXPECT_TRUE(second->_result_batch_queue.empty());
    EXPECT_TRUE(_mgr._buffer_map.empty());
    EXPECT_TRUE(_mgr._query_buffers.empty());
}

} // namespace doris
