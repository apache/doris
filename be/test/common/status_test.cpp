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

#include "common/status.h"

#include <gen_cpp/Status_types.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <atomic>
#include <thread>
#include <vector>

#include "gtest/gtest_pred_impl.h"
#include "testutil/test_config.h"
#include "util/countdown_latch.h"
#include "util/debug_points.h"

namespace doris {

class StatusTest : public testing::Test {};

class ScopedEmptyStackTraceFault {
public:
    ScopedEmptyStackTraceFault()
            : _enable_debug_points(config::enable_debug_points),
              _enable_stacktrace(config::enable_stacktrace) {
        test::set_config(config::enable_debug_points, true);
        test::set_config(config::enable_stacktrace, true);
        DebugPoints::instance()->add("StackTrace::tryCapture.empty_trace");
    }

    ~ScopedEmptyStackTraceFault() {
        DebugPoints::instance()->remove("StackTrace::tryCapture.empty_trace");
        test::set_config(config::enable_stacktrace, _enable_stacktrace);
        test::set_config(config::enable_debug_points, _enable_debug_points);
    }

private:
    const bool _enable_debug_points;
    const bool _enable_stacktrace;
};

TEST_F(StatusTest, SplitPrunedPropagatesWithoutAnErrorMessage) {
    const auto prepare = []() -> Status {
        RETURN_IF_ERROR(Status::SplitPruned());
        return Status::OK();
    };
    auto status = prepare();
    EXPECT_TRUE(status.is<ErrorCode::SPLIT_PRUNED>());
    EXPECT_TRUE(status.msg().empty());
    const auto [code, message] = status.retrieve_error_msg();
    EXPECT_EQ(code, ErrorCode::SPLIT_PRUNED);
    EXPECT_TRUE(message.empty());
}

TEST_F(StatusTest, OK) {
    // default
    Status st;
    EXPECT_TRUE(st.ok());
    EXPECT_TRUE(st.to_string().find("[OK]") != std::string::npos);
    // copy
    {
        Status other = st;
        EXPECT_TRUE(other.ok());
    }
    // move assign
    st = Status();
    EXPECT_TRUE(st.ok());
    // move construct
    {
        Status other = std::move(st);
        EXPECT_TRUE(other.ok());
    }
}

// This test is used to make sure TStatusCode is defined in status.h
TEST_F(StatusTest, TStatusCodeWithStatus) {
    // The definition in status.h
    //extern ErrorCode::ErrorCodeState error_states[ErrorCode::MAX_ERROR_CODE_DEFINE_NUM];
    // The definition in Status_types.h
    extern const std::map<int, const char*> _TStatusCode_VALUES_TO_NAMES;
    ErrorCode::error_code_init.check_init();
    // Check if all code in status.h with error_code > 0, is in Status_types.h
    for (int i = 0; i < ErrorCode::MAX_ERROR_CODE_DEFINE_NUM; ++i) {
        //std::cout << "begin to check number " << i << ", error status "
        //          << ErrorCode::error_states[i].error_code << std::endl;
        if (ErrorCode::error_states[i].error_code > 0) {
            //std::cout << "Status info " << ErrorCode::error_states[i].error_code << ","
            //          << ErrorCode::error_states[i].description << ","
            //          << ::doris::_TStatusCode_VALUES_TO_NAMES.at(i) << std::endl;
            EXPECT_TRUE(::doris::_TStatusCode_VALUES_TO_NAMES.find(i) !=
                        ::doris::_TStatusCode_VALUES_TO_NAMES.end());
            // also check name is equal
            EXPECT_TRUE(ErrorCode::error_states[i].description.compare(
                                ::doris::_TStatusCode_VALUES_TO_NAMES.at(i)) == 0);
        }
    }
    // Check all code in Status_types.h in status.h
    for (auto& tstatus_st : _TStatusCode_VALUES_TO_NAMES) {
        // std::cout << "TStatusCode info " << tstatus_st.first << "," << tstatus_st.second
        //          << std::endl;
        if (tstatus_st.first < 1) {
            // OK with error code == 0, is not defined with tstatus, ignore it.
            continue;
        }
        EXPECT_TRUE(tstatus_st.first < ErrorCode::MAX_ERROR_CODE_DEFINE_NUM);
        bool ret = ErrorCode::error_states[tstatus_st.first].description.compare(
                           tstatus_st.second) == 0;
        if (!ret) {
            std::cout << "ErrorCode::error_states's " << tstatus_st.first << " compare to "
                      << tstatus_st.second
                      << " failed. you need check whether TStatusCode defined in thrift "
                         "is same with ERROR_CODES in status.h"
                      << std::endl;
        }
        EXPECT_TRUE(ret);
    }
}

TEST_F(StatusTest, Error) {
    // default
    Status st = Status::InternalError("123");
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.to_string().find("[INTERNAL_ERROR]") != std::string::npos);
    EXPECT_TRUE(st.to_string().find("123") != std::string::npos);
    // copy
    {
        Status other = st;
        EXPECT_FALSE(other.ok());
        EXPECT_TRUE(other.to_string().find("[INTERNAL_ERROR]") != std::string::npos);
        EXPECT_TRUE(other.to_string().find("123") != std::string::npos);
    }
    // move assign
    st = Status::InternalError("456");
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.to_string().find("[INTERNAL_ERROR]") != std::string::npos);
    EXPECT_TRUE(st.to_string().find("456") != std::string::npos);
    // move construct
    {
        Status other = std::move(st);
        EXPECT_FALSE(other.ok());
        EXPECT_TRUE(other.to_string().find("[INTERNAL_ERROR]") != std::string::npos);
        EXPECT_TRUE(other.to_string().find("456") != std::string::npos);
    }
}

TEST_F(StatusTest, EmptyCapturedStackTrace) {
    ScopedEmptyStackTraceFault fault;

    Status status = Status::NotFound("fault-injected empty stack trace");
    EXPECT_NE(status.to_string().find("<Empty trace>"), std::string::npos);
}

TEST_F(StatusTest /*unused*/, Format /*unused*/) {
    // status == ok
    Status st_ok = Status::OK();
    EXPECT_TRUE(fmt::format("{}", st_ok).compare(fmt::format("{}", st_ok.to_string())) == 0);

    // status == error
    Status st_error = Status::InternalError("123");
    EXPECT_TRUE(fmt::format("{}", st_error).compare(fmt::format("{}", st_error.to_string())) == 0);
}

TEST_F(StatusTest, AtomicStatusConditionalReplacement) {
    AtomicStatus status;
    const auto lock_error = Status::Error<ErrorCode::DELETE_BITMAP_LOCK_ERROR, false>("lock error");
    const auto io_error = Status::IOError<false>("read failed");
    ASSERT_TRUE(status.update(lock_error));
    // Existing update() must still keep the first error.
    EXPECT_FALSE(status.update(io_error));
    EXPECT_FALSE(status.update(Status::OK()));

    int calls = 0;
    auto replace_lock_error = [&](const Status& current, const Status& incoming) {
        ++calls;
        EXPECT_EQ(current.code(), lock_error.code());
        EXPECT_EQ(current.msg(), lock_error.msg());
        // Use both arguments: only an IO error may replace this lock error.
        return current.is<ErrorCode::DELETE_BITMAP_LOCK_ERROR>() &&
               incoming.is<ErrorCode::IO_ERROR>() && incoming.msg() == io_error.msg();
    };
    EXPECT_FALSE(status.update_if(Status::InternalError<false>("rejected"), replace_lock_error));
    EXPECT_EQ(status.status().msg(), lock_error.msg());
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.update_if(io_error, replace_lock_error));
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(status.status().code(), io_error.code());
    EXPECT_EQ(status.status().msg(), io_error.msg());
}

TEST_F(StatusTest, AtomicStatusLatestResultCanRecover) {
    AtomicStatus status;
    auto replace = [](const Status&, const Status&) { return true; };
    const auto memory_error = Status::MemoryLimitExceeded("compaction memory limit");
    ASSERT_TRUE(status.update_if(memory_error, replace));
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.status().msg(), memory_error.msg());

    // Compaction success must clear both the error code and its diagnostic message.
    ASSERT_TRUE(status.update_if(Status::OK(), replace));
    EXPECT_TRUE(status.ok());
    EXPECT_TRUE(status.status().ok());
    EXPECT_TRUE(status.status().msg().empty());
    EXPECT_TRUE(status.update(Status::IOError<false>("next failure")));
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.status().msg(), "next failure");
}

TEST_F(StatusTest, AtomicStatusConcurrentConditionalReplacement) {
    AtomicStatus status;
    CountDownLatch start(1);
    std::atomic<int> winners {0};
    std::atomic<int> checks {0};
    std::vector<std::thread> threads;
    for (int i = 0; i < 8; ++i) {
        threads.emplace_back([&, i] {
            const auto error = Status::IOError<false>("failure {}", i);
            start.wait();
            if (status.update_if(error, [&](const Status& current, const Status& incoming) {
                    ++checks;
                    return current.ok() && !incoming.ok();
                })) {
                ++winners;
            }
        });
    }
    start.count_down();
    for (auto& thread : threads) {
        thread.join();
    }
    // Each condition runs, but only one can observe OK and replace it.
    EXPECT_EQ(checks.load(), 8);
    EXPECT_EQ(winners.load(), 1);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.status().is<ErrorCode::IO_ERROR>());
}

} // namespace doris
