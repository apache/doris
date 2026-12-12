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

#include "exec/operator/result_file_sink_operator.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <vector>

#include "exec/operator/result_sink_operator.h"
#include "runtime/exec_env.h"
#include "runtime/result_buffer_mgr.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

class ResultFileSinkOperatorTest : public ::testing::Test {
protected:
    void SetUp() override {
        static std::atomic<int64_t> next_lo {2002};
        _fragment_instance_id.hi = 1001;
        _fragment_instance_id.lo = next_lo.fetch_add(1);

        if (ExecEnv::GetInstance()->result_mgr() == nullptr) {
            _owned_result_mgr = std::make_unique<ResultBufferMgr>();
            ExecEnv::GetInstance()->_result_mgr = _owned_result_mgr.get();
        }
        _state = std::make_unique<MockRuntimeState>();
        _state->set_exec_env(ExecEnv::GetInstance());
        _state->_fragment_instance_id = _fragment_instance_id;
        _profile = std::make_unique<RuntimeProfile>("ResultFileSinkOperatorTest");
        _row_desc = std::make_unique<MockRowDescriptor>();
        _shared_state = std::make_unique<BasicSharedState>();
    }

    void TearDown() override {
        if (auto* mgr = ExecEnv::GetInstance()->result_mgr(); mgr != nullptr) {
            mgr->cancel(_fragment_instance_id, Status::Cancelled("ut teardown"));
        }
        if (_owned_result_mgr) {
            _owned_result_mgr->stop();
            ExecEnv::GetInstance()->_result_mgr = nullptr;
            _owned_result_mgr.reset();
        }
    }

    Status init_sink(std::unique_ptr<ResultFileSinkOperatorX>& op,
                     std::unique_ptr<ResultFileSinkLocalState>& local_state) {
        op = std::make_unique<ResultFileSinkOperatorX>(1, *_row_desc, _output_exprs);

        TDataSink tsink;
        tsink.__set_type(TDataSinkType::RESULT_FILE_SINK);
        TResultFileSink file_sink;
        TResultFileSinkOptions file_opts;
        file_opts.__set_file_path("/tmp/result_file_sink_ut_");
        file_opts.__set_file_format(TFileFormatType::FORMAT_ORC);
        file_sink.__set_file_options(file_opts);
        file_sink.__set_storage_backend_type(TStorageBackendType::LOCAL);
        tsink.__set_result_file_sink(file_sink);

        RETURN_IF_ERROR(op->init(tsink));

        local_state = std::make_unique<ResultFileSinkLocalState>(op.get(), _state.get());
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = _profile.get(),
                                 .sender_id = 0,
                                 .shared_state = _shared_state.get(),
                                 .shared_state_map = {},
                                 .tsink = tsink};
        return local_state->init(_state.get(), info);
    }

    bool is_closed(const ResultFileSinkLocalState& ls) const { return ls._closed; }
    Status writer_status(ResultFileSinkLocalState& ls) const {
        return ls._writer->get_writer_status();
    }

    const std::vector<TExpr> _output_exprs;
    std::unique_ptr<ResultBufferMgr> _owned_result_mgr;
    std::unique_ptr<MockRuntimeState> _state;
    std::unique_ptr<RuntimeProfile> _profile;
    std::unique_ptr<MockRowDescriptor> _row_desc;
    std::unique_ptr<BasicSharedState> _shared_state;
    TUniqueId _fragment_instance_id;
};

TEST_F(ResultFileSinkOperatorTest, CloseCallsBaseCloseAndForceCloseWhenCancelled) {
    std::unique_ptr<ResultFileSinkOperatorX> op;
    std::unique_ptr<ResultFileSinkLocalState> local_state;
    ASSERT_TRUE(init_sink(op, local_state).ok());
    ASSERT_FALSE(is_closed(*local_state));

    Status cancel_st = Status::Cancelled("export task cancelled");
    Status close_st = local_state->close(_state.get(), cancel_st);

    // Must propagate the non-OK status from _sender->close(...)
    EXPECT_TRUE(close_st.is<ErrorCode::CANCELLED>());
    // Must still call Base::close(state, exec_status) instead of returning early
    EXPECT_TRUE(is_closed(*local_state));
    // AsyncWriterSink::close must have called _writer->force_close(exec_status)
    EXPECT_TRUE(writer_status(*local_state).is<ErrorCode::CANCELLED>());
}

TEST_F(ResultFileSinkOperatorTest, CloseReturnsOkWhenExecStatusOk) {
    std::unique_ptr<ResultFileSinkOperatorX> op;
    std::unique_ptr<ResultFileSinkLocalState> local_state;
    ASSERT_TRUE(init_sink(op, local_state).ok());
    ASSERT_FALSE(is_closed(*local_state));

    Status close_st = local_state->close(_state.get(), Status::OK());
    EXPECT_TRUE(close_st.ok()) << close_st.to_string();
    EXPECT_TRUE(is_closed(*local_state));
}

} // namespace doris
