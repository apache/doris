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

#include "exec/sink/writer/async_result_writer.h"

#include <gtest/gtest.h>

#include <memory>
#include <utility>

#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "exec/pipeline/dependency.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/runtime_profile.h"

namespace doris {

namespace {

const VExprContextSPtrs EMPTY_OUTPUT_EXPRS;

Block make_block() {
    auto values = ColumnInt32::create();
    values->insert_value(1);
    Block block;
    block.insert({std::move(values), std::make_shared<DataTypeInt32>(), "value"});
    return block;
}

class RecordingAsyncWriter final : public AsyncResultWriter {
public:
    RecordingAsyncWriter(std::shared_ptr<Dependency> dependency,
                         std::shared_ptr<Dependency> finish_dependency, Status open_status)
            : AsyncResultWriter(EMPTY_OUTPUT_EXPRS, std::move(dependency),
                                std::move(finish_dependency)),
              _open_status(std::move(open_status)) {}

    Status open(RuntimeState*, RuntimeProfile*) override { return _open_status; }

    Status write(RuntimeState*, Block&) override {
        ++writes;
        return writes == fail_on_write ? Status::IOError("injected batch failure") : Status::OK();
    }

    Status finish(RuntimeState*) override {
        ++finishes;
        return Status::OK();
    }

    Status close(Status status) override {
        ++closes;
        terminal_status = status;
        return close_status;
    }

    int writes = 0;
    int finishes = 0;
    int closes = 0;
    int fail_on_write = 0;
    Status terminal_status;
    Status close_status;

private:
    Status _open_status;
};

struct AsyncWriterHarness {
    AsyncWriterHarness()
            : dependency(std::make_shared<Dependency>(0, 0, "writer", true)),
              finish_dependency(std::make_shared<Dependency>(0, 0, "finish", false)),
              common_profile("CommonCounters"),
              memory_usage(common_profile.AddHighWaterMarkCounter("MemoryUsage", TUnit::BYTES)) {}

    void prepare(AsyncResultWriter* writer) {
        finish_dependency->block();
        writer->_memory_used_counter = memory_usage;
    }

    void process(AsyncResultWriter* writer) { writer->process_block(nullptr, &operator_profile); }

    std::shared_ptr<Dependency> dependency;
    std::shared_ptr<Dependency> finish_dependency;
    RuntimeProfile operator_profile {"operator"};
    RuntimeProfile common_profile;
    RuntimeProfile::Counter* memory_usage;
};

} // namespace

class AsyncResultWriterTest : public testing::Test {
protected:
    void SetUp() override {
        _exec_env = ExecEnv::GetInstance();
        if (_exec_env->fragment_mgr() == nullptr) {
            _fragment_mgr = std::make_unique<FragmentMgr>(_exec_env);
            _exec_env->_fragment_mgr = _fragment_mgr.get();
        }
    }

    void TearDown() override {
        if (_fragment_mgr != nullptr) {
            _fragment_mgr->stop();
            _exec_env->_fragment_mgr = nullptr;
            _fragment_mgr.reset();
        }
    }

    ExecEnv* _exec_env = nullptr;
    std::unique_ptr<FragmentMgr> _fragment_mgr;
};

TEST_F(AsyncResultWriterTest, SuccessfulEosFinishesAndClosesOnce) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    Block block = make_block();
    ASSERT_TRUE(writer.sink(&block, true).ok());
    harness.process(&writer);
    EXPECT_EQ(1, writer.writes);
    EXPECT_EQ(1, writer.finishes);
    EXPECT_EQ(1, writer.closes);
    EXPECT_TRUE(writer.terminal_status.ok());
    EXPECT_EQ(nullptr, harness.finish_dependency->is_blocked_by(nullptr));
}

TEST_F(AsyncResultWriterTest, SecondBatchFailureSkipsFinishAndPreservesFirstError) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    writer.fail_on_write = 2;
    writer.close_status = Status::IOError("secondary cleanup failure");
    Block first = make_block();
    Block second = make_block();
    ASSERT_TRUE(writer.sink(&first, false).ok());
    ASSERT_TRUE(writer.sink(&second, true).ok());
    harness.process(&writer);
    EXPECT_EQ(2, writer.writes);
    EXPECT_EQ(0, writer.finishes);
    EXPECT_EQ(1, writer.closes);
    EXPECT_EQ(Status::IOError("injected batch failure").to_string(),
              writer.terminal_status.to_string());
    EXPECT_EQ(writer.terminal_status.to_string(), writer.get_writer_status().to_string());
    EXPECT_EQ(nullptr, harness.finish_dependency->is_blocked_by(nullptr));
}

TEST_F(AsyncResultWriterTest, FailedOpenStillClosesWithoutFinishing) {
    AsyncWriterHarness harness;
    Status open_error = Status::IOError("injected open failure");
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, open_error);
    harness.prepare(&writer);
    Block block = make_block();
    ASSERT_TRUE(writer.sink(&block, true).ok());
    harness.process(&writer);
    EXPECT_EQ(0, writer.writes);
    EXPECT_EQ(0, writer.finishes);
    EXPECT_EQ(1, writer.closes);
    EXPECT_EQ(open_error.to_string(), writer.terminal_status.to_string());
    EXPECT_EQ(nullptr, harness.finish_dependency->is_blocked_by(nullptr));
}

TEST_F(AsyncResultWriterTest, ForcedCancellationSkipsWritesAndFinishButStillCloses) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    Block block = make_block();
    ASSERT_TRUE(writer.sink(&block, true).ok());
    Status cancelled = Status::Cancelled("cancel before processing");
    writer.force_close(cancelled);
    harness.process(&writer);
    EXPECT_EQ(0, writer.writes);
    EXPECT_EQ(0, writer.finishes);
    EXPECT_EQ(1, writer.closes);
    EXPECT_EQ(cancelled.to_string(), writer.terminal_status.to_string());
    EXPECT_EQ(nullptr, harness.finish_dependency->is_blocked_by(nullptr));
}

} // namespace doris
