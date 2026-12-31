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

#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/types.pb.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

#include "common/config.h"
#include "common/exception.h"
#include "common/status.h"
#include "exec/operator/operator.h"
#include "exec/operator/spill_utils.h"
#include "exec/pipeline/dependency.h"
#include "exec/pipeline/dummy_task_queue.h"
#include "exec/pipeline/pipeline.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/pipeline/revokable_task.h"
#include "exec/pipeline/shared_state.h"
#include "exec/pipeline/thrift_builder.h"
#include "exec/spill/spill_file.h"
#include "load/stream_load/new_load_stream_mgr.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/workload_group/workload_group.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_thread_mem_tracker_mgr.h"
#include "testutil/mock/mock_workload_group_mgr.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

TEST(DependencyTest, RejectEmptyCallbackRegardlessOfReadiness) {
    auto dep = Dependency::create_shared(1, 1, "test");
    auto check = [&] {
        try {
            static_cast<void>(dep->is_blocked({}));
            FAIL() << "Expected INVALID_ARGUMENT";
        } catch (const Exception& e) {
            EXPECT_EQ(e.code(), ErrorCode::INVALID_ARGUMENT);
        }
        EXPECT_TRUE(dep->_callbacks.empty());
    };
    ASSERT_FALSE(dep->ready());
    check();
    dep->set_ready();
    ASSERT_TRUE(dep->ready());
    check();
}

TEST(DependencyTest, RuntimeFilterTimerWakesBlockedDependency) {
    auto dep = Dependency::create_shared(1, 1, "timer");
    std::promise<void> notified;
    auto ready = notified.get_future();
    ASSERT_TRUE(dep->is_blocked([&] { notified.set_value(); }));
    // Keep an owner outside the queue so the worker processes this already expired timer.
    auto timer = std::make_shared<RuntimeFilterTimer>(0, 0, dep);

    // Enqueue without synchronizing with the worker's first empty check to exercise it under TSan.
    RuntimeFilterTimerQueue queue;
    queue.run();
    queue.push_filter_timer({timer});
    EXPECT_EQ(ready.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    queue.stop();
    EXPECT_TRUE(dep->ready());
}

TEST(DependencyTest, NotifyEachWaitOnceOutsideLock) {
    auto dep = Dependency::create_shared(1, 1, "test");
    int first = 0;
    int second = 0;
    int next = 0;
    ASSERT_TRUE(dep->is_blocked([&] {
        ++first;
        dep->block();
        EXPECT_TRUE(dep->is_blocked([&] { ++next; }));
    }));
    ASSERT_TRUE(dep->is_blocked([&] { ++second; }));
    dep->set_ready();
    EXPECT_EQ(first, 1);
    EXPECT_EQ(second, 1);
    EXPECT_EQ(next, 0);
    EXPECT_FALSE(dep->ready());

    dep->set_ready();
    dep->set_ready();
    EXPECT_EQ(next, 1);
    EXPECT_FALSE(dep->is_blocked([&] { ++next; }));
    dep->block();
    ASSERT_TRUE(dep->is_blocked([&] { dep->block(); }));
    dep->set_always_ready();
    EXPECT_TRUE(dep->ready());
    EXPECT_EQ(next, 1);
}

TEST(DependencyTest, NotifyRemainingWaitersOnFailure) {
    auto dep = Dependency::create_shared(1, 1, "test");
    int calls = 0;
    ASSERT_TRUE(dep->is_blocked([] { throw std::runtime_error("failed to schedule"); }));
    ASSERT_TRUE(dep->is_blocked([&] { ++calls; }));
    EXPECT_THROW(dep->set_ready(), std::runtime_error);
    dep->set_ready();
    EXPECT_EQ(calls, 1);
}

TEST(DependencyTest, CountedFinishCanStartNewWaitFromCallback) {
    CountedFinishDependency dep(1, 1, "finish");
    dep.add(2);
    int calls = 0;
    ASSERT_TRUE(dep.is_blocked([&] {
        ++calls;
        dep.add();
        EXPECT_TRUE(dep.is_blocked([&] { ++calls; }));
    }));
    dep.sub();
    EXPECT_EQ(calls, 0);
    dep.sub();
    EXPECT_EQ(calls, 1);
    EXPECT_FALSE(dep.ready());
    dep.sub();
    EXPECT_EQ(calls, 2);
    EXPECT_TRUE(dep.ready());
    EXPECT_THROW(dep.sub(), Exception);
}

static void empty_function(RuntimeState*, Status*) {}

class PipelineTaskTest : public testing::Test {
public:
    PipelineTaskTest() : _obj_pool(new ObjectPool()) {}
    ~PipelineTaskTest() override = default;
    void SetUp() override {
        _thread_mem_tracker_mgr = std::move(thread_context()->thread_mem_tracker_mgr);
        thread_context()->thread_mem_tracker_mgr = std::make_unique<MockThreadMemTrackerMgr>();
        _query_options = TQueryOptionsBuilder()
                                 .set_enable_local_exchange(true)
                                 .set_enable_local_shuffle(true)
                                 .set_runtime_filter_max_in_num(15)
                                 .build();
        auto fe_address = TNetworkAddress();
        fe_address.hostname = LOCALHOST;
        fe_address.port = DUMMY_PORT;
        _query_ctx =
                QueryContext::create(_query_id, ExecEnv::GetInstance(), _query_options, fe_address,
                                     true, fe_address, QuerySource::INTERNAL_FRONTEND);
        _task_scheduler = std::make_unique<MockTaskScheduler>();
        _query_ctx->_task_scheduler = _task_scheduler.get();
        _build_fragment_context();
    }
    void TearDown() override {
        // Origin `thread_mem_tracker_mgr` must be restored otherwise `ThreadContextTest` will fail.
        thread_context()->thread_mem_tracker_mgr = std::move(_thread_mem_tracker_mgr);
    }

    static bool can_lock_from_another_thread(const PipelineTask& task) {
        return std::async(std::launch::async,
                          [&task] { return task.try_acquire_execution_lock().owns_lock(); })
                .get();
    }

    static bool completes_while_locked(std::unique_lock<std::recursive_mutex>& lock,
                                       std::function<void()> operation) {
        auto result = std::async(std::launch::async, std::move(operation));
        const bool ready = result.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
        // If the operation started waiting for this lock, let it finish before joining.
        if (!ready) {
            lock.unlock();
        }
        result.get();
        return ready;
    }

    static auto scoped_load_stream_mgr() {
        auto* env = ExecEnv::GetInstance();
        const bool created = env->new_load_stream_mgr() == nullptr;
        if (created) {
            env->set_new_load_stream_mgr(NewLoadStreamMgr::create_unique());
        }
        return Defer {[env, created] {
            if (created) {
                env->clear_new_load_stream_mgr();
            }
        }};
    }

    static void expect_empty_queues(const HybridTaskScheduler& scheduler) {
        for (const auto* pool : {&scheduler._simple_scheduler, &scheduler._blocking_scheduler}) {
            EXPECT_EQ(pool->_task_queue._prio_task_queues.front()._total_task_size.load(), 0);
        }
    }

private:
    void _build_fragment_context() {
        int fragment_id = 0;
        _context = std::make_shared<PipelineFragmentContext>(_query_id, TPipelineFragmentParams(),
                                                             _query_ctx, ExecEnv::GetInstance(),
                                                             empty_function);
        _runtime_state = std::make_unique<MockRuntimeState>(
                _query_id, fragment_id, _query_options, _query_ctx->query_globals,
                ExecEnv::GetInstance(), _query_ctx.get());
        _runtime_state->set_task_execution_context(
                std::static_pointer_cast<TaskExecutionContext>(_context));
    }

    std::shared_ptr<ObjectPool> _obj_pool;
    std::shared_ptr<PipelineFragmentContext> _context;
    std::unique_ptr<RuntimeState> _runtime_state;
    std::shared_ptr<QueryContext> _query_ctx;
    TUniqueId _query_id = TUniqueId();
    std::unique_ptr<ThreadMemTrackerMgr> _thread_mem_tracker_mgr;
    TQueryOptions _query_options;
    std::unique_ptr<MockTaskScheduler> _task_scheduler;
    const std::string LOCALHOST = BackendOptions::get_localhost();
    const int DUMMY_PORT = config::brpc_port;
};

template class OperatorX<DummyOperatorLocalState>;
template class DataSinkOperatorX<DummySinkLocalState>;

class PausingSubmitTaskScheduler : public MockTaskScheduler {
public:
    Status submit(PipelineTaskSPtr task) override {
        if (on_submit) {
            on_submit(task);
        }
        return MockTaskScheduler::submit(task);
    }

    std::function<void(PipelineTaskSPtr)> on_submit;
};

class CountingBlockableSinkOperator final : public DataSinkOperatorX<DummySinkLocalState> {
public:
    CountingBlockableSinkOperator(int op_id, int node_id, int dest_id,
                                  std::atomic<int>* blockable_checks)
            : DataSinkOperatorX<DummySinkLocalState>(op_id, node_id, dest_id),
              _blockable_checks(blockable_checks) {}

    Status sink_impl(RuntimeState* state, Block* in_block, bool eos) override {
        return Status::OK();
    }

    bool is_blockable(RuntimeState* state) const override {
        _blockable_checks->fetch_add(1, std::memory_order_relaxed);
        return DataSinkOperatorX<DummySinkLocalState>::is_blockable(state);
    }

private:
    std::atomic<int>* _blockable_checks;
};

class ThrowStdExceptionTask final : public PipelineTask {
public:
    ThrowStdExceptionTask(PipelinePtr& pipeline, uint32_t task_id, RuntimeState* state,
                          std::shared_ptr<PipelineFragmentContext> fragment_context,
                          RuntimeProfile* parent_profile,
                          std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                                  std::vector<std::shared_ptr<Dependency>>>>
                                  shared_state_map,
                          int task_idx, std::promise<std::string>* close_status)
            : PipelineTask(pipeline, task_id, state, fragment_context, parent_profile,
                           std::move(shared_state_map), task_idx),
              _close_status(close_status) {}

    bool _refresh_blockable_hint() override {
        EXPECT_FALSE(PipelineTaskTest::can_lock_from_another_thread(*this));
        ++_checks;
        _blockable_hint.store(true);
        return true;
    }

    Status execute(bool* /*done*/) override {
        // Even a first submission must be checked on both workers before execution.
        EXPECT_EQ(_checks, 2);
        throw std::out_of_range("pipeline task std exception");
    }

    Status close(Status exec_status, bool /*close_sink*/) override {
        _close_status->set_value(exec_status.to_string());
        return Status::OK();
    }

    Status finalize() override { return Status::OK(); }

private:
    int _checks = 0;
    std::promise<std::string>* _close_status;
};

TEST(PipelineOomProfileTest, OnlyReportOnAcceptedMemoryError) {
    auto create = [](const TQueryOptions& options) {
        TNetworkAddress fe;
        fe.hostname = BackendOptions::get_localhost();
        fe.port = config::brpc_port;
        return QueryContext::create(TUniqueId {}, ExecEnv::GetInstance(), options, fe, true, fe,
                                    QuerySource::INTERNAL_FRONTEND);
    };
    auto options = TQueryOptionsBuilder().build();
    auto legacy = create(options);
    legacy->cancel(Status::MemoryLimitExceeded("limit"));
    EXPECT_FALSE(legacy->should_report_profile());

    options.__set_enable_profile_on_oom(true);
    auto normal = create(options);
    EXPECT_FALSE(normal->should_report_profile());
    normal->cancel(Status::Cancelled("cancelled first"));
    normal->cancel(Status::MemoryAllocFailed("late allocation"));
    EXPECT_FALSE(normal->should_report_profile());

    auto failed = create(options);
    failed->cancel(Status::MemoryLimitExceeded("limit"));
    EXPECT_TRUE(failed->should_report_profile());
    EXPECT_FALSE(failed->enable_profile());

    auto allocation = create(options);
    allocation->cancel(Status::MemoryAllocFailed("allocation"));
    EXPECT_TRUE(allocation->should_report_profile());

    // A remote cancellation decodes the same status from cancel_status.
    PStatus cancel_status;
    allocation->exec_status().to_protobuf(&cancel_status);
    auto peer = create(options);
    peer->cancel(Status::create<false>(cancel_status));
    EXPECT_TRUE(peer->should_report_profile());
    EXPECT_FALSE(peer->enable_profile());

    options.__set_enable_profile_on_oom(false);
    options.__set_enable_profile(true);
    auto full = create(options);
    EXPECT_TRUE(full->should_report_profile());
    full->cancel(Status::MemoryLimitExceeded("limit"));
    EXPECT_TRUE(full->should_report_profile());
}

TEST_F(PipelineTaskTest, TEST_CONSTRUCTOR) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));

    // shared state already exists
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    shared_state_map[3] = {std::make_shared<BasicSharedState>(), {}};
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    EXPECT_EQ(task->_sink_shared_state, nullptr);

    // shared state not exists
    shared_state_map.clear();
    task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                          profile.get(), shared_state_map, task_id);
    EXPECT_NE(task->_sink_shared_state, nullptr);
    EXPECT_EQ(task->_exec_state, PipelineTask::State::INITED);
}

TEST_F(PipelineTaskTest, TEST_PREPARE) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        ASSERT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
    }

    // A downstream task can finish before this task has opened its operators.
    auto* source = _runtime_state->get_local_state(task->_source->operator_id());
    auto* sink = _runtime_state->get_sink_local_state();
    auto* read = source->dependencies().front();
    auto* write = sink->dependencies().front();
    auto* finish = sink->finishdependency();
    read->block();
    write->block();
    finish->block();
    auto execution_lock = task->try_acquire_execution_lock();
    ASSERT_TRUE(execution_lock);
    task->request_early_termination(PipelineId {1});
    EXPECT_EQ(task->_early_termination_description(), "downstream pipeline 1");
    EXPECT_FALSE(task->_opened);
    EXPECT_TRUE(task->_early_termination_requested());
    EXPECT_TRUE(read->ready());
    EXPECT_TRUE(write->ready());
    EXPECT_TRUE(finish->ready());
}

TEST_F(PipelineTaskTest, TEST_PREPARE_ERROR) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        _context.reset();
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_FALSE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::INITED);
    }
}

TEST_F(PipelineTaskTest, TEST_OPEN) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        ASSERT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
    }
    {
        ASSERT_TRUE(task->_open().ok());
        EXPECT_FALSE(task->_read_dependencies.empty());
        EXPECT_FALSE(task->_write_dependencies.empty());
        EXPECT_FALSE(task->_finish_dependencies.empty());
        EXPECT_TRUE(task->_opened);
    }

    // Only the task should keep these dependencies alive once the local states release them.
    auto& source = _runtime_state->get_local_state(task->_source->operator_id())
                           ->cast<DummyOperatorLocalState>();
    auto& sink = _runtime_state->get_sink_local_state()->cast<DummySinkLocalState>();
    std::weak_ptr<Dependency> read = source._tmp_dependency;
    std::weak_ptr<Dependency> write = sink._tmp_dependency;
    std::weak_ptr<Dependency> finish = sink._finish_dependency;
    std::weak_ptr<Dependency> filter = source._filter_dependency;
    source._tmp_dependency.reset();
    sink._tmp_dependency.reset();
    sink._finish_dependency.reset();
    source._filter_dependency.reset();
    ASSERT_FALSE(read.expired());
    ASSERT_FALSE(write.expired());
    ASSERT_FALSE(finish.expired());
    ASSERT_FALSE(filter.expired());
    ASSERT_FALSE(task->_execution_dependencies.empty());
    EXPECT_EQ(task->_execution_dependencies.front(), _query_ctx->get_execution_dependency());
    EXPECT_EQ(task->_memory_sufficient_dependency, _query_ctx->get_memory_sufficient_dependency());

    // The query retains this dependency, but its waiter must not retain the task.
    ASSERT_TRUE(task->_wait_to_start());
    task.reset();
    EXPECT_TRUE(read.expired());
    EXPECT_TRUE(write.expired());
    EXPECT_TRUE(finish.expired());
    EXPECT_TRUE(filter.expired());
    _query_ctx->get_execution_dependency()->set_ready();
    EXPECT_EQ(_task_scheduler->submit_count(), 0);
}

TEST_F(PipelineTaskTest, TEST_EXECUTE) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    Dependency* read_dep;
    Dependency* write_dep;
    Dependency* source_finish_dep;
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        // `execute` should be called after `prepare`
        bool done = false;
        EXPECT_FALSE(task->execute(&done).ok());
    }
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
        read_dep = _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                           .value()
                           ->dependencies()
                           .front();
        write_dep = _runtime_state->get_sink_local_state()->dependencies().front();
    }
    {
        // task is blocked by execution dependency.
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(task->_opened);
        EXPECT_FALSE(_query_ctx->get_execution_dependency()->ready());
        EXPECT_FALSE(_query_ctx->get_execution_dependency()->_callbacks.empty());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    }
    {
        // task is blocked by filter dependency.
        _query_ctx->get_execution_dependency()->set_ready();
        ASSERT_EQ(_task_scheduler->_task_queue->take(0), task);
        task->_execution_dependencies.back()->block();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(task->_opened);
        EXPECT_FALSE(task->_execution_dependencies.back()->ready());
        EXPECT_FALSE(task->_execution_dependencies.back()->_callbacks.empty());
        ASSERT_EQ(task->_read_dependencies.size(), 1);
        ASSERT_EQ(task->_read_dependencies.front().size(), 1);
        EXPECT_EQ(task->_read_dependencies.front().front().get(), read_dep);
        ASSERT_EQ(task->_write_dependencies.size(), 1);
        EXPECT_EQ(task->_write_dependencies.front().get(), write_dep);
        ASSERT_EQ(task->_finish_dependencies.size(), 2);
        EXPECT_EQ(task->_finish_dependencies.back().get(),
                  _runtime_state->get_sink_local_state()->finishdependency());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    }
    constexpr size_t batch = SpillFile::MIN_SPILL_WRITE_BATCH_MEM;
    auto& source = task->_operators.front()->cast<DummyOperator>();
    auto& sink = task->_sink->cast<DummySinkOperatorX>();
    source._revocable_mem_size = batch;
    sink._revocable_mem_size = batch - 1;
    EXPECT_EQ(task->get_revocable_size(), 0);
    {
        // `open` phase. And then task is blocked by read dependency.
        task->_execution_dependencies.back()->set_ready();
        ASSERT_EQ(_task_scheduler->_task_queue->take(0), task);
        read_dep->block();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_EQ(task->get_revocable_size(), batch);
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(task->_read_dependencies.empty());
        EXPECT_FALSE(task->_write_dependencies.empty());
        EXPECT_FALSE(task->_finish_dependencies.empty());
        EXPECT_TRUE(task->_opened);
        EXPECT_FALSE(read_dep->ready());
        EXPECT_TRUE(write_dep->ready());
        EXPECT_FALSE(read_dep->_callbacks.empty());
        source_finish_dep =
                _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                        .value()
                        ->finishdependency();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    }
    {
        // The notification is consumed even if the dependency blocks again before dequeue.
        auto before = _task_scheduler->submit_count();
        // Controller reads must not inspect live operator state between publications.
        sink._revocable_mem_size = batch;
        EXPECT_EQ(task->get_revocable_size(), batch);
        auto execution_lock = task->try_acquire_execution_lock();
        ASSERT_TRUE(execution_lock);
        read_dep->set_ready();
        read_dep->set_ready();
        EXPECT_EQ(_task_scheduler->submit_count(), before + 1);
        EXPECT_FALSE(can_lock_from_another_thread(*task));
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        EXPECT_EQ(task->_blocked_dep, read_dep);
        read_dep->block();
        execution_lock.unlock();
        ASSERT_EQ(_task_scheduler->_task_queue->take(0), task);
        bool done = false;
        ASSERT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(done);
        EXPECT_EQ(task->get_revocable_size(), 2 * batch);
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        EXPECT_EQ(task->_blocked_dep, read_dep);
        EXPECT_EQ(read_dep->_callbacks.size(), 1);
    }
    {
        // `execute` phase. And then task is blocked by finish dependency.
        read_dep->set_ready();
        ASSERT_EQ(_task_scheduler->_task_queue->take(0), task);
        source_finish_dep->block();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        task->_operators.front()->cast<DummyOperator>()._eos = true;
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_TRUE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(source_finish_dep->ready());
        EXPECT_FALSE(source_finish_dep->_callbacks.empty());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        EXPECT_EQ(task->get_revocable_size(), 0);

        // A previously queued revocation must leave the closed operators alone.
        ASSERT_TRUE(task->do_revoke_memory().ok());
        EXPECT_FALSE(source._revoke_called);
        EXPECT_FALSE(sink._revoke_called);
    }
    {
        // `execute` phase.
        source_finish_dep->set_ready();
        ASSERT_EQ(_task_scheduler->_task_queue->take(0), task);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_TRUE(task->_eos);
        EXPECT_TRUE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
    }
    {
        EXPECT_TRUE(task->close(Status::OK()).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::FINISHED);
        EXPECT_TRUE(task->finalize().ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::FINALIZED);
    }
}

TEST_F(PipelineTaskTest, TEST_TERMINATE) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
    }
    _query_ctx->get_execution_dependency()->set_ready();
    {
        std::atomic_bool terminated = false;
        auto exec_func = [&]() {
            auto execution_lock = task->try_acquire_execution_lock();
            ASSERT_TRUE(execution_lock);
            bool done = false;
            EXPECT_TRUE(task->execute(&done).ok());
            EXPECT_TRUE(terminated);
            EXPECT_TRUE(task->_eos);
            EXPECT_TRUE(done);
            EXPECT_TRUE(task->_early_termination_requested());
            EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._terminated);
            EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._terminated);
            EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        };

        auto terminate_func = [&]() {
            // Sleep 0~5000ms randomly.
            std::this_thread::sleep_for(std::chrono::milliseconds(std::rand() % 5000));
            terminated = true;
            task->request_early_termination(1);
        };

        std::thread exec_thread(exec_func);
        std::thread terminate_thread(terminate_func);
        exec_thread.join();
        terminate_thread.join();
    }
}

TEST_F(PipelineTaskTest, TEST_STATE_TRANSITION) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
    }
    // Only workers advance the task state, including on early termination.
    for (int i = 0; i < task->LEGAL_STATE_TRANSITION.size(); i++) {
        auto target = (PipelineTask::State)i;
        for (int j = 0; j < task->LEGAL_STATE_TRANSITION.size(); j++) {
            auto from = (PipelineTask::State)j;
            task->_exec_state = from;
            EXPECT_EQ(task->_state_transition(target).ok(),
                      task->LEGAL_STATE_TRANSITION[i].contains(from));
        }
    }

    // Cancellation can close a waiting task without executing it again.
    task->_exec_state = PipelineTask::State::RUNNABLE;
    auto dep = _query_ctx->get_execution_dependency();
    ASSERT_TRUE(task->_is_blocked_by(dep.get()));
    ASSERT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    ASSERT_TRUE(task->close(Status::OK()).ok());
    EXPECT_EQ(task->_blocked_dep, nullptr);
    EXPECT_EQ(task->_exec_state, PipelineTask::State::FINISHED);
    task->_request_sink_termination();
    dep->set_ready();
    EXPECT_EQ(_task_scheduler->_task_queue->take(0), task);
    EXPECT_EQ(task->_exec_state, PipelineTask::State::FINISHED);
    EXPECT_FALSE(task->_state_transition(PipelineTask::State::RUNNABLE).ok());

    ASSERT_TRUE(task->finalize().ok());
    task->wake_up();
    EXPECT_EQ(_task_scheduler->_task_queue->take(0), task);
    EXPECT_EQ(task->_exec_state, PipelineTask::State::FINALIZED);
    EXPECT_FALSE(task->_state_transition(PipelineTask::State::RUNNABLE).ok());
}

TEST_F(PipelineTaskTest, WakeSubmissionCanOverlapFinalize) {
    auto scheduler = std::make_unique<PausingSubmitTaskScheduler>();
    auto* scheduler_ptr = scheduler.get();
    _query_ctx->_task_scheduler = scheduler_ptr;
    Defer restore_scheduler {[&]() { _query_ctx->_task_scheduler = _task_scheduler.get(); }};

    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    OperatorPtr source_op;
    source_op.reset(new DummyOperator());
    EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

    int op_id = 1;
    int node_id = 2;
    int dest_id = 3;
    DataSinkOperatorPtr sink_op;
    sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
    EXPECT_TRUE(pip->set_sink(sink_op).ok());

    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;

    std::vector<TScanRangeParams> scan_range;
    int sender_id = 0;
    TDataSink tsink;
    EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
    auto dep = std::make_shared<Dependency>(0, 0, "test_dep", false);
    task->_execution_dependencies.push_back(dep);
    ASSERT_TRUE(task->_is_blocked_by(dep.get()));
    EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);

    std::promise<void> wake_up_reached_promise;
    auto wake_up_reached = wake_up_reached_promise.get_future();
    std::promise<void> release_wake_up_promise;
    auto release_wake_up = release_wake_up_promise.get_future();
    scheduler_ptr->on_submit = [&](PipelineTaskSPtr submitted_task) {
        wake_up_reached_promise.set_value();
        EXPECT_EQ(release_wake_up.wait_for(std::chrono::seconds(30)), std::future_status::ready);
        EXPECT_EQ(submitted_task.get(), task.get());
        EXPECT_TRUE(task->is_finalized());
    };

    std::thread unblock_thread([&]() { task->request_early_termination(1); });
    EXPECT_EQ(wake_up_reached.wait_for(std::chrono::seconds(10)), std::future_status::ready);

    // The callback owns no task lock. Teardown can finish before submit returns.
    auto close_finalize = std::async(std::launch::async, [&]() {
        auto execution_lock = task->try_acquire_execution_lock();
        ASSERT_TRUE(execution_lock);
        EXPECT_TRUE(task->close(Status::OK()).ok());
        EXPECT_TRUE(task->finalize().ok());
    });
    EXPECT_EQ(close_finalize.wait_for(std::chrono::seconds(10)), std::future_status::ready);

    release_wake_up_promise.set_value();
    unblock_thread.join();
    close_finalize.get();

    EXPECT_EQ(scheduler_ptr->submit_count(), 1);
    EXPECT_EQ(task->_exec_state, PipelineTask::State::FINALIZED);
    EXPECT_EQ(task->_sink, nullptr);
    EXPECT_TRUE(task->_operators.empty());
}

TEST_F(PipelineTaskTest, BusyTaskSkipsSinkInspectionAndDetailedDiagnostics) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    OperatorPtr source_op;
    source_op.reset(new DummyOperator());
    EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

    int op_id = 1;
    int node_id = 2;
    int dest_id = 3;
    DataSinkOperatorPtr sink_op;
    sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
    EXPECT_TRUE(pip->set_sink(sink_op).ok());

    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);

    std::vector<TScanRangeParams> scan_range;
    int sender_id = 0;
    TDataSink tsink;
    ASSERT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
    _runtime_state->get_sink_local_state()->cast<DummySinkLocalState>()._is_finished = true;
    auto* read = task->_read_dependencies.front().front().get();
    read->block();
    _context->_tasks.emplace_back().emplace_back(task, nullptr);
    Defer remove_task {[&] { _context->_tasks.pop_back(); }};
    {
        auto execution_lock = task->try_acquire_execution_lock();
        ASSERT_TRUE(execution_lock);
        ASSERT_TRUE(completes_while_locked(execution_lock, [&] {
            task->stop_if_finished();
            EXPECT_NE(task->debug_string().find("execution busy"), std::string::npos);
            bool busy = false;
            EXPECT_EQ(_context->get_revocable_size(&busy), 0);
            EXPECT_TRUE(busy);
        }));
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(read->ready());
    }

    bool busy = false;
    EXPECT_EQ(_context->get_revocable_size(&busy), 0);
    EXPECT_FALSE(busy);

    // The next scan can inspect the sink and signal the wait. Only the worker terminates it.
    task->stop_if_finished();
    EXPECT_TRUE(task->_early_termination_requested());
    EXPECT_TRUE(read->ready());
    EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._terminated);
    {
        auto execution_lock = task->try_acquire_execution_lock();
        ASSERT_TRUE(execution_lock);
        ASSERT_TRUE(task->close(Status::OK()).ok());
        // Timeout cancellation can dump the fragment before the worker calls finalize().
        EXPECT_NE(_context->debug_string().find("operators: "), std::string::npos);
        EXPECT_FALSE(can_lock_from_another_thread(*task));
        ASSERT_TRUE(task->finalize().ok());
    }
    EXPECT_EQ(task->_sink, nullptr);
    task->stop_if_finished();
    EXPECT_EQ(task->_early_termination_source.load(),
              PipelineTask::EarlyTerminationSource::SINK_FINISHED);

    // A late downstream request can update the source without reviving the task.
    task->request_early_termination(2);
    EXPECT_EQ(task->_early_termination_description(), "downstream pipeline 2");
    EXPECT_TRUE(task->is_finalized());
}

TEST_F(PipelineTaskTest, EarlyTerminationWakesOnlyTheTargetMemoryWaiter) {
    auto pipeline = std::make_shared<Pipeline>(0, 1, 1);
    OperatorPtr source(new DummyOperator());
    ASSERT_TRUE(pipeline->add_operator(source, 1).ok());
    DataSinkOperatorPtr sink(new DummySinkOperatorX(1, 2, 3));
    ASSERT_TRUE(pipeline->set_sink(sink).ok());
    RuntimeProfile profile("memory wait");
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task =
            std::make_shared<PipelineTask>(pipeline, 0, _runtime_state.get(), _context, &profile,
                                           decltype(PipelineTask::_shared_state_map) {}, 0);
    ASSERT_TRUE(task->prepare({}, 0, TDataSink {}).ok());
    _query_ctx->get_execution_dependency()->set_ready();
    _query_ctx->set_memory_sufficient(false);
    const auto& memory = _query_ctx->get_memory_sufficient_dependency();
    int sibling_wakes = 0;
    ASSERT_TRUE(memory->is_blocked([&] { ++sibling_wakes; }));

    {
        auto lock = task->try_acquire_execution_lock();
        ASSERT_TRUE(lock);
        bool done = false;
        ASSERT_TRUE(task->execute(&done).ok());
        ASSERT_FALSE(done);
        ASSERT_EQ(task->_blocked_dep, memory.get());
        ASSERT_TRUE(completes_while_locked(lock, [&] { task->request_early_termination(1); }));
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        EXPECT_FALSE(memory->ready());
        EXPECT_EQ(sibling_wakes, 0);
    }
    ASSERT_EQ(_task_scheduler->submit_count(), 1);
    ASSERT_EQ(_task_scheduler->_task_queue->take(0), task);
    {
        auto lock = task->try_acquire_execution_lock();
        ASSERT_TRUE(lock);
        bool done = false;
        ASSERT_TRUE(task->execute(&done).ok());
        ASSERT_TRUE(done);
        EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._terminated);
        ASSERT_TRUE(task->close(Status::OK()).ok());
        ASSERT_TRUE(task->finalize().ok());
    }

    // A late request can enqueue the finalized task, but must leave other waiters paused.
    task->request_early_termination(2);
    ASSERT_EQ(_task_scheduler->_task_queue->take(0), task);
    EXPECT_TRUE(task->is_finalized());
    EXPECT_FALSE(memory->ready());
    EXPECT_EQ(sibling_wakes, 0);
    task.reset();
    _query_ctx->set_memory_sufficient(true);
    EXPECT_EQ(sibling_wakes, 1);
    EXPECT_EQ(_task_scheduler->submit_count(), 2);
}

TEST_F(PipelineTaskTest, CancelBypassesRequiredFinishWhileBusy) {
    auto stream_mgr = scoped_load_stream_mgr();
    auto pipeline = std::make_shared<Pipeline>(0, 1, 1);
    OperatorPtr source(new DummyOperator());
    ASSERT_TRUE(pipeline->add_operator(source, 1).ok());
    DataSinkOperatorPtr sink(new DummySinkOperatorX(1, 2, 3));
    ASSERT_TRUE(pipeline->set_sink(sink).ok());
    RuntimeProfile profile("required finish");
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task =
            std::make_shared<PipelineTask>(pipeline, 0, _runtime_state.get(), _context, &profile,
                                           decltype(PipelineTask::_shared_state_map) {}, 0);
    ASSERT_TRUE(task->prepare({}, 0, TDataSink {}).ok());
    auto finish = std::make_shared<CountedFinishDependency>(1, 2, "required finish");
    finish->require_finish_after_downstream_closes();
    finish->add();
    task->_finish_dependencies.push_back(finish);
    // Fragment cancellation collects load errors from both fragment and task runtime states.
    _context->_runtime_state = std::make_unique<MockRuntimeState>(
            _query_id, _context->get_fragment_id(), _query_options, _query_ctx->query_globals,
            ExecEnv::GetInstance(), _query_ctx.get());
    _context->_tasks.emplace_back().emplace_back(task, std::move(_runtime_state));
    _context->_total_tasks = 1;
    _query_ctx->set_pipeline_context(_context->get_fragment_id(), _context);
    auto execution_lock = task->try_acquire_execution_lock();
    ASSERT_TRUE(execution_lock);
    ASSERT_TRUE(task->_is_blocked_by(finish.get()));
    task->request_early_termination(1);
    EXPECT_FALSE(finish->ready());
    EXPECT_FALSE(task->_early_termination_requested());

    _query_ctx->set_memory_sufficient(false);
    ASSERT_TRUE(completes_while_locked(execution_lock, [&] {
        _query_ctx->cancel(Status::Cancelled("cancel during RF sync"));
    }));
    EXPECT_TRUE(_query_ctx->get_memory_sufficient_dependency()->ready());
    EXPECT_TRUE(finish->ready());
    EXPECT_FALSE(task->_early_termination_requested());
    EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    EXPECT_EQ(_task_scheduler->submit_count(), 1);
    EXPECT_EQ(_task_scheduler->_task_queue->take(0), task);
    finish->sub();
}

TEST_F(PipelineTaskTest, SubmitDuringCloseDoesNotInspectOperators) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    OperatorPtr source_op;
    source_op.reset(new DummyOperator());
    EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

    int op_id = 1;
    int node_id = 2;
    int dest_id = 3;
    std::atomic<int> blockable_checks = 0;
    DataSinkOperatorPtr sink_op;
    sink_op.reset(new CountingBlockableSinkOperator(op_id, node_id, dest_id, &blockable_checks));
    EXPECT_TRUE(pip->set_sink(sink_op).ok());

    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;

    std::vector<TScanRangeParams> scan_range;
    int sender_id = 0;
    TDataSink tsink;
    EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
    EXPECT_TRUE(task->close(Status::OK()).ok());
    EXPECT_EQ(task->_exec_state, PipelineTask::State::FINISHED);
    EXPECT_NE(task->_sink, nullptr);
    EXPECT_FALSE(task->_operators.empty());

    HybridTaskScheduler scheduler(1, 1, "test_hybrid_task_scheduler", nullptr);
    EXPECT_TRUE(scheduler.submit(task).ok());
    EXPECT_EQ(scheduler._simple_scheduler._task_queue._prio_task_queues.front()
                      ._total_task_size.load(),
              1);
    EXPECT_EQ(blockable_checks.load(std::memory_order_relaxed), 0);
    EXPECT_TRUE(task->finalize().ok());
    scheduler.stop();
}

TEST_F(PipelineTaskTest, WakeRoutesBlockingWorkOnWorker) {
    class BlockingTask final : public PipelineTask {
    public:
        using PipelineTask::PipelineTask;
        std::unique_lock<std::recursive_mutex> try_acquire_execution_lock() const override {
            auto lock = PipelineTask::try_acquire_execution_lock();
            if (!lock && !observed_busy.exchange(true)) {
                busy.set_value();
            }
            return lock;
        }

        bool _refresh_blockable_hint() override {
            EXPECT_FALSE(PipelineTaskTest::can_lock_from_another_thread(*this));
            _blockable_hint.store(blockable);
            if (++checks == 1) {
                checked.set_value();
            }
            return blockable;
        }

        Status execute(bool* /*done*/) override {
            executed.set_value();
            return Status::OK();
        }

        mutable std::atomic<bool> observed_busy {false};
        mutable std::promise<void> busy;
        bool blockable = true;
        std::atomic<int> checks {0};
        std::promise<void> checked;
        std::promise<void> executed;
    };

    auto pipeline = std::make_shared<Pipeline>(0, 1, 1);
    OperatorPtr source(new DummyOperator());
    ASSERT_TRUE(pipeline->add_operator(source, 1).ok());
    DataSinkOperatorPtr sink(new DummySinkOperatorX(1, 2, 3));
    ASSERT_TRUE(pipeline->set_sink(sink).ok());
    RuntimeProfile profile("wake routing");
    _runtime_state->resize_op_id_to_local_state(-1);
    decltype(PipelineTask::_shared_state_map) shared_state_map;
    auto task = std::make_shared<BlockingTask>(pipeline, 0, _runtime_state.get(), _context,
                                               &profile, shared_state_map, 0);
    ASSERT_TRUE(task->prepare({}, 0, TDataSink {}).ok());
    HybridTaskScheduler scheduler(1, 1, "test_wake_routing", nullptr);
    _query_ctx->_task_scheduler = &scheduler;
    Defer cleanup {[&] {
        scheduler.stop();
        _query_ctx->_task_scheduler = _task_scheduler.get();
    }};
    auto busy = task->busy.get_future();
    auto checked = task->checked.get_future();
    auto execution_lock = task->try_acquire_execution_lock();
    ASSERT_TRUE(execution_lock);
    ASSERT_TRUE(task->_wait_to_start());
    _query_ctx->get_execution_dependency()->set_ready();
    EXPECT_EQ(task->checks.load(), 0);

    // Only start the simple pool, so we can inspect the handoff to the blocking pool.
    ASSERT_TRUE(scheduler._simple_scheduler.start().ok());
    // The first dequeue must requeue without inspecting operator state.
    ASSERT_EQ(busy.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_EQ(task->checks.load(), 0);
    execution_lock.unlock();
    ASSERT_EQ(checked.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    scheduler._simple_scheduler.stop();
    auto& queue = scheduler._blocking_scheduler._task_queue;
    ASSERT_EQ(queue._prio_task_queues.front()._total_task_size.load(), 1);
    ASSERT_EQ(queue.take(0), task);
    EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    EXPECT_EQ(task->checks.load(), 1);
    EXPECT_TRUE(task->try_acquire_execution_lock().owns_lock());

    // Resubmit with a stale hint. The simple queue is closed, so this can only
    // succeed if submit uses the cached decision without consulting operators.
    task->blockable = false;
    ASSERT_TRUE(scheduler.submit(task).ok());
    EXPECT_EQ(task->checks.load(), 1);
    ASSERT_EQ(queue._prio_task_queues.front()._total_task_size.load(), 1);

    // The blocking worker can execute simple work and correct the next submission.
    auto executed = task->executed.get_future();
    ASSERT_TRUE(scheduler._blocking_scheduler.start().ok());
    ASSERT_EQ(executed.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    scheduler._blocking_scheduler.stop();
    EXPECT_EQ(task->checks.load(), 2);
    EXPECT_FALSE(task->blockable_hint());
}

TEST_F(PipelineTaskTest, CancellationRoutesBlockingCloseToBlockingWorker) {
    auto pipeline = std::make_shared<Pipeline>(0, 1, 1);
    OperatorPtr source(new DummyOperator());
    ASSERT_TRUE(pipeline->add_operator(source, 1).ok());
    DataSinkOperatorPtr sink(new DummySinkOperatorX(1, 2, 3));
    ASSERT_TRUE(pipeline->set_sink(sink).ok());
    RuntimeProfile profile("cancel routing");
    _runtime_state->resize_op_id_to_local_state(-1);
    decltype(PipelineTask::_shared_state_map) shared_state_map;
    std::promise<std::string> close_status;
    auto closed = close_status.get_future();
    auto task =
            std::make_shared<ThrowStdExceptionTask>(pipeline, 0, _runtime_state.get(), _context,
                                                    &profile, shared_state_map, 0, &close_status);
    ASSERT_TRUE(task->prepare({}, 0, TDataSink {}).ok());
    pipeline->incr_created_tasks(0, task.get());
    _context->_pip_id_to_pipeline[pipeline->id()] = pipeline.get();
    _context->_total_tasks = 2;

    HybridTaskScheduler scheduler(1, 1, "test_cancel_routing", nullptr);
    _query_ctx->_task_scheduler = &scheduler;
    Defer cleanup {[&] {
        scheduler.stop();
        _query_ctx->_task_scheduler = _task_scheduler.get();
    }};
    // A spill can leave a blockable task with a stale simple hint. Cancellation
    // wakes it before the original task has had a chance to refresh the hint.
    ASSERT_TRUE(task->_wait_to_start());
    ASSERT_FALSE(task->blockable_hint());
    const auto reason = Status::Cancelled("cancel after spill");
    _query_ctx->cancel(reason);
    auto& queue = scheduler._simple_scheduler._task_queue;
    ASSERT_EQ(queue._prio_task_queues.front()._total_task_size.load(), 1);
    ASSERT_TRUE(scheduler.start().ok());
    ASSERT_EQ(closed.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    // Both workers checked the task, and close received the cancellation status
    // without calling execute(), which would have thrown.
    EXPECT_EQ(task->_checks, 2);
    EXPECT_EQ(closed.get(), reason.to_string());
}

TEST_F(PipelineTaskTest, TEST_SCHEDULER_CATCH_STD_EXCEPTION) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    OperatorPtr source_op;
    source_op.reset(new DummyOperator());
    EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

    int op_id = 1;
    int node_id = 2;
    int dest_id = 3;
    DataSinkOperatorPtr sink_op;
    sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
    EXPECT_TRUE(pip->set_sink(sink_op).ok());

    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _context->_runtime_state = std::move(_runtime_state);
    auto* runtime_state = _context->_runtime_state.get();
    runtime_state->resize_op_id_to_local_state(-1);
    std::promise<std::string> close_status;
    auto close_status_future = close_status.get_future();
    auto task = std::make_shared<ThrowStdExceptionTask>(pip, task_id, runtime_state, _context,
                                                        profile.get(), shared_state_map, task_id,
                                                        &close_status);
    task->_exec_time_slice = 10'000'000'000ULL;
    std::vector<TScanRangeParams> scan_range;
    int sender_id = 0;
    TDataSink tsink;
    ASSERT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
    pip->incr_created_tasks(task_id, task.get());
    _context->_pip_id_to_pipeline[pip->id()] = pip.get();
    _context->_total_tasks = 2;

    auto stream_mgr = scoped_load_stream_mgr();

    HybridTaskScheduler scheduler(1, 1, "test_hybrid_task_scheduler", nullptr);
    _query_ctx->_task_scheduler = &scheduler;
    Defer stop_scheduler {[&]() {
        scheduler.stop();
        _query_ctx->_task_scheduler = _task_scheduler.get();
    }};
    ASSERT_TRUE(scheduler.start().ok());
    ASSERT_TRUE(scheduler.submit(task).ok());
    ASSERT_EQ(close_status_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);

    auto close_status_string = close_status_future.get();
    EXPECT_NE(close_status_string.find("Catch std::exception: pipeline task std exception"),
              std::string::npos)
            << close_status_string;
    EXPECT_TRUE(_context->is_canceled());
}

TEST_F(PipelineTaskTest, WorkerDiscardsLateWakeAfterFinalization) {
    class LateWakeTask final : public PipelineTask {
    public:
        using PipelineTask::PipelineTask;
        bool is_finalized() const override {
            EXPECT_FALSE(PipelineTaskTest::can_lock_from_another_thread(*this));
            checked.set_value();
            return PipelineTask::is_finalized();
        }

        bool _refresh_blockable_hint() override {
            ADD_FAILURE() << "Worker inspected operators after finalization";
            return false;
        }

        mutable std::promise<void> checked;
    };

    auto pipeline = std::make_shared<Pipeline>(0, 1, 1);
    OperatorPtr source(new DummyOperator());
    ASSERT_TRUE(pipeline->add_operator(source, 1).ok());
    DataSinkOperatorPtr sink(new DummySinkOperatorX(1, 2, 3));
    ASSERT_TRUE(pipeline->set_sink(sink).ok());
    RuntimeProfile profile("late wake");
    _runtime_state->resize_op_id_to_local_state(-1);
    decltype(PipelineTask::_shared_state_map) shared_state_map;
    auto task = std::make_shared<LateWakeTask>(pipeline, 0, _runtime_state.get(), _context,
                                               &profile, shared_state_map, 0);
    ASSERT_TRUE(task->prepare({}, 0, TDataSink {}).ok());
    auto* read = task->_read_dependencies.front().front().get();
    read->block();
    ASSERT_TRUE(task->_is_blocked_by(read));
    ASSERT_TRUE(task->close(Status::OK()).ok());
    ASSERT_TRUE(task->finalize().ok());
    ASSERT_EQ(task->_sink, nullptr);

    HybridTaskScheduler scheduler(1, 1, "test_late_wake", nullptr);
    _query_ctx->_task_scheduler = &scheduler;
    Defer cleanup {[&] {
        scheduler.stop();
        _query_ctx->_task_scheduler = _task_scheduler.get();
    }};
    auto checked = task->checked.get_future();
    // Fragment cancellation can reach this task after its worker has finalized it.
    task->unblock_on_cancel();
    EXPECT_TRUE(read->ready());
    EXPECT_FALSE(task->_early_termination_requested());
    auto& queue = scheduler._simple_scheduler._task_queue;
    ASSERT_EQ(queue._prio_task_queues.front()._total_task_size.load(), 1);
    ASSERT_TRUE(scheduler._simple_scheduler.start().ok());
    ASSERT_EQ(checked.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    scheduler._simple_scheduler.stop();
    expect_empty_queues(scheduler);
    EXPECT_TRUE(task->try_acquire_execution_lock().owns_lock());
    EXPECT_EQ(task->_exec_state, PipelineTask::State::FINALIZED);
}

TEST_F(PipelineTaskTest, TEST_SINK_FINISHED) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
    }
    _query_ctx->get_execution_dependency()->set_ready();
    {
        auto& is_finished =
                _runtime_state->get_sink_local_state()->cast<DummySinkLocalState>()._is_finished;
        std::promise<void> started;
        auto exec_func = [&]() {
            auto execution_lock = task->try_acquire_execution_lock();
            started.set_value();
            ASSERT_TRUE(execution_lock);
            bool done = false;
            EXPECT_TRUE(task->execute(&done).ok());
            EXPECT_TRUE(is_finished);
            EXPECT_TRUE(task->_eos);
            EXPECT_TRUE(done);
            EXPECT_TRUE(task->_early_termination_requested());
            EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._terminated);
            EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._terminated);
            EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        };

        auto finish_func = [&]() {
            // Sleep 0~5000ms randomly.
            std::this_thread::sleep_for(std::chrono::milliseconds(std::rand() % 5000));
            is_finished = true;
        };

        auto finish_check_func = [&]() {
            while (!is_finished) {
                task->stop_if_finished();
            }
        };

        // Make sure `debug_string` will not be blocked.
        auto debug_string_func = [&]() {
            while (!is_finished) {
                static_cast<void>(task->debug_string());
            }
        };

        std::thread exec_thread(exec_func);
        started.get_future().wait();
        std::thread finish_thread(finish_func);
        std::thread finish_check_thread(finish_check_func);
        std::thread debug_string_thread(debug_string_func);
        exec_thread.join();
        finish_thread.join();
        finish_check_thread.join();
        debug_string_thread.join();
    }
}

TEST_F(PipelineTaskTest, TEST_SINK_EOF) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
    }
    _query_ctx->get_execution_dependency()->set_ready();
    {
        task->_operators.front()->cast<DummyOperator>()._eos = true;
        task->_sink->cast<DummySinkOperatorX>()._return_eof = true;
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._return_eof);
        EXPECT_TRUE(task->_eos);
        EXPECT_TRUE(done);
        EXPECT_TRUE(task->_early_termination_requested());
        EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._terminated);
        EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._terminated);
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
    }
}

TEST_F(PipelineTaskTest, TEST_RESERVE_MEMORY) {
    {
        _query_options = TQueryOptionsBuilder()
                                 .set_enable_local_exchange(true)
                                 .set_enable_local_shuffle(true)
                                 .set_runtime_filter_max_in_num(15)
                                 .set_enable_reserve_memory(true)
                                 .build();
        auto fe_address = TNetworkAddress();
        fe_address.hostname = LOCALHOST;
        fe_address.port = DUMMY_PORT;
        _query_ctx =
                QueryContext::create(_query_id, ExecEnv::GetInstance(), _query_options, fe_address,
                                     true, fe_address, QuerySource::INTERNAL_FRONTEND);
        _task_scheduler = std::make_unique<MockTaskScheduler>();
        _query_ctx->_task_scheduler = _task_scheduler.get();
        _build_fragment_context();

        TWorkloadGroupInfo twg_info;
        twg_info.__set_id(0);
        twg_info.__set_name("_dummpy_workload_group");
        twg_info.__set_version(0);

        WorkloadGroupInfo workload_group_info = WorkloadGroupInfo::parse_topic_info(twg_info);

        ((MockRuntimeState*)_runtime_state.get())->_workload_group =
                std::make_shared<WorkloadGroup>(workload_group_info);
        ((MockThreadMemTrackerMgr*)thread_context()->thread_mem_tracker_mgr.get())
                ->_test_low_memory = true;
    }
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    Dependency* read_dep;
    Dependency* write_dep;
    Dependency* source_finish_dep;
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
        read_dep = _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                           .value()
                           ->dependencies()
                           .front();
        write_dep = _runtime_state->get_sink_local_state()->dependencies().front();
    }
    {
        _query_ctx->get_execution_dependency()->set_ready();
        // Task is blocked by read dependency.
        read_dep->block();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(task->_read_dependencies.empty());
        EXPECT_FALSE(task->_write_dependencies.empty());
        EXPECT_FALSE(task->_finish_dependencies.empty());
        EXPECT_TRUE(task->_opened);
        EXPECT_FALSE(read_dep->ready());
        EXPECT_TRUE(write_dep->ready());
        EXPECT_FALSE(read_dep->_callbacks.empty());
        source_finish_dep =
                _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                        .value()
                        ->finishdependency();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    }
    {
        // set low memory mode and do not pause.
        read_dep->set_ready();
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        // Not check low memory mode here, because we temporary not use this feature, the
        // system buffer should be checked globally.
        // EXPECT_TRUE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        // EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        // EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
    }
    {
        // set low memory mode and do not pause.
        task->_operators.front()->cast<DummyOperator>()._eos = true;
        _query_ctx->resource_ctx()->task_controller()->set_low_memory_mode(false);
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        // EXPECT_TRUE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        // EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        // EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_TRUE(task->_eos);
        EXPECT_TRUE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(task->_spilling);
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
    }
}

// Test for reserve memory fail for non-spillable task. It will not affect anything, the query
// will continue to run. And will disable reserve memory, so that the query will failed when allocated
// memory > limit.
TEST_F(PipelineTaskTest, TEST_RESERVE_MEMORY_FAIL) {
    {
        _query_options = TQueryOptionsBuilder()
                                 .set_enable_local_exchange(true)
                                 .set_enable_local_shuffle(true)
                                 .set_runtime_filter_max_in_num(15)
                                 .set_enable_reserve_memory(true)
                                 .set_enable_spill(false)
                                 .build();
        auto fe_address = TNetworkAddress();
        fe_address.hostname = LOCALHOST;
        fe_address.port = DUMMY_PORT;
        _query_ctx =
                QueryContext::create(_query_id, ExecEnv::GetInstance(), _query_options, fe_address,
                                     true, fe_address, QuerySource::INTERNAL_FRONTEND);
        _task_scheduler = std::make_unique<MockTaskScheduler>();
        _query_ctx->_task_scheduler = _task_scheduler.get();
        _build_fragment_context();

        TWorkloadGroupInfo twg_info;
        twg_info.__set_id(0);
        twg_info.__set_name("_dummpy_workload_group");
        twg_info.__set_version(0);

        WorkloadGroupInfo workload_group_info = WorkloadGroupInfo::parse_topic_info(twg_info);

        ((MockRuntimeState*)_runtime_state.get())->_workload_group =
                std::make_shared<WorkloadGroup>(workload_group_info);
        ((MockThreadMemTrackerMgr*)thread_context()->thread_mem_tracker_mgr.get())
                ->_test_low_memory = true;

        ExecEnv::GetInstance()->_workload_group_manager = new MockWorkloadGroupMgr();
    }
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    Dependency* read_dep;
    Dependency* write_dep;
    Dependency* source_finish_dep;
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        sink_op->_spillable = true;
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
        read_dep = _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                           .value()
                           ->dependencies()
                           .front();
        write_dep = _runtime_state->get_sink_local_state()->dependencies().front();
    }
    {
        _query_ctx->get_execution_dependency()->set_ready();
        // Task is blocked by read dependency.
        read_dep->block();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(task->_read_dependencies.empty());
        EXPECT_FALSE(task->_write_dependencies.empty());
        EXPECT_FALSE(task->_finish_dependencies.empty());
        EXPECT_TRUE(task->_opened);
        EXPECT_FALSE(read_dep->ready());
        EXPECT_TRUE(write_dep->ready());
        EXPECT_FALSE(read_dep->_callbacks.empty());
        source_finish_dep =
                _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                        .value()
                        ->finishdependency();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    }
    {
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size =
                SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size =
                SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
    }
    {
        // Reserve failed and but not enable spill disk, so that the query will continue to run.
        read_dep->set_ready();
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        EXPECT_FALSE(task->_spilling);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_FALSE(task->_eos);
        // Not enable spill disk, so that task will not be paused.
        EXPECT_FALSE(task->_spilling);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->is_enable_reserve_memory());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_FALSE(
                ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused);
    }
    {
        // Reserve failed .
        task->_operators.front()->cast<DummyOperator>()._disable_reserve_mem = true;
        task->_spilling = false;
        task->_operators.front()->cast<DummyOperator>()._eos = true;
        ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused = false;
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_TRUE(task->_eos);
        EXPECT_FALSE(task->_spilling);
        EXPECT_TRUE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->is_enable_reserve_memory());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_FALSE(
                ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused);
    }
    {
        // Reserve failed and paused.
        ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused = false;
        task->_sink->cast<DummySinkOperatorX>()._disable_reserve_mem = true;
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_TRUE(task->_eos);
        EXPECT_FALSE(task->_spilling);
        EXPECT_TRUE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->is_enable_reserve_memory());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_FALSE(
                ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused);
    }
    delete ExecEnv::GetInstance()->_workload_group_manager;
    ExecEnv::GetInstance()->_workload_group_manager = nullptr;
}

// Test reserve memory fail for spillable pipeline task
TEST_F(PipelineTaskTest, TEST_RESERVE_MEMORY_FAIL_SPILLABLE) {
    {
        _query_options = TQueryOptionsBuilder()
                                 .set_enable_local_exchange(true)
                                 .set_enable_local_shuffle(true)
                                 .set_runtime_filter_max_in_num(15)
                                 .set_enable_reserve_memory(true)
                                 .set_enable_spill(true)
                                 .build();
        auto fe_address = TNetworkAddress();
        fe_address.hostname = LOCALHOST;
        fe_address.port = DUMMY_PORT;
        _query_ctx =
                QueryContext::create(_query_id, ExecEnv::GetInstance(), _query_options, fe_address,
                                     true, fe_address, QuerySource::INTERNAL_FRONTEND);
        _task_scheduler = std::make_unique<MockTaskScheduler>();
        _query_ctx->_task_scheduler = _task_scheduler.get();
        _build_fragment_context();

        TWorkloadGroupInfo twg_info;
        twg_info.__set_id(0);
        twg_info.__set_name("_dummpy_workload_group");
        twg_info.__set_version(0);

        WorkloadGroupInfo workload_group_info = WorkloadGroupInfo::parse_topic_info(twg_info);

        ((MockRuntimeState*)_runtime_state.get())->_workload_group =
                std::make_shared<WorkloadGroup>(workload_group_info);
        ((MockThreadMemTrackerMgr*)thread_context()->thread_mem_tracker_mgr.get())
                ->_test_low_memory = true;

        ExecEnv::GetInstance()->_workload_group_manager = new MockWorkloadGroupMgr();
        EXPECT_TRUE(_runtime_state->enable_spill());
    }
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    Dependency* read_dep;
    Dependency* write_dep;
    Dependency* source_finish_dep;
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        sink_op->_spillable = true;
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_GT(task->_execution_dependencies.size(), 1);
        read_dep = _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                           .value()
                           ->dependencies()
                           .front();
        write_dep = _runtime_state->get_sink_local_state()->dependencies().front();
    }
    {
        _query_ctx->get_execution_dependency()->set_ready();
        // Task is blocked by read dependency.
        read_dep->block();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_FALSE(task->_read_dependencies.empty());
        EXPECT_FALSE(task->_write_dependencies.empty());
        EXPECT_FALSE(task->_finish_dependencies.empty());
        EXPECT_TRUE(task->_opened);
        EXPECT_FALSE(read_dep->ready());
        EXPECT_TRUE(write_dep->ready());
        EXPECT_FALSE(read_dep->_callbacks.empty());
        source_finish_dep =
                _runtime_state->get_local_state_result(task->_operators.front()->operator_id())
                        .value()
                        ->finishdependency();
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
    }
    {
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size =
                SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size =
                SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
    }
    {
        // Reserve failed and enable spill disk, so that the query be paused.
        read_dep->set_ready();
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_EQ(task->_exec_state, PipelineTask::State::BLOCKED);
        EXPECT_FALSE(task->_spilling);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_FALSE(task->_eos);
        // Not enable spill disk, so that task will not be paused.
        EXPECT_TRUE(task->_spilling);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_TRUE(_query_ctx->resource_ctx()->task_controller()->is_enable_reserve_memory());
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_TRUE(
                ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused);
    }
    {
        // The reservations succeed now. The query made progress: the wait that a reservation
        // failed for process memory may have started is ended, and the task is not paused.
        ((MockThreadMemTrackerMgr*)thread_context()->thread_mem_tracker_mgr.get())
                ->_test_low_memory = false;
        _query_ctx->resource_ctx()->task_controller()->start_process_memory_wait(1);
        EXPECT_EQ(_query_ctx->resource_ctx()->task_controller()->process_memory_wait_start_ms(), 1);
        task->_spilling = false;
        ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused = false;
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_spilling);
        EXPECT_TRUE(_query_ctx->resource_ctx()->task_controller()->is_enable_reserve_memory());
        EXPECT_FALSE(
                ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused);
        EXPECT_EQ(_query_ctx->resource_ctx()->task_controller()->process_memory_wait_start_ms(), 0);
        ((MockThreadMemTrackerMgr*)thread_context()->thread_mem_tracker_mgr.get())
                ->_test_low_memory = true;
    }
    {
        // Reserve failed and paused.
        task->_operators.front()->cast<DummyOperator>()._disable_reserve_mem = true;
        task->_spilling = false;
        task->_operators.front()->cast<DummyOperator>()._eos = true;
        ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused = false;
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_TRUE(task->_eos);
        EXPECT_TRUE(task->_spilling);
        EXPECT_EQ(task->get_revocable_size(), 2 * (SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1));
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_TRUE(_query_ctx->resource_ctx()->task_controller()->is_enable_reserve_memory());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_TRUE(
                ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused);
    }
    {
        ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused = false;
        // Disable reserve memory, so that the get_reserve_mem_size == 0, so that reserve will always success
        task->_sink->cast<DummySinkOperatorX>()._disable_reserve_mem = true;
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_FALSE(_query_ctx->resource_ctx()->task_controller()->low_memory_mode());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._low_memory_mode);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._low_memory_mode);
        EXPECT_TRUE(task->_eos);
        EXPECT_FALSE(task->_spilling);
        EXPECT_TRUE(done);
        EXPECT_FALSE(task->_early_termination_requested());
        EXPECT_TRUE(_query_ctx->resource_ctx()->task_controller()->is_enable_reserve_memory());
        EXPECT_TRUE(source_finish_dep->ready());
        EXPECT_TRUE(source_finish_dep->_callbacks.empty());
        EXPECT_EQ(task->_exec_state, PipelineTask::State::RUNNABLE);
        EXPECT_FALSE(
                ((MockWorkloadGroupMgr*)ExecEnv::GetInstance()->_workload_group_manager)->_paused);
    }
    delete ExecEnv::GetInstance()->_workload_group_manager;
    ExecEnv::GetInstance()->_workload_group_manager = nullptr;
}

TEST_F(PipelineTaskTest, TEST_INJECT_SHARED_STATE) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        // 1. create and set the source operator of multi_cast_data_stream_source for new pipeline
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    {
        // `_sink_shared_state` is created in constructor.
        EXPECT_NE(task->_sink_shared_state, nullptr);
        task->_sink_shared_state = nullptr;
    }
    {
        std::shared_ptr<BasicSharedState> shared_state = nullptr;
        EXPECT_FALSE(task->inject_shared_state(shared_state));
    }
    {
        auto shared_state = BasicSharedState::create_shared();
        shared_state->related_op_ids.insert(0);
        EXPECT_TRUE(task->inject_shared_state(shared_state));
    }
    {
        auto shared_state = BasicSharedState::create_shared();
        shared_state->related_op_ids.insert(3);
        EXPECT_TRUE(task->inject_shared_state(shared_state));
    }
    {
        auto shared_state = BasicSharedState::create_shared();
        shared_state->related_op_ids.insert(1);
        EXPECT_FALSE(task->inject_shared_state(shared_state));
    }
}

TEST_F(PipelineTaskTest, TEST_SHOULD_TRIGGER_REVOKING) {
    {
        _query_options = TQueryOptionsBuilder()
                                 .set_enable_local_exchange(true)
                                 .set_enable_local_shuffle(true)
                                 .set_runtime_filter_max_in_num(15)
                                 .set_enable_reserve_memory(true)
                                 .set_enable_spill(true)
                                 .build();
        auto fe_address = TNetworkAddress();
        fe_address.hostname = LOCALHOST;
        fe_address.port = DUMMY_PORT;
        _query_ctx =
                QueryContext::create(_query_id, ExecEnv::GetInstance(), _query_options, fe_address,
                                     true, fe_address, QuerySource::INTERNAL_FRONTEND);
        _task_scheduler = std::make_unique<MockTaskScheduler>();
        _query_ctx->_task_scheduler = _task_scheduler.get();
        _build_fragment_context();
    }
    TWorkloadGroupInfo twg_info;
    twg_info.__set_id(0);
    twg_info.__set_name("test_wg");
    twg_info.__set_version(0);
    auto wg = std::make_shared<WorkloadGroup>(WorkloadGroupInfo::parse_topic_info(twg_info));
    const int64_t wg_mem_limit = 1000LL * 1024 * 1024; // 1 GB
    wg->_memory_limit = wg_mem_limit;
    wg->_memory_low_watermark = 50;  // 50%
    wg->_memory_high_watermark = 80; // 80%
    wg->_total_mem_used = 0;
    _query_ctx->_resource_ctx->set_workload_group(wg);

    auto query_mem_tracker = _query_ctx->query_mem_tracker();
    query_mem_tracker->set_limit(wg_mem_limit);

    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(1, 2, 3));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);

    // reserve_size that passes the (reserve * parallelism > query_limit / 5) gate
    const size_t reserve_size = wg_mem_limit / 4; // 250MB > threshold of 200MB

    // Case 1: spill disabled -> false
    {
        ((MockRuntimeState*)_runtime_state.get())->set_enable_spill(false);
        EXPECT_FALSE(task->_should_trigger_revoking(reserve_size));
        ((MockRuntimeState*)_runtime_state.get())->set_enable_spill(true);
    }
    // Case 2: no workload group -> false
    {
        _query_ctx->_resource_ctx->set_workload_group(nullptr);
        EXPECT_FALSE(task->_should_trigger_revoking(reserve_size));
        _query_ctx->_resource_ctx->set_workload_group(wg);
    }
    // Case 3: effective query_limit = 0 (both tracker limit <= 0 and wg limit = 0) -> false
    {
        wg->_memory_limit = 0;
        query_mem_tracker->set_limit(-1);
        EXPECT_FALSE(task->_should_trigger_revoking(reserve_size));
        wg->_memory_limit = wg_mem_limit;
        query_mem_tracker->set_limit(wg_mem_limit);
    }
    // Case 4: reserve_size too small (reserve * parallelism <= query_limit / 5) -> false
    { EXPECT_FALSE(task->_should_trigger_revoking(wg_mem_limit / 5)); }
    // Case 5: no memory pressure (neither query tracker nor wg watermark) -> false
    {
        // consumption + reserve = 100MB + 250MB = 350MB < 90% of 1GB (900MB); wg not at watermark
        query_mem_tracker->consume(100LL * 1024 * 1024);
        EXPECT_FALSE(task->_should_trigger_revoking(reserve_size));
        query_mem_tracker->release(100LL * 1024 * 1024);
    }
    // Case 6: high memory pressure via query tracker, no revocable memory -> false
    {
        // consumption + reserve >= 90% of query_limit
        const int64_t consumption = int64_t(0.9 * wg_mem_limit) - int64_t(reserve_size) + 1;
        query_mem_tracker->consume(consumption);
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
        EXPECT_FALSE(task->_should_trigger_revoking(reserve_size));
        query_mem_tracker->release(consumption);
    }
    // Case 7: high pressure via query tracker, sufficient revocable -> true
    {
        const int64_t consumption = int64_t(0.9 * wg_mem_limit) - int64_t(reserve_size) + 1;
        query_mem_tracker->consume(consumption);
        // total revocable >= 20% of query_limit = 200MB (100MB each from op and sink)
        const size_t revocable = int64_t(0.2 * wg_mem_limit) / 2;
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = revocable;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = revocable;
        EXPECT_TRUE(task->_should_trigger_revoking(reserve_size));
        query_mem_tracker->release(consumption);
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
    }
    // Case 8: high pressure via wg low watermark, sufficient revocable -> true
    {
        // wg total_mem_used > 50% of wg_limit -> low watermark triggered
        wg->_total_mem_used = int64_t(0.51 * wg_mem_limit);
        const size_t revocable = int64_t(0.2 * wg_mem_limit) / 2;
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = revocable;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = revocable;
        EXPECT_TRUE(task->_should_trigger_revoking(reserve_size));
        wg->_total_mem_used = 0;
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
    }
    // Case 9: high pressure via wg high watermark, sufficient revocable -> true
    {
        // wg total_mem_used > 80% of wg_limit -> high watermark triggered
        wg->_total_mem_used = int64_t(0.81 * wg_mem_limit);
        const size_t revocable = int64_t(0.2 * wg_mem_limit) / 2;
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = revocable;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = revocable;
        EXPECT_TRUE(task->_should_trigger_revoking(reserve_size));
        wg->_total_mem_used = 0;
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
    }
    // Case 10: query_limit capped to wg limit when tracker limit > wg limit -> no extra pressure
    {
        // effective limit = wg_mem_limit; reserve = wg_mem_limit/4 > threshold (wg_mem_limit/5)
        // but no consumption added, so no pressure -> false
        query_mem_tracker->set_limit(wg_mem_limit * 2);
        wg->_memory_limit = wg_mem_limit;
        EXPECT_FALSE(task->_should_trigger_revoking(reserve_size));
        query_mem_tracker->set_limit(wg_mem_limit);
    }
}

TEST_F(PipelineTaskTest, TEST_DO_REVOKE_MEMORY) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(1, 2, 3));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
        _query_ctx->get_execution_dependency()->set_ready();
    }
    // Case 1: fragment context expired -> InternalError
    {
        task->_fragment_context = std::weak_ptr<PipelineFragmentContext>();
        EXPECT_FALSE(task->do_revoke_memory().ok());
        // Restore the fragment context
        task->_fragment_context = _context;
    }
    // Case 2: operators below MIN threshold -> no revoke_memory called
    {
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
        EXPECT_TRUE(task->do_revoke_memory().ok());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._revoke_called);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._revoke_called);
    }
    // Case 3: operator has sufficient revocable memory -> operator revoke_memory called
    {
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size =
                SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
        task->_operators.front()->cast<DummyOperator>()._revoke_called = false;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revoke_called = false;
        EXPECT_TRUE(task->do_revoke_memory().ok());
        EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._revoke_called);
        EXPECT_FALSE(task->_sink->cast<DummySinkOperatorX>()._revoke_called);
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_operators.front()->cast<DummyOperator>()._revoke_called = false;
    }
    // Case 4: sink has sufficient revocable memory -> sink revoke_memory called
    {
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_operators.front()->cast<DummyOperator>()._revoke_called = false;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size =
                SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
        task->_sink->cast<DummySinkOperatorX>()._revoke_called = false;
        EXPECT_TRUE(task->do_revoke_memory().ok());
        EXPECT_FALSE(task->_operators.front()->cast<DummyOperator>()._revoke_called);
        EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._revoke_called);
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revoke_called = false;
    }
    // Case 5: a failed revocation and a discarded one each complete their share.
    {
        int callbacks = 0;
        auto spill_ctx = std::make_shared<SpillContext>(
                2, _query_id, [&callbacks](SpillContext*) { ++callbacks; });
        {
            RevokableTask discarded(task, spill_ctx);
            {
                RevokableTask failed(task, spill_ctx);
                task->_fragment_context.reset();
                bool done = false;
                EXPECT_FALSE(failed.execute(&done).ok());
                task->_fragment_context = _context;
                EXPECT_EQ(spill_ctx->running_tasks_count.load(), 2);
            }
            EXPECT_EQ(spill_ctx->running_tasks_count.load(), 1);
            EXPECT_EQ(callbacks, 0);
        }
        EXPECT_EQ(spill_ctx->running_tasks_count.load(), 0);
        EXPECT_EQ(callbacks, 1);
    }
    // Case 6: early termination during revocation, callback fires on wrapper destruction.
    {
        _query_ctx->set_memory_sufficient(false);
        task->_request_sink_termination();
        task->_eos = false;
        task->_operators.front()->cast<DummyOperator>()._terminated = false;
        task->_sink->cast<DummySinkOperatorX>()._terminated = false;
        bool callback_fired = false;
        auto spill_ctx = std::make_shared<SpillContext>(
                1, _query_id, [&callback_fired](SpillContext*) { callback_fired = true; });
        {
            RevokableTask revocation(task, spill_ctx);
            {
                auto lock = task->try_acquire_execution_lock();
                ASSERT_TRUE(lock);
                EXPECT_FALSE(can_lock_from_another_thread(revocation));
            }
            auto lock = revocation.try_acquire_execution_lock();
            ASSERT_TRUE(lock);
            EXPECT_EQ(lock.mutex(), &task->_execution_lock);
            EXPECT_FALSE(can_lock_from_another_thread(*task));
            bool done = false;
            EXPECT_TRUE(revocation.execute(&done).ok());
            EXPECT_FALSE(callback_fired);
        }
        EXPECT_TRUE(task->_eos);
        EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._terminated);
        EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._terminated);
        EXPECT_TRUE(callback_fired);
        EXPECT_FALSE(_query_ctx->get_memory_sufficient_dependency()->ready());
        EXPECT_EQ(_task_scheduler->_task_queue->take(0), task);
    }
    // Completion runs in a destructor. A failed callback must not escape or be retried.
    {
        int callbacks = 0;
        auto spill_ctx = std::make_shared<SpillContext>(1, _query_id, [&](SpillContext*) {
            ++callbacks;
            throw std::runtime_error("spill completion failed");
        });
        { RevokableTask discarded(task, spill_ctx); }
        EXPECT_EQ(callbacks, 1);
        EXPECT_EQ(spill_ctx->running_tasks_count.load(), 0);
    }
}

TEST_F(PipelineTaskTest, TEST_REVOKE_MEMORY) {
    // Case 1: task is finalized -> on_task_finished called immediately
    {
        auto num_instances = 1;
        auto pip_id = 0;
        auto task_id = 0;
        auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
        OperatorPtr source_op;
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(1, 2, 3));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());

        auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        auto rs = std::make_unique<MockRuntimeState>(_query_id, 0, _query_options,
                                                     _query_ctx->query_globals,
                                                     ExecEnv::GetInstance(), _query_ctx.get());
        rs->set_task_execution_context(std::static_pointer_cast<TaskExecutionContext>(_context));
        rs->resize_op_id_to_local_state(-1);
        auto task = std::make_shared<PipelineTask>(pip, task_id, rs.get(), _context, profile.get(),
                                                   shared_state_map, task_id);
        {
            std::vector<TScanRangeParams> scan_range;
            int sender_id = 0;
            TDataSink tsink;
            EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
            _query_ctx->get_execution_dependency()->set_ready();
        }
        task->_exec_state = PipelineTask::State::FINALIZED;
        EXPECT_TRUE(task->is_finalized());
        bool callback_fired = false;
        auto spill_ctx = std::make_shared<SpillContext>(
                1, _query_id, [&callback_fired](SpillContext*) { callback_fired = true; });
        EXPECT_TRUE(task->revoke_memory(spill_ctx).ok());
        EXPECT_TRUE(callback_fired);
        EXPECT_EQ(spill_ctx->running_tasks_count.load(), 0);
    }
    // Case 2: _opened=true, revocable < MIN -> on_task_finished called immediately
    {
        auto num_instances = 1;
        auto pip_id = 0;
        auto task_id = 0;
        auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
        OperatorPtr source_op;
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(1, 2, 3));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());

        auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        auto rs = std::make_unique<MockRuntimeState>(_query_id, 0, _query_options,
                                                     _query_ctx->query_globals,
                                                     ExecEnv::GetInstance(), _query_ctx.get());
        rs->set_task_execution_context(std::static_pointer_cast<TaskExecutionContext>(_context));
        rs->resize_op_id_to_local_state(-1);
        auto task = std::make_shared<PipelineTask>(pip, task_id, rs.get(), _context, profile.get(),
                                                   shared_state_map, task_id);
        {
            std::vector<TScanRangeParams> scan_range;
            int sender_id = 0;
            TDataSink tsink;
            EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
            _query_ctx->get_execution_dependency()->set_ready();
        }
        task->_opened = true;
        task->_operators.front()->cast<DummyOperator>()._revocable_mem_size = 0;
        task->_sink->cast<DummySinkOperatorX>()._revocable_mem_size = 0;
        bool callback_fired = false;
        auto spill_ctx = std::make_shared<SpillContext>(
                1, _query_id, [&callback_fired](SpillContext*) { callback_fired = true; });
        EXPECT_TRUE(task->revoke_memory(spill_ctx).ok());
        EXPECT_TRUE(callback_fired);
        EXPECT_EQ(spill_ctx->running_tasks_count.load(), 0);
    }
    // Case 3: a submitted revocation completes when its last owner releases it.
    {
        auto num_instances = 1;
        auto pip_id = 0;
        auto task_id = 0;
        auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
        OperatorPtr source_op;
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(1, 2, 3));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());

        auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        auto rs = std::make_unique<MockRuntimeState>(_query_id, 0, _query_options,
                                                     _query_ctx->query_globals,
                                                     ExecEnv::GetInstance(), _query_ctx.get());
        rs->set_task_execution_context(std::static_pointer_cast<TaskExecutionContext>(_context));
        rs->resize_op_id_to_local_state(-1);
        auto task = std::make_shared<PipelineTask>(pip, task_id, rs.get(), _context, profile.get(),
                                                   shared_state_map, task_id);
        {
            std::vector<TScanRangeParams> scan_range;
            int sender_id = 0;
            TDataSink tsink;
            EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
            _query_ctx->get_execution_dependency()->set_ready();
        }
        auto& source = task->_operators.front()->cast<DummyOperator>();
        source._revocable_mem_size = SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
        auto* read_dep = rs->get_local_state(source.operator_id())->dependencies().front();
        read_dep->block();
        bool done = false;
        ASSERT_TRUE(task->execute(&done).ok());
        ASSERT_EQ(task->get_revocable_size(), source._revocable_mem_size);
        // The controller selects by snapshot, but the worker must recheck the live size.
        source._revocable_mem_size = 0;
        bool callback_fired = false;
        auto spill_ctx = std::make_shared<SpillContext>(
                1, _query_id, [&callback_fired](SpillContext*) { callback_fired = true; });
        std::promise<void> skipped;
        HybridTaskScheduler scheduler(1, 1, "test_revoke_routing", nullptr);
        _query_ctx->_task_scheduler = &scheduler;
        Defer cleanup {[&] {
            scheduler.stop();
            _query_ctx->_task_scheduler = _task_scheduler.get();
        }};
        ASSERT_TRUE(task->revoke_memory(spill_ctx).ok());
        // RevokableTask submitted but not yet executed, callback not fired
        EXPECT_FALSE(callback_fired);
        EXPECT_EQ(spill_ctx->running_tasks_count.load(), 1);

        // Revocation must reach the blocking queue without needing a simple worker.
        auto& queue = scheduler._blocking_scheduler._task_queue;
        ASSERT_EQ(queue._prio_task_queues.front()._total_task_size.load(), 1);
        auto revokable_task = queue.take(0);
        ASSERT_NE(revokable_task, nullptr);
        EXPECT_TRUE(revokable_task->execute(&done).ok());
        EXPECT_FALSE(source._revoke_called);
        EXPECT_EQ(task->get_revocable_size(), 0);
        EXPECT_FALSE(callback_fired);
        EXPECT_EQ(spill_ctx->running_tasks_count.load(), 1);
        revokable_task.reset();
        EXPECT_TRUE(callback_fired);
        EXPECT_EQ(spill_ctx->running_tasks_count.load(), 0);

        // Block again with enough memory to submit another revocation.
        read_dep->set_ready();
        auto& simple_queue = scheduler._simple_scheduler._task_queue;
        ASSERT_EQ(simple_queue._prio_task_queues.front()._total_task_size.load(), 1);
        ASSERT_EQ(simple_queue.take(0), task);
        read_dep->block();
        source._revocable_mem_size = SpillFile::MIN_SPILL_WRITE_BATCH_MEM + 1;
        ASSERT_TRUE(task->execute(&done).ok());
        ASSERT_EQ(task->get_revocable_size(), source._revocable_mem_size);

        // A rejected submission also releases the wrapper before returning the error.
        {
            HybridTaskScheduler stopped(1, 1, "test_revoke_rejection", nullptr);
            stopped.stop();
            _query_ctx->_task_scheduler = &stopped;
            Defer restore {[&] { _query_ctx->_task_scheduler = &scheduler; }};
            int callbacks = 0;
            auto rejected = std::make_shared<SpillContext>(
                    1, _query_id, [&callbacks](SpillContext*) { ++callbacks; });
            EXPECT_FALSE(task->revoke_memory(rejected).ok());
            EXPECT_EQ(callbacks, 1);
            EXPECT_EQ(rejected->running_tasks_count.load(), 0);
        }

        // The original task may finish while another revocation is queued.
        auto finished = skipped.get_future();
        auto pending = std::make_shared<SpillContext>(
                1, _query_id, [&skipped](SpillContext*) { skipped.set_value(); });
        ASSERT_TRUE(task->revoke_memory(pending).ok());
        ASSERT_EQ(queue._prio_task_queues.front()._total_task_size.load(), 1);
        ASSERT_TRUE(task->close(Status::OK()).ok());
        EXPECT_EQ(task->get_revocable_size(), 0);
        ASSERT_TRUE(task->finalize().ok());
        EXPECT_EQ(task->get_revocable_size(), 0);
        ASSERT_TRUE(scheduler._blocking_scheduler.start().ok());
        ASSERT_EQ(finished.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        scheduler._blocking_scheduler.stop();
        EXPECT_EQ(pending->running_tasks_count.load(), 0);
        EXPECT_TRUE(task->try_acquire_execution_lock().owns_lock());
        EXPECT_TRUE(task->is_finalized());
    }
}

// A downstream request can arrive between the initial check and the finish dependency
// check. The worker must still terminate operators before closing the task.
TEST_F(PipelineTaskTest, TEST_TERMINATE_RACE_FIX) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    _runtime_state->resize_op_id_to_local_state(-1);
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);
    task->_exec_time_slice = 10'000'000'000ULL;
    {
        std::vector<TScanRangeParams> scan_range;
        int sender_id = 0;
        TDataSink tsink;
        EXPECT_TRUE(task->prepare(scan_range, sender_id, tsink).ok());
    }
    _query_ctx->get_execution_dependency()->set_ready();

    // Get the sink's finish dependency and block it to simulate a pending async operation
    // (e.g. runtime filter size sync RPC in flight).
    auto* sink_finish_dep =
            _runtime_state->get_sink_local_state()->cast<DummySinkLocalState>().finishdependency();
    EXPECT_NE(sink_finish_dep, nullptr);
    sink_finish_dep->block();

    // Drive the task to EOS so it will enter the Defer's pending-finish check.
    task->_operators.front()->cast<DummyOperator>()._eos = true;
    {
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        // EOS reached but still blocked on finish dependency: not done yet.
        EXPECT_TRUE(task->_eos);
        EXPECT_FALSE(done);
        EXPECT_FALSE(task->_early_termination_requested());
    }

    // Inject a request after the finish check and before the final termination check.
    sink_finish_dep->set_ready();
    test::set_config(config::enable_debug_points, true);
    const std::string point = "PipelineTask::execute.wake_up_early_in_else_if";
    DebugPoints::instance()->add_with_callback(
            point, std::function<void()>([&] { task->request_early_termination(1); }));
    Defer cleanup {[&] { DebugPoints::instance()->remove(point); }};
    {
        auto execution_lock = task->try_acquire_execution_lock();
        ASSERT_TRUE(execution_lock);
        bool done = false;
        EXPECT_TRUE(task->execute(&done).ok());
        EXPECT_TRUE(task->_eos);
        EXPECT_TRUE(done);
        EXPECT_TRUE(task->_early_termination_requested());
        EXPECT_TRUE(task->_operators.front()->cast<DummyOperator>()._terminated);
        EXPECT_TRUE(task->_sink->cast<DummySinkOperatorX>()._terminated);
    }
}

TEST_F(PipelineTaskTest, ExecutionLockMutualExclusion) {
    auto num_instances = 1;
    auto pip_id = 0;
    auto task_id = 0;
    auto pip = std::make_shared<Pipeline>(pip_id, num_instances, num_instances);
    {
        OperatorPtr source_op;
        source_op.reset(new DummyOperator());
        EXPECT_TRUE(pip->add_operator(source_op, num_instances).ok());

        int op_id = 1;
        int node_id = 2;
        int dest_id = 3;
        DataSinkOperatorPtr sink_op;
        sink_op.reset(new DummySinkOperatorX(op_id, node_id, dest_id));
        EXPECT_TRUE(pip->set_sink(sink_op).ok());
    }
    auto profile = std::make_shared<RuntimeProfile>("Pipeline : " + std::to_string(pip_id));
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    auto task = std::make_shared<PipelineTask>(pip, task_id, _runtime_state.get(), _context,
                                               profile.get(), shared_state_map, task_id);

    // At most one worker can enter, including on architectures with LL/SC atomics.
    std::atomic<int> holders {0};
    std::atomic<int64_t> acquired {0};
    std::atomic<bool> violation {false};
    constexpr int kThreads = 8;
    constexpr int kItersPerThread = 200000;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&]() {
            for (int i = 0; i < kItersPerThread; ++i) {
                if (auto lock = task->try_acquire_execution_lock()) {
                    if (holders.fetch_add(1) != 0) {
                        violation = true;
                    }
                    acquired.fetch_add(1, std::memory_order_relaxed);
                    holders.fetch_sub(1);
                }
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    EXPECT_FALSE(violation.load()) << "two threads acquired the execution lock concurrently";
    EXPECT_GT(acquired.load(), 0);
    EXPECT_TRUE(task->try_acquire_execution_lock().owns_lock());
}

} // namespace doris
