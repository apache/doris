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

#include "exec/runtime_filter/runtime_filter_consumer_helper.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <mutex>
#include <thread>

#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "exec/operator/hashjoin_build_sink.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/pipeline_task.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_consumer_helper.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "runtime/descriptors.h"
#include "testutil/column_helper.h"

namespace doris {

TEST(RuntimeFilterTimerTest, StartsAfterAllPrerequisitesOnce) {
    auto filter = Dependency::create_shared(1, 1, "filter");
    auto execution = Dependency::create_shared(2, 2, "execution");
    auto build = Dependency::create_shared(3, 3, "build");
    const auto registered_at = MonotonicMillis() - 1000;
    RuntimeFilterTimer timer(registered_at, 20, filter);
    timer.set_wait_dependencies({execution, build});

    EXPECT_FALSE(timer.ready_to_check_timeout());
    execution->set_ready();
    EXPECT_FALSE(timer.ready_to_check_timeout());
    EXPECT_EQ(registered_at, timer.wait_start_time());

    const auto ready_at = MonotonicMillis();
    build->set_ready();
    EXPECT_TRUE(timer.ready_to_check_timeout());
    const auto started_at = timer.wait_start_time();
    EXPECT_GE(started_at, ready_at);
    EXPECT_FALSE(filter->ready());

    build->block();
    EXPECT_TRUE(timer.ready_to_check_timeout());
    EXPECT_EQ(started_at, timer.wait_start_time());
}

class RuntimeFilterConsumerHelperTest : public RuntimeFilterTest {
    void SetUp() override {
        auto* exec_env = ExecEnv::GetInstance();
        _previous_timer_queue = exec_env->runtime_filter_timer_queue();
        exec_env->_init_runtime_filter_timer_queue();

        RuntimeFilterTest::SetUp();
        _pipeline = std::make_shared<Pipeline>(0, INSTANCE_NUM, INSTANCE_NUM);
        _op.reset(new MockOperatorX());
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_pipeline->add_operator(_op, 2));

        _sink.reset(new HashJoinBuildSinkOperatorX(
                &_pool, 0, _op->operator_id(),
                TPlanNodeBuilder(0, TPlanNodeType::HASH_JOIN_NODE).build(), _tbl));
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_pipeline->set_sink(_sink));

        _task.reset(new PipelineTask(_pipeline, 0, _runtime_states[0].get(), nullptr, &_profile, {},
                                     0));
    }

    void TearDown() override {
        // Each test creates a timer queue. Stop it and restore the previous queue so running
        // multiple helper tests does not leak detached timer threads or affect other suites.
        auto* exec_env = ExecEnv::GetInstance();
        exec_env->runtime_filter_timer_queue()->stop();
        delete exec_env->runtime_filter_timer_queue();
        exec_env->_runtime_filter_timer_queue = _previous_timer_queue;
        RuntimeFilterTest::TearDown();
    }

protected:
    void publish_scan_filter(uint32_t stage, VExprContextSPtrs& conjuncts);

private:
    OperatorPtr _op;
    DataSinkOperatorPtr _sink;
    PipelinePtr _pipeline;
    std::shared_ptr<PipelineTask> _task;
    ObjectPool _pool;
    RuntimeFilterTimerQueue* _previous_timer_queue = nullptr;
};

TEST_F(RuntimeFilterConsumerHelperTest, basic) {
    VExprContextSPtr ctx;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx));
    ctx->_last_result_column_id = 0;

    VExprContextSPtrs build_expr_ctxs = {ctx};
    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {
            TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build(),
            TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build()};

    std::vector<std::shared_ptr<Dependency>> runtime_filter_dependencies;
    SlotDescriptor slot_desc;
    slot_desc._type = DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_INT, false);
    TupleDescriptor tuple_desc;
    tuple_desc.add_slot(&slot_desc);
    RowDescriptor row_desc;
    _tbl._slot_desc_map[0] = &slot_desc;
    const_cast<std::vector<TupleDescriptor*>&>(row_desc._tuple_desc_map).push_back(&tuple_desc);
    auto helper = RuntimeFilterConsumerHelper(runtime_filter_descs);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.init(_runtime_states[0].get(), true, 0, 0, runtime_filter_dependencies, ""));

    VExprContextSPtrs conjuncts;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.acquire_runtime_filter(_runtime_states[0].get(), conjuncts, row_desc));
    ASSERT_EQ(conjuncts.size(), 0);

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(RuntimeFilterProducer::create(
            _query_ctx.get(), runtime_filter_descs.data(), &producer));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    helper._consumers[0]->signal(producer.get());

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.acquire_runtime_filter(_runtime_states[0].get(), conjuncts, row_desc));
    ASSERT_EQ(conjuncts.size(), 1);

    conjuncts.clear();
    int arrived_rf_num = -1;
    helper._consumers[1]->signal(producer.get());
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.try_append_late_arrival_runtime_filter(
            _runtime_states[0].get(), row_desc, arrived_rf_num, conjuncts));
    ASSERT_EQ(conjuncts.size(), 1);
    ASSERT_EQ(arrived_rf_num, 2);
}

TEST_F(RuntimeFilterConsumerHelperTest, register_consumers_without_wait) {
    auto target_expr = TRuntimeFilterDescBuilder::get_default_expr();
    target_expr.nodes[0].slot_ref.__set_slot_id(7);
    for (bool need_local_merge : {false, true}) {
        for (bool has_remote_targets : {false, true}) {
            auto desc = TRuntimeFilterDescBuilder(2 * need_local_merge + has_remote_targets)
                                .set_mode(!has_remote_targets)
                                .add_planId_to_target_expr(0)
                                .add_planId_to_target_expr(1, target_expr)
                                .build();
            RuntimeFilterConsumerHelper helper({desc});
            FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
                    helper.register_consumers(_runtime_states[0].get(), need_local_merge, 1));

            auto* mgr = has_remote_targets || need_local_merge
                                ? _runtime_states[0]->global_runtime_filter_mgr()
                                : _runtime_states[0]->local_runtime_filter_mgr();
            auto consumers = mgr->get_consume_filters(desc.filter_id);
            ASSERT_EQ(consumers.size(), 1);
            ASSERT_EQ(helper._consumers.size(), 1);
            EXPECT_EQ(consumers[0], helper._consumers[0]);
            EXPECT_EQ(consumers[0]->_probe_expr.nodes[0].slot_ref.slot_id, 7);
            EXPECT_TRUE(consumers[0]->_filter_timer.empty());
            EXPECT_FALSE(consumers[0]->is_applied());
        }
    }
}

TEST_F(RuntimeFilterConsumerHelperTest, late_arrival_without_wait) {
    auto desc = TRuntimeFilterDescBuilder()
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();
    RuntimeFilterConsumerHelper waiting_helper({desc});
    RuntimeFilterConsumerHelper non_waiting_helper({desc});
    auto* state = _runtime_states[0].get();
    std::vector<std::shared_ptr<Dependency>> dependencies;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            waiting_helper.init(state, true, 0, 0, dependencies, "RF_DEPENDENCY"));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(non_waiting_helper.register_consumers(state, true, 1));

    ASSERT_EQ(dependencies.size(), 1);
    ASSERT_EQ(waiting_helper._consumers[0]->_filter_timer.size(), 1);
    EXPECT_FALSE(dependencies[0]->ready());
    EXPECT_TRUE(non_waiting_helper._consumers[0]->_filter_timer.empty());
    ASSERT_EQ(state->global_runtime_filter_mgr()->get_consume_filters(desc.filter_id).size(), 2);

    SlotDescriptor slot_desc;
    slot_desc._type = DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_INT, false);
    TupleDescriptor tuple_desc;
    tuple_desc.add_slot(&slot_desc);
    RowDescriptor row_desc;
    _tbl._slot_desc_map[0] = &slot_desc;
    const_cast<std::vector<TupleDescriptor*>&>(row_desc._tuple_desc_map).push_back(&tuple_desc);

    VExprContextSPtrs non_waiting_conjuncts;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            non_waiting_helper.acquire_runtime_filter(state, non_waiting_conjuncts, row_desc));
    EXPECT_TRUE(non_waiting_conjuncts.empty());
    EXPECT_EQ(non_waiting_helper.applied_rf_num(), 0);

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->_send_to_local_targets(state, producer.get(), true));
    EXPECT_TRUE(dependencies[0]->ready());

    int arrived_rf_num = 0;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(non_waiting_helper.try_append_late_arrival_runtime_filter(
            state, row_desc, arrived_rf_num, non_waiting_conjuncts));
    ASSERT_EQ(non_waiting_conjuncts.size(), 1);
    EXPECT_EQ(arrived_rf_num, 1);
    EXPECT_EQ(non_waiting_helper.applied_rf_num(), 1);

    // Each target consumes the same published filter independently. Acquiring it at the
    // non-waiting target must not prevent the waiting target from acquiring its expression.
    VExprContextSPtrs waiting_conjuncts;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            waiting_helper.acquire_runtime_filter(state, waiting_conjuncts, row_desc));
    ASSERT_EQ(waiting_conjuncts.size(), 1);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(non_waiting_helper.try_append_late_arrival_runtime_filter(
            state, row_desc, arrived_rf_num, non_waiting_conjuncts));
    EXPECT_EQ(non_waiting_conjuncts.size(), 1);
}

TEST_F(RuntimeFilterConsumerHelperTest, BypassedWaitDoesNotCountAsTimeout) {
    auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build();
    RuntimeFilterConsumerHelper helper({desc});
    ASSERT_TRUE(helper.register_consumers(_runtime_states[0].get(), true, 0).ok());
    auto& consumer = helper._consumers.front();
    auto filter = Dependency::create_shared(1, 1, "filter");
    consumer->create_filter_timer(filter);
    filter->set_always_ready();
    std::vector<RuntimeFilterExprPtr> exprs;
    // Another empty build can release the same wait while the probe checks for a timeout.
    std::jthread other_build([filter] { filter->set_always_ready(); });
    ASSERT_TRUE(consumer->acquire_expr(exprs).ok());
    EXPECT_TRUE(exprs.empty());
    EXPECT_FALSE(consumer->_reached_timeout);
    EXPECT_EQ(consumer->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
}

TEST_F(RuntimeFilterConsumerHelperTest, FilterPublishedBeforeTimerCreation) {
    auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build();
    RuntimeFilterConsumerHelper helper({desc});
    auto status = helper.register_consumers(_runtime_states[0].get(), true, 0);
    ASSERT_TRUE(status.ok()) << status;

    std::shared_ptr<RuntimeFilterProducer> producer;
    status = RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer);
    ASSERT_TRUE(status.ok()) << status;
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    helper._consumers[0]->signal(producer.get());

    auto filter = Dependency::create_shared(1, 1, "filter");
    auto startup = Dependency::create_shared(2, 2, "startup");
    auto timer = helper._consumers[0]->create_filter_timer(filter);
    timer->set_wait_dependencies({startup});
    EXPECT_TRUE(filter->ready());
    EXPECT_TRUE(timer->ready_to_check_timeout());
    EXPECT_FALSE(startup->ready());
}

void RuntimeFilterConsumerHelperTest::publish_scan_filter(uint32_t stage,
                                                          VExprContextSPtrs& conjuncts) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_type(TRuntimeFilterType::IN)
                        .set_mode(false)
                        .add_planId_to_target_expr(0)
                        .build();
    auto* state = _runtime_states[0].get();
    RuntimeFilterConsumerHelper helper({desc});
    ASSERT_TRUE(helper.register_consumers(state, false, 0).ok());

    ASSERT_EQ(helper._consumers.size(), 1);
    helper._consumers.front()->set_stage(stage);
    auto* slot_desc = _pool.add(new SlotDescriptor());
    slot_desc->_type = std::make_shared<DataTypeInt32>();
    auto* tuple_desc = _pool.add(new TupleDescriptor());
    tuple_desc->add_slot(slot_desc);
    _tbl._slot_desc_map[0] = slot_desc;
    _tbl._tuple_desc_map[0] = tuple_desc;
    RowDescriptor row_desc(_tbl, {0});

    std::shared_ptr<RuntimeFilterProducer> producer;
    ASSERT_TRUE(RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer).ok());
    producer->set_stage(stage);
    ASSERT_TRUE(producer->init(1).ok());
    ASSERT_TRUE(producer->insert(ColumnHelper::create_column<DataTypeInt32>({2}), 0).ok());
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    ASSERT_TRUE(producer->_send_to_local_targets(state, producer.get(), true).ok());

    ASSERT_TRUE(helper.acquire_runtime_filter(state, conjuncts, row_desc).ok());
    ASSERT_EQ(conjuncts.size(), 1);
    ASSERT_TRUE(helper._consumers.front()->is_applied());
}

TEST_F(RuntimeFilterConsumerHelperTest, RecursiveStageIgnoresStaleBitsAndDoesNotMarkBlocks) {
    VExprContextSPtrs conjuncts;
    ASSERT_NO_FATAL_FAILURE(publish_scan_filter(3, conjuncts));
    // RF0 may have accepted 1 in an earlier round. This round accepts only 2.
    for (uint64_t mask : {1, 0}) {
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2});
        block.set_applied_runtime_filters({mask});
        ASSERT_TRUE(VExprContext::filter_block(conjuncts, &block, 1).ok());
        ASSERT_EQ(block.rows(), 1);
        EXPECT_EQ(block.get_by_position(0).column->get_int(0), 2);
        if (mask == 0) {
            EXPECT_FALSE(block.applied_runtime_filters().test(0));
        }
    }
}

TEST_F(RuntimeFilterConsumerHelperTest, ScanConsumerFiltersUnmarkedBlocksAndSkipsMarkedBlocks) {
    VExprContextSPtrs conjuncts;
    ASSERT_NO_FATAL_FAILURE(publish_scan_filter(0, conjuncts));
    auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    ASSERT_TRUE(VExprContext::filter_block(conjuncts, &block, 1).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(0).column->get_int(0), 2);
    ASSERT_TRUE(block.applied_runtime_filters().test(0));

    // Use rows that would be rejected by the predicate to distinguish a skip from evaluation.
    auto next_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    next_block.set_applied_runtime_filters(block.applied_runtime_filters());
    ASSERT_TRUE(VExprContext::filter_block(conjuncts, &next_block, 1).ok());
    EXPECT_EQ(next_block.rows(), 3);
}

TEST_F(RuntimeFilterConsumerHelperTest, BoundedWaitStartsLocalAndGlobalFiltersTogether) {
    // Keep enqueue and the explicit prerequisite polls ahead of the worker's first poll.
    std::unique_lock<std::mutex> worker_lock(
            ExecEnv::GetInstance()->runtime_filter_timer_queue()->cv_m);
    auto local = TRuntimeFilterDescBuilder(1).set_mode(true).add_planId_to_target_expr(0).build();
    auto global = TRuntimeFilterDescBuilder(2).set_mode(false).add_planId_to_target_expr(0).build();
    auto nonblocking =
            TRuntimeFilterDescBuilder(3).set_mode(false).add_planId_to_target_expr(0).build();
    local.__set_wait_time_ms(10000);
    global.__set_wait_time_ms(10);
    nonblocking.__set_wait_time_ms(0);
    RuntimeFilterConsumerHelper helper({local, global, nonblocking});
    auto startup = Dependency::create_shared(1, 1, "startup");
    std::vector<DependencySPtr> dependencies;
    auto status = helper.init(_runtime_states[0].get(), true, 0, 0, dependencies, "RF_DEPENDENCY",
                              {startup}, 5000);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(dependencies.size(), 3);
    EXPECT_EQ(helper._consumers[0]->_filter_timer[0]->wait_time_ms(), 5000);
    EXPECT_EQ(helper._consumers[1]->_filter_timer[0]->wait_time_ms(), 10);
    EXPECT_TRUE(dependencies[2]->ready());
    EXPECT_FALSE(dependencies[1]->ready());

    const auto& local_timer = helper._consumers[0]->_filter_timer[0];
    const auto& global_timer = helper._consumers[1]->_filter_timer[0];
    EXPECT_FALSE(local_timer->ready_to_check_timeout());
    EXPECT_FALSE(global_timer->ready_to_check_timeout());
    const auto ready_at = MonotonicMillis();
    startup->set_ready();
    ASSERT_TRUE(local_timer->ready_to_check_timeout());
    // The global budget starts while the local dependency is still blocked.
    ASSERT_TRUE(global_timer->ready_to_check_timeout());
    EXPECT_GE(local_timer->wait_start_time(), ready_at);
    EXPECT_GE(global_timer->wait_start_time(), ready_at);
    EXPECT_FALSE(dependencies[0]->ready());
    EXPECT_FALSE(dependencies[1]->ready());

    global_timer->_wait_start_time = MonotonicMillis() - global_timer->wait_time_ms() - 1;
    worker_lock.unlock();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!dependencies[1]->ready() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_TRUE(dependencies[1]->ready());
    EXPECT_FALSE(dependencies[0]->ready());
}

} // namespace doris
