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

#include "exec/runtime_filter/runtime_filter_producer.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <numeric>
#include <string>
#include <thread>

#include "core/data_type/data_type_number.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_merger.h"
#include "exec/runtime_filter/runtime_filter_mgr.h"
#include "exec/runtime_filter/runtime_filter_producer_helper.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "exprs/bloom_filter_func.h"
#include "exprs/hybrid_set.h"
#include "testutil/column_helper.h"

namespace doris {

class RuntimeFilterProducerTest : public RuntimeFilterTest {
protected:
    void check_complete_broadcast(TRuntimeFilterType::type type, bool shared) {
        auto desc = TRuntimeFilterDescBuilder()
                            .set_type(type)
                            .set_build_bf_by_runtime_size(false)
                            .set_bloom_filter_size_bytes(1024)
                            .set_is_broadcast_join(true)
                            .add_planId_to_target_expr(0)
                            .add_planId_to_target_expr(1)
                            .build();
        std::shared_ptr<RuntimeFilterProducer> p0, p1;
        ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &p0).ok());
        ASSERT_TRUE(_runtime_states[1]->register_producer_runtime_filter(desc, &p1).ok());
        p0->set_is_broadcast_hash_join(true);
        p1->set_is_broadcast_hash_join(true);
        std::shared_ptr<RuntimeFilterConsumer> local0, local1, global0, global1;
        ASSERT_TRUE(
                _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local0).ok());
        ASSERT_TRUE(
                _runtime_states[1]->register_consumer_runtime_filter(desc, false, 0, &local1).ok());
        ASSERT_TRUE(
                _runtime_states[0]->register_consumer_runtime_filter(desc, true, 1, &global0).ok());
        desc.__set_force_local_merge(true);
        ASSERT_TRUE(_runtime_states[1]
                            ->register_consumer_runtime_filter(desc, false, 1, &global1)
                            .ok());
        ASSERT_EQ(_query_ctx->runtime_filter_mgr()->get_consume_filters(0).size(), 2);
        ASSERT_EQ(_local_mgrs[0]->get_consume_filters(0).size(), 1);
        ASSERT_EQ(_local_mgrs[1]->get_consume_filters(0).size(), 1);
        std::shared_ptr<LocalMergeContext> merge;
        ASSERT_TRUE(_query_ctx->runtime_filter_mgr()->get_local_merge_context(0, 0, &merge).ok());
        ASSERT_EQ(merge->merger->get_expected_producer_num(), 2);
        ASSERT_TRUE(p0->init(2).ok());
        ASSERT_TRUE(p0->insert(ColumnHelper::create_column<DataTypeInt32>({5, 6}), 0).ok());
        auto w0 = p0->wrapper();
        if (shared) {
            p1->set_wrapper(w0);
        } else {
            ASSERT_TRUE(p1->init(2).ok());
            ASSERT_TRUE(p1->insert(ColumnHelper::create_column<DataTypeInt32>({5, 6}), 0).ok());
        }
        auto w1 = p1->wrapper();
        p0->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
        p1->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
        EXPECT_EQ(p0->detect_local_in_filter(_runtime_states[0].get()), nullptr);
        EXPECT_FALSE(w0->disable_always_true_logic());
        // Let the follower arrive first: the publisher is the last arrival, not a fixed builder.
        ASSERT_TRUE(p1->publish(_runtime_states[1].get(), !shared).ok());
        EXPECT_EQ(local1->_wrapper, w1);
        EXPECT_EQ(global0->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
        EXPECT_EQ(global1->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
        EXPECT_EQ(merge->merger->_wrapper, w1); // Same payload, not a clone.
        EXPECT_FALSE(merge->merger->ready());
        ASSERT_TRUE(p0->publish(_runtime_states[0].get(), true).ok());
        EXPECT_EQ(local0->_wrapper, w0);
        EXPECT_EQ(global0->_wrapper, w1);
        EXPECT_EQ(global1->_wrapper, w1);
        EXPECT_EQ(global0->_rf_state, RuntimeFilterConsumer::State::READY);
        EXPECT_EQ(global1->_rf_state, RuntimeFilterConsumer::State::READY);
        EXPECT_TRUE(merge->merger->ready());
        EXPECT_EQ(merge->merger->_received_producer_num, 2);
        // A repeated publication cannot signal consumers again.
        EXPECT_THROW(static_cast<void>(p0->publish(_runtime_states[0].get(), true)), Exception);
        EXPECT_EQ(merge->merger->_received_producer_num, 2);
        for (const auto& w : {w0, w1, global0->_wrapper}) {
            if (type == TRuntimeFilterType::IN) {
                int32_t five = 5, six = 6, absent = 12345;
                EXPECT_EQ(w->hybrid_set()->size(), 2);
                EXPECT_TRUE(w->hybrid_set()->find(&five));
                EXPECT_TRUE(w->hybrid_set()->find(&six));
                EXPECT_FALSE(w->hybrid_set()->find(&absent));
            } else {
                auto values = ColumnHelper::create_column<DataTypeInt32>({5, 6, 12345});
                std::vector<uint8_t> matches(3);
                w->bloom_filter_func()->find_fixed_len(values, matches.data());
                EXPECT_EQ(matches, (std::vector<uint8_t> {1, 1, 0}));
            }
        }
        std::vector<RuntimeFilterExprPtr> exprs;
        ASSERT_TRUE(global0->acquire_expr(exprs).ok());
        EXPECT_EQ(exprs.size(), 1);
        EXPECT_TRUE(global0->is_applied());
    }
};

TEST_F(RuntimeFilterProducerTest, basic) {
    std::shared_ptr<RuntimeFilterProducer> producer;
    auto desc = TRuntimeFilterDescBuilder().build();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
}

TEST_F(RuntimeFilterProducerTest, no_sync_filter_size) {
    {
        std::shared_ptr<RuntimeFilterProducer> producer;
        auto desc = TRuntimeFilterDescBuilder()
                            .set_build_bf_by_runtime_size(true)
                            .set_is_broadcast_join(true)
                            .build();
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
                RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
        ASSERT_EQ(producer->_need_sync_filter_size, false);
        ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_DATA);
    }
    {
        std::shared_ptr<RuntimeFilterProducer> producer;
        auto desc = TRuntimeFilterDescBuilder()
                            .set_build_bf_by_runtime_size(false)
                            .set_is_broadcast_join(false)
                            .build();
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
                RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
        ASSERT_EQ(producer->_need_sync_filter_size, false);
        ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_DATA);
    }
}

TEST_F(RuntimeFilterProducerTest, sync_filter_size) {
    std::shared_ptr<RuntimeFilterProducer> producer;
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(true)
                        .set_is_broadcast_join(false)
                        .build();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
    ASSERT_EQ(producer->_need_sync_filter_size, true);
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_SEND_SIZE);

    auto mocked_dependency =
            std::make_shared<CountedFinishDependency>(0, 0, "MOCKED_FINISH_DEPENDENCY");
    producer->latch_dependency(mocked_dependency);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->send_size(_runtime_states[0].get(), 100));
    // local mode, single rf get size directly into WAITING_FOR_DATA
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_DATA);
}

TEST_F(RuntimeFilterProducerTest, sync_filter_size_local_no_merge) {
    std::shared_ptr<RuntimeFilterProducer> producer;
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(true)
                        .set_is_broadcast_join(false)
                        .build();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
    ASSERT_EQ(producer->_need_sync_filter_size, true);
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_SEND_SIZE);

    auto mocked_dependency =
            std::make_shared<CountedFinishDependency>(0, 0, "MOCKED_FINISH_DEPENDENCY");
    producer->latch_dependency(mocked_dependency);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->send_size(_runtime_states[0].get(), 100));
    // local mode, single rf get size directly into WAITING_FOR_DATA
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_DATA);
}

TEST_F(RuntimeFilterProducerTest, sync_filter_size_local_merge) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(true)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    std::shared_ptr<RuntimeFilterConsumer> consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 0, &consumer));

    ASSERT_EQ(producer->_need_sync_filter_size, true);
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_SEND_SIZE);

    auto dependency = std::make_shared<CountedFinishDependency>(0, 0, "");

    producer->latch_dependency(dependency);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->send_size(_runtime_states[0].get(), 123));
    // global mode, need waitting synced size
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_SYNCED_SIZE);
    ASSERT_FALSE(dependency->ready());

    producer2->latch_dependency(dependency);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->send_size(_runtime_states[1].get(), 1));
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_DATA);
    ASSERT_EQ(producer->_synced_size, 124);
    ASSERT_TRUE(dependency->ready());
}

TEST_F(RuntimeFilterProducerTest, set_disable) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(true)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    std::shared_ptr<RuntimeFilterConsumer> consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 0, &consumer));

    ASSERT_EQ(producer->_need_sync_filter_size, true);
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_SEND_SIZE);

    auto dependency = std::make_shared<CountedFinishDependency>(0, 0, "");

    producer->latch_dependency(dependency);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->send_size(_runtime_states[0].get(), 123));
    // global mode, need waitting synced size
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::WAITING_FOR_SYNCED_SIZE);

    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::DISABLED);
    ASSERT_EQ(producer->_rf_state, RuntimeFilterProducer::State::READY_TO_PUBLISH);
    ASSERT_EQ(producer->_wrapper->_state, RuntimeFilterWrapper::State::DISABLED);

    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::DISABLED);
    ASSERT_EQ(producer2->_rf_state, RuntimeFilterProducer::State::READY_TO_PUBLISH);
    ASSERT_EQ(producer2->_wrapper->_state, RuntimeFilterWrapper::State::DISABLED);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));
    ASSERT_EQ(consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(consumer->_wrapper->_state, RuntimeFilterWrapper::State::DISABLED);
}

// A runtime filter whose consumers are partly in local RF mgr and partly in global RF mgr.
TEST_F(RuntimeFilterProducerTest, publish_mixed_targets_local_consumer_gets_private_wrapper) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    std::shared_ptr<RuntimeFilterConsumer> local_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local_consumer));
    std::shared_ptr<RuntimeFilterConsumer> local_consumer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, false, 0, &local_consumer2));
    std::shared_ptr<RuntimeFilterConsumer> merge_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 1, &merge_consumer));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer2->insert(ColumnHelper::create_column<DataTypeInt32>({6}), 0));
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    ASSERT_EQ(local_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::NOT_READY);

    // The local consumer builds its bucket prune cache before the merger receives producer2.
    std::vector<RuntimeFilterExprPtr> exprs;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(local_consumer->acquire_expr(exprs));
    ASSERT_EQ(exprs.size(), 1);
    auto hashes = exprs[0]->get_bucket_prune_hashes(std::make_shared<DataTypeInt32>());
    ASSERT_EQ(hashes->size(), 1);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));
    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(local_consumer2->_rf_state, RuntimeFilterConsumer::State::READY);

    int32_t five = 5;
    int32_t six = 6;
    auto merged_set = merge_consumer->_wrapper->hybrid_set();
    ASSERT_EQ(merged_set->size(), 2);
    ASSERT_TRUE(merged_set->find(&five));
    ASSERT_TRUE(merged_set->find(&six));

    auto local_set = local_consumer->_wrapper->hybrid_set();
    ASSERT_EQ(local_set->size(), 1);
    ASSERT_TRUE(local_set->find(&five));
    ASSERT_FALSE(local_set->find(&six));
    auto local_set2 = local_consumer2->_wrapper->hybrid_set();
    ASSERT_EQ(local_set2->size(), 1);
    ASSERT_TRUE(local_set2->find(&six));
    ASSERT_FALSE(local_set2->find(&five));

    ASSERT_NE(local_consumer->_wrapper, merge_consumer->_wrapper);
    ASSERT_NE(local_consumer2->_wrapper, merge_consumer->_wrapper);
    ASSERT_NE(local_consumer->_wrapper, local_consumer2->_wrapper);
    ASSERT_NE(local_set, merged_set);
    ASSERT_NE(local_set2, merged_set);
    ASSERT_NE(local_consumer->_wrapper->bloom_filter_func(),
              merge_consumer->_wrapper->bloom_filter_func());

    ASSERT_EQ(exprs[0]->get_bucket_prune_hashes(std::make_shared<DataTypeInt32>()), hashes);
    ASSERT_EQ(hashes->size(), 1);

    std::vector<RuntimeFilterExprPtr> merged_exprs;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(merge_consumer->acquire_expr(merged_exprs));
    ASSERT_EQ(merged_exprs.size(), 1);
    ASSERT_EQ(merged_exprs[0]->get_bucket_prune_hashes(std::make_shared<DataTypeInt32>())->size(),
              2);
}

TEST_F(RuntimeFilterProducerTest, publish_mixed_targets_merge_overflow_keeps_local_filter) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(false)
                        .set_type(TRuntimeFilterType::IN)
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    // Only the first instance has a consumer in local RF mgr.
    std::shared_ptr<RuntimeFilterConsumer> local_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local_consumer));
    std::shared_ptr<RuntimeFilterConsumer> merge_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 1, &merge_consumer));

    // Each producer is within runtime_filter_max_in_num, but the merged one is not.
    std::vector<int32_t> data(600);
    std::iota(data.begin(), data.end(), 0);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(data.size()));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>(data), 0));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    std::iota(data.begin(), data.end(), 600);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->init(data.size()));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer2->insert(ColumnHelper::create_column<DataTypeInt32>(data), 0));
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));

    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(merge_consumer->_wrapper->get_state(), RuntimeFilterWrapper::State::DISABLED);

    ASSERT_EQ(local_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(local_consumer->_wrapper->get_state(), RuntimeFilterWrapper::State::READY);
    auto local_set = local_consumer->_wrapper->hybrid_set();
    ASSERT_EQ(local_set->size(), 600);
    int32_t value = 0;
    ASSERT_TRUE(local_set->find(&value));
    value = 599;
    ASSERT_TRUE(local_set->find(&value));
    value = 600;
    ASSERT_FALSE(local_set->find(&value));
}

// Broadcast join producers which share one hash table also share one wrapper.
TEST_F(RuntimeFilterProducerTest, publish_mixed_targets_shared_wrapper) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(true)
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    std::shared_ptr<RuntimeFilterConsumer> local_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local_consumer));
    std::shared_ptr<RuntimeFilterConsumer> merge_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 1, &merge_consumer));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0));
    producer2->set_wrapper(producer->wrapper());
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    std::vector<RuntimeFilterExprPtr> exprs;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(local_consumer->acquire_expr(exprs));
    ASSERT_EQ(exprs.size(), 1);
    ASSERT_EQ(exprs[0]->get_bucket_prune_hashes(std::make_shared<DataTypeInt32>())->size(), 1);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));
    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    auto merged_set = merge_consumer->_wrapper->hybrid_set();
    ASSERT_EQ(merged_set->size(), 1);
    int32_t five = 5;
    ASSERT_TRUE(merged_set->find(&five));
    ASSERT_NE(local_consumer->_wrapper, merge_consumer->_wrapper);
}

// An early terminated instance of a broadcast join publishes its own disabled wrapper, which must
// not disable the shared wrapper in place: the local consumers of other instances still use it.
TEST_F(RuntimeFilterProducerTest, publish_mixed_targets_shared_wrapper_with_disabled_instance) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(true)
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();

    auto terminated_mgr = std::make_unique<RuntimeFilterMgr>(false);
    auto terminated_state =
            RuntimeState::create_unique(TUniqueId(), 0, _query_options, _query_ctx->query_globals,
                                        ExecEnv::GetInstance(), _query_ctx.get());
    terminated_state->set_runtime_filter_mgr(terminated_mgr.get());
    terminated_state->set_desc_tbl(&_tbl);

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));
    std::shared_ptr<RuntimeFilterProducer> terminated_producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            terminated_state->register_producer_runtime_filter(desc, &terminated_producer));

    std::shared_ptr<RuntimeFilterConsumer> local_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local_consumer));
    std::shared_ptr<RuntimeFilterConsumer> local_consumer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, false, 0, &local_consumer2));
    std::shared_ptr<RuntimeFilterConsumer> merge_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 1, &merge_consumer));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0));
    auto shared_wrapper = producer->wrapper();
    producer2->set_wrapper(shared_wrapper);
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    terminated_producer->set_wrapper_state_and_ready_to_publish(
            RuntimeFilterWrapper::State::DISABLED, "skip all rf process");

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(terminated_producer->publish(terminated_state.get(), true));
    int32_t five = 5;
    ASSERT_EQ(shared_wrapper->get_state(), RuntimeFilterWrapper::State::READY);
    ASSERT_EQ(shared_wrapper->hybrid_set()->size(), 1);
    ASSERT_TRUE(shared_wrapper->hybrid_set()->find(&five));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));
    ASSERT_EQ(shared_wrapper->get_state(), RuntimeFilterWrapper::State::READY);
    ASSERT_EQ(shared_wrapper->hybrid_set()->size(), 1);
    for (const auto& consumer : {local_consumer, local_consumer2}) {
        ASSERT_EQ(consumer->_rf_state, RuntimeFilterConsumer::State::READY);
        ASSERT_EQ(consumer->_wrapper, shared_wrapper);
        ASSERT_EQ(consumer->_wrapper->get_state(), RuntimeFilterWrapper::State::READY);
        ASSERT_EQ(consumer->_wrapper->hybrid_set()->size(), 1);
        ASSERT_TRUE(consumer->_wrapper->hybrid_set()->find(&five));
    }
    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_NE(merge_consumer->_wrapper, shared_wrapper);
    ASSERT_EQ(merge_consumer->_wrapper->get_state(), RuntimeFilterWrapper::State::DISABLED);
    ASSERT_NE(merge_consumer->_wrapper->_reason.status().msg().find("skip all rf process"),
              std::string::npos);
}

TEST_F(RuntimeFilterProducerTest, publish_mixed_targets_disabled) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    std::shared_ptr<RuntimeFilterConsumer> local_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local_consumer));
    std::shared_ptr<RuntimeFilterConsumer> merge_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 1, &merge_consumer));

    // Producers are disabled before the filters are built.
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::DISABLED);
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::DISABLED);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));

    ASSERT_EQ(local_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(local_consumer->_wrapper->get_state(), RuntimeFilterWrapper::State::DISABLED);
    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(merge_consumer->_wrapper->get_state(), RuntimeFilterWrapper::State::DISABLED);
    ASSERT_NE(local_consumer->_wrapper, merge_consumer->_wrapper);
}

// Even without a plain local consumer, the merger keeps its own copy of each input.
TEST_F(RuntimeFilterProducerTest,
       publish_local_merge_only_uses_private_copy_without_local_consumer) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    std::shared_ptr<RuntimeFilterConsumer> consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 0, &consumer));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer2->insert(ColumnHelper::create_column<DataTypeInt32>({6}), 0));
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    auto wrapper = producer->wrapper();
    auto wrapper2 = producer2->wrapper();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    std::shared_ptr<LocalMergeContext> context;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _query_ctx->runtime_filter_mgr()->get_local_merge_context(desc.filter_id, 0, &context));
    ASSERT_NE(context->merger->_wrapper, wrapper);
    ASSERT_NE(context->merger->_wrapper->hybrid_set(), wrapper->hybrid_set());
    ASSERT_EQ(context->merger->_wrapper->hybrid_set()->size(), 1);
    ASSERT_FALSE(context->merger->ready());
    auto merged_wrapper = context->merger->_wrapper;

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));
    ASSERT_EQ(consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(consumer->_wrapper, merged_wrapper);
    ASSERT_EQ(context->merger->_wrapper, merged_wrapper);
    ASSERT_EQ(consumer->_wrapper->hybrid_set()->size(), 2);
    int32_t five = 5;
    int32_t six = 6;
    ASSERT_TRUE(merged_wrapper->hybrid_set()->find(&five));
    ASSERT_TRUE(merged_wrapper->hybrid_set()->find(&six));
    ASSERT_TRUE(wrapper->hybrid_set()->find(&five));
    ASSERT_FALSE(wrapper->hybrid_set()->find(&six));
    ASSERT_EQ(wrapper->hybrid_set()->size(), 1);
    ASSERT_NE(merged_wrapper->hybrid_set(), wrapper2->hybrid_set());
    ASSERT_TRUE(wrapper2->hybrid_set()->find(&six));
    ASSERT_FALSE(wrapper2->hybrid_set()->find(&five));
    ASSERT_EQ(wrapper2->hybrid_set()->size(), 1);
    ASSERT_EQ(wrapper->get_state(), RuntimeFilterWrapper::State::READY);
    ASSERT_EQ(wrapper2->get_state(), RuntimeFilterWrapper::State::READY);
}

// The local consumer retains the producer wrapper; the merger owns a distinct copy even with one
// expected producer.
TEST_F(RuntimeFilterProducerTest, publish_single_producer_with_local_consumer_uses_private_copy) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));

    std::shared_ptr<RuntimeFilterConsumer> local_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local_consumer));
    std::shared_ptr<RuntimeFilterConsumer> merge_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_consumer_runtime_filter(desc, true, 1, &merge_consumer));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    auto wrapper = producer->wrapper();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));

    ASSERT_EQ(local_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(local_consumer->_wrapper, wrapper);
    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_NE(merge_consumer->_wrapper, wrapper);
    ASSERT_NE(merge_consumer->_wrapper->hybrid_set(), wrapper->hybrid_set());
    int32_t five = 5;
    ASSERT_TRUE(wrapper->hybrid_set()->find(&five));
    ASSERT_TRUE(merge_consumer->_wrapper->hybrid_set()->find(&five));
    ASSERT_EQ(wrapper->hybrid_set()->size(), 1);
    ASSERT_EQ(merge_consumer->_wrapper->hybrid_set()->size(), 1);
}

// A remote-target producer does not expose its wrapper to a local consumer, but the local merger
// still makes a private copy before the producer releases its reference.
TEST_F(RuntimeFilterProducerTest, publish_remote_target_merge_uses_private_copy) {
    auto desc = TRuntimeFilterDescBuilder().set_mode(false).set_is_broadcast_join(false).build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    auto wrapper = producer->wrapper();
    // Only the first of the two expected producers has published, so the merger is not ready
    // yet and publish() never reaches `_send_to_remote_targets()`.
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    ASSERT_EQ(producer->_wrapper, nullptr);

    std::shared_ptr<LocalMergeContext> context;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _query_ctx->runtime_filter_mgr()->get_local_merge_context(desc.filter_id, 0, &context));
    ASSERT_NE(context->merger->_wrapper, wrapper);
    ASSERT_NE(context->merger->_wrapper->hybrid_set(), wrapper->hybrid_set());
    ASSERT_EQ(wrapper->hybrid_set()->size(), 1);
    int32_t five = 5;
    int32_t six = 6;
    ASSERT_TRUE(wrapper->hybrid_set()->find(&five));
    auto merged_wrapper = context->merger->_wrapper;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer2->insert(ColumnHelper::create_column<DataTypeInt32>({6}), 0));
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    auto wrapper2 = producer2->wrapper();
    bool ready = false;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(context->merger->merge_from(producer2.get(), &ready));
    ASSERT_TRUE(ready);
    ASSERT_EQ(context->merger->_wrapper, merged_wrapper);
    ASSERT_TRUE(merged_wrapper->hybrid_set()->find(&five));
    ASSERT_TRUE(merged_wrapper->hybrid_set()->find(&six));
    ASSERT_EQ(merged_wrapper->hybrid_set()->size(), 2);
    ASSERT_EQ(wrapper->hybrid_set()->size(), 1);
    ASSERT_FALSE(wrapper->hybrid_set()->find(&six));
    ASSERT_EQ(wrapper2->hybrid_set()->size(), 1);
    ASSERT_FALSE(wrapper2->hybrid_set()->find(&five));
}

// An IN_OR_BLOOM merger which is still an IN filter takes the bloom filter of a producer which
// already changed to a bloom filter. It must take a copy, the producer's own local consumers are
// probing the original.
TEST_F(RuntimeFilterProducerTest, publish_mixed_targets_in_or_bloom_merge_copies_bloom_filter) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .add_planId_to_target_expr(1)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));
    std::shared_ptr<RuntimeFilterProducer> producer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_producer_runtime_filter(desc, &producer2));

    // Only the second instance has a consumer in local RF mgr.
    std::shared_ptr<RuntimeFilterConsumer> local_consumer2;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, false, 0, &local_consumer2));
    std::shared_ptr<RuntimeFilterConsumer> merge_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[1]->register_consumer_runtime_filter(desc, true, 1, &merge_consumer));

    // The first producer stays an IN filter, the second one exceeds runtime_filter_max_in_num
    // and changes to a bloom filter.
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(1));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    ASSERT_EQ(producer->wrapper()->get_real_type(), RuntimeFilterType::IN_FILTER);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->init(2000));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            producer2->insert(ColumnHelper::create_column<DataTypeInt32>({6, 7}), 0));
    producer2->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    auto bloom_wrapper = producer2->wrapper();
    ASSERT_EQ(bloom_wrapper->get_real_type(), RuntimeFilterType::BLOOM_FILTER);
    char* bloom_data = nullptr;
    int bloom_len = 0;
    bloom_wrapper->bloom_filter_func()->get_data(&bloom_data, &bloom_len);
    ASSERT_GT(bloom_len, 0);
    const std::string snapshot(bloom_data, bloom_len);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer2->publish(_runtime_states[1].get(), true));

    ASSERT_EQ(local_consumer2->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(local_consumer2->_wrapper, bloom_wrapper);
    ASSERT_EQ(merge_consumer->_rf_state, RuntimeFilterConsumer::State::READY);
    ASSERT_EQ(merge_consumer->_wrapper->get_state(), RuntimeFilterWrapper::State::READY);
    ASSERT_EQ(merge_consumer->_wrapper->get_real_type(), RuntimeFilterType::BLOOM_FILTER);
    ASSERT_NE(merge_consumer->_wrapper->bloom_filter_func(), bloom_wrapper->bloom_filter_func());

    // The merged filter contains the values of both producers.
    std::vector<uint8_t> found(3);
    merge_consumer->_wrapper->bloom_filter_func()->find_fixed_len(
            ColumnHelper::create_column<DataTypeInt32>({5, 6, 7}), found.data());
    ASSERT_TRUE(std::all_of(found.begin(), found.end(), [](uint8_t i) -> bool { return i; }));

    // The bloom filter of the second producer is not written by the merge.
    char* merged_data = nullptr;
    int merged_len = 0;
    merge_consumer->_wrapper->bloom_filter_func()->get_data(&merged_data, &merged_len);
    ASSERT_NE(merged_data, bloom_data);
    ASSERT_EQ(bloom_len, merged_len);
    ASSERT_EQ(snapshot, std::string(bloom_data, bloom_len));
    ASSERT_NE(snapshot, std::string(merged_data, merged_len));
}

TEST_F(RuntimeFilterProducerTest, publish_release_wrapper) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_build_bf_by_runtime_size(false)
                        .set_is_broadcast_join(false)
                        .add_planId_to_target_expr(0)
                        .build();

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            _runtime_states[0]->register_producer_runtime_filter(desc, &producer));

    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::DISABLED);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->publish(_runtime_states[0].get(), true));
    ASSERT_EQ(producer->_wrapper, nullptr);
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_shared_in) {
    check_complete_broadcast(TRuntimeFilterType::IN, true);
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_private_in) {
    check_complete_broadcast(TRuntimeFilterType::IN, false);
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_shared_bloom) {
    check_complete_broadcast(TRuntimeFilterType::BLOOM, true);
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_private_bloom) {
    check_complete_broadcast(TRuntimeFilterType::BLOOM, false);
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_disabled_wins_in_either_order) {
    for (int disabled_first : {0, 1}) {
        auto desc = TRuntimeFilterDescBuilder(disabled_first)
                            .set_type(TRuntimeFilterType::IN)
                            .set_build_bf_by_runtime_size(false)
                            .set_is_broadcast_join(true)
                            .add_planId_to_target_expr(0)
                            .add_planId_to_target_expr(1)
                            .build();
        std::shared_ptr<RuntimeFilterProducer> p0, p1;
        ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &p0).ok());
        ASSERT_TRUE(_runtime_states[1]->register_producer_runtime_filter(desc, &p1).ok());
        p0->set_is_broadcast_hash_join(true);
        p1->set_is_broadcast_hash_join(true);
        std::shared_ptr<RuntimeFilterConsumer> local, global;
        ASSERT_TRUE(
                _runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local).ok());
        ASSERT_TRUE(
                _runtime_states[1]->register_consumer_runtime_filter(desc, true, 1, &global).ok());
        ASSERT_TRUE(p0->init(1).ok());
        ASSERT_TRUE(p0->insert(ColumnHelper::create_column<DataTypeInt32>({5}), 0).ok());
        p0->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
        auto complete = p0->wrapper();
        RuntimeFilterProducerHelper skipped(false, true);
        skipped._producers = {p1};
        auto disabled = p1->wrapper();
        if (disabled_first) {
            ASSERT_TRUE(skipped.skip_process(_runtime_states[1].get()).ok());
            EXPECT_EQ(global->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
        }
        ASSERT_TRUE(p0->publish(_runtime_states[0].get(), true).ok());
        if (!disabled_first) {
            EXPECT_EQ(global->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
        }
        ASSERT_TRUE(skipped.skip_process(_runtime_states[1].get()).ok());
        ASSERT_TRUE(skipped.skip_process(_runtime_states[1].get()).ok());
        EXPECT_EQ(local->_wrapper, complete);
        EXPECT_EQ(complete->get_state(), RuntimeFilterWrapper::State::READY);
        int32_t five = 5;
        EXPECT_TRUE(complete->hybrid_set()->find(&five));
        EXPECT_EQ(global->_rf_state, RuntimeFilterConsumer::State::READY);
        EXPECT_EQ(global->_wrapper, disabled);
        EXPECT_EQ(global->_wrapper->get_state(), RuntimeFilterWrapper::State::DISABLED);
        std::vector<RuntimeFilterExprPtr> exprs;
        ASSERT_TRUE(global->acquire_expr(exprs).ok());
        EXPECT_TRUE(exprs.empty());
        std::shared_ptr<LocalMergeContext> merge;
        ASSERT_TRUE(_query_ctx->runtime_filter_mgr()
                            ->get_local_merge_context(desc.filter_id, 0, &merge)
                            .ok());
        EXPECT_EQ(merge->merger->_received_producer_num, 2);
    }
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_all_disabled_unblocks) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_is_broadcast_join(true)
                        .add_planId_to_target_expr(0)
                        .build();
    std::shared_ptr<RuntimeFilterProducer> p0, p1;
    ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &p0).ok());
    ASSERT_TRUE(_runtime_states[1]->register_producer_runtime_filter(desc, &p1).ok());
    std::shared_ptr<RuntimeFilterConsumer> global;
    ASSERT_TRUE(_runtime_states[0]->register_consumer_runtime_filter(desc, true, 0, &global).ok());
    for (int i = 0; i < 2; ++i) {
        auto producer = i == 0 ? p0 : p1;
        producer->set_is_broadcast_hash_join(true);
        RuntimeFilterProducerHelper skipped(i == 0, true);
        skipped._producers = {producer};
        ASSERT_TRUE(skipped.skip_process(_runtime_states[i].get()).ok());
    }
    EXPECT_EQ(global->_rf_state, RuntimeFilterConsumer::State::READY);
    EXPECT_EQ(global->_wrapper->get_state(), RuntimeFilterWrapper::State::DISABLED);
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_empty_shared_build) {
    for (auto type : {TRuntimeFilterType::IN, TRuntimeFilterType::BLOOM}) {
        int id = static_cast<int>(type);
        auto desc = TRuntimeFilterDescBuilder(id)
                            .set_type(type)
                            .set_build_bf_by_runtime_size(false)
                            .set_bloom_filter_size_bytes(1024)
                            .set_is_broadcast_join(true)
                            .add_planId_to_target_expr(0)
                            .build();
        std::shared_ptr<RuntimeFilterProducer> p0, p1;
        ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &p0).ok());
        ASSERT_TRUE(_runtime_states[1]->register_producer_runtime_filter(desc, &p1).ok());
        p0->set_is_broadcast_hash_join(true);
        p1->set_is_broadcast_hash_join(true);
        std::shared_ptr<RuntimeFilterConsumer> global;
        ASSERT_TRUE(
                _runtime_states[1]->register_consumer_runtime_filter(desc, true, 0, &global).ok());
        RuntimeFilterProducerHelper builder(true, true), follower(false, true);
        builder._producers = {p0};
        follower._producers = {p1};
        std::map<int, std::shared_ptr<RuntimeFilterWrapper>> shared;
        ASSERT_TRUE(builder.build(_runtime_states[0].get(), nullptr, true, shared).ok());
        ASSERT_TRUE(follower.build(_runtime_states[1].get(), nullptr, true, shared).ok());
        ASSERT_TRUE(builder.publish(_runtime_states[0].get()).ok());
        ASSERT_TRUE(follower.publish(_runtime_states[1].get()).ok());
        EXPECT_EQ(global->_rf_state, RuntimeFilterConsumer::State::READY);
        EXPECT_EQ(global->_wrapper, shared.at(id));
        if (type == TRuntimeFilterType::IN) {
            EXPECT_EQ(global->_wrapper->hybrid_set()->size(), 0);
        } else {
            std::vector<uint8_t> matches(2);
            global->_wrapper->bloom_filter_func()->find_fixed_len(
                    ColumnHelper::create_column<DataTypeInt32>({5, 6}), matches.data());
            EXPECT_EQ(matches, (std::vector<uint8_t> {0, 0}));
        }
    }
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_stage_replaces_arrival_state) {
    auto pfc = PipelineFragmentContext::create_shared(TUniqueId(), TPipelineFragmentParams(),
                                                      _query_ctx, ExecEnv::GetInstance(),
                                                      [](RuntimeState*, Status*) {});
    for (auto& state : _runtime_states) {
        state->set_task_execution_context(pfc);
    }
    auto desc = TRuntimeFilterDescBuilder()
                        .set_is_broadcast_join(true)
                        .add_planId_to_target_expr(0)
                        .build();
    std::shared_ptr<RuntimeFilterProducer> old0, old1, next;
    ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &old0).ok());
    ASSERT_TRUE(_runtime_states[1]->register_producer_runtime_filter(desc, &old1).ok());
    std::shared_ptr<RuntimeFilterConsumer> consumer;
    ASSERT_TRUE(
            _runtime_states[0]->register_consumer_runtime_filter(desc, true, 0, &consumer).ok());
    for (const auto& p : {old0, old1}) {
        p->set_is_broadcast_hash_join(true);
        p->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::DISABLED);
    }
    ASSERT_TRUE(old0->publish(_runtime_states[0].get(), true).ok());
    std::shared_ptr<LocalMergeContext> previous;
    ASSERT_TRUE(_query_ctx->runtime_filter_mgr()->get_local_merge_context(0, 0, &previous).ok());
    EXPECT_EQ(previous->merger->_received_producer_num, 1);
    _query_ctx->runtime_filter_mgr()->remove_filter(0);
    _local_mgrs[0]->remove_filter(0);
    pfc->set_rec_cte_stage(1);
    ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &next).ok());
    ASSERT_TRUE(
            _runtime_states[0]->register_consumer_runtime_filter(desc, true, 0, &consumer).ok());
    EXPECT_EQ(consumer->stage(), 1);
    next->set_is_broadcast_hash_join(true);
    ASSERT_TRUE(next->init(0).ok());
    next->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    auto wrapper = next->wrapper();
    ASSERT_TRUE(old1->publish(_runtime_states[1].get(), false).ok());
    EXPECT_EQ(consumer->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
    ASSERT_TRUE(next->publish(_runtime_states[0].get(), true).ok());
    EXPECT_EQ(consumer->_wrapper, wrapper);
    std::shared_ptr<LocalMergeContext> current;
    ASSERT_TRUE(_query_ctx->runtime_filter_mgr()->get_local_merge_context(0, 1, &current).ok());
    EXPECT_NE(current, previous);
    EXPECT_EQ(current->merger->_received_producer_num, 1);
    EXPECT_EQ(previous->merger->_received_producer_num, 1);
    EXPECT_FALSE(previous->merger->ready());
}

TEST_F(RuntimeFilterProducerTest, complete_broadcast_concurrent_arrivals_ready_once) {
    auto desc = TRuntimeFilterDescBuilder().set_is_broadcast_join(true).build();
    std::shared_ptr<RuntimeFilterProducer> p0, p1;
    ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &p0).ok());
    ASSERT_TRUE(_runtime_states[1]->register_producer_runtime_filter(desc, &p1).ok());
    for (const auto& p : {p0, p1}) {
        ASSERT_TRUE(p->init(0).ok());
        p->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    }
    std::shared_ptr<LocalMergeContext> context;
    ASSERT_TRUE(_query_ctx->runtime_filter_mgr()->get_local_merge_context(0, 0, &context).ok());
    bool ready0 = false, ready1 = false;
    Status st0, st1;
    std::thread t0([&] { st0 = context->merger->arrive_complete_broadcast(p0.get(), &ready0); });
    std::thread t1([&] { st1 = context->merger->arrive_complete_broadcast(p1.get(), &ready1); });
    t0.join();
    t1.join();
    ASSERT_TRUE(st0.ok());
    ASSERT_TRUE(st1.ok());
    EXPECT_NE(ready0, ready1);
    EXPECT_EQ(context->merger->_received_producer_num, 2);
    EXPECT_TRUE(context->merger->ready());
    bool again = true;
    EXPECT_FALSE(context->merger->arrive_complete_broadcast(p0.get(), &again).ok());
    EXPECT_FALSE(again);
}

TEST_F(RuntimeFilterProducerTest, broadcast_descriptor_alone_keeps_payload_merge) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_is_broadcast_join(true)
                        .set_type(TRuntimeFilterType::IN)
                        .set_build_bf_by_runtime_size(false)
                        .add_planId_to_target_expr(0)
                        .build();
    std::shared_ptr<RuntimeFilterProducer> p0, p1;
    ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &p0).ok());
    ASSERT_TRUE(_runtime_states[1]->register_producer_runtime_filter(desc, &p1).ok());
    std::shared_ptr<RuntimeFilterConsumer> consumer;
    ASSERT_TRUE(
            _runtime_states[0]->register_consumer_runtime_filter(desc, true, 0, &consumer).ok());
    for (int i = 0; i < 2; ++i) {
        auto p = i == 0 ? p0 : p1;
        ASSERT_TRUE(p->init(1).ok());
        ASSERT_TRUE(p->insert(ColumnHelper::create_column<DataTypeInt32>({5 + i}), 0).ok());
        p->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    }
    auto original = p0->wrapper();
    ASSERT_TRUE(p0->publish(_runtime_states[0].get(), true).ok());
    ASSERT_TRUE(p1->publish(_runtime_states[1].get(), true).ok());
    EXPECT_NE(consumer->_wrapper, original);
    EXPECT_EQ(consumer->_wrapper->hybrid_set()->size(), 2);
    EXPECT_EQ(original->hybrid_set()->size(), 1);
}

TEST_F(RuntimeFilterProducerTest, instance_only_broadcast_keeps_left_semi_boundary) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_is_broadcast_join(true)
                        .set_type(TRuntimeFilterType::IN)
                        .set_build_bf_by_runtime_size(false)
                        .add_planId_to_target_expr(0)
                        .build();
    std::shared_ptr<RuntimeFilterProducer> p;
    ASSERT_TRUE(_runtime_states[0]->register_producer_runtime_filter(desc, &p).ok());
    p->set_is_broadcast_hash_join(true);
    std::shared_ptr<RuntimeFilterConsumer> local;
    ASSERT_TRUE(_runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &local).ok());
    ASSERT_TRUE(p->init(1).ok());
    p->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    EXPECT_EQ(p->detect_local_in_filter(_runtime_states[0].get()), p->wrapper());
    ASSERT_TRUE(p->publish(_runtime_states[0].get(), true).ok());
    std::shared_ptr<LocalMergeContext> context;
    ASSERT_TRUE(_query_ctx->runtime_filter_mgr()->get_local_merge_context(0, 0, &context).ok());
    EXPECT_EQ(context->merger->_received_producer_num, 0);
}

} // namespace doris
