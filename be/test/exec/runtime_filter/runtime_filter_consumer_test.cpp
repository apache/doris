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

#include "exec/runtime_filter/runtime_filter_consumer.h"

#include <gen_cpp/PlanNodes_types.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <array>

#include "exec/runtime_filter/runtime_filter_mgr.h"
#include "exec/runtime_filter/runtime_filter_producer.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "exec/runtime_filter/runtime_int32_set.h"
#include "runtime/thread_context.h"

namespace doris {

class RuntimeFilterConsumerTest : public RuntimeFilterTest {
public:
    void test_signal_aquire(TRuntimeFilterDesc desc) {
        std::shared_ptr<RuntimeFilterConsumer> consumer;
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
                RuntimeFilterConsumer::create(_runtime_states[0].get(), &desc, 0, &consumer));

        std::shared_ptr<RuntimeFilterProducer> producer;
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
                RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(producer->init(123));
        producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

        consumer->signal(producer.get());

        try {
            consumer->signal(producer.get());
            ASSERT_TRUE(false);
        } catch (const Exception& e) {
            ASSERT_EQ(e.code(), ErrorCode::INTERNAL_ERROR);
        }

        std::vector<RuntimeFilterExprPtr> push_exprs;
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(consumer->acquire_expr(push_exprs));
        ASSERT_NE(push_exprs.size(), 0);
        ASSERT_TRUE(consumer->is_applied());
    }
};

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Check retries on the same consumers.
TEST_F(RuntimeFilterConsumerTest, RemoteRetryPreservesPublishedSet) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_type(TRuntimeFilterType::IN)
                        .set_mode(false)
                        .add_planId_to_target_expr(0)
                        .build();
    RuntimeFilterMgr mgr(true);
    for (int i = 0; i < 2; ++i) {
        std::shared_ptr<RuntimeFilterConsumer> consumer;
        ASSERT_TRUE(
                mgr.register_consumer_filter(_runtime_states[0].get(), desc, 0, &consumer, 2).ok());
    }
    auto filters = mgr.get_consume_filters(desc.filter_id);
    ASSERT_EQ(filters.size(), 2);
    ASSERT_EQ(filters.front()->stage(), 2);
    PPublishFilterRequestV2 request;
    request.set_filter_type(PFilterType::IN_FILTER);
    request.set_stage(1);
    for (int i = 0; i < 128; ++i) {
        request.mutable_in_filter()->add_values()->set_intval(i);
    }
    auto publish = [&] { return RuntimeFilterConsumer::publish_remote(filters, request, nullptr); };
    ASSERT_TRUE(publish().ok());
    EXPECT_EQ(filters[0]->_rf_state.load(), RuntimeFilterConsumer::State::NOT_READY);
    std::vector<RuntimeFilterExprPtr> exprs;
    ASSERT_TRUE(filters[0]->acquire_expr(exprs).ok());
    ASSERT_TRUE(exprs.empty());
    request.set_stage(2);
    {
        // Either publisher can allocate the IN set on the first stage-2 delivery.
        auto tracker = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
        std::jthread retry([&] {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
            EXPECT_TRUE(publish().ok());
        });
        EXPECT_TRUE(publish().ok());
    }
    auto set = std::dynamic_pointer_cast<RuntimeInt32Set>(filters[0]->_wrapper->hybrid_set());
    ASSERT_NE(set, nullptr);
    EXPECT_EQ(set, filters[1]->_wrapper->hybrid_set());
    const auto digest = set->get_digest(23);
    std::array<int32_t, 128> values {};
    std::array<uint8_t, 128> matches;
    matches.fill(1);
    set->find_batch_raw_fixed(reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                              sizeof(int32_t), matches.data());
    ASSERT_TRUE(set->_bitmap.words);
    ASSERT_TRUE(publish().ok());
    ASSERT_TRUE(filters[0]->acquire_expr(exprs).ok());
    ASSERT_TRUE(filters[0]->is_applied());
    ASSERT_TRUE(publish().ok());
    EXPECT_TRUE(filters[0]->is_applied());
    EXPECT_TRUE(set->_bitmap_ready.load());
    EXPECT_EQ(set->_digest_count, 1);
    EXPECT_EQ(set->get_digest(23), digest);
    ASSERT_TRUE(filters[1]->acquire_expr(exprs).ok());
    EXPECT_TRUE(filters[1]->is_applied());
}

TEST_F(RuntimeFilterConsumerTest, basic) {
    std::shared_ptr<RuntimeFilterConsumer> consumer;
    auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterConsumer::create(_runtime_states[1].get(), &desc, 0, &consumer));

    std::shared_ptr<RuntimeFilterConsumer> registed_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_runtime_states[1]->register_consumer_runtime_filter(
            desc, true, 0, &registed_consumer));
}

TEST_F(RuntimeFilterConsumerTest, signal_aquire_in_or_bloom) {
    test_signal_aquire(TRuntimeFilterDescBuilder()
                               .set_type(TRuntimeFilterType::IN_OR_BLOOM)
                               .add_planId_to_target_expr(0)
                               .build());
}

TEST_F(RuntimeFilterConsumerTest, signal_aquire_bloom) {
    test_signal_aquire(TRuntimeFilterDescBuilder()
                               .set_type(TRuntimeFilterType::BLOOM)
                               .add_planId_to_target_expr(0)
                               .build());
}

TEST_F(RuntimeFilterConsumerTest, signal_aquire_in) {
    test_signal_aquire(TRuntimeFilterDescBuilder()
                               .set_type(TRuntimeFilterType::IN)
                               .add_planId_to_target_expr(0)
                               .build());
}

TEST_F(RuntimeFilterConsumerTest, signal_aquire_min_max) {
    test_signal_aquire(TRuntimeFilterDescBuilder()
                               .set_type(TRuntimeFilterType::MIN_MAX)
                               .add_planId_to_target_expr(0)
                               .build());
}

TEST_F(RuntimeFilterConsumerTest, signal_aquire_min) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_type(TRuntimeFilterType::MIN_MAX)
                        .add_planId_to_target_expr(0)
                        .build();
    desc.__set_min_max_type(TMinMaxRuntimeFilterType::MIN);
    test_signal_aquire(desc);
}

TEST_F(RuntimeFilterConsumerTest, signal_aquire_max) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_type(TRuntimeFilterType::MIN_MAX)
                        .add_planId_to_target_expr(0)
                        .build();
    desc.__set_min_max_type(TMinMaxRuntimeFilterType::MAX);
    test_signal_aquire(desc);
}

TEST_F(RuntimeFilterConsumerTest, timeout_aquire) {
    std::shared_ptr<RuntimeFilterConsumer> consumer;
    auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterConsumer::create(_runtime_states[1].get(), &desc, 0, &consumer));

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    auto dep = Dependency::create_shared(0, 0, "filter");
    auto timer = consumer->create_filter_timer(dep);
    timer->call_timeout();
    std::vector<RuntimeFilterExprPtr> push_exprs;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(consumer->acquire_expr(push_exprs));
    ASSERT_EQ(push_exprs.size(), 0);
    ASSERT_FALSE(consumer->is_applied());
    ASSERT_EQ(consumer->_rf_state, RuntimeFilterConsumer::State::TIMEOUT);

    consumer->signal(producer.get());
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(consumer->acquire_expr(push_exprs));
    ASSERT_EQ(push_exprs.size(), 1);
    ASSERT_TRUE(consumer->is_applied());
}

TEST_F(RuntimeFilterConsumerTest, wait_infinity) {
    std::shared_ptr<RuntimeFilterConsumer> consumer;
    auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build();
    const_cast<TQueryOptions&>(_query_ctx->_query_options)
            .__set_runtime_filter_wait_infinitely(true);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterConsumer::create(_runtime_states[1].get(), &desc, 0, &consumer));

    std::shared_ptr<RuntimeFilterConsumer> registed_consumer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_runtime_states[1]->register_consumer_runtime_filter(
            desc, true, 0, &registed_consumer));
}

TEST_F(RuntimeFilterConsumerTest, aquire_disabled) {
    std::shared_ptr<RuntimeFilterConsumer> consumer;
    auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterConsumer::create(_runtime_states[1].get(), &desc, 0, &consumer));

    std::shared_ptr<RuntimeFilterProducer> producer;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::DISABLED);

    std::vector<RuntimeFilterExprPtr> push_exprs;
    consumer->signal(producer.get());
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(consumer->acquire_expr(push_exprs));
    ASSERT_EQ(push_exprs.size(), 0);
    ASSERT_TRUE(consumer->is_applied());
}

TEST_F(RuntimeFilterConsumerTest, aquire_signal_at_same_time) {
    for (int i = 0; i < 100; i++) {
        std::shared_ptr<RuntimeFilterConsumer> consumer;
        auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build();
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
                RuntimeFilterConsumer::create(_runtime_states[1].get(), &desc, 0, &consumer));

        std::shared_ptr<RuntimeFilterProducer> producer;
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
                RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer));
        producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

        std::vector<RuntimeFilterExprPtr> push_exprs;
        std::thread thread1(
                [&]() { [[maybe_unused]] auto res = consumer->acquire_expr(push_exprs); });
        std::thread thread2([&]() { consumer->signal(producer.get()); });
        thread1.join();
        thread2.join();

        ASSERT_NE(consumer->_rf_state, RuntimeFilterConsumer::State::TIMEOUT);
    }
}
} // namespace doris
