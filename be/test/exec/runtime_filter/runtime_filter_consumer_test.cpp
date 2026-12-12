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

#include <utility>

#include "exec/runtime_filter/runtime_filter_producer.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"

namespace doris {

class RuntimeFilterConsumerTest : public RuntimeFilterTest {
public:
    std::pair<std::shared_ptr<QueryContext>, std::unique_ptr<RuntimeState>> timeout_state(
            int32_t seconds, bool wait_infinitely) {
        auto options = _query_options;
        options.__set_execution_timeout(seconds);
        // Keep the query timeout different to exercise the existing execution-timeout domain.
        options.__set_query_timeout(3);
        options.__set_runtime_filter_wait_infinitely(wait_infinitely);
        options.__set_runtime_filter_wait_time_ms(123);
        TNetworkAddress fe_address;
        fe_address.hostname = LOCALHOST;
        fe_address.port = DUMMY_PORT;
        auto query_ctx =
                QueryContext::create(TUniqueId(), ExecEnv::GetInstance(), options, fe_address, true,
                                     fe_address, QuerySource::INTERNAL_FRONTEND);
        auto state = RuntimeState::create_unique(TUniqueId(), 0, options, query_ctx->query_globals,
                                                 ExecEnv::GetInstance(), query_ctx.get());
        state->set_desc_tbl(&_tbl);
        return {std::move(query_ctx), std::move(state)};
    }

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

TEST_F(RuntimeFilterConsumerTest, execution_timeout_wait_budgets) {
    for (auto [seconds, expected_ms] :
         {std::pair {2147483, 2147483000}, std::pair {2147484, 2147483647},
          std::pair {2147483647, 2147483647}}) {
        SCOPED_TRACE(seconds);
        for (bool local : {false, true}) {
            SCOPED_TRACE(local);
            auto [query_ctx, state] = timeout_state(seconds, !local);
            auto desc = TRuntimeFilterDescBuilder()
                                .set_mode(local)
                                .add_planId_to_target_expr(0)
                                .build();
            ASSERT_FALSE(desc.__isset.wait_time_ms);
            std::shared_ptr<RuntimeFilterConsumer> consumer;
            ASSERT_TRUE(RuntimeFilterConsumer::create(state.get(), &desc, 0, &consumer).ok());
            EXPECT_EQ(expected_ms, consumer->_rf_wait_time_ms);
            auto timer = consumer->create_filter_timer(nullptr);
            EXPECT_EQ(expected_ms, timer->wait_time_ms());
        }
    }
}

TEST_F(RuntimeFilterConsumerTest, explicit_and_finite_wait_budgets) {
    auto [query_ctx, state] = timeout_state(2147483647, false);
    auto desc = TRuntimeFilterDescBuilder().set_mode(false).add_planId_to_target_expr(0).build();
    std::shared_ptr<RuntimeFilterConsumer> consumer;
    ASSERT_TRUE(RuntimeFilterConsumer::create(state.get(), &desc, 0, &consumer).ok());
    EXPECT_EQ(123, consumer->create_filter_timer(nullptr)->wait_time_ms());
    for (int budget : {0, 123, 2147483647}) {
        desc.__set_wait_time_ms(budget);
        ASSERT_TRUE(RuntimeFilterConsumer::create(state.get(), &desc, 0, &consumer).ok());
        EXPECT_EQ(budget, consumer->_rf_wait_time_ms);
        EXPECT_EQ(budget, consumer->create_filter_timer(nullptr)->wait_time_ms());
    }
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
