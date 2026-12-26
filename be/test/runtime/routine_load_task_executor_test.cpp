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

#include "load/routine_load/routine_load_task_executor.h"

#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/HeartbeatService_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafka_mock.h>
#include <librdkafka/rdkafkacpp.h>

#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <string>

#include "common/config.h"
#include "common/status.h"
#include "common/utils.h"
#include "gtest/gtest_pred_impl.h"
#include "load/stream_load/new_load_stream_mgr.h"
#include "load/stream_load/stream_load_context.h"
#include "load/stream_load/stream_load_executor.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

namespace doris {

using namespace RdKafka;

extern TLoadTxnBeginResult k_stream_load_begin_result;
extern TLoadTxnCommitResult k_stream_load_commit_result;
extern TLoadTxnRollbackResult k_stream_load_rollback_result;
extern TStreamLoadPutResult k_stream_load_put_result;

class RoutineLoadTaskExecutorTest : public testing::Test {
public:
    RoutineLoadTaskExecutorTest() = default;
    ~RoutineLoadTaskExecutorTest() override = default;

    ExecEnv* _env = nullptr;

    void SetUp() override {
        _env = ExecEnv::GetInstance();
        k_stream_load_begin_result = TLoadTxnBeginResult();
        k_stream_load_commit_result = TLoadTxnCommitResult();
        k_stream_load_rollback_result = TLoadTxnRollbackResult();
        k_stream_load_put_result = TStreamLoadPutResult();

        _previous_cluster_info = _env->cluster_info();
        _env->set_cluster_info(&_cluster_info);
        _env->set_new_load_stream_mgr(NewLoadStreamMgr::create_unique());
        _env->set_stream_load_executor(StreamLoadExecutor::create_unique(_env));

        test::set_config(config::max_routine_load_thread_pool_size, 1024);
        test::set_config(config::max_consumer_num_per_group, 3);
    }

    void TearDown() override {
        _env->clear_new_load_stream_mgr();
        _env->clear_stream_load_executor();
        _env->set_cluster_info(_previous_cluster_info);
    }

private:
    ClusterInfo _cluster_info {};
    ClusterInfo* _previous_cluster_info = nullptr;
};

TEST_F(RoutineLoadTaskExecutorTest, LegacyTaskUsesHeartbeatToken) {
    test::set_config(config::max_routine_load_thread_pool_size, 1);
    _env->cluster_info()->curr_auth_token = "routine-load-token";
    RoutineLoadTaskExecutor executor(_env);
    ASSERT_TRUE(executor.init(1024 * 1024).ok());

    // Hold the worker so the submitted task can be inspected before execution.
    std::promise<void> started;
    std::promise<void> resume;
    auto resumed = resume.get_future();
    Defer stop_executor {[&] {
        resume.set_value();
        executor.stop();
    }};
    ASSERT_TRUE(executor.get_thread_pool()
                        .submit_func([&] {
                            started.set_value();
                            resumed.wait();
                        })
                        .ok());
    started.get_future().wait();

    TRoutineLoadTask task;
    task.type = TLoadSourceType::KAFKA;
    task.__set_auth_code(12345); // Required field sent by older FEs.
    task.__set_id(TUniqueId());
    task.__set_txn_id(4);
    task.__set_db("db1");
    task.__set_tbl("tbl1");
    ASSERT_TRUE(executor.submit_task(task).ok());
    std::lock_guard<std::mutex> lock(executor._lock);
    auto ctx = executor._task_map.at(UniqueId(task.id));
    TStreamLoadPutRequest plan;
    set_request_auth(&plan, ctx->auth);
    TLoadTxnCommitRequest commit;
    _env->stream_load_executor()->get_commit_request(ctx.get(), commit);
    TLoadTxnRollbackRequest rollback;
    set_request_auth(&rollback, ctx->auth);
    EXPECT_EQ("routine-load-token", plan.token);
    EXPECT_EQ(plan.token, commit.token);
    EXPECT_EQ(plan.token, rollback.token);
    EXPECT_TRUE(plan.__isset.token);
    EXPECT_TRUE(commit.__isset.token);
    EXPECT_TRUE(rollback.__isset.token);
    EXPECT_FALSE(plan.__isset.auth_code);
    EXPECT_FALSE(commit.__isset.auth_code);
    EXPECT_FALSE(rollback.__isset.auth_code);
}

TEST_F(RoutineLoadTaskExecutorTest, exec_task) {
    constexpr const char* topic = "routine_load_task";
    std::string error;
    std::unique_ptr<Conf> producer_config(Conf::create(Conf::CONF_GLOBAL));
    ASSERT_EQ(producer_config->set("test.mock.num.brokers", "1", error), Conf::CONF_OK) << error;
    std::unique_ptr<Producer> producer(Producer::create(producer_config.get(), error));
    ASSERT_NE(producer, nullptr) << error;
    auto* cluster = rd_kafka_handle_mock_cluster(producer->c_ptr());
    ASSERT_NE(cluster, nullptr);
    ASSERT_EQ(rd_kafka_mock_topic_create(cluster, topic, 1, 1), RD_KAFKA_RESP_ERR_NO_ERROR);

    std::string record = "test row";
    ASSERT_EQ(producer->produce(topic, 0, Producer::RK_MSG_COPY, record.data(), record.size(),
                                nullptr, 0, 0, nullptr),
              ERR_NO_ERROR);
    ASSERT_EQ(producer->flush(5000), ERR_NO_ERROR);

    TRoutineLoadTask task;
    task.type = TLoadSourceType::KAFKA;
    task.job_id = 1L;
    task.id = TUniqueId();
    task.txn_id = 4;
    task.auth_code = 5;
    task.__set_db("db1");
    task.__set_tbl("tbl1");
    task.__set_label("l1");
    task.__set_max_interval_s(5);
    task.__set_max_batch_rows(1);
    task.__set_max_batch_size(2048);
    task.__set_format(TFileFormatType::FORMAT_CSV_PLAIN);

    TKafkaLoadInfo k_info;
    k_info.brokers = rd_kafka_mock_cluster_bootstraps(cluster);
    k_info.topic = topic;
    k_info.__set_partition_begin_offset({{0, 0}});
    k_info.__set_properties({{"group.id", "routine_load_task_test"},
                             {"session.timeout.ms", "1000"},
                             {"socket.timeout.ms", "1000"}});
    task.__set_kafka_load_info(k_info);

    test::set_config(config::max_routine_load_thread_pool_size, 1);
    std::promise<void> worker_started;
    std::promise<void> release_worker;
    auto resume = release_worker.get_future();
    RoutineLoadTaskExecutor executor(_env);
    Defer stop_executor {[&] { executor.stop(); }};
    ASSERT_TRUE(executor.init(1024 * 1024).ok());
    std::shared_ptr<StreamLoadContext> ctx;
    {
        // Keep the first task queued so duplicate submissions always overlap it.
        Defer unblock {[&] { release_worker.set_value(); }};
        ASSERT_TRUE(executor.get_thread_pool()
                            .submit_func([&] {
                                worker_started.set_value();
                                resume.wait();
                            })
                            .ok());
        ASSERT_EQ(worker_started.get_future().wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        ASSERT_TRUE(executor.submit_task(task).ok());
        ASSERT_TRUE(executor.submit_task(task).ok());
        k_info.brokers = "127.0.0.1:1";
        task.__set_kafka_load_info(k_info);
        ASSERT_TRUE(executor.submit_task(task).ok());
        ASSERT_TRUE(executor.submit_task(task).ok());

        std::lock_guard lock(executor._lock);
        ASSERT_EQ(executor._task_map.size(), 1);
        ctx = executor._task_map.at(UniqueId(task.id));
        EXPECT_EQ(ctx->kafka_info->brokers, rd_kafka_mock_cluster_bootstraps(cluster));
    }
    ASSERT_TRUE(executor.get_thread_pool().wait_for(std::chrono::seconds(10)));
    const auto status = ctx->status.status();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_EQ(ctx->number_loaded_rows, 1);
    EXPECT_EQ(ctx->receive_bytes, record.size());
    EXPECT_TRUE(executor._task_map.empty());
    EXPECT_EQ(_env->new_load_stream_mgr()->get(ctx->id), nullptr);
}

} // namespace doris
