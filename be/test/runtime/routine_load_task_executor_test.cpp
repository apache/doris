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
#include <librdkafka/rdkafkacpp.h>
#include <unistd.h>

#include <future>
#include <map>

#include "common/config.h"
#include "common/status.h"
#include "common/utils.h"
#include "gtest/gtest_pred_impl.h"
#include "load/stream_load/new_load_stream_mgr.h"
#include "load/stream_load/stream_load_context.h"
#include "load/stream_load/stream_load_executor.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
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

        _env->set_cluster_info(new ClusterInfo());
        _env->set_new_load_stream_mgr(NewLoadStreamMgr::create_unique());
        _env->set_stream_load_executor(StreamLoadExecutor::create_unique(_env));

        config::max_routine_load_thread_pool_size = 1024;
        config::max_consumer_num_per_group = 3;
    }

    void TearDown() override {
        delete _env->cluster_info();
        _env->clear_new_load_stream_mgr();
        _env->clear_stream_load_executor();
    }
};

TEST_F(RoutineLoadTaskExecutorTest, LegacyTaskUsesHeartbeatToken) {
    const auto original_pool_size = config::max_routine_load_thread_pool_size;
    config::max_routine_load_thread_pool_size = 1;
    Defer restore_config {[&] { config::max_routine_load_thread_pool_size = original_pool_size; }};
    TMasterInfo heartbeat;
    heartbeat.__set_epoch(1);
    heartbeat.__set_auth_token("routine-load-token");
    ASSERT_TRUE(_env->cluster_info()->auth_token_manager.update(heartbeat).ok());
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
    task.__set_max_batch_rows(10);
    task.__set_max_batch_size(2048);

    TKafkaLoadInfo k_info;
    k_info.brokers = "127.0.0.1:9092";
    k_info.topic = "test";

    std::map<int32_t, int64_t> part_off;
    part_off[0] = 13L;
    k_info.__set_partition_begin_offset(part_off);

    task.__set_kafka_load_info(k_info);

    RoutineLoadTaskExecutor executor(_env);
    Status st;
    st = executor.init(1024 * 1024);
    EXPECT_TRUE(st.ok());
    // submit task
    st = executor.submit_task(task);
    EXPECT_TRUE(st.ok());

    usleep(200);
    k_info.brokers = "127.0.0.1:9092";
    task.__set_kafka_load_info(k_info);
    st = executor.submit_task(task);
    EXPECT_TRUE(st.ok());

    usleep(200);
    k_info.brokers = "192.0.0.2:9092";
    task.__set_kafka_load_info(k_info);
    st = executor.submit_task(task);
    EXPECT_TRUE(st.ok());

    usleep(200);
    k_info.brokers = "192.0.0.2:9092";
    task.__set_kafka_load_info(k_info);
    st = executor.submit_task(task);
    EXPECT_TRUE(st.ok());

    executor.stop();
}

} // namespace doris
