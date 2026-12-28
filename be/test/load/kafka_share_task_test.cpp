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
#include <gen_cpp/FrontendService_types.h>
#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include "common/config.h"
#include "io/fs/stream_load_pipe.h"
#include "load/routine_load/kafka_share_consumer.h"
#include "load/routine_load/routine_load_task_executor.h"
#include "load/stream_load/new_load_stream_mgr.h"
#include "load/stream_load/stream_load_context.h"
#include "load/stream_load/stream_load_executor.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"

namespace doris {

extern TLoadTxnCommitResult k_stream_load_commit_result;
extern TLoadTxnRollbackResult k_stream_load_rollback_result;

using Acknowledgements = std::vector<std::tuple<int32_t, int64_t, bool>>;

// Delivers two records and loads only the first one.
class TaskShareConsumer : public KafkaShareConsumer {
public:
    bool fail_consume = false;
    bool fail_pipeline = false;
    bool fail_ack = false;
    int delivery_count = 1;
    std::function<void()> on_ack = [] {};
    Acknowledgements acknowledgements;

    bool match(const KafkaLoadInfo& info) const override { return true; }
    bool fetched_while_idle() override { return false; }

    Status consume(StreamLoadContext* ctx) override {
        _ctx = ctx;
        reserve_records(2);
        _records = {{0, 100}, {1, 50}};
        _processed = 1;
        _max_delivery_count = delivery_count;
        if (fail_consume) {
            return Status::InternalError("share consume failed");
        }
        auto pipe = std::static_pointer_cast<io::StreamLoadPipe>(ctx->body_sink);
        RETURN_IF_ERROR(pipe->append_with_line_delimiter("row", 3));
        if (fail_pipeline) {
            pipe->cancel("pipeline failed");
            return Status::OK();
        }
        return pipe->finish();
    }

protected:
    Status acknowledge_record(int32_t partition, int64_t offset, bool accept) override {
        // The transaction must be committed before anything is acknowledged.
        EXPECT_FALSE(_ctx->need_rollback);
        acknowledgements.emplace_back(partition, offset, accept);
        return Status::OK();
    }

    Status commit_acknowledgements() override {
        on_ack();
        return fail_ack ? Status::InternalError("ack response lost") : Status::OK();
    }

private:
    StreamLoadContext* _ctx = nullptr;
};

class KafkaShareTaskTest : public testing::Test {
public:
    void SetUp() override {
        _env = ExecEnv::GetInstance();
        k_stream_load_commit_result = TLoadTxnCommitResult();
        k_stream_load_rollback_result = TLoadTxnRollbackResult();
        _env->set_cluster_info(new ClusterInfo());
        _env->set_new_load_stream_mgr(NewLoadStreamMgr::create_unique());
        _env->set_stream_load_executor(StreamLoadExecutor::create_unique(_env));
        _executor = std::make_unique<RoutineLoadTaskExecutor>(_env);
    }

    void TearDown() override {
        _executor->stop();
        _executor.reset();
        delete _env->cluster_info();
        _env->clear_new_load_stream_mgr();
        _env->clear_stream_load_executor();
    }

protected:
    std::shared_ptr<StreamLoadContext> run_task(bool share) {
        TKafkaLoadInfo info;
        if (share) {
            info.__set_use_share_consumer(true);
        }
        auto ctx = std::make_shared<StreamLoadContext>(_env);
        ctx->id = UniqueId::gen_uid();
        ctx->job_id = 1;
        ctx->txn_id = 4;
        ctx->load_type = TLoadType::ROUTINE_LOAD;
        ctx->load_src_type = TLoadSourceType::KAFKA;
        ctx->kafka_info = std::make_unique<KafkaLoadInfo>(info);
        ctx->need_rollback = true;
        int finished = 0;
        _executor->exec_task(ctx, &_executor->_data_consumer_pool, [&](auto) { ++finished; });
        EXPECT_EQ(finished, 1);
        return ctx;
    }

    std::shared_ptr<StreamLoadContext> run_share_task(std::shared_ptr<TaskShareConsumer> consumer,
                                                      TStatusCode::type commit_status) {
        k_stream_load_commit_result.status.status_code = commit_status;
        _executor->_share_consumer_pool.put(std::move(consumer));
        auto ctx = run_task(true);
        // The test pipeline runs in its own thread and must end before the context goes away.
        if (ctx->load_status_future.valid()) {
            ctx->load_status_future.wait();
        }
        _env->new_load_stream_mgr()->remove(ctx->id);
        EXPECT_TRUE(_executor->_data_consumer_pool._pool.empty());
        return ctx;
    }

    ExecEnv* _env = nullptr;
    std::unique_ptr<RoutineLoadTaskExecutor> _executor;
};

TEST_F(KafkaShareTaskTest, AcceptsOnlyAfterCommit) {
    for (auto status : {TStatusCode::OK, TStatusCode::PUBLISH_TIMEOUT}) {
        auto consumer = std::make_shared<TaskShareConsumer>();
        run_share_task(consumer, status);
        EXPECT_EQ(consumer->acknowledgements, (Acknowledgements {{0, 100, true}, {1, 50, false}}));
        EXPECT_TRUE(consumer->reusable());
        _executor->_share_consumer_pool._entries.clear();
    }
}

TEST_F(KafkaShareTaskTest, NextTaskWaitsForTheAcknowledgement) {
    auto consumer = std::make_shared<TaskShareConsumer>();
    std::shared_ptr<KafkaShareConsumer> next;
    std::thread next_task;
    consumer->on_ack = [&] {
        next_task = std::thread([&] {
            static_cast<void>(
                    _executor->_share_consumer_pool.get(KafkaLoadInfo(TKafkaLoadInfo()), &next));
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    };
    run_share_task(consumer, TStatusCode::OK);
    next_task.join();
    EXPECT_EQ(next, consumer);
}

TEST_F(KafkaShareTaskTest, FailedLoadKeepsLocks) {
    for (int stage = 0; stage < 3; ++stage) {
        auto consumer = std::make_shared<TaskShareConsumer>();
        consumer->fail_consume = stage == 0;
        consumer->fail_pipeline = stage == 1;
        auto ctx = run_share_task(consumer,
                                  stage == 2 ? TStatusCode::INTERNAL_ERROR : TStatusCode::OK);
        EXPECT_TRUE(consumer->acknowledgements.empty()) << stage;
        EXPECT_TRUE(consumer->holds_locks()) << stage;
        EXPECT_FALSE(consumer->_healthy) << stage;
        EXPECT_FALSE(ctx->status.ok()) << stage;
        EXPECT_EQ(ctx->status.status().to_string().find("PAUSE:"), std::string::npos) << stage;
        _executor->_share_consumer_pool._entries.clear();
    }
}

TEST_F(KafkaShareTaskTest, PausesBeforeKafkaDropsRecords) {
    for (int stage = 0; stage < 3; ++stage) {
        auto consumer = std::make_shared<TaskShareConsumer>();
        consumer->fail_consume = stage == 0;
        consumer->fail_pipeline = stage == 1;
        consumer->delivery_count = config::routine_load_share_max_failed_deliveries;
        auto ctx = run_share_task(consumer,
                                  stage == 2 ? TStatusCode::INTERNAL_ERROR : TStatusCode::OK);
        const auto reason = ctx->status.status().to_string();
        EXPECT_NE(reason.find("PAUSE:"), std::string::npos) << stage << reason;
        EXPECT_NE(reason.find("Last error: "), std::string::npos) << stage << reason;
        EXPECT_TRUE(consumer->holds_locks()) << stage;
        _executor->_share_consumer_pool._entries.clear();
    }
}

TEST_F(KafkaShareTaskTest, FailedAcknowledgementKeepsTheCommit) {
    auto consumer = std::make_shared<TaskShareConsumer>();
    consumer->fail_ack = true;
    auto ctx = run_share_task(consumer, TStatusCode::OK);
    EXPECT_FALSE(ctx->need_rollback);
    EXPECT_FALSE(consumer->reusable());
}

TEST_F(KafkaShareTaskTest, StandardTaskNeverUsesSharePool) {
    auto consumer = std::make_shared<TaskShareConsumer>();
    _executor->_share_consumer_pool.put(consumer);
    // The standard pool rejects a task without partitions, which shows where the task went.
    auto ctx = run_task(false);
    EXPECT_NE(ctx->status.status().to_string().find("size of begin_offset"), std::string::npos);
    EXPECT_FALSE(consumer->holds_locks());
    EXPECT_EQ(_executor->_share_consumer_pool._entries.size(), 1);
}

} // namespace doris
