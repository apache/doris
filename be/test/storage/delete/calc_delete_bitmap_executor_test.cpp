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

#include "storage/delete/calc_delete_bitmap_executor.h"

#include <gtest/gtest.h>

#include <chrono>
#include <future>

#include "cpp/sync_point.h"
#include "io/fs/async_close_event.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/resource_context.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"

namespace doris {

TEST(CalcDeleteBitmapTokenTest, QueuedCallbacksKeepTheirSubmitterResourceContext) {
    SCOPED_INIT_THREAD_CONTEXT();
    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("BitmapResourceContextTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&pool)
                        .ok());
    CalcDeleteBitmapToken token(pool->new_token(ThreadPool::ExecutionMode::CONCURRENT));
    CountDownLatch entered(1);
    CountDownLatch release(1);
    Defer cleanup {[&] {
        release.count_down();
        pool->wait();
    }};
    ASSERT_TRUE(pool->submit_func([&] {
                        entered.count_down();
                        release.wait();
                    }).ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));

    // Queue callbacks from different submitters before allowing either to run.
    // A token-wide context would incorrectly attach the last submitter to both.
    for (const auto* label : {"BitmapSubmitter1", "BitmapSubmitter2"}) {
        auto resource_ctx = ResourceContext::create_shared();
        resource_ctx->memory_context()->set_mem_tracker(
                MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, label));
        SCOPED_ATTACH_TASK(resource_ctx);
        ASSERT_TRUE(token.submit_func([resource_ctx] {
                             EXPECT_EQ(thread_context()->resource_ctx(), resource_ctx);
                             return Status::OK();
                         }).ok());
    }
    release.count_down();
    EXPECT_TRUE(token.wait().ok());
}

TEST(CalcDeleteBitmapTokenTest, PendingUploadLeavesWorkerFreeAndWaitTracksDeferredWork) {
    SCOPED_INIT_THREAD_CONTEXT();
    CalcDeleteBitmapExecutor executor;
    executor.init("BitmapReadyTest", 1);
    auto token = executor.create_token();
    io::AsyncCloseEvent upload;
    auto resource_ctx = ResourceContext::create_shared();
    resource_ctx->memory_context()->set_mem_tracker(
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, "BitmapUploadTest"));
    const auto failure = Status::IOError("segment close failed");
    std::atomic<int> calls {0};
    {
        SCOPED_ATTACH_TASK(resource_ctx);
        ASSERT_TRUE(token->submit_when_ready(&upload, [&](int64_t) {
                             EXPECT_EQ(thread_context()->resource_ctx(), resource_ctx);
                             ++calls;
                             return failure;
                         }).ok());
    }
    CountDownLatch ran(1);
    ASSERT_TRUE(token->submit_func([&] {
                         ran.count_down();
                         return Status::OK();
                     }).ok());
    ASSERT_TRUE(ran.wait_for(std::chrono::seconds(10)));
    EXPECT_EQ(calls.load(), 0);
    auto waiter = std::async(std::launch::async, [&] { return token->wait(); });
    EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
    upload.signal();
    EXPECT_EQ(waiter.get(), failure);
    EXPECT_EQ(calls.load(), 1);
}

TEST(CalcDeleteBitmapTokenTest, CompletionBeforeRegistrationAndAfterCancellation) {
    SCOPED_INIT_THREAD_CONTEXT();
    CalcDeleteBitmapExecutor executor;
    executor.init("BitmapLateUploadTest", 1);
    io::AsyncCloseEvent ready;
    ready.signal();
    io::AsyncCloseEvent pending;
    std::atomic<int> calls {0};
    auto task = [&](int64_t) {
        ++calls;
        return Status::OK();
    };
    auto token = executor.create_token();
    ASSERT_TRUE(token->submit_when_ready(&ready, task).ok());
    ASSERT_TRUE(token->wait().ok());
    ASSERT_TRUE(token->submit_when_ready(&pending, task).ok());
    const auto reason = Status::Cancelled("load cancelled before upload");
    token->cancel(reason);
    EXPECT_EQ(token->wait(), reason);
    token.reset();
    pending.signal();
    EXPECT_EQ(calls.load(), 1);
}

TEST(CalcDeleteBitmapTokenTest, PreservesTaskFailure) {
    SCOPED_INIT_THREAD_CONTEXT();
    CalcDeleteBitmapExecutor executor;
    executor.init("BitmapFailureTest", 1);
    auto token = executor.create_token();
    const auto failure = Status::InternalError("bitmap calculation failed");
    ASSERT_TRUE(token->submit_func([&] { return failure; }).ok());
    EXPECT_EQ(token->wait().to_string(), failure.to_string());
    EXPECT_EQ(token->submit_func([] { return Status::OK(); }).to_string(), failure.to_string());
}

TEST(CalcDeleteBitmapTokenTest, CreatedAfterCancellationRejectsEverySubmissionEntry) {
    SCOPED_INIT_THREAD_CONTEXT();
    CalcDeleteBitmapExecutor executor;
    executor.init("BitmapLateTokenTest", 1);
    auto status = std::make_shared<AtomicStatus>();
    const auto reason = Status::Cancelled("load already cancelled");
    status->update(reason);
    auto token = executor.create_token(status);
    EXPECT_EQ(token->submit_func([] { return Status::OK(); }), reason);
    // Neither typed callback may dereference its inputs after cancellation.
    EXPECT_EQ(token->submit(nullptr, nullptr, nullptr, {}, 0, nullptr, nullptr, nullptr), reason);
    EXPECT_EQ(token->submit(nullptr, nullptr, RowsetId {}, {}, nullptr), reason);
    EXPECT_EQ(token->wait(), reason);
}

TEST(CalcDeleteBitmapTokenTest, FailedSubmitKeepsCancellationReason) {
    SCOPED_INIT_THREAD_CONTEXT();
    CalcDeleteBitmapExecutor executor;
    executor.init("BitmapSubmitCancelRaceTest", 1);
    auto status = std::make_shared<AtomicStatus>();
    auto token = executor.create_token(status);
    const auto reason = Status::Cancelled("cancelled between check and submit");
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    Defer cleanup {[&] { sync_point->disable_processing(); }};
    sync_point->set_call_back(
            "CalcDeleteBitmapToken::submit_func:before_submit",
            [&](auto&& args) {
                if (try_any_cast<CalcDeleteBitmapToken*>(args[0]) == token.get()) {
                    status->update(reason);
                    token->cancel();
                }
            },
            &guard);
    sync_point->enable_processing();
    EXPECT_EQ(token->submit_func([] { return Status::OK(); }), reason);
    EXPECT_EQ(token->wait(), reason);
}

TEST(CalcDeleteBitmapTokenTest, DestructionWaitsForRunningCallback) {
    SCOPED_INIT_THREAD_CONTEXT();
    CalcDeleteBitmapExecutor executor;
    executor.init("BitmapDestructionTest", 1);
    auto token = executor.create_token();
    CountDownLatch entered(1);
    CountDownLatch release(1);
    CountDownLatch destroying(1);
    Defer cleanup {[&] {
        release.count_down();
        if (token) {
            token->cancel();
        }
    }};
    ASSERT_TRUE(token->submit_func([&] {
                         entered.count_down();
                         release.wait();
                         // The wrapper still accesses the token's status after this callback.
                         return Status::InternalError("callback failed during destruction");
                     }).ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
    auto destructor = std::async(std::launch::async, [&, owned = std::move(token)]() mutable {
        destroying.count_down();
        owned.reset();
    });
    EXPECT_TRUE(destroying.wait_for(std::chrono::seconds(10)));
    EXPECT_EQ(destructor.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
    release.count_down();
    destructor.get();
}

} // namespace doris
