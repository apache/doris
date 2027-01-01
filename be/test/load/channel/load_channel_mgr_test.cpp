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

#include "load/channel/load_channel_mgr.h"

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <string>
#include <thread>

#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablets_channel.h"
#include "cloud/config.h"
#include "cpp/sync_point.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"

namespace doris {

class LoadChannelMgrTest : public testing::Test {
protected:
    void SetUp() override {
        auto* exec_env = ExecEnv::GetInstance();
        if (exec_env->fragment_mgr() == nullptr) {
            _fragment_mgr = std::make_unique<FragmentMgr>(exec_env);
            exec_env->_fragment_mgr = _fragment_mgr.get();
        }
        _mgr = std::make_unique<LoadChannelMgr>();
        // Drive timeout cleanup explicitly so the interleavings are deterministic.
        _mgr->_load_state_channels = std::make_unique<LoadChannelMgr::LoadStateChannelCache>(1024);
    }

    void TearDown() override {
        _mgr->stop();
        _mgr.reset();
        if (_fragment_mgr != nullptr) {
            _fragment_mgr->stop();
            ExecEnv::GetInstance()->_fragment_mgr = nullptr;
            _fragment_mgr.reset();
        }
    }

    std::shared_ptr<LoadChannel> create_channel() {
        auto channel = std::make_shared<LoadChannel>(_load_id, 1, true, "127.0.0.1", 0, false, -1);
        std::lock_guard<std::mutex> lock(_mgr->_lock);
        _mgr->_load_channels[_load_id] = channel;
        return channel;
    }

    void add_opened_tablets_channel(const std::shared_ptr<LoadChannel>& channel,
                                    CloudStorageEngine& engine) {
        auto receiver = std::make_shared<CloudTabletsChannel>(
                engine, TabletsChannelKey(_load_id.to_proto(), 10), _load_id, true, nullptr);
        receiver->set_load_cancel_status(channel->_cancel_status);
        // Seed the tablets receiver without writers, as in LoadChannelEosTest.
        // The load-level open still runs through LoadChannelMgr::open().
        receiver->_state = BaseTabletsChannel::kOpened;
        receiver->_num_remaining_senders = 1;
        receiver->_closed_senders.Reset(1);
        receiver->_next_seqs.resize(1);
        channel->_tablets_channels.emplace(10, receiver);
    }

    void check_concurrent_first_opens(bool success_first) {
        const auto previous_cloud_unique_id = config::cloud_unique_id;
        Defer restore_config {[&] { config::cloud_unique_id = previous_cloud_unique_id; }};
        config::cloud_unique_id = "load-channel-concurrent-open-ut";

        CloudStorageEngine engine(EngineOptions {});
        Defer clear_channels {[&] { _mgr->_load_channels.clear(); }};
        CountDownLatch creator_entered(1);
        CountDownLatch duplicate_entered(1);
        CountDownLatch resume_creator(1);
        CountDownLatch resume_duplicate(1);
        auto* sp = SyncPoint::get_instance();
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "LoadChannelMgr::open:before_open",
                [&](auto&& args) {
                    auto* request = try_any_cast<const PTabletWriterOpenRequest*>(args[0]);
                    if (request->txn_expiration() == 0) {
                        creator_entered.count_down();
                        resume_creator.wait();
                    } else {
                        duplicate_entered.count_down();
                        resume_duplicate.wait();
                    }
                },
                &guard);
        sp->enable_processing();
        Defer disable_sync_points {[&] { sp->disable_processing(); }};

        PTabletWriterOpenRequest failed_request;
        *failed_request.mutable_id() = _load_id.to_proto();
        failed_request.set_index_id(10);
        failed_request.set_txn_expiration(0);
        // Match create_channel(): this fixture has no memtable memory limiter.
        failed_request.set_is_high_priority(true);
        auto valid_request = failed_request;
        valid_request.set_txn_expiration(1);
        Status creator_status;
        Status duplicate_status;
        std::thread creator([&] {
            SCOPED_INIT_THREAD_CONTEXT();
            creator_status = _mgr->open(failed_request);
        });
        creator_entered.wait();
        // The creator has published the load but has not attempted to open it.
        auto channel = _mgr->_load_channels.at(_load_id);
        add_opened_tablets_channel(channel, engine);
        std::thread duplicate([&] {
            SCOPED_INIT_THREAD_CONTEXT();
            duplicate_status = _mgr->open(valid_request);
        });
        duplicate_entered.wait();
        // Both RPCs now retain the same newly registered instance.
        if (success_first) {
            resume_duplicate.count_down();
            duplicate.join();
            resume_creator.count_down();
            creator.join();
        } else {
            resume_creator.count_down();
            creator.join();
            resume_duplicate.count_down();
            duplicate.join();
        }

        EXPECT_TRUE(creator_status.is<ErrorCode::INTERNAL_ERROR>()) << creator_status;
        EXPECT_NE(creator_status.msg().find("txn expiration"), std::string::npos);
        if (success_first) {
            ASSERT_TRUE(duplicate_status.ok()) << duplicate_status;
            EXPECT_TRUE(channel->_opened);
            EXPECT_FALSE(channel->is_cancelled());
            ASSERT_EQ(_mgr->num_active_channels(), 1);
            EXPECT_EQ(_mgr->_load_channels.at(_load_id), channel);
            expect_no_cached_state();

            // The receiver accepted by the other RPC must still complete normally.
            PTabletWriterAddBlockRequest eos;
            *eos.mutable_id() = _load_id.to_proto();
            eos.set_index_id(10);
            eos.set_sender_id(0);
            eos.set_eos(true);
            PTabletWriterAddBlockResult response;
            ASSERT_TRUE(_mgr->add_batch(eos, &response, nullptr).ok());
            EXPECT_FALSE(channel->is_cancelled());
            EXPECT_EQ(_mgr->num_active_channels(), 0);
        } else {
            EXPECT_FALSE(duplicate_status.ok());
            EXPECT_EQ(duplicate_status.msg(), creator_status.msg());
            EXPECT_FALSE(channel->_opened);
            EXPECT_TRUE(channel->is_cancelled());
            EXPECT_EQ(_mgr->num_active_channels(), 0);
            expect_cached_failure(creator_status);
        }
    }

    void expect_no_cached_state() {
        auto* handle = _mgr->_load_state_channels->lookup(_load_id.to_string());
        EXPECT_EQ(handle, nullptr);
        if (handle != nullptr) {
            _mgr->_load_state_channels->release(handle);
        }
    }

    void expect_cached_failure(const Status& reason) {
        auto* handle = _mgr->_load_state_channels->lookup(_load_id.to_string());
        ASSERT_NE(handle, nullptr);
        auto* value =
                static_cast<LoadChannelMgr::CacheValue*>(_mgr->_load_state_channels->value(handle));
        EXPECT_NE(value, nullptr);
        if (value != nullptr) {
            EXPECT_EQ(value->_cancel_reason, reason.msg());
        }
        _mgr->_load_state_channels->release(handle);
    }

    UniqueId _load_id {1, 2};
    std::unique_ptr<FragmentMgr> _fragment_mgr;
    std::unique_ptr<LoadChannelMgr> _mgr;
};

TEST_F(LoadChannelMgrTest, GracefulShutdownCountsReceiverUntilFinish) {
    EXPECT_EQ(_mgr->num_active_channels(), 0);
    auto channel = create_channel();
    EXPECT_EQ(_mgr->num_active_channels(), 1);
    _mgr->_finish_load_channel(channel);
    EXPECT_EQ(_mgr->num_active_channels(), 0);
}

TEST_F(LoadChannelMgrTest, GracefulShutdownDoesNotCountFailedOpen) {
    const auto previous_cloud_unique_id = config::cloud_unique_id;
    Defer restore_config {[&] { config::cloud_unique_id = previous_cloud_unique_id; }};
    config::cloud_unique_id = "load-channel-open-failure-ut";

    PTabletWriterOpenRequest request;
    *request.mutable_id() = _load_id.to_proto();
    request.set_txn_expiration(0);

    // Exercise open() after manager registration but before any receiver is accepted.
    auto status = _mgr->open(request);
    ASSERT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
    EXPECT_NE(status.msg().find("txn expiration"), std::string::npos);
    EXPECT_EQ(_mgr->num_active_channels(), 0);
    expect_cached_failure(status);

    // The failed load stays cancelled rather than retaining or reopening its receiver.
    auto retry_status = _mgr->open(request);
    EXPECT_TRUE(retry_status.is<ErrorCode::CANCELLED>()) << retry_status;
    EXPECT_EQ(retry_status.msg(), status.msg());
    EXPECT_EQ(_mgr->num_active_channels(), 0);
}

TEST_F(LoadChannelMgrTest, FailedDuplicateOpenPreservesExistingReceiver) {
    const auto previous_cloud_unique_id = config::cloud_unique_id;
    Defer restore_config {[&] { config::cloud_unique_id = previous_cloud_unique_id; }};
    config::cloud_unique_id = "load-channel-duplicate-open-ut";

    CloudStorageEngine engine(EngineOptions {});
    Defer clear_channels {[&] { _mgr->_load_channels.clear(); }};
    auto original = create_channel();
    add_opened_tablets_channel(original, engine);
    original->_opened = true;

    PTabletWriterOpenRequest request;
    *request.mutable_id() = _load_id.to_proto();
    request.set_index_id(10);
    request.set_txn_expiration(0);
    const auto status = _mgr->open(request);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.msg().find("txn expiration"), std::string::npos);
    ASSERT_EQ(_mgr->num_active_channels(), 1);
    EXPECT_EQ(_mgr->_load_channels.at(_load_id), original);
    EXPECT_FALSE(original->is_cancelled());
    expect_no_cached_state();

    request.set_txn_expiration(1);
    request.set_is_adaptive_random_bucket(true);
    request.add_random_bucket_partitions()->set_partition_id(1);
    // Also reject a malformed retry inside BaseTabletsChannel::open(), after
    // the load-level validation, without publishing a shared cancellation.
    const auto receiver_status = _mgr->open(request);
    ASSERT_FALSE(receiver_status.ok());
    EXPECT_NE(receiver_status.msg().find("ordered_tablet_ids is empty"), std::string::npos);
    ASSERT_EQ(_mgr->num_active_channels(), 1);
    EXPECT_FALSE(original->is_cancelled());
    expect_no_cached_state();

    request.set_is_adaptive_random_bucket(false);
    ASSERT_TRUE(_mgr->open(request).ok());
    PTabletWriterAddBlockRequest eos;
    *eos.mutable_id() = _load_id.to_proto();
    eos.set_index_id(10);
    eos.set_sender_id(0);
    eos.set_eos(true);
    PTabletWriterAddBlockResult response;
    ASSERT_TRUE(_mgr->add_batch(eos, &response, nullptr).ok());
    EXPECT_FALSE(original->is_cancelled());
    EXPECT_EQ(_mgr->num_active_channels(), 0);
}

TEST_F(LoadChannelMgrTest, FailedCreatorPreservesConcurrentSuccessfulOpen) {
    check_concurrent_first_opens(true);
}

TEST_F(LoadChannelMgrTest, FailedFirstOpenRejectsConcurrentRetainedOpener) {
    check_concurrent_first_opens(false);
}

TEST_F(LoadChannelMgrTest, GracefulShutdownCensusDoesNotWaitForManagerLock) {
    // Model an open() holding the manager lock while QueryContext cleanup stalls.
    std::unique_lock<std::mutex> manager_lock(_mgr->_lock);
    std::promise<size_t> census;
    auto result = census.get_future();
    std::thread polling([&] { census.set_value(_mgr->num_active_channels()); });
    auto status = result.wait_for(std::chrono::seconds(5));
    manager_lock.unlock();
    polling.join();
    EXPECT_EQ(status, std::future_status::ready);
    EXPECT_EQ(result.get(), 1);
    EXPECT_EQ(_mgr->num_active_channels(), 0);
}

TEST_F(LoadChannelMgrTest, FailedBatchCancelsRetainedChannelAndCachesReason) {
    auto channel = create_channel();
    PTabletWriterAddBlockRequest request;
    *request.mutable_id() = _load_id.to_proto();
    request.set_index_id(100);
    PTabletWriterAddBlockResult response;
    // No index was opened, so this exercises the actual add_batch failure path.
    auto st = _mgr->add_batch(request, &response, nullptr);
    ASSERT_FALSE(st.ok());
    EXPECT_EQ(channel->cancel_status().to_string(), st.to_string());
    EXPECT_TRUE(_mgr->_load_channels.empty());

    request.set_eos(true);
    auto late_status = _mgr->add_batch(request, &response, nullptr);
    EXPECT_TRUE(late_status.is<ErrorCode::CANCELLED>()) << late_status;
    EXPECT_EQ(late_status.msg(), st.msg());

    PTabletWriterOpenRequest open_request;
    *open_request.mutable_id() = _load_id.to_proto();
    EXPECT_TRUE(_mgr->open(open_request).is<ErrorCode::CANCELLED>());
}

TEST_F(LoadChannelMgrTest, PublicCancelCachesAlreadyPublishedFailure) {
    auto channel = create_channel();
    const auto first_failure = Status::InternalError("first writer failure");
    CountDownLatch published(1);
    CountDownLatch resume_failure(1);
    Status publish_status;
    Status failure_status;
    std::thread failed_request([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        // Stage the publication separately to model _cancel_load_channel paused
        // before taking the manager lock. Its repeated publication is idempotent.
        publish_status = channel->cancel(first_failure);
        published.count_down();
        resume_failure.wait();
        failure_status = _mgr->_cancel_load_channel(channel, first_failure);
    });
    published.wait();

    PTabletWriterCancelRequest cancel_request;
    *cancel_request.mutable_id() = _load_id.to_proto();
    cancel_request.set_cancel_reason("later upstream cancellation");
    const auto cancel_status = _mgr->cancel(cancel_request);
    resume_failure.count_down();
    failed_request.join();

    ASSERT_TRUE(publish_status.ok()) << publish_status;
    ASSERT_TRUE(cancel_status.ok()) << cancel_status;
    ASSERT_TRUE(failure_status.ok()) << failure_status;
    EXPECT_EQ(channel->cancel_status().to_string(), first_failure.to_string());
    EXPECT_TRUE(_mgr->_load_channels.empty());

    expect_cached_failure(first_failure);

    PTabletWriterOpenRequest open_request;
    *open_request.mutable_id() = _load_id.to_proto();
    const auto open_status = _mgr->open(open_request);
    EXPECT_TRUE(open_status.is<ErrorCode::CANCELLED>()) << open_status;
    EXPECT_EQ(open_status.msg(), first_failure.msg());

    PTabletWriterAddBlockRequest add_request;
    *add_request.mutable_id() = _load_id.to_proto();
    add_request.set_eos(true);
    PTabletWriterAddBlockResult response;
    const auto add_status = _mgr->add_batch(add_request, &response, nullptr);
    EXPECT_TRUE(add_status.is<ErrorCode::CANCELLED>()) << add_status;
    EXPECT_EQ(add_status.msg(), first_failure.msg());
}

TEST_F(LoadChannelMgrTest, PublicCancelKeepsTheSameMessageWithOrWithoutChannel) {
    PTabletWriterCancelRequest request;
    *request.mutable_id() = _load_id.to_proto();
    request.set_cancel_reason("upstream load failed");
    const auto reason = Status::Cancelled(request.cancel_reason());

    // The no-channel path also covers cancellation arriving before open.
    for (bool has_channel : {false, true}) {
        if (has_channel) {
            create_channel();
        }
        ASSERT_TRUE(_mgr->cancel(request).ok());
        expect_cached_failure(reason);

        PTabletWriterOpenRequest open_request;
        *open_request.mutable_id() = _load_id.to_proto();
        auto open_status = _mgr->open(open_request);
        EXPECT_TRUE(open_status.is<ErrorCode::CANCELLED>());
        EXPECT_EQ(open_status.msg(), reason.msg());

        PTabletWriterAddBlockRequest add_request;
        *add_request.mutable_id() = _load_id.to_proto();
        add_request.set_eos(true);
        PTabletWriterAddBlockResult response;
        auto add_status = _mgr->add_batch(add_request, &response, nullptr);
        EXPECT_TRUE(add_status.is<ErrorCode::CANCELLED>());
        EXPECT_EQ(add_status.msg(), reason.msg());

        PTabletWriterCancelRequest later_request = request;
        later_request.set_cancel_reason("later cancellation");
        ASSERT_TRUE(_mgr->cancel(later_request).ok());
        expect_cached_failure(reason);
        _mgr->_load_state_channels->erase(_load_id.to_string());
    }
}

TEST_F(LoadChannelMgrTest, EmptyFailureMessageStillRejectsLateRequests) {
    auto channel = create_channel();
    const auto reason = Status::InternalError("");
    ASSERT_TRUE(_mgr->_cancel_load_channel(channel, reason).ok());
    expect_cached_failure(reason);

    PTabletWriterOpenRequest open_request;
    *open_request.mutable_id() = _load_id.to_proto();
    auto open_status = _mgr->open(open_request);
    EXPECT_TRUE(open_status.is<ErrorCode::CANCELLED>());
    EXPECT_TRUE(open_status.msg().empty());

    PTabletWriterAddBlockRequest add_request;
    *add_request.mutable_id() = _load_id.to_proto();
    add_request.set_eos(true);
    PTabletWriterAddBlockResult response;
    auto add_status = _mgr->add_batch(add_request, &response, nullptr);
    EXPECT_TRUE(add_status.is<ErrorCode::CANCELLED>());
    EXPECT_TRUE(add_status.msg().empty());
}

TEST_F(LoadChannelMgrTest, LateFailureDoesNotCancelReplacementAfterTimeout) {
    auto original = create_channel();
    CountDownLatch captured(1);
    CountDownLatch resume_failure(1);
    Status failure_status;
    std::thread failed_request([&, channel = original] {
        SCOPED_INIT_THREAD_CONTEXT();
        captured.count_down();
        resume_failure.wait();
        failure_status = _mgr->_cancel_load_channel(channel, Status::InternalError("old request"));
    });
    captured.wait();
    original->_last_updated_time.store(0);
    EXPECT_TRUE(_mgr->_start_load_channels_clean().ok());
    auto replacement = create_channel();
    resume_failure.count_down();
    failed_request.join();

    EXPECT_TRUE(failure_status.ok()) << failure_status;
    EXPECT_TRUE(original->is_cancelled());
    EXPECT_FALSE(replacement->is_cancelled());
    EXPECT_EQ(_mgr->_load_channels.at(_load_id), replacement);
    expect_no_cached_state();
}

TEST_F(LoadChannelMgrTest, LateFinishDoesNotRemoveReplacement) {
    auto original = create_channel();
    auto replacement = create_channel();
    _mgr->_finish_load_channel(original);
    EXPECT_EQ(_mgr->_load_channels.at(_load_id), replacement);
    EXPECT_FALSE(replacement->is_cancelled());
    expect_no_cached_state();
}

TEST_F(LoadChannelMgrTest, FinishDoesNotOverwritePublishedFailure) {
    auto channel = create_channel();
    auto reason = Status::InternalError("first failure");
    ASSERT_TRUE(channel->cancel(reason).ok());
    // EOS arrives between cancellation publication and removal from the manager.
    _mgr->_finish_load_channel(channel);
    EXPECT_EQ(_mgr->_load_channels.at(_load_id), channel);
    expect_no_cached_state();
    ASSERT_TRUE(_mgr->_cancel_load_channel(channel, Status::InternalError("later failure")).ok());
    _mgr->_finish_load_channel(channel);

    expect_cached_failure(reason);
}

TEST_F(LoadChannelMgrTest, FailureStillCancelsOriginalAfterFinish) {
    auto channel = create_channel();
    _mgr->_finish_load_channel(channel);
    ASSERT_TRUE(_mgr->_load_channels.empty());
    auto reason = Status::InternalError("late failure");
    ASSERT_TRUE(_mgr->_cancel_load_channel(channel, reason).ok());
    EXPECT_EQ(channel->cancel_status().to_string(), reason.to_string());
    // A previously completed manager transition keeps its terminal state.
    auto* handle = _mgr->_load_state_channels->lookup(_load_id.to_string());
    ASSERT_NE(handle, nullptr);
    EXPECT_EQ(_mgr->_load_state_channels->value(handle), nullptr);
    _mgr->_load_state_channels->release(handle);
}

} // namespace doris
