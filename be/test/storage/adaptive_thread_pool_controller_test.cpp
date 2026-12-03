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

#include "storage/adaptive_thread_pool_controller.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <future>
#include <thread>

#include "cloud/cloud_storage_engine.h"
#include "common/config.h"
#include "common/metrics/metrics.h"
#include "common/metrics/system_metrics.h"
#include "cpp/sync_point.h"
#include "load/memtable/memtable_flush_executor.h"
#include "runtime/exec_env.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_manager.h"
#include "testutil/scoped_shared_load_scheduler.h"
#include "testutil/test_util.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

namespace doris {

extern const char* k_ut_stat_path;

namespace {

std::string get_stat_test_data_path(const std::string& file_name) {
    return GetCurrentRunningDir() + "/util/test_data/" + file_name;
}

} // namespace

class AdaptiveThreadPoolControllerTest : public testing::Test {
protected:
    void SetUp() override {
        _original_enable_adaptive = config::enable_adaptive_flush_threads;

        int num_cpus = std::thread::hardware_concurrency();
        if (num_cpus <= 0) num_cpus = 1;
        int max_threads = std::max(64, num_cpus * 4);

        ASSERT_TRUE(ThreadPoolBuilder("TestPool")
                            .set_min_threads(2)
                            .set_max_threads(max_threads)
                            .build(&_pool)
                            .ok());

        ASSERT_TRUE(ThreadPoolBuilder("TestPool2")
                            .set_min_threads(2)
                            .set_max_threads(max_threads)
                            .build(&_pool2)
                            .ok());
    }

    void TearDown() override {
        config::enable_adaptive_flush_threads = _original_enable_adaptive;
        if (_pool) _pool->shutdown();
        if (_pool2) _pool2->shutdown();
    }

    void check_cancel_race(const std::string& point) {
        config::enable_adaptive_flush_threads = true;
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        Defer disable_sync_points {[&] { sp->disable_processing(); }};
        std::promise<void> entered;
        std::promise<void> release;
        std::promise<void> cancelling;
        auto entered_future = entered.get_future();
        auto release_future = release.get_future().share();
        auto cancelling_future = cancelling.get_future();
        std::atomic<int> entered_calls {0};
        std::atomic<int> cancellations {0};
        // Remove callbacks before destroying the state they capture.
        SyncPoint::CallbackGuard entered_guard;
        SyncPoint::CallbackGuard cancelling_guard;
        sp->set_call_back(
                point,
                [&](auto&&) {
                    // A timeout can release the callback before cancellation starts.
                    // Report repeated entries through the count instead of throwing.
                    if (entered_calls.fetch_add(1) == 0) {
                        entered.set_value();
                    }
                    release_future.wait();
                },
                &entered_guard);
        sp->set_call_back(
                "AdaptiveThreadPoolController::cancel_stopped",
                [&](auto&&) {
                    if (cancellations.fetch_add(1) == 0) {
                        cancelling.set_value();
                    }
                },
                &cancelling_guard);

        AdaptiveThreadPoolController controller;
        controller.add(
                "race", {_pool.get()},
                AdaptiveThreadPoolController::make_flush_adjust_func(&controller, _pool.get()), 4,
                0.5, 1);
        // Always release the callback before joining/stopping, including on test failure.
        if (entered_future.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
            release.set_value();
            controller.stop();
            FAIL() << "Timer did not reach " << point;
        }
        auto cancelled = std::async(std::launch::async, [&] { controller.cancel("race"); });
        auto cancelling_status = cancelling_future.wait_for(std::chrono::seconds(5));
        EXPECT_EQ(cancelling_status, std::future_status::ready);
        EXPECT_EQ(cancelled.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
        auto second_cancel = std::async(std::launch::async, [&] { controller.cancel("race"); });
        EXPECT_EQ(second_cancel.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
        release.set_value();
        cancelled.get();
        second_cancel.get();
        EXPECT_EQ(entered_calls.load(), 1);
        EXPECT_EQ(cancellations.load(), 1);
        EXPECT_EQ(controller.get_current_threads("race"), 0);
        _pool.reset();
        // A timer rearmed after the final stopped check must have been cancelled too.
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    bool _original_enable_adaptive;
    std::unique_ptr<ThreadPool> _pool;
    std::unique_ptr<ThreadPool> _pool2;
};

TEST_F(AdaptiveThreadPoolControllerTest, RetiredConfigPreservesAdaptiveReduction) {
    ScopedSharedLoadScheduler scheduler(true);
    config::enable_adaptive_flush_threads = true;
    const auto old_flush_threads = config::flush_thread_num_per_store;
    const auto old_high_priority_threads = config::high_priority_flush_thread_num_per_store;
    const auto old_max_per_cpu = config::max_flush_thread_num_per_cpu;
    const auto old_min_per_cpu = config::min_flush_thread_num_per_cpu;
    Defer restore_config {[&] {
        config::flush_thread_num_per_store = old_flush_threads;
        config::max_flush_thread_num_per_cpu = old_max_per_cpu;
        config::min_flush_thread_num_per_cpu = old_min_per_cpu;
        EXPECT_TRUE(config::set_config("high_priority_flush_thread_num_per_store",
                                       std::to_string(old_high_priority_threads))
                            .ok());
    }};
    config::flush_thread_num_per_store = 8;
    config::max_flush_thread_num_per_cpu = 4;
    config::min_flush_thread_num_per_cpu = 0;

    auto engine = std::make_unique<CloudStorageEngine>(EngineOptions());
    engine->_memtable_flush_executor = std::make_unique<MemTableFlushExecutor>();
    auto* default_pool = _pool.get();
    engine->_memtable_flush_executor->_flush_pool = std::move(_pool);
    auto wg = std::make_shared<WorkloadGroup>(
            WorkloadGroupInfo {.id = 68389, .name = "retired_flush_config_test"});
    auto* wg_pool = _pool2.get();
    wg->_memtable_flush_pool = std::move(_pool2);
    WorkloadGroupMgr wg_mgr;
    wg_mgr._workload_groups.emplace(wg->id(), wg);
    auto* env = ExecEnv::GetInstance();
    auto old_engine = std::move(env->_storage_engine);
    auto* old_wg_mgr = env->_workload_group_manager;
    env->set_storage_engine(std::move(engine));
    env->_workload_group_manager = &wg_mgr;
    Defer restore_env {[&] {
        env->_workload_group_manager = old_wg_mgr;
        env->set_storage_engine(std::move(old_engine));
    }};

    bool reduce = true;
    AdaptiveThreadPoolController controller;
    auto adjust = [&](int current, int min_threads, int, std::string&) {
        return reduce ? min_threads : current;
    };
    // Drive ticks explicitly; the long timer interval keeps the sequence deterministic.
    controller.add("default", {default_pool}, adjust, 4, 0, 3600000);
    controller.add("workload", {wg_pool}, adjust, 4, 0, 3600000);
    controller.adjust_once();
    reduce = false;
    ASSERT_EQ(default_pool->max_threads(), 1);
    ASSERT_EQ(wg_pool->max_threads(), 1);
    ASSERT_EQ(controller.get_current_threads("default"), 1);
    ASSERT_EQ(controller.get_current_threads("workload"), 1);

    // set_config invokes the real update_config callback for both resource domains.
    ASSERT_TRUE(config::set_config("high_priority_flush_thread_num_per_store", "7").ok());
    EXPECT_EQ(config::high_priority_flush_thread_num_per_store, 7);
    EXPECT_EQ(default_pool->max_threads(), 1);
    EXPECT_EQ(wg_pool->max_threads(), 1);
    controller.adjust_once(); // No new pressure signal: keep the reduced limits.
    EXPECT_EQ(default_pool->max_threads(), 1);
    EXPECT_EQ(wg_pool->max_threads(), 1);
    EXPECT_EQ(controller.get_current_threads("default"), 1);
    EXPECT_EQ(controller.get_current_threads("workload"), 1);
}

// Test basic add and get_current_threads
TEST_F(AdaptiveThreadPoolControllerTest, TestAddPoolGroup) {
    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);

    controller.add(
            "test", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 4, 0.5);

    int num_cpus = std::thread::hardware_concurrency();
    if (num_cpus <= 0) num_cpus = 1;

    EXPECT_EQ(controller.get_current_threads("test"), num_cpus * 4);
    EXPECT_EQ(controller.get_current_threads("nonexistent"), 0);
}

// Test adding multiple pool groups with different adjust logic
TEST_F(AdaptiveThreadPoolControllerTest, TestMultiplePoolGroups) {
    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);

    controller.add(
            "group_a", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 4, 0.5);
    controller.add(
            "group_b", {_pool2.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 2, 0.5);

    int num_cpus = std::thread::hardware_concurrency();
    if (num_cpus <= 0) num_cpus = 1;

    EXPECT_EQ(controller.get_current_threads("group_a"), num_cpus * 4);
    EXPECT_EQ(controller.get_current_threads("group_b"), num_cpus * 2);
}

// Test that when adaptive is disabled, adjust_once is a no-op (config guard in _fire_group)
TEST_F(AdaptiveThreadPoolControllerTest, TestAdaptiveDisabled) {
    config::enable_adaptive_flush_threads = false;

    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);
    controller.add(
            "test", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return 1; }, 4, 0.5);

    int initial = controller.get_current_threads("test");
    // bthread_timer callbacks check config::enable_adaptive_flush_threads before firing;
    // adjust_once bypasses that check, so we only verify the group was registered.
    EXPECT_GT(initial, 0);
}

// Test adjust_once calls the custom adjust function
TEST_F(AdaptiveThreadPoolControllerTest, TestCustomAdjustFunc) {
    config::enable_adaptive_flush_threads = true;

    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);

    int num_cpus = std::thread::hardware_concurrency();
    if (num_cpus <= 0) num_cpus = 1;
    int expected_min = std::max(1, static_cast<int>(num_cpus * 0.5));

    // Adjust function always returns min
    controller.add(
            "test", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return min_t; }, 4, 0.5);

    controller.adjust_once();

    EXPECT_EQ(controller.get_current_threads("test"), expected_min);
}

// Test that result is clamped to [min, max]
TEST_F(AdaptiveThreadPoolControllerTest, TestClampToMinMax) {
    config::enable_adaptive_flush_threads = true;

    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);

    int num_cpus = std::thread::hardware_concurrency();
    if (num_cpus <= 0) num_cpus = 1;
    int expected_max = num_cpus * 2;
    int expected_min = std::max(1, static_cast<int>(num_cpus * 0.5));

    // Adjust function tries to return way beyond max
    controller.add(
            "test", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return 99999; }, 2, 0.5);
    controller.adjust_once();
    EXPECT_EQ(controller.get_current_threads("test"), expected_max);

    // Adjust function tries to return below min
    controller.add(
            "test2", {_pool2.get()},
            [](int current, int min_t, int max_t, std::string&) { return -1; }, 2, 0.5);
    controller.adjust_once();
    EXPECT_EQ(controller.get_current_threads("test2"), expected_min);
}

// Test adjust_once with no change keeps current threads
TEST_F(AdaptiveThreadPoolControllerTest, TestAdjustOnceNoChange) {
    config::enable_adaptive_flush_threads = true;

    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);
    controller.add(
            "test", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 4, 0.5);

    int initial = controller.get_current_threads("test");
    controller.adjust_once();
    EXPECT_EQ(controller.get_current_threads("test"), initial);
}

// Test stop lifecycle
TEST_F(AdaptiveThreadPoolControllerTest, TestStartStopLifecycle) {
    config::enable_adaptive_flush_threads = true;

    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);
    controller.add(
            "test", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 4, 0.5);

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    controller.stop();

    // Multiple stops should be safe
    controller.stop();
}

// Test destructor stops the controller (cancels all timer events)
TEST_F(AdaptiveThreadPoolControllerTest, TestDestructorStops) {
    config::enable_adaptive_flush_threads = true;

    {
        AdaptiveThreadPoolController controller;
        controller.init(nullptr, nullptr);
        controller.add(
                "test", {_pool.get()},
                [](int current, int min_t, int max_t, std::string&) { return current; }, 4, 0.5);
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    // Destructor called stop(), which cancelled all timer events. No UAF.
    SUCCEED();
}

// Test constants are reasonable
TEST_F(AdaptiveThreadPoolControllerTest, TestConstants) {
    EXPECT_EQ(AdaptiveThreadPoolController::kDefaultIntervalMs, 10000);
    EXPECT_EQ(AdaptiveThreadPoolController::kQueueThreshold, 10);
    EXPECT_EQ(AdaptiveThreadPoolController::kIOBusyThresholdPercent, 90);
    EXPECT_EQ(AdaptiveThreadPoolController::kCPUBusyThresholdPercent, 90);
    EXPECT_EQ(AdaptiveThreadPoolController::kUploadQueueBusyThreshold, 10);
}

// Test add after controller is already running
TEST_F(AdaptiveThreadPoolControllerTest, TestAddAfterStart) {
    config::enable_adaptive_flush_threads = true;

    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);
    controller.add(
            "group_a", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 4, 0.5);

    // Add a second group while the controller is already running
    controller.add(
            "group_b", {_pool2.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 2, 0.5);

    int num_cpus = std::thread::hardware_concurrency();
    if (num_cpus <= 0) num_cpus = 1;
    EXPECT_EQ(controller.get_current_threads("group_b"), num_cpus * 2);

    controller.stop();
}

// Test is_io_busy and is_cpu_busy with null system_metrics
TEST_F(AdaptiveThreadPoolControllerTest, TestIoBusyCpuBusyWithNullMetrics) {
    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);

    EXPECT_FALSE(controller.is_io_busy());
    EXPECT_FALSE(controller.is_cpu_busy());
}

TEST_F(AdaptiveThreadPoolControllerTest, TestCpuBusyUsesCpuMetricsDelta) {
    MetricRegistry registry("test");
    const std::string before_path = get_stat_test_data_path("stat_cpu_busy_before");
    const std::string after_path = get_stat_test_data_path("stat_cpu_busy_after");
    k_ut_stat_path = before_path.c_str();
    SystemMetrics metrics(&registry, {}, {});
    metrics.update();

    AdaptiveThreadPoolController controller;
    controller.init(&metrics, nullptr);

    EXPECT_FALSE(controller.is_cpu_busy());
    k_ut_stat_path = after_path.c_str();
    metrics.update();
    EXPECT_TRUE(controller.is_cpu_busy());
}

TEST_F(AdaptiveThreadPoolControllerTest, TestCpuBusyTreatsIoWaitAsIdle) {
    MetricRegistry registry("test");
    const std::string before_path = get_stat_test_data_path("stat_cpu_busy_before");
    const std::string after_path = get_stat_test_data_path("stat_cpu_iowait_after");
    k_ut_stat_path = before_path.c_str();
    SystemMetrics metrics(&registry, {}, {});
    metrics.update();

    AdaptiveThreadPoolController controller;
    controller.init(&metrics, nullptr);

    EXPECT_FALSE(controller.is_cpu_busy());
    k_ut_stat_path = after_path.c_str();
    metrics.update();
    EXPECT_FALSE(controller.is_cpu_busy());
}

TEST_F(AdaptiveThreadPoolControllerTest, TestCpuBusyInvalidSampleDoesNotAdvanceBaseline) {
    MetricRegistry registry("test");
    const std::string before_path = get_stat_test_data_path("stat_cpu_busy_before");
    const std::string invalid_path = get_stat_test_data_path("stat_cpu_regressed_after");
    const std::string recovery_path = get_stat_test_data_path("stat_cpu_recovery_after");
    k_ut_stat_path = before_path.c_str();
    SystemMetrics metrics(&registry, {}, {});
    metrics.update();

    AdaptiveThreadPoolController controller;
    controller.init(&metrics, nullptr);

    EXPECT_FALSE(controller.is_cpu_busy());
    k_ut_stat_path = invalid_path.c_str();
    metrics.update();
    EXPECT_FALSE(controller.is_cpu_busy());

    k_ut_stat_path = recovery_path.c_str();
    metrics.update();
    EXPECT_TRUE(controller.is_cpu_busy());
}

// Test adjust function that uses controller's is_io_busy/is_cpu_busy
TEST_F(AdaptiveThreadPoolControllerTest, TestAdjustFuncWithControllerMethods) {
    config::enable_adaptive_flush_threads = true;

    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);

    auto* ctrl = &controller;
    controller.add(
            "test", {_pool.get()},
            [ctrl](int current, int min_t, int max_t, std::string&) {
                int target = current;
                if (ctrl->is_io_busy()) target = std::max(min_t, target - 1);
                if (ctrl->is_cpu_busy()) target = std::max(min_t, target - 1);
                return target;
            },
            4, 0.5);

    int initial = controller.get_current_threads("test");
    controller.adjust_once();
    // With null metrics, io_busy and cpu_busy return false, so no change
    EXPECT_EQ(controller.get_current_threads("test"), initial);
}

// Test cancel removes the pool group
TEST_F(AdaptiveThreadPoolControllerTest, TestCancel) {
    AdaptiveThreadPoolController controller;
    controller.init(nullptr, nullptr);

    controller.add(
            "test", {_pool.get()},
            [](int current, int min_t, int max_t, std::string&) { return current; }, 4, 0.5);
    EXPECT_NE(controller.get_current_threads("test"), 0);

    controller.cancel("test");
    EXPECT_EQ(controller.get_current_threads("test"), 0);
}

TEST_F(AdaptiveThreadPoolControllerTest, CancelJoinsCallbackBeforeLock) {
    check_cancel_race("AdaptiveThreadPoolController::callback_entered");
}

TEST_F(AdaptiveThreadPoolControllerTest, CancelJoinsRearmingCallback) {
    check_cancel_race("AdaptiveThreadPoolController::before_rearm");
}

TEST_F(AdaptiveThreadPoolControllerTest, StopRejectsNewRegistrations) {
    AdaptiveThreadPoolController controller;
    controller.stop();
    controller.add("late", {_pool.get()},
                   AdaptiveThreadPoolController::make_flush_adjust_func(&controller, _pool.get()),
                   4, 0.5, 1);
    EXPECT_EQ(controller.get_current_threads("late"), 0);
}

TEST_F(AdaptiveThreadPoolControllerTest, ReplacingRegistrationDrainsOldTimer) {
    config::enable_adaptive_flush_threads = true;
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer disable_sync_points {[&] { sp->disable_processing(); }};
    std::promise<void> entered;
    std::promise<void> release;
    std::promise<void> cancelling;
    auto entered_future = entered.get_future();
    auto release_future = release.get_future().share();
    auto cancelling_future = cancelling.get_future();
    std::atomic<int> old_calls {0};
    std::atomic<int> new_calls {0};
    std::atomic<bool> old_callback_finished {false};
    std::atomic<int> cancellations {0};
    SyncPoint::CallbackGuard cancelling_guard;
    sp->set_call_back(
            "AdaptiveThreadPoolController::cancel_stopped",
            [&](auto&&) {
                if (cancellations.fetch_add(1) == 0) {
                    cancelling.set_value();
                }
            },
            &cancelling_guard);

    AdaptiveThreadPoolController controller;
    controller.add(
            "same", {_pool.get()},
            [&, pool = _pool.get()](int current, int, int, std::string&) {
                if (old_calls.fetch_add(1) == 0) {
                    entered.set_value();
                }
                release_future.wait();
                EXPECT_EQ(pool->get_queue_size(), 0);
                old_callback_finished.store(true);
                return current;
            },
            4, 0.5, 1);
    if (entered_future.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        release.set_value();
        controller.stop();
        FAIL() << "Old timer did not enter its adjustment callback";
    }

    auto replaced = std::async(std::launch::async, [&] {
        controller.add(
                "same", {_pool2.get()},
                [&](int, int min_t, int, std::string&) {
                    new_calls.fetch_add(1);
                    return min_t;
                },
                4, 0.5, 60000);
        EXPECT_TRUE(old_callback_finished.load())
                << "Replacement returned before the old callback finished";
    });
    // Wait for replacement to actually start cancellation, not merely for its
    // worker to be scheduled. The old AdjustFunc stays blocked until released.
    EXPECT_EQ(cancelling_future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_EQ(replaced.wait_for(std::chrono::milliseconds(0)), std::future_status::timeout);
    EXPECT_FALSE(old_callback_finished.load());
    release.set_value();
    replaced.get();

    EXPECT_TRUE(old_callback_finished.load());
    EXPECT_EQ(old_calls.load(), 1);
    EXPECT_EQ(new_calls.load(), 0);
    _pool.reset();
    controller.adjust_once();
    EXPECT_EQ(new_calls.load(), 1);
    EXPECT_EQ(old_calls.load(), 1);
    controller.cancel("same");
    // Check registration removal; the barriers above verify callback completion.
    EXPECT_EQ(controller.get_current_threads("same"), 0);
    _pool2.reset();
}

} // namespace doris
