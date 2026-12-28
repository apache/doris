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

#include "cloud/cloud_ms_backpressure_handler.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include "cloud/cloud_meta_mgr.h"
#include "cloud/cloud_ms_rpc_rate_limit_services.h"
#include "cloud/config.h"
#include "cpp/sync_point.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/time.h"

namespace doris::cloud {

// ============== StrictQpsLimiter Tests ==============

class StrictQpsLimiterTest : public testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}
};

TEST_F(StrictQpsLimiterTest, BasicFunctionality) {
    StrictQpsLimiter limiter(10.0); // 10 QPS = 100ms interval

    auto t1 = limiter.reserve();
    auto t2 = limiter.reserve();

    // Second reserve should return a time point at least ~100ms after the first
    auto diff_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t2 - t1).count();
    EXPECT_GE(diff_ms, 90); // Allow some tolerance
    EXPECT_LE(diff_ms, 110);
}

TEST_F(StrictQpsLimiterTest, UpdateQps) {
    StrictQpsLimiter limiter(10.0); // 10 QPS

    EXPECT_DOUBLE_EQ(limiter.get_qps(), 10.0);

    limiter.update_qps(100.0);
    EXPECT_DOUBLE_EQ(limiter.get_qps(), 100.0);
}

TEST_F(StrictQpsLimiterTest, UpdateQpsCanResetReservations) {
    StrictQpsLimiter limiter(1.0);

    limiter.reserve();
    auto queued = limiter.reserve();
    EXPECT_GT(queued, std::chrono::steady_clock::now());

    limiter.update_qps(2.0, true);
    auto now = std::chrono::steady_clock::now();
    auto first_after_reset = limiter.reserve();
    auto reset_delay_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(first_after_reset - now).count();
    EXPECT_LE(reset_delay_ms, 10);

    auto second_after_reset = limiter.reserve();
    auto interval_ms = std::chrono::duration_cast<std::chrono::milliseconds>(second_after_reset -
                                                                             first_after_reset)
                               .count();
    EXPECT_GE(interval_ms, 490);
    EXPECT_LE(interval_ms, 510);
}

TEST_F(StrictQpsLimiterTest, ZeroQpsDefaultsToOne) {
    StrictQpsLimiter limiter(0.0);
    EXPECT_DOUBLE_EQ(limiter.get_qps(), 1.0);
}

TEST_F(StrictQpsLimiterTest, MultiThreadedAccess) {
    StrictQpsLimiter limiter(1000.0); // High QPS for fast test

    const int num_threads = 10;
    const int calls_per_thread = 100;
    std::atomic<int> total_calls {0};

    std::vector<std::thread> threads;
    for (int t = 0; t < num_threads; t++) {
        threads.emplace_back([&limiter, &total_calls]() {
            for (int i = 0; i < calls_per_thread; i++) {
                limiter.reserve();
                total_calls++;
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(total_calls.load(), num_threads * calls_per_thread);
}

// ============== TableRpcQpsRegistry Tests ==============

class TableRpcQpsRegistryTest : public testing::Test {
protected:
    void SetUp() override {}

    void TearDown() override {}
};

TEST_F(TableRpcQpsRegistryTest, RecordAndGetQps) {
    TableRpcQpsRegistry registry;

    // Record some RPC calls
    for (int i = 0; i < 100; i++) {
        registry.record(LoadRelatedRpc::PREPARE_ROWSET, 12345);
    }

    // QPS counter uses bvar's PerSecond which needs time to calculate
    // For immediate testing, we just verify the recording doesn't crash
    // and get_qps returns some value (may be 0 if no time has passed)
    double qps = registry.get_qps(LoadRelatedRpc::PREPARE_ROWSET, 12345);
    EXPECT_GE(qps, 0.0);
}

TEST_F(TableRpcQpsRegistryTest, MultipleTables) {
    TableRpcQpsRegistry registry;

    // Record RPCs for different tables
    registry.record(LoadRelatedRpc::COMMIT_ROWSET, 100);
    registry.record(LoadRelatedRpc::COMMIT_ROWSET, 200);
    registry.record(LoadRelatedRpc::COMMIT_ROWSET, 300);

    // Wait for bvar::PerSecond to sample and compute QPS
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Each table should have independent counters
    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::COMMIT_ROWSET, 3);
    ASSERT_EQ(top_tables.size(), 3);
    // All have equal QPS, order is undefined; verify table IDs as a set
    std::vector<int64_t> ids;
    for (const auto& [id, qps] : top_tables) {
        ids.push_back(id);
    }
    std::sort(ids.begin(), ids.end());
    EXPECT_EQ(ids, (std::vector<int64_t> {100, 200, 300}));
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTables) {
    TableRpcQpsRegistry registry;

    // Record different numbers of RPCs for different tables
    for (int i = 0; i < 50; i++) {
        registry.record(LoadRelatedRpc::UPDATE_TMP_ROWSET, 100);
    }
    for (int i = 0; i < 30; i++) {
        registry.record(LoadRelatedRpc::UPDATE_TMP_ROWSET, 200);
    }
    for (int i = 0; i < 10; i++) {
        registry.record(LoadRelatedRpc::UPDATE_TMP_ROWSET, 300);
    }

    // Wait for bvar::PerSecond to sample and compute QPS
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Get top 2 tables
    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::UPDATE_TMP_ROWSET, 2);
    ASSERT_EQ(top_tables.size(), 2);
    EXPECT_EQ(top_tables[0].first, 100); // highest QPS
    EXPECT_EQ(top_tables[1].first, 200); // second highest QPS
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTablesWithKZero) {
    TableRpcQpsRegistry registry;
    registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);

    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::PREPARE_ROWSET, 0);
    EXPECT_TRUE(top_tables.empty());
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTablesWithKNegative) {
    TableRpcQpsRegistry registry;
    registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);

    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::PREPARE_ROWSET, -1);
    EXPECT_TRUE(top_tables.empty());
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTablesNoRecords) {
    TableRpcQpsRegistry registry;

    // No records for this RPC type
    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 5);
    EXPECT_TRUE(top_tables.empty());
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTablesKLargerThanTableCount) {
    TableRpcQpsRegistry registry;

    // Only 2 tables recorded
    for (int i = 0; i < 10; i++) {
        registry.record(LoadRelatedRpc::COMMIT_ROWSET, 100);
        registry.record(LoadRelatedRpc::COMMIT_ROWSET, 200);
    }

    // Wait for bvar::PerSecond to sample and compute QPS
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Request top 100 but only 2 exist
    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::COMMIT_ROWSET, 100);
    ASSERT_EQ(top_tables.size(), 2);
    // Equal QPS, order is undefined; verify table IDs as a set
    std::vector<int64_t> ids;
    for (const auto& [id, qps] : top_tables) {
        ids.push_back(id);
    }
    std::sort(ids.begin(), ids.end());
    EXPECT_EQ(ids, (std::vector<int64_t> {100, 200}));
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTablesResultIsSortedDescending) {
    TableRpcQpsRegistry registry;

    // Record many RPCs for multiple tables
    for (int i = 0; i < 100; i++) {
        registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);
        registry.record(LoadRelatedRpc::PREPARE_ROWSET, 200);
        registry.record(LoadRelatedRpc::PREPARE_ROWSET, 300);
    }

    // Wait for bvar::PerSecond to sample and compute QPS
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::PREPARE_ROWSET, 10);
    ASSERT_EQ(top_tables.size(), 3);
    // Verify table IDs as a set
    std::vector<int64_t> ids;
    for (const auto& [id, qps] : top_tables) {
        ids.push_back(id);
    }
    std::sort(ids.begin(), ids.end());
    EXPECT_EQ(ids, (std::vector<int64_t> {100, 200, 300}));
    // Verify descending order
    for (size_t i = 1; i < top_tables.size(); i++) {
        EXPECT_GE(top_tables[i - 1].second, top_tables[i].second)
                << "Result should be sorted by QPS descending";
    }
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTablesCrossRpcTypeIndependence) {
    TableRpcQpsRegistry registry;

    // Record only for PREPARE_ROWSET
    for (int i = 0; i < 50; i++) {
        registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);
    }

    // Wait for bvar::PerSecond to sample and compute QPS
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // COMMIT_ROWSET should have no records
    auto top_commit = registry.get_top_k_tables(LoadRelatedRpc::COMMIT_ROWSET, 10);
    EXPECT_TRUE(top_commit.empty());

    // PREPARE_ROWSET should have exactly 1 table
    auto top_prepare = registry.get_top_k_tables(LoadRelatedRpc::PREPARE_ROWSET, 10);
    ASSERT_EQ(top_prepare.size(), 1);
    EXPECT_EQ(top_prepare[0].first, 100);
}

TEST_F(TableRpcQpsRegistryTest, GetTopKTablesInvalidRpcType) {
    TableRpcQpsRegistry registry;

    auto top_tables = registry.get_top_k_tables(LoadRelatedRpc::COUNT, 5);
    EXPECT_TRUE(top_tables.empty());

    top_tables = registry.get_top_k_tables(static_cast<LoadRelatedRpc>(999), 5);
    EXPECT_TRUE(top_tables.empty());
}

TEST_F(TableRpcQpsRegistryTest, CleanupKeepsActiveCounters) {
    TableRpcQpsRegistry registry(std::chrono::hours(1), std::chrono::minutes(1));
    registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);

    EXPECT_EQ(registry.cleanup_inactive_tables(), 0);
    EXPECT_EQ(registry.get_tracked_table_count(LoadRelatedRpc::PREPARE_ROWSET), 1);
}

TEST_F(TableRpcQpsRegistryTest, CleanupRemovesInactiveCounters) {
    TableRpcQpsRegistry registry(std::chrono::hours(1), std::chrono::milliseconds(0));
    registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);
    registry.record(LoadRelatedRpc::COMMIT_ROWSET, 200);

    EXPECT_EQ(registry.cleanup_inactive_tables(), 2);
    EXPECT_EQ(registry.get_tracked_table_count(LoadRelatedRpc::PREPARE_ROWSET), 0);
    EXPECT_EQ(registry.get_tracked_table_count(LoadRelatedRpc::COMMIT_ROWSET), 0);
}

TEST_F(TableRpcQpsRegistryTest, CleanupThreadRunsIndependently) {
    TableRpcQpsRegistry registry(std::chrono::milliseconds(10), std::chrono::milliseconds(50));
    ASSERT_TRUE(registry.start_cleanup_thread().ok());
    registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);
    EXPECT_EQ(registry.get_tracked_table_count(LoadRelatedRpc::PREPARE_ROWSET), 1);

    for (int i = 0;
         i < 100 && registry.get_tracked_table_count(LoadRelatedRpc::PREPARE_ROWSET) != 0; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(registry.get_tracked_table_count(LoadRelatedRpc::PREPARE_ROWSET), 0);
}

TEST_F(TableRpcQpsRegistryTest, ConcurrentRecordAndCleanup) {
    TableRpcQpsRegistry registry(std::chrono::hours(1), std::chrono::milliseconds(0));

    std::thread recorder([&registry]() {
        for (int i = 0; i < 10000; ++i) {
            registry.record(LoadRelatedRpc::PREPARE_ROWSET, i % 100);
        }
    });
    std::thread cleaner([&registry]() {
        for (int i = 0; i < 1000; ++i) {
            registry.cleanup_inactive_tables();
        }
    });
    recorder.join();
    cleaner.join();

    registry.record(LoadRelatedRpc::PREPARE_ROWSET, 100);
    EXPECT_GE(registry.get_tracked_table_count(LoadRelatedRpc::PREPARE_ROWSET), 1);
}

// ============== TableRpcThrottler Tests ==============

class TableRpcThrottlerTest : public testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}
};

TEST_F(TableRpcThrottlerTest, SetAndGetQpsLimit) {
    TableRpcThrottler throttler;

    EXPECT_FALSE(throttler.has_limit(LoadRelatedRpc::PREPARE_ROWSET, 12345));
    EXPECT_EQ(throttler.get_qps_limit(LoadRelatedRpc::PREPARE_ROWSET, 12345), 0.0);

    throttler.set_qps_limit(LoadRelatedRpc::PREPARE_ROWSET, 12345, 10.0);

    EXPECT_TRUE(throttler.has_limit(LoadRelatedRpc::PREPARE_ROWSET, 12345));
    EXPECT_DOUBLE_EQ(throttler.get_qps_limit(LoadRelatedRpc::PREPARE_ROWSET, 12345), 10.0);
}

TEST_F(TableRpcThrottlerTest, RemoveQpsLimit) {
    TableRpcThrottler throttler;

    throttler.set_qps_limit(LoadRelatedRpc::COMMIT_ROWSET, 100, 20.0);
    EXPECT_TRUE(throttler.has_limit(LoadRelatedRpc::COMMIT_ROWSET, 100));

    throttler.remove_qps_limit(LoadRelatedRpc::COMMIT_ROWSET, 100);
    EXPECT_FALSE(throttler.has_limit(LoadRelatedRpc::COMMIT_ROWSET, 100));
}

TEST_F(TableRpcThrottlerTest, ThrottleWithNoLimit) {
    TableRpcThrottler throttler;

    auto now = std::chrono::steady_clock::now();
    auto allowed_time = throttler.throttle(LoadRelatedRpc::UPDATE_TMP_ROWSET, 200);

    // Without a limit, should return approximately now
    auto diff = std::chrono::duration_cast<std::chrono::milliseconds>(allowed_time - now).count();
    EXPECT_LE(diff, 10); // Very small difference
}

TEST_F(TableRpcThrottlerTest, ThrottleWithLimit) {
    TableRpcThrottler throttler;

    // Set a very low limit (1 QPS)
    throttler.set_qps_limit(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, 1.0);

    // First call should return a time point close to now
    auto t1 = throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300);

    // Second call should return a time point ~1 second later
    auto t2 = throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300);

    auto diff_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t2 - t1).count();
    EXPECT_GE(diff_ms, 900); // Allow some tolerance
    EXPECT_LE(diff_ms, 1100);
}

TEST_F(TableRpcThrottlerTest, DryRunReservationIsSharedWithActualLimiter) {
    TableRpcThrottler throttler;
    throttler.set_qps_limit(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, 1.0);

    auto dry_run_t1 = throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, true);
    auto dry_run_t2 = throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, true);
    auto dry_run_diff_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   dry_run_t2.wait_until - dry_run_t1.wait_until)
                                   .count();
    EXPECT_GE(dry_run_diff_ms, 900);
    EXPECT_LE(dry_run_diff_ms, 1100);

    auto actual_t1 = throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, false);
    auto shared_diff_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                  actual_t1.wait_until - dry_run_t2.wait_until)
                                  .count();
    EXPECT_GE(shared_diff_ms, 900);
    EXPECT_LE(shared_diff_ms, 1100);
}

TEST_F(TableRpcThrottlerTest, DowngradeResetsReservations) {
    TableRpcThrottler throttler;
    throttler.set_qps_limit(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, 1.0);

    throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, true);
    auto queued = throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, true);
    EXPECT_GT(queued.wait_until, std::chrono::steady_clock::now());

    throttler.set_qps_limit(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, 2.0, true);
    auto now = std::chrono::steady_clock::now();
    auto after_downgrade = throttler.throttle(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 300, false);
    auto reset_delay_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(after_downgrade.wait_until - now)
                    .count();
    EXPECT_LE(reset_delay_ms, 10);
}

TEST_F(TableRpcThrottlerTest, ThrottleLogIsRateLimitedPerRpc) {
    TableRpcThrottler throttler;
    constexpr int64_t first_log_time_us = 100;

    EXPECT_TRUE(throttler.should_log(LoadRelatedRpc::PREPARE_ROWSET, first_log_time_us));
    EXPECT_FALSE(throttler.should_log(LoadRelatedRpc::PREPARE_ROWSET,
                                      first_log_time_us + MICROS_PER_SEC - 1));
    EXPECT_TRUE(throttler.should_log(LoadRelatedRpc::COMMIT_ROWSET,
                                     first_log_time_us + MICROS_PER_SEC - 1));
    EXPECT_TRUE(throttler.should_log(LoadRelatedRpc::PREPARE_ROWSET,
                                     first_log_time_us + MICROS_PER_SEC));
}

TEST_F(TableRpcThrottlerTest, ThrottledTableCount) {
    TableRpcThrottler throttler;

    EXPECT_EQ(throttler.get_throttled_table_count(LoadRelatedRpc::PREPARE_ROWSET), 0);

    throttler.set_qps_limit(LoadRelatedRpc::PREPARE_ROWSET, 100, 10.0);
    throttler.set_qps_limit(LoadRelatedRpc::PREPARE_ROWSET, 200, 10.0);

    EXPECT_EQ(throttler.get_throttled_table_count(LoadRelatedRpc::PREPARE_ROWSET), 2);

    throttler.remove_qps_limit(LoadRelatedRpc::PREPARE_ROWSET, 100);

    EXPECT_EQ(throttler.get_throttled_table_count(LoadRelatedRpc::PREPARE_ROWSET), 1);
}

TEST_F(TableRpcThrottlerTest, IndependentRpcTypes) {
    TableRpcThrottler throttler;

    throttler.set_qps_limit(LoadRelatedRpc::COMMIT_ROWSET, 100, 10.0);
    throttler.set_qps_limit(LoadRelatedRpc::UPDATE_TMP_ROWSET, 100, 20.0);

    EXPECT_DOUBLE_EQ(throttler.get_qps_limit(LoadRelatedRpc::COMMIT_ROWSET, 100), 10.0);
    EXPECT_DOUBLE_EQ(throttler.get_qps_limit(LoadRelatedRpc::UPDATE_TMP_ROWSET, 100), 20.0);
}

// ============== MSBackpressureHandler Tests ==============

class MSBackpressureHandlerTest : public testing::Test {
protected:
    static void simulate_vault_busy(CloudMetaMgr& mgr, MSRpcRateLimitServices& services,
                                    bool bootstrap) {
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        Defer cleanup {[&] { sp->disable_processing(); }};
        SyncPoint::CallbackGuard guard;
        bool called = false;
        sp->set_call_back(
                "CloudMetaMgr::get_storage_vault_info.before_rpc",
                [&](auto&& args) {
                    EXPECT_EQ(try_any_cast<HostLevelMSRpcRateLimiters*>(args[0]),
                              services.host_level_ms_rpc_rate_limiters());
                    auto* observer = try_any_cast<MSBackpressureHandler*>(args[1]);
                    EXPECT_EQ(observer, bootstrap ? nullptr : services.ms_backpressure_handler());
                    called = true;
                    // Model MS_TOO_BUSY followed by a successful retry.
                    if (observer) {
                        observer->on_ms_busy();
                    }
                    *try_any_cast_ret<Status>(args) = {Status::OK(), true};
                },
                &guard);
        StorageVaultInfos infos;
        bool vault_mode = false;
        ASSERT_TRUE(mgr.get_storage_vault_info(&infos, &vault_mode, bootstrap).ok());
        ASSERT_TRUE(called);
    }
};

DORIS_TEST_SUITE_CONFIG(MSBackpressureHandlerTest) {
    config::enable_ms_backpressure_handling_dry_run = false;
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, DisabledWhenActualAndDryRunAreOff) {
    config::enable_ms_backpressure_handling = false;
    config::enable_ms_backpressure_handling_dry_run = false;
}

TEST_F(MSBackpressureHandlerTest, DisabledWhenActualAndDryRunAreOff) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    // on_ms_busy should return false when disabled
    EXPECT_FALSE(handler.on_ms_busy());
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, OnMsBusyTriggersUpgrade) {
    config::enable_ms_backpressure_handling = true;
    config::ms_backpressure_upgrade_interval_ms = 0; // No cooldown
    config::ms_backpressure_upgrade_top_k = 3;
    config::ms_backpressure_throttle_ratio = 0.5;
    config::ms_rpc_table_qps_limit_floor = 1.0;
}

TEST_F(MSBackpressureHandlerTest, OnMsBusyTriggersUpgrade) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    // Record some RPCs so there are tables to throttle
    for (int i = 0; i < 100; i++) {
        registry.record(LoadRelatedRpc::PREPARE_ROWSET, 12345);
    }

    // Trigger MS_BUSY
    EXPECT_TRUE(handler.on_ms_busy());

    // Should have recorded the time
    EXPECT_GE(handler.seconds_since_last_ms_busy(), 0);
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, UpgradeIntervalRespected) {
    config::enable_ms_backpressure_handling = true;
    config::ms_backpressure_upgrade_interval_ms = 100000; // Long cooldown
}

TEST_F(MSBackpressureHandlerTest, UpgradeIntervalRespected) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    // First upgrade should succeed
    EXPECT_TRUE(handler.on_ms_busy());

    // Second upgrade should be blocked by cooldown
    EXPECT_FALSE(handler.on_ms_busy());
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, BeforeAndAfterRpc) {
    config::enable_ms_backpressure_handling = true;
}

TEST_F(MSBackpressureHandlerTest, BeforeAndAfterRpc) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    // before_rpc with no limit should return approximately now
    auto now = std::chrono::steady_clock::now();
    auto decision = handler.before_rpc(LoadRelatedRpc::COMMIT_ROWSET, 12345);

    auto diff = std::chrono::duration_cast<std::chrono::milliseconds>(decision.wait_until - now)
                        .count();
    EXPECT_LE(diff, 10);
    EXPECT_FALSE(decision.dry_run);

    // after_rpc should record the call (just verify it doesn't crash)
    handler.after_rpc(LoadRelatedRpc::COMMIT_ROWSET, 12345);
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, BeforeRpcWithThrottle) {
    config::enable_ms_backpressure_handling = true;
}

TEST_F(MSBackpressureHandlerTest, BeforeRpcWithThrottle) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    // Set a QPS limit
    throttler.set_qps_limit(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 500, 1.0); // 1 QPS

    // First call should return a time close to now
    auto t1 = handler.before_rpc(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 500);

    // Second call should return a time ~1 second later
    auto t2 = handler.before_rpc(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 500);

    auto diff_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(t2.wait_until - t1.wait_until)
                    .count();
    EXPECT_GE(diff_ms, 900);
    EXPECT_LE(diff_ms, 1100);
    EXPECT_FALSE(t2.dry_run);
    EXPECT_DOUBLE_EQ(t2.qps_limit, 1.0);
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, DryRunWorksWithoutActualEnforcement) {
    config::enable_ms_backpressure_handling = false;
    config::enable_ms_backpressure_handling_dry_run = true;
    config::ms_backpressure_upgrade_interval_ms = 0;
}

TEST_F(MSBackpressureHandlerTest, DryRunWorksWithoutActualEnforcement) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    EXPECT_TRUE(handler.on_ms_busy());

    throttler.set_qps_limit(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 500, 1.0);
    auto t1 = handler.before_rpc(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 500);
    auto t2 = handler.before_rpc(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 500);

    auto diff_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(t2.wait_until - t1.wait_until)
                    .count();
    EXPECT_GE(diff_ms, 900);
    EXPECT_LE(diff_ms, 1100);
    EXPECT_TRUE(t2.dry_run);
    EXPECT_DOUBLE_EQ(t2.qps_limit, 1.0);

    handler.after_rpc(LoadRelatedRpc::UPDATE_DELETE_BITMAP, 500);
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, SecondsSinceLastMsBusy) {
    config::enable_ms_backpressure_handling = true;
    config::ms_backpressure_upgrade_interval_ms = 0;
}

TEST_F(MSBackpressureHandlerTest, SecondsSinceLastMsBusy) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    // Before any MS_BUSY, should return -1
    EXPECT_EQ(handler.seconds_since_last_ms_busy(), -1);

    handler.on_ms_busy();

    // After MS_BUSY, should return >= 0
    EXPECT_GE(handler.seconds_since_last_ms_busy(), 0);
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, UpgradeIntervalWithRepeatTrigger) {
    config::enable_ms_backpressure_handling = true;
    config::ms_backpressure_upgrade_interval_ms = 100;      // 100ms cooldown
    config::ms_backpressure_downgrade_interval_ms = 600000; // Large, avoid interference
}

TEST_F(MSBackpressureHandlerTest, UpgradeIntervalWithRepeatTrigger) {
    TableRpcQpsRegistry registry;
    TableRpcThrottler throttler;
    MSBackpressureHandler handler(&registry, &throttler);

    ASSERT_TRUE(handler.start_tick_thread().ok());
    // First upgrade should succeed
    EXPECT_TRUE(handler.on_ms_busy());

    // Immediately second upgrade should be blocked by cooldown
    EXPECT_FALSE(handler.on_ms_busy());

    // Wait for tick thread to advance past cooldown (tick thread advances 1000 ticks/s)
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));

    // After cooldown expired, third upgrade should succeed
    EXPECT_TRUE(handler.on_ms_busy());
}

TEST_F(MSBackpressureHandlerTest, TickCreationFailure) {
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer cleanup {[&] { sp->disable_processing(); }};
    SyncPoint::CallbackGuard guard;
    int attempts = 0;
    std::weak_ptr<Thread> failed_thread;
    sp->set_call_back(
            "MSBackpressureHandler::start_tick_thread",
            [&](auto&& args) {
                ++attempts;
                // Thread::create populates the holder even when pthread_create fails.
                auto* holder = try_any_cast<std::shared_ptr<Thread>*>(args[0]);
                *holder = std::make_shared<Thread>("test", "failed", [] {});
                failed_thread = *holder;
                *try_any_cast_ret<Status>(args) = {Status::RuntimeError("injected"), true};
            },
            &guard);
    MSRpcRateLimitServices services;
    ASSERT_EQ(attempts, 0);
    services.start_background_threads();
    EXPECT_EQ(attempts, 1);
    EXPECT_TRUE(failed_thread.expired());
}

DORIS_TEST_CONFIG(MSBackpressureHandlerTest, DowngradeAfterInterval) {
    config::enable_ms_backpressure_handling = true;
    config::ms_backpressure_upgrade_interval_ms = 60000;
    config::ms_backpressure_downgrade_interval_ms = 1000;
    config::ms_backpressure_upgrade_top_k = 3;
    config::ms_backpressure_throttle_ratio = 0.5;
    config::ms_rpc_table_qps_limit_floor = 1.0;
}

TEST_F(MSBackpressureHandlerTest, DowngradeAfterInterval) {
    MSRpcRateLimitServices services;
    auto* handler = services.ms_backpressure_handler();
    CloudMetaMgr mgr;
    mgr.set_host_level_ms_rpc_rate_limiters(services.host_level_ms_rpc_rate_limiters());
    mgr.set_ms_backpressure_handler(handler);
    simulate_vault_busy(mgr, services, /*bootstrap=*/true);
    EXPECT_EQ(handler->ticks_since_last_upgrade(), -1);

    constexpr auto rpc = LoadRelatedRpc::PREPARE_ROWSET;
    auto* registry = services.table_rpc_qps_registry();
    for (int i = 0; i < 100; ++i) {
        registry->record(rpc, 12345);
    }
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (registry->get_qps(rpc, 12345) <= 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_GT(registry->get_qps(rpc, 12345), 0);
    ASSERT_TRUE(handler->on_ms_busy());
    ASSERT_TRUE(services.table_rpc_throttler()->has_limit(rpc, 12345));
    simulate_vault_busy(mgr, services, /*bootstrap=*/false);
    EXPECT_EQ(handler->upgrade_level(), 1);

    services.start_background_threads();
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (services.table_rpc_throttler()->has_limit(rpc, 12345) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(handler->upgrade_level(), 0);
    EXPECT_FALSE(services.table_rpc_throttler()->has_limit(rpc, 12345));
}

// ============== LoadRelatedRpc Utility Tests ==============

TEST(LoadRelatedRpcTest, LoadRelatedRpcName) {
    EXPECT_EQ(load_related_rpc_name(LoadRelatedRpc::PREPARE_ROWSET), "prepare_rowset");
    EXPECT_EQ(load_related_rpc_name(LoadRelatedRpc::COMMIT_ROWSET), "commit_rowset");
    EXPECT_EQ(load_related_rpc_name(LoadRelatedRpc::UPDATE_TMP_ROWSET), "update_tmp_rowset");
    EXPECT_EQ(load_related_rpc_name(LoadRelatedRpc::UPDATE_PACKED_FILE_INFO),
              "update_packed_file_info");
    EXPECT_EQ(load_related_rpc_name(LoadRelatedRpc::UPDATE_DELETE_BITMAP), "update_delete_bitmap");
    EXPECT_EQ(load_related_rpc_name(LoadRelatedRpc::COUNT), "unknown");
}

} // namespace doris::cloud
