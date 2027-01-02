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

#include "cloud/cloud_cluster_info.h"

#include <gen_cpp/cloud.pb.h>
#include <gtest/gtest.h>

#include <thread>

#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablet.h"
#include "cloud/config.h"
#include "storage/tablet/tablet_meta.h"
#include "testutil/test_config.h"
#include "util/time.h"
#include "util/uid_util.h"

namespace doris {

class CloudClusterInfoTest : public testing::Test {
public:
    CloudClusterInfoTest() : _engine(CloudStorageEngine(EngineOptions {})) {}

    void SetUp() override {
        _cluster_info = std::make_unique<CloudClusterInfo>();

        _tablet_meta.reset(new TabletMeta(1, 2, 15673, 15674, 4, 5, TTabletSchema(), 6, {{7, 8}},
                                          UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK,
                                          TCompressionType::LZ4F));
        _tablet =
                std::make_shared<CloudTablet>(_engine, std::make_shared<TabletMeta>(*_tablet_meta));
    }

    void TearDown() override {
        _cluster_info.reset();
        _tablet.reset();
    }

protected:
    CloudStorageEngine _engine;
    std::unique_ptr<CloudClusterInfo> _cluster_info;
    std::shared_ptr<TabletMeta> _tablet_meta;
    std::shared_ptr<CloudTablet> _tablet;
};

// Test cloud_compute_group_id get/set
TEST_F(CloudClusterInfoTest, CloudComputeGroupId) {
    EXPECT_EQ(_cluster_info->cloud_compute_group_id(), "");

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    EXPECT_EQ(_cluster_info->cloud_compute_group_id(), "cluster_a");

    _cluster_info->set_cloud_compute_group_id("cluster_b");
    EXPECT_EQ(_cluster_info->cloud_compute_group_id(), "cluster_b");
}

// Test cluster status cache get/set/clear
TEST_F(CloudClusterInfoTest, ClusterStatusCache) {
    ClusterStatusCache cache;

    // Not found initially
    EXPECT_FALSE(_cluster_info->get_cluster_status("cluster_a", &cache));

    // Set and get
    _cluster_info->set_cluster_status("cluster_a", cloud::ClusterStatus::NORMAL, 1000);
    EXPECT_TRUE(_cluster_info->get_cluster_status("cluster_a", &cache));
    EXPECT_EQ(cache.status, cloud::ClusterStatus::NORMAL);
    EXPECT_EQ(cache.mtime_ms, 1000);

    // Set another cluster
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::SUSPENDED, 2000);
    EXPECT_TRUE(_cluster_info->get_cluster_status("cluster_b", &cache));
    EXPECT_EQ(cache.status, cloud::ClusterStatus::SUSPENDED);
    EXPECT_EQ(cache.mtime_ms, 2000);

    // Clear
    _cluster_info->clear_cluster_status_cache();
    EXPECT_FALSE(_cluster_info->get_cluster_status("cluster_a", &cache));
    EXPECT_FALSE(_cluster_info->get_cluster_status("cluster_b", &cache));
}

// Test is_in_standby
TEST_F(CloudClusterInfoTest, IsInStandby) {
    EXPECT_FALSE(_cluster_info->is_in_standby());
    _cluster_info->set_is_in_standby(true);
    EXPECT_TRUE(_cluster_info->is_in_standby());
    _cluster_info->set_is_in_standby(false);
    EXPECT_FALSE(_cluster_info->is_in_standby());
}

TEST_F(CloudClusterInfoTest, ConcurrentStandbyUpdate) {
    std::thread heartbeat([&] { _cluster_info->set_is_in_standby(true); });
    // Read before joining so TSan sees the same unordered accesses as compaction and heartbeat.
    const bool first = _cluster_info->is_in_standby();
    const bool second = _cluster_info->is_in_standby();
    heartbeat.join();

    // A single transition to standby cannot be observed in reverse.
    EXPECT_FALSE(first && !second);
    EXPECT_TRUE(_cluster_info->is_in_standby());
}

// Case 1: Feature disabled, should never skip
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionDisabled) {
    test::set_config(config::enable_compaction_rw_separation, false);

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_b", UnixMillis());

    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 2: No last_active_cluster, allow compaction
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionNoActiveCluster) {
    test::set_config(config::enable_compaction_rw_separation, true);

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    // tablet has no last_active_cluster set (empty)

    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 3: This is the active cluster, allow compaction
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionSameCluster) {
    test::set_config(config::enable_compaction_rw_separation, true);

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_a", UnixMillis());

    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 4: Active cluster not in cache (deleted), allow takeover
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionClusterDeleted) {
    test::set_config(config::enable_compaction_rw_separation, true);

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_deleted", UnixMillis());
    // cluster_deleted is not in cache

    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 5: Active cluster is NORMAL, skip compaction
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionActiveClusterNormal) {
    test::set_config(config::enable_compaction_rw_separation, true);

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_b", UnixMillis());
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::NORMAL, UnixMillis());

    EXPECT_TRUE(_cluster_info->should_skip_compaction(_tablet.get()));

    // A heartbeat can move this BE to the owner without a status refresh.
    _cluster_info->set_cloud_compute_group_id("cluster_b");
    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 6: Active cluster SUSPENDED, timeout not reached, skip
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionSuspendedNotTimedOut) {
    test::set_config(config::enable_compaction_rw_separation, true);
    test::set_config(config::compaction_cluster_takeover_timeout_ms, 60000); // 60s

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_b", UnixMillis());
    // Set suspended just now — timeout not reached
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::SUSPENDED, UnixMillis());

    EXPECT_TRUE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 7: Active cluster SUSPENDED, timeout exceeded, allow takeover
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionSuspendedTimedOut) {
    test::set_config(config::enable_compaction_rw_separation, true);
    test::set_config(config::compaction_cluster_takeover_timeout_ms, 1000); // 1s

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_b", UnixMillis());
    // Set suspended long ago
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::SUSPENDED,
                                      UnixMillis() - 5000);

    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 8: Active cluster MANUAL_SHUTDOWN, timeout exceeded, allow takeover
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionManualShutdownTimedOut) {
    test::set_config(config::enable_compaction_rw_separation, true);
    test::set_config(config::compaction_cluster_takeover_timeout_ms, 1000);

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_b", UnixMillis());
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::MANUAL_SHUTDOWN,
                                      UnixMillis() - 5000);

    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Test CloudTablet last_active_cluster_info accessors
TEST_F(CloudClusterInfoTest, TabletLastActiveClusterInfo) {
    EXPECT_EQ(_tablet->last_active_cluster_id(), "");
    EXPECT_EQ(_tablet->last_active_time_ms(), 0);

    int64_t now = UnixMillis();
    _tablet->set_last_active_cluster_info("cluster_x", now);
    EXPECT_EQ(_tablet->last_active_cluster_id(), "cluster_x");
    EXPECT_EQ(_tablet->last_active_time_ms(), now);

    _tablet->set_last_active_cluster_info("cluster_y", now + 1000);
    EXPECT_EQ(_tablet->last_active_cluster_id(), "cluster_y");
    EXPECT_EQ(_tablet->last_active_time_ms(), now + 1000);
}

// Case 9: Active cluster is NORMAL but version count exceeds 80% threshold, force compaction
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionForceOnHighVersionCount) {
    test::set_config(config::enable_compaction_rw_separation, true);

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_b", UnixMillis());
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::NORMAL, UnixMillis());

    // Default max_tablet_version_num is 2000, 80% threshold = 1600
    // _approximate_num_rowsets starts at -1, so add (1600 - (-1)) = 1601 to reach 1600
    int64_t cur = _tablet->fetch_add_approximate_num_rowsets(0);
    _tablet->fetch_add_approximate_num_rowsets(1600 - cur);
    EXPECT_TRUE(_cluster_info->should_skip_compaction(_tablet.get()));

    // Now bump to 1601 (above threshold) => should NOT skip (force compaction)
    _tablet->fetch_add_approximate_num_rowsets(1);
    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Case 10: Active cluster SUSPENDED, not timed out, but version count exceeds threshold
TEST_F(CloudClusterInfoTest, ShouldSkipCompactionForceOnHighVersionCountSuspended) {
    test::set_config(config::enable_compaction_rw_separation, true);
    test::set_config(config::compaction_cluster_takeover_timeout_ms, 60000); // 60s

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    _tablet->set_last_active_cluster_info("cluster_b", UnixMillis());
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::SUSPENDED, UnixMillis());

    // Set approximate_num_rowsets above 80% threshold => force compaction
    int64_t cur = _tablet->fetch_add_approximate_num_rowsets(0);
    _tablet->fetch_add_approximate_num_rowsets(1601 - cur);
    EXPECT_FALSE(_cluster_info->should_skip_compaction(_tablet.get()));
}

// Meta-service checks the owner unless this BE disables read-write separation or the tablet is
// near the version-count limit.
TEST_F(CloudClusterInfoTest, SkipOwnerCheck) {
    test::set_config(config::enable_compaction_rw_separation, true);
    int64_t cur = _tablet->fetch_add_approximate_num_rowsets(0);
    _tablet->fetch_add_approximate_num_rowsets(1600 - cur);
    EXPECT_FALSE(CloudClusterInfo::exceeds_version_threshold(_tablet.get()));
    EXPECT_FALSE(CloudClusterInfo::skip_owner_check(_tablet.get()));

    _tablet->fetch_add_approximate_num_rowsets(1);
    EXPECT_TRUE(CloudClusterInfo::exceeds_version_threshold(_tablet.get()));
    EXPECT_TRUE(CloudClusterInfo::skip_owner_check(_tablet.get()));

    _tablet->fetch_add_approximate_num_rowsets(-1);
    test::set_config(config::enable_compaction_rw_separation, false);
    EXPECT_TRUE(CloudClusterInfo::skip_owner_check(_tablet.get()));
}

// The owner cached by the last sync only steers scheduling while it is younger than the TTL.
TEST_F(CloudClusterInfoTest, OwnerCacheExpired) {
    test::set_config(config::enable_compaction_rw_separation, true);
    test::set_config(config::compaction_rw_separation_owner_cache_ttl_s, 60);

    // Never synced.
    _tablet->last_sync_rowsets_time_s = 0;
    EXPECT_TRUE(CloudClusterInfo::owner_cache_expired(_tablet.get()));

    _tablet->last_sync_rowsets_time_s = UnixSeconds();
    EXPECT_FALSE(CloudClusterInfo::owner_cache_expired(_tablet.get()));

    _tablet->last_sync_rowsets_time_s = UnixSeconds() - 61;
    EXPECT_TRUE(CloudClusterInfo::owner_cache_expired(_tablet.get()));

    // Without read-write separation the owner does not matter.
    test::set_config(config::enable_compaction_rw_separation, false);
    EXPECT_FALSE(CloudClusterInfo::owner_cache_expired(_tablet.get()));
}

// Test start/stop bg worker lifecycle — covers start_bg_worker, stop_bg_worker,
// _bg_worker_func, and _refresh_cluster_status (early return branch since no CloudStorageEngine)
TEST_F(CloudClusterInfoTest, BgWorkerStartStop) {
    // Use a very short refresh interval so the bg thread loops quickly
    test::set_config(config::cluster_status_cache_refresh_interval_sec, 1);

    // Start the bg worker — this spawns a thread that calls _bg_worker_func,
    // which calls _refresh_cluster_status (returns early since no CloudStorageEngine)
    _cluster_info->start_bg_worker();

    // Let it run at least one iteration
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));

    // Double start should be safe (already running)
    _cluster_info->start_bg_worker();

    // Stop
    _cluster_info->stop_bg_worker();

    // Double stop should be safe
    _cluster_info->stop_bg_worker();
}

// Test destructor stops bg worker
TEST_F(CloudClusterInfoTest, DestructorStopsBgWorker) {
    auto info = std::make_unique<CloudClusterInfo>();
    test::set_config(config::cluster_status_cache_refresh_interval_sec, 1);
    info->start_bg_worker();
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    // Destructor should call stop_bg_worker
    info.reset();
}

} // namespace doris
