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

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/cloud.pb.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>

#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "cloud/cloud_base_compaction.h"
#include "cloud/cloud_cluster_info.h"
#include "cloud/cloud_cumulative_compaction.h"
#include "cloud/cloud_full_compaction.h"
#include "cloud/cloud_index_change_compaction.h"
#include "cloud/cloud_meta_mgr.h"
#include "cloud/cloud_rowset_builder.h"
#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablet.h"
#include "cloud/cloud_tablet_mgr.h"
#include "cloud/config.h"
#include "common/metrics/doris_metrics.h"
#include "cpp/obj-storage/parser/obj_storage_config.h"
#include "cpp/sync_point.h"
#include "io/fs/obj_storage_file_system.h"
#include "json2pb/json_to_pb.h"
#include "storage/changelog.h"
#include "storage/compaction/cumulative_compaction_time_series_policy.h"
#include "storage/olap_common.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/storage_policy.h"
#include "storage/tablet/tablet_meta.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/threadpool.h"
#include "util/time.h"
#include "util/uid_util.h"

namespace doris {
class TabletMap;

namespace {

void expect_segment_group_merge_ranges(const std::vector<cloud::SegmentGroupMergeRange>& actual,
                                       const std::vector<cloud::SegmentGroupMergeRange>& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(actual[i].segment_start, expected[i].segment_start);
        EXPECT_EQ(actual[i].segment_end, expected[i].segment_end);
        EXPECT_EQ(actual[i].merge_way_num, expected[i].merge_way_num);
    }
}

} // namespace

class CloudCompactionTest : public testing::Test {
    CloudCompactionTest() : _engine(CloudStorageEngine(EngineOptions {})) {}
    void SetUp() override {
        _previous_cluster_info = ExecEnv::GetInstance()->cluster_info();

        _tablet_meta.reset(new TabletMeta(1, 2, 15673, 15674, 4, 5, TTabletSchema(), 6, {{7, 8}},
                                          UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK,
                                          TCompressionType::LZ4F));

        _json_rowset_meta = R"({
            "rowset_id": 540081,
            "tablet_id": 15673,
            "txn_id": 4042,
            "tablet_schema_hash": 567997577,
            "rowset_type": "BETA_ROWSET",
            "rowset_state": "VISIBLE",
            "start_version": 2,
            "end_version": 2,
            "num_rows": 3929,
            "total_disk_size": 41,
            "data_disk_size": 41,
            "index_disk_size": 235,
            "empty": false,
            "load_id": {
                "hi": -5350970832824939812,
                "lo": -6717994719194512122
            },
            "creation_time": 1553765670,
            "num_segments": 3
        })";
        _cluster_info = std::make_shared<CloudClusterInfo>();
        _cluster_info->_is_in_standby = false;
        ExecEnv::GetInstance()->set_cluster_info(_cluster_info.get());
    }
    void TearDown() override { ExecEnv::GetInstance()->set_cluster_info(_previous_cluster_info); }

    void init_rs_meta(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end) {
        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);

        pb1->init_from_pb(rowset_meta_pb);
        pb1->set_total_disk_size(41);
        pb1->set_tablet_schema(_tablet_meta->tablet_schema());
    }

    void init_rs_meta_small_base(std::vector<RowsetMetaSharedPtr>* rs_metas) {
        RowsetMetaSharedPtr ptr1(new RowsetMeta());
        init_rs_meta(ptr1, 0, 0);
        rs_metas->push_back(ptr1);

        RowsetMetaSharedPtr ptr2(new RowsetMeta());
        init_rs_meta(ptr2, 1, 1);
        rs_metas->push_back(ptr2);

        RowsetMetaSharedPtr ptr3(new RowsetMeta());
        init_rs_meta(ptr3, 2, 2);
        rs_metas->push_back(ptr3);

        RowsetMetaSharedPtr ptr4(new RowsetMeta());
        init_rs_meta(ptr4, 3, 3);
        rs_metas->push_back(ptr4);

        RowsetMetaSharedPtr ptr5(new RowsetMeta());
        init_rs_meta(ptr5, 4, 4);
        rs_metas->push_back(ptr5);
    }

protected:
    ClusterInfo* _previous_cluster_info = nullptr;
    std::string _json_rowset_meta;
    TabletMetaSharedPtr _tablet_meta;

public:
    CloudStorageEngine _engine;
    std::shared_ptr<CloudClusterInfo> _cluster_info;
};

// The fixture's engine builds its size-based cumulative compaction policy when the fixture is
// constructed, and the policy reads the promotion config then.
DORIS_TEST_SUITE_CONFIG(CloudCompactionTest) {
    config::enable_compaction_rw_separation = false;
    config::cloud_unique_id = "CloudCompactionTest";
    config::compaction_promotion_size_mbytes = 1024;
    config::compaction_promotion_ratio = 0.05;
    config::compaction_promotion_min_size_mbytes = 64;
    config::compaction_min_size_mbytes = 64;
}

TEST_F(CloudCompactionTest, failure_base_compaction_tablet_sleep_test) {
    auto filter_out = [](CloudTablet* t) { return false; };
    CloudTabletMgr mgr(_engine);

    std::vector<RowsetMetaSharedPtr> rs_metas;
    init_rs_meta_small_base(&rs_metas);

    CloudTabletSPtr tablet1 = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    for (auto& rs_meta : rs_metas) {
        static_cast<void>(_tablet_meta->add_rs_meta(rs_meta));
    }
    tablet1->tablet_meta()->_tablet_id = 10000;
    tablet1->set_last_base_compaction_failure_time(
            duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count() -
            100000);
    tablet1->set_last_base_compaction_failure_time(0);
    tablet1->tablet_meta()->set_disable_auto_compaction(false);
    tablet1->_approximate_num_rowsets = 10;
    tablet1->_approximate_cumu_num_rowsets = 0;
    mgr.put_tablet_for_UT(tablet1);

    CompactionScoreStats score_stats;
    std::vector<std::shared_ptr<CloudTablet>> tablets {};
    Status st = mgr.get_topn_tablets_to_compact(1, CompactionType::BASE_COMPACTION, filter_out,
                                                &tablets, &score_stats);
    ASSERT_EQ(st, Status::OK());
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(score_stats.max_score, 10);
    ASSERT_EQ(tablets.size(), 1);

    tablet1->set_last_base_compaction_failure_time(
            duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());
    st = mgr.get_topn_tablets_to_compact(1, CompactionType::BASE_COMPACTION, filter_out, &tablets,
                                         &score_stats);
    ASSERT_EQ(st, Status::OK());
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(score_stats.max_score, 10);
    ASSERT_EQ(tablets.size(), 0);
}

TEST_F(CloudCompactionTest, failure_cumu_compaction_tablet_sleep_test) {
    auto filter_out = [](CloudTablet* t) { return false; };
    CloudTabletMgr mgr(_engine);

    std::vector<RowsetMetaSharedPtr> rs_metas;
    init_rs_meta_small_base(&rs_metas);

    CloudTabletSPtr tablet1 = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    for (auto& rs_meta : rs_metas) {
        static_cast<void>(_tablet_meta->add_rs_meta(rs_meta));
    }
    tablet1->tablet_meta()->_tablet_id = 10000;
    tablet1->set_last_cumu_compaction_failure_time(
            duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count() -
            100000);
    tablet1->set_last_cumu_compaction_failure_time(0);
    tablet1->tablet_meta()->set_disable_auto_compaction(false);
    tablet1->_approximate_cumu_num_deltas = 10;
    mgr.put_tablet_for_UT(tablet1);

    CompactionScoreStats score_stats;
    std::vector<std::shared_ptr<CloudTablet>> tablets {};
    Status st = mgr.get_topn_tablets_to_compact(1, CompactionType::CUMULATIVE_COMPACTION,
                                                filter_out, &tablets, &score_stats);
    ASSERT_EQ(st, Status::OK());
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(score_stats.max_score, 10);
    ASSERT_EQ(score_stats.size_based_max_score, 10);
    ASSERT_EQ(score_stats.time_series_max_score, 0);
    ASSERT_EQ(tablets.size(), 1);

    tablet1->set_last_cumu_compaction_failure_time(
            duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());
    st = mgr.get_topn_tablets_to_compact(1, CompactionType::BASE_COMPACTION, filter_out, &tablets,
                                         &score_stats);
    ASSERT_EQ(st, Status::OK());
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(score_stats.max_score, 0);
    ASSERT_EQ(tablets.size(), 0);
}

TEST_F(CloudCompactionTest, changelog_compaction_max_score_ignores_normal_tablets) {
    auto filter_out = [](CloudTablet* t) { return !t->is_changelog_tablet(); };
    CloudTabletMgr mgr(_engine);

    auto normal_meta = std::make_shared<TabletMeta>(*_tablet_meta);
    normal_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_DATA);
    CloudTabletSPtr normal_tablet = std::make_shared<CloudTablet>(_engine, normal_meta);
    normal_tablet->tablet_meta()->_tablet_id = 10001;
    normal_tablet->tablet_meta()->set_disable_auto_compaction(false);
    normal_tablet->_approximate_cumu_num_deltas = 10;
    mgr.put_tablet_for_UT(normal_tablet);

    auto changelog_meta = std::make_shared<TabletMeta>(*_tablet_meta);
    changelog_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    CloudTabletSPtr changelog_tablet = std::make_shared<CloudTablet>(_engine, changelog_meta);
    changelog_tablet->tablet_meta()->_tablet_id = 10002;
    changelog_tablet->tablet_meta()->set_disable_auto_compaction(false);
    changelog_tablet->_approximate_cumu_num_deltas = 7;
    mgr.put_tablet_for_UT(changelog_tablet);

    CompactionScoreStats score_stats;
    std::vector<std::shared_ptr<CloudTablet>> tablets {};
    Status st = mgr.get_topn_tablets_to_compact(1, CompactionType::CHANGELOG_COMPACTION, filter_out,
                                                &tablets, &score_stats);

    ASSERT_EQ(st, Status::OK());
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(tablets.size(), 1);
    EXPECT_EQ(tablets.front()->tablet_id(), changelog_tablet->tablet_id());
    EXPECT_EQ(score_stats.max_score, 7);
    EXPECT_EQ(score_stats.size_based_max_score, 0);
    EXPECT_EQ(score_stats.time_series_max_score, 0);
}

TEST_F(CloudCompactionTest, split_cumu_compaction_score_stats_before_filter) {
    CloudTabletMgr mgr(_engine);

    auto create_tablet = [this, &mgr](int64_t tablet_id, std::string_view compaction_policy,
                                      int64_t score) {
        TabletMetaSharedPtr tablet_meta(new TabletMeta(*_tablet_meta));
        tablet_meta->_tablet_id = tablet_id;
        tablet_meta->set_compaction_policy(std::string(compaction_policy));
        auto tablet = std::make_shared<CloudTablet>(_engine, tablet_meta);
        tablet->tablet_meta()->set_disable_auto_compaction(false);
        tablet->_approximate_cumu_num_deltas = score;
        mgr.put_tablet_for_UT(tablet);
        return tablet;
    };

    create_tablet(10000, CUMULATIVE_SIZE_BASED_POLICY, 7);
    create_tablet(10001, CUMULATIVE_TIME_SERIES_POLICY, 13);

    auto filter_time_series = [](CloudTablet* t) { return t->tablet_id() == 10001; };
    CompactionScoreStats score_stats;
    std::vector<std::shared_ptr<CloudTablet>> tablets;
    Status st = mgr.get_topn_tablets_to_compact(1, CompactionType::CUMULATIVE_COMPACTION,
                                                filter_time_series, &tablets, &score_stats);
    ASSERT_EQ(st, Status::OK());
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(score_stats.max_score, 13);
    ASSERT_EQ(score_stats.size_based_max_score, 7);
    ASSERT_EQ(score_stats.time_series_max_score, 13);
    ASSERT_EQ(tablets.size(), 1);
    ASSERT_EQ(tablets[0]->tablet_id(), 10000);
}

TEST_F(CloudCompactionTest, generate_cloud_compaction_tasks_updates_policy_metrics) {
    CloudTabletMgr& mgr = _engine.tablet_mgr();
    TabletMetaSharedPtr tablet_meta(new TabletMeta(*_tablet_meta));
    tablet_meta->_tablet_id = 11000;
    tablet_meta->set_compaction_policy(std::string(CUMULATIVE_SIZE_BASED_POLICY));
    auto tablet = std::make_shared<CloudTablet>(_engine, tablet_meta);
    tablet->tablet_meta()->set_disable_auto_compaction(false);
    tablet->_approximate_cumu_num_deltas = 7;
    mgr.put_tablet_for_UT(tablet);

    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(101);
    metrics->tablet_size_based_max_compaction_score->set_value(102);
    metrics->tablet_time_series_max_compaction_score->set_value(200);

    auto tablets = _engine.generate_cloud_compaction_tasks_for_test(
            CompactionType::CUMULATIVE_COMPACTION, false);
    ASSERT_EQ(tablets.size(), 1);
    ASSERT_EQ(tablets[0]->tablet_id(), 11000);
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 7);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 7);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 200);

    tablets = _engine.generate_cloud_compaction_tasks_for_test(
            CompactionType::CUMULATIVE_COMPACTION, true);
    ASSERT_EQ(tablets.size(), 1);
    ASSERT_EQ(tablets[0]->tablet_id(), 11000);
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 7);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 7);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 0);

    TabletMetaSharedPtr time_series_meta(new TabletMeta(*_tablet_meta));
    time_series_meta->_tablet_id = 11001;
    time_series_meta->set_compaction_policy(std::string(CUMULATIVE_TIME_SERIES_POLICY));
    auto time_series = std::make_shared<CloudTablet>(_engine, time_series_meta);
    time_series->tablet_meta()->set_disable_auto_compaction(false);
    time_series->_approximate_cumu_num_deltas = 13;
    mgr.put_tablet_for_UT(time_series);

    tablets = _engine.generate_cloud_compaction_tasks_for_test(
            CompactionType::CUMULATIVE_COMPACTION, true);
    ASSERT_FALSE(tablets.empty());
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 13);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 7);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 13);
}

TEST_F(CloudCompactionTest,
       generate_cloud_changelog_compaction_tasks_updates_only_changelog_metric) {
    CloudTabletMgr& mgr = _engine.tablet_mgr();

    auto normal_meta = std::make_shared<TabletMeta>(*_tablet_meta);
    normal_meta->_tablet_id = 11002;
    normal_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_DATA);
    auto normal_tablet = std::make_shared<CloudTablet>(_engine, normal_meta);
    normal_tablet->tablet_meta()->set_disable_auto_compaction(false);
    normal_tablet->_approximate_cumu_num_deltas = 10;
    mgr.put_tablet_for_UT(normal_tablet);

    auto changelog_meta = std::make_shared<TabletMeta>(*_tablet_meta);
    changelog_meta->_tablet_id = 11003;
    changelog_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    auto changelog_tablet = std::make_shared<CloudTablet>(_engine, changelog_meta);
    changelog_tablet->tablet_meta()->set_disable_auto_compaction(false);
    changelog_tablet->_approximate_cumu_num_deltas = 7;
    mgr.put_tablet_for_UT(changelog_tablet);

    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(101);
    metrics->tablet_size_based_max_compaction_score->set_value(102);
    metrics->tablet_time_series_max_compaction_score->set_value(103);
    metrics->tablet_changelog_max_compaction_score->set_value(104);

    auto tablets = _engine.generate_cloud_compaction_tasks_for_test(
            CompactionType::CHANGELOG_COMPACTION, true);

    ASSERT_EQ(tablets.size(), 1);
    ASSERT_EQ(tablets[0]->tablet_id(), changelog_tablet->tablet_id());
    ASSERT_EQ(metrics->tablet_changelog_max_compaction_score->value(), 7);
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 101);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 102);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 103);
}

DORIS_TEST_CONFIG(CloudCompactionTest, changelog_compaction_producer_ignores_ccr_switch) {
    config::enable_feature_binlog = false;
    config::disable_auto_compaction = false;
    config::changelog_compaction_task_num_per_disk = 0;
}

TEST_F(CloudCompactionTest, changelog_compaction_producer_ignores_ccr_switch) {
    ASSERT_TRUE(ThreadPoolBuilder("BaseCompactionTaskThreadPoolTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&_engine._base_compaction_thread_pool)
                        .ok());
    ASSERT_TRUE(ThreadPoolBuilder("CumuCompactionTaskThreadPoolTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&_engine._cumu_compaction_thread_pool)
                        .ok());
    ASSERT_TRUE(ThreadPoolBuilder("ChangelogCompactionTaskThreadPoolTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&_engine._changelog_compaction_thread_pool)
                        .ok());

    auto changelog_meta = std::make_shared<TabletMeta>(*_tablet_meta);
    changelog_meta->_tablet_id = 11004;
    changelog_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    auto changelog_tablet = std::make_shared<CloudTablet>(_engine, changelog_meta);
    changelog_tablet->tablet_meta()->set_disable_auto_compaction(false);
    changelog_tablet->_approximate_cumu_num_deltas = 7;
    _engine.tablet_mgr().put_tablet_for_UT(changelog_tablet);

    auto* metric = DorisMetrics::instance()->tablet_changelog_max_compaction_score;
    metric->set_value(0);
    _engine._stop_background_threads_latch.count_down();
    _engine._changelog_compaction_tasks_producer_callback();
    EXPECT_EQ(metric->value(), 7);

    test::set_config(config::disable_auto_compaction, true);
    metric->set_value(11);
    _engine._changelog_compaction_tasks_producer_callback();
    EXPECT_EQ(metric->value(), 11);
}

TEST_F(CloudCompactionTest, generate_cloud_compaction_tasks_clears_metrics_without_tablets) {
    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(101);
    metrics->tablet_size_based_max_compaction_score->set_value(102);
    metrics->tablet_time_series_max_compaction_score->set_value(200);

    auto tablets = _engine.generate_cloud_compaction_tasks_for_test(
            CompactionType::CUMULATIVE_COMPACTION, false);
    ASSERT_TRUE(tablets.empty());
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 101);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 102);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 200);

    tablets = _engine.generate_cloud_compaction_tasks_for_test(
            CompactionType::CUMULATIVE_COMPACTION, true);

    ASSERT_TRUE(tablets.empty());
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 0);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 0);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 0);
}

static RowsetSharedPtr create_rowset(Version version, int num_segments, bool overlapping,
                                     int data_size, int num_key_columns = 1) {
    auto rs_meta = std::make_shared<RowsetMeta>();
    rs_meta->set_rowset_type(BETA_ROWSET); // important
    rs_meta->_rowset_meta_pb.set_start_version(version.first);
    rs_meta->_rowset_meta_pb.set_end_version(version.second);
    rs_meta->set_num_segments(num_segments);
    rs_meta->set_segments_overlap(overlapping ? OVERLAPPING : NONOVERLAPPING);
    rs_meta->set_total_disk_size(data_size);
    TabletSchemaPB tablet_schema_pb;
    tablet_schema_pb.set_keys_type(DUP_KEYS);
    for (int i = 0; i < num_key_columns + 1; ++i) {
        ColumnPB* column = tablet_schema_pb.add_column();
        column->set_unique_id(i);
        column->set_name("c" + std::to_string(i));
        column->set_type("INT");
        column->set_is_key(i < num_key_columns);
        column->set_is_nullable(false);
    }
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(tablet_schema_pb);
    rs_meta->set_tablet_schema(tablet_schema);
    RowsetSharedPtr rowset;
    Status st = RowsetFactory::create_rowset(nullptr, "", rs_meta, &rowset);
    if (!st.ok()) {
        return nullptr;
    }
    return rowset;
}

TEST_F(CloudCompactionTest, cumulative_global_lock_failure_keeps_thread_count_balanced) {
    auto tablet_meta = std::make_shared<TabletMeta>(*_tablet_meta);
    tablet_meta->_tablet_id = 12000;
    auto tablet = std::make_shared<CloudTablet>(_engine, tablet_meta);

    std::vector<RowsetSharedPtr> rowsets;
    for (int64_t version = 0; version < config::cumulative_compaction_min_deltas; ++version) {
        auto rowset = create_rowset(Version(version, version), 3, false, 16 * 1024 * 1024);
        ASSERT_NE(rowset, nullptr);
        rowsets.push_back(std::move(rowset));
    }
    {
        std::unique_lock lock(tablet->get_header_lock());
        tablet->add_rowsets(std::move(rowsets), false, lock);
    }
    tablet->last_sync_rowsets_time_s = 1;
    tablet->_approximate_num_rowsets = 0;

    ASSERT_TRUE(ThreadPoolBuilder("CumuCompactionTaskThreadPoolTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&_engine._cumu_compaction_thread_pool)
                        .ok());

    auto* sync_point = SyncPoint::get_instance();
    sync_point->enable_processing();
    sync_point->set_call_back("CloudMetaMgr::prepare_tablet_job", [](auto&& outcome) {
        auto* result = try_any_cast_ret<Status>(outcome);
        result->second = true;
        result->first = Status::InternalError<false>("mock global compaction lock failure");
    });
    Defer clear_sync_point {[&] {
        sync_point->clear_all_call_backs();
        sync_point->disable_processing();
    }};

    ASSERT_EQ(_engine._cumu_compaction_thread_pool_used_threads, 0);
    Status status = _engine.submit_compaction_task(tablet, CompactionType::CUMULATIVE_COMPACTION);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(_engine._cumu_compaction_thread_pool->wait_for(std::chrono::seconds(5)));

    EXPECT_FALSE(_engine.has_cumu_compaction(tablet->tablet_id()));
    EXPECT_EQ(_engine._cumu_compaction_thread_pool_used_threads, 0);
}

static RowsetSharedPtr create_delete_rowset(Version version) {
    auto rowset = create_rowset(version, 0, false, 0);
    DORIS_CHECK(rowset != nullptr);
    DeletePredicatePB delete_predicate;
    delete_predicate.set_version(version.second);
    rowset->rowset_meta()->set_delete_predicate(std::move(delete_predicate));
    return rowset;
}

static RowsetSharedPtr create_prepared_rowset(int num_segments, int data_size) {
    auto rs_meta = std::make_shared<RowsetMeta>();
    rs_meta->set_rowset_type(BETA_ROWSET);
    rs_meta->set_rowset_state(PREPARED);
    rs_meta->set_num_segments(num_segments);
    rs_meta->set_segments_overlap(OVERLAPPING);
    rs_meta->set_total_disk_size(data_size);
    RowsetSharedPtr rowset;
    Status st = RowsetFactory::create_rowset(nullptr, "", rs_meta, &rowset);
    if (!st.ok()) {
        return nullptr;
    }
    return rowset;
}

class TestableCloudRowsetBuilder : public CloudRowsetBuilder {
public:
    using CloudRowsetBuilder::CloudRowsetBuilder;

    void set_tablet_and_rowset(const CloudTabletSPtr& tablet, const RowsetSharedPtr& rowset) {
        _tablet = tablet;
        _rowset = rowset;
    }
};

TEST_F(CloudCompactionTest, update_tablet_stats_counts_zero_segment_rowset) {
    auto tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    {
        std::unique_lock lock(tablet->get_header_lock());
        tablet->reset_approximate_stats(0, 0, 0, 0);
    }

    TestableCloudRowsetBuilder builder(_engine, WriteRequest {}, nullptr);

    auto empty_rowset = create_prepared_rowset(0, 0);
    ASSERT_NE(empty_rowset, nullptr);
    ASSERT_TRUE(empty_rowset->is_pending());
    ASSERT_FALSE(empty_rowset->rowset_meta()->has_version());
    builder.set_tablet_and_rowset(tablet, empty_rowset);
    builder.update_tablet_stats();
    EXPECT_EQ(tablet->fetch_add_approximate_cumu_num_deltas(0), 1);

    auto overlapping_rowset = create_prepared_rowset(3, 41);
    ASSERT_NE(overlapping_rowset, nullptr);
    ASSERT_TRUE(overlapping_rowset->is_pending());
    ASSERT_FALSE(overlapping_rowset->rowset_meta()->has_version());
    builder.set_tablet_and_rowset(tablet, overlapping_rowset);
    builder.update_tablet_stats();
    EXPECT_EQ(tablet->fetch_add_approximate_cumu_num_deltas(0), 4);
}

class TestableCloudCompaction : public CloudCompactionMixin {
public:
    TestableCloudCompaction(CloudStorageEngine& engine, CloudTabletSPtr tablet)
            : CloudCompactionMixin(engine, tablet, "test_compaction") {}

    // Set input rowsets for testing
    void set_input_rowsets(const std::vector<RowsetSharedPtr>& rowsets) {
        _input_rowsets = rowsets;
    }

    // Get input rowsets for verification
    const std::vector<RowsetSharedPtr>& get_input_rowsets() const { return _input_rowsets; }

    // Expose the protected method for testing
    size_t test_apply_txn_size_truncation_and_log(const std::string& compaction_name) {
        return apply_txn_size_truncation_and_log(compaction_name);
    }

    bool test_should_apply_cumulative_compaction_result(
            int64_t response_cumulative_compaction_cnt) {
        return should_apply_cumulative_compaction_result(response_cumulative_compaction_cnt);
    }

    Status prepare_compact() override { return Status::OK(); }

    ReaderType compaction_type() const override { return ReaderType::READER_CUMULATIVE_COMPACTION; }

    std::string_view compaction_name() const override { return "test_compaction"; }
};

TEST_F(CloudCompactionTest, cumulative_result_requires_next_counter) {
    auto tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    tablet->set_cumulative_compaction_cnt(1);
    tablet->last_sync_rowsets_time_s = 1;
    TestableCloudCompaction compaction(_engine, tablet);

    std::unique_lock lock(tablet->get_header_lock());
    EXPECT_FALSE(compaction.test_should_apply_cumulative_compaction_result(1));
    EXPECT_EQ(tablet->last_sync_rowsets_time_s, 1);
    EXPECT_TRUE(compaction.test_should_apply_cumulative_compaction_result(2));
    EXPECT_EQ(tablet->last_sync_rowsets_time_s, 1);
    EXPECT_FALSE(compaction.test_should_apply_cumulative_compaction_result(3));
    EXPECT_EQ(tablet->last_sync_rowsets_time_s, 0);
}

class TestableCloudCumulativeCompaction : public CloudCumulativeCompaction {
public:
    TestableCloudCumulativeCompaction(CloudStorageEngine& engine, CloudTabletSPtr tablet)
            : CloudCumulativeCompaction(engine, tablet) {}

    void set_input_rowsets(const std::vector<RowsetSharedPtr>& rowsets) {
        _input_rowsets = rowsets;
    }

    const std::vector<RowsetSharedPtr>& input_rowsets() const { return _input_rowsets; }

    void set_output_rowset(RowsetSharedPtr rowset) { _output_rowset = std::move(rowset); }

    Status test_modify_rowsets() { return modify_rowsets(); }
};

class TestableCloudIndexChangeCompaction : public CloudIndexChangeCompaction {
public:
    TestableCloudIndexChangeCompaction(CloudStorageEngine& engine, CloudTabletSPtr tablet,
                                       std::vector<TOlapTableIndex>& index_list,
                                       std::vector<TColumn>& columns)
            : CloudIndexChangeCompaction(engine, std::move(tablet), 1, index_list, columns) {}

    void set_request_input(RowsetSharedPtr rowset,
                           cloud::TabletCompactionJobPB::CompactionType type) {
        _input_rowsets = {std::move(rowset)};
        _compact_type = type;
    }
};

static TabletMetaSharedPtr create_cloud_compaction_test_tablet_meta(int64_t tablet_id) {
    return std::make_shared<TabletMeta>(1, 2, tablet_id, 15674, 4, 5, TTabletSchema(), 6,
                                        std::unordered_map<uint32_t, uint32_t> {{7, 8}},
                                        UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK,
                                        TCompressionType::LZ4F);
}

static CloudTabletSPtr create_cloud_tablet_with_rowsets(CloudStorageEngine& engine,
                                                        const TabletMetaSharedPtr& tablet_meta,
                                                        int64_t cumulative_point,
                                                        std::vector<RowsetSharedPtr> rowsets) {
    auto tablet = std::make_shared<CloudTablet>(engine, tablet_meta);
    auto num_rowsets = rowsets.size();
    {
        std::unique_lock wlock(tablet->get_header_lock());
        tablet->add_rowsets(std::move(rowsets), false, wlock, false);
    }
    tablet->set_cumulative_layer_point(cumulative_point);
    tablet->fetch_add_approximate_num_rowsets(static_cast<int64_t>(num_rowsets) -
                                              tablet->fetch_add_approximate_num_rowsets(0));
    tablet->last_sync_rowsets_time_s = 1;
    return tablet;
}

static CloudTabletSPtr create_cloud_tablet_with_rowsets(CloudStorageEngine& engine,
                                                        const TabletMetaSharedPtr& tablet_meta,
                                                        int64_t cumulative_point,
                                                        const std::vector<int64_t>& versions,
                                                        int64_t data_size = 1024 * 1024) {
    std::vector<RowsetSharedPtr> rowsets;
    rowsets.reserve(versions.size());
    for (int64_t version : versions) {
        auto rowset = create_rowset(Version(version, version), 1, false, data_size);
        DORIS_CHECK(rowset != nullptr);
        rowsets.push_back(rowset);
    }
    return create_cloud_tablet_with_rowsets(engine, tablet_meta, cumulative_point,
                                            std::move(rowsets));
}

static std::shared_ptr<TestableCloudCumulativeCompaction> create_inflight_cumu_compaction(
        CloudStorageEngine& engine, const CloudTabletSPtr& tablet, int64_t start, int64_t end) {
    std::vector<RowsetSharedPtr> input_rowsets;
    input_rowsets.reserve(end - start + 1);
    for (int64_t version = start; version <= end; ++version) {
        auto rowset = create_rowset(Version(version, version), 1, false, 1024 * 1024);
        DORIS_CHECK(rowset != nullptr);
        input_rowsets.push_back(rowset);
    }
    auto compaction = std::make_shared<TestableCloudCumulativeCompaction>(engine, tablet);
    compaction->set_input_rowsets(input_rowsets);
    return compaction;
}

TEST_F(CloudCompactionTest, RowTtlCompactionFetchesCurrentPolicy) {
    TabletMetaPB pb;
    create_cloud_compaction_test_tablet_meta(10003)->to_meta_pb(&pb, false);
    auto* schema = pb.mutable_schema();
    schema->set_keys_type(DUP_KEYS);
    auto* key = schema->add_column();
    key->set_unique_id(0);
    key->set_name("k");
    key->set_type("INT");
    key->set_is_key(true);
    key->set_is_nullable(false);
    schema->set_ttl_col_idx(schema->column_size());
    auto* ttl = schema->add_column();
    ttl->set_unique_id(schema->column_size());
    ttl->set_name(TTL_COL);
    ttl->set_type("DATETIMEV2");
    ttl->set_frac(6);
    ttl->set_is_nullable(true);
    ttl->set_aggregation("NONE");
    schema->set_row_ttl_duration_us(100);
    auto meta = std::make_shared<TabletMeta>();
    meta->init_from_pb(pb);
    auto tablet = std::make_shared<CloudTablet>(_engine, meta);
    auto remote = std::make_shared<TabletMeta>(*meta);
    RowTtlConfigPB policy;
    policy.set_duration_us(0);
    policy.set_config_version(1);
    ASSERT_TRUE(remote->update_row_ttl_config(policy).ok());

    auto rs_meta = std::make_shared<RowsetMeta>();
    RowsetId rowset_id;
    rowset_id.init(1);
    rs_meta->set_rowset_id(rowset_id);
    rs_meta->set_rowset_type(BETA_ROWSET);
    rs_meta->set_rowset_state(VISIBLE);
    rs_meta->set_version(Version(0, 2));
    rs_meta->set_tablet_schema(meta->tablet_schema());
    RowsetSharedPtr rowset;
    ASSERT_TRUE(RowsetFactory::create_rowset(meta->tablet_schema(), "", rs_meta, &rowset).ok());
    TestableCloudCompaction compaction(_engine, tablet);
    compaction.set_input_rowsets({rowset});
    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    Defer cleanup([&] {
        sp->disable_processing();
        sp->clear_all_call_backs();
    });
    int requests = 0;
    sp->set_call_back("CloudMetaMgr::get_tablet_meta", [&](auto&& args) {
        ++requests;
        *try_any_cast<TabletMetaSharedPtr*>(args[1]) = remote;
        try_any_cast_ret<Status>(args)->second = true;
    });
    ASSERT_TRUE(compaction.build_basic_info().ok());
    EXPECT_EQ(1, requests);
    EXPECT_EQ(0, compaction._cur_tablet_schema->row_ttl_duration_us());
    EXPECT_EQ(1, meta->row_ttl_config().config_version());
    EXPECT_EQ(100, rowset->tablet_schema()->row_ttl_duration_us());

    sp->set_call_back("CloudMetaMgr::get_tablet_meta", [](auto&& args) {
        auto* result = try_any_cast_ret<Status>(args);
        result->first = Status::IOError("injected metadata refresh failure");
        result->second = true;
    });
    EXPECT_FALSE(compaction.build_basic_info().ok());
}

TEST_F(CloudCompactionTest, load_and_compaction_use_heartbeat_compute_group) {
    auto* sp = SyncPoint::get_instance();
    Defer cleanup([&] {
        sp->disable_processing();
        sp->clear_all_call_backs();
    });
    cloud::CreateRowsetRequest load;
    cloud::StartTabletJobRequest start;
    sp->set_call_back("CloudMetaMgr::commit_rowset.before_rpc", [&](auto&& args) {
        load.CopyFrom(*try_any_cast<cloud::CreateRowsetRequest*>(args[0]));
        *try_any_cast_ret<Status>(args) = {Status::OK(), true};
    });
    sp->set_call_back("CloudMetaMgr::prepare_tablet_job.before_rpc", [&](auto&& args) {
        start.CopyFrom(*try_any_cast<cloud::StartTabletJobRequest*>(args[0]));
        *try_any_cast_ret<Status>(args) = {Status::OK(), true};
    });
    sp->enable_processing();

    auto rowset = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset, 2, 2);
    cloud::TabletJobInfoPB job;
    job.add_compaction()->set_type(cloud::TabletCompactionJobPB::CUMULATIVE);
    cloud::StartTabletJobResponse res;
    auto& mgr = _engine.meta_mgr();
    // The cloud unique ID stays the same when a heartbeat moves the BE to another group.
    for (const auto* group : {"cluster_a", "cluster_b"}) {
        _cluster_info->set_cloud_compute_group_id(group);
        ASSERT_TRUE(mgr.commit_rowset(*rowset, "", 1).ok());
        ASSERT_TRUE(mgr.prepare_tablet_job(job, &res).ok());
        EXPECT_EQ(load.rowset_meta().load_writer_cluster_id(), group);
        EXPECT_EQ(start.requester_cluster_id(), group);
        EXPECT_EQ(load.cloud_unique_id(), config::cloud_unique_id);
        EXPECT_EQ(start.cloud_unique_id(), config::cloud_unique_id);
    }

    // Compaction output must never claim load ownership.
    ASSERT_TRUE(mgr.commit_rowset(*rowset, "compaction", 1).ok());
    EXPECT_FALSE(load.rowset_meta().has_load_writer_cluster_id());
    _cluster_info->set_cloud_compute_group_id("");
    ASSERT_TRUE(mgr.commit_rowset(*rowset, "", 1).ok());
    ASSERT_TRUE(mgr.prepare_tablet_job(job, &res).ok());
    EXPECT_FALSE(load.rowset_meta().has_load_writer_cluster_id());
    EXPECT_FALSE(start.has_requester_cluster_id());
}

// Meta-service checks the owner of a regular compaction, unless the tablet is near the
// version-count limit.
TEST_F(CloudCompactionTest, manual_full_compaction_checks_owner_at_meta_service) {
    test::set_config(config::enable_compaction_rw_separation, true);
    _cluster_info->set_cloud_compute_group_id("reader");
    _cluster_info->set_cluster_status("owner", cloud::ClusterStatus::NORMAL, UnixMillis());
    auto tablet = create_cloud_tablet_with_rowsets(
            _engine, create_cloud_compaction_test_tablet_meta(10019), 2, {2, 3, 4});
    tablet->set_last_active_cluster_info("owner", UnixMillis());
    ASSERT_TRUE(_cluster_info->should_skip_compaction(tablet.get()));

    // The owner has been dropped, but the status cache still lists it as healthy.
    auto* sp = SyncPoint::get_instance();
    Defer cleanup([sp] {
        sp->disable_processing();
        sp->clear_all_call_backs();
    });
    sp->set_call_back("CloudMetaMgr::sync_tablet_rowsets",
                      [](auto&& args) { try_any_cast_ret<Status>(args)->second = true; });
    bool checked = false;
    sp->set_call_back("CloudMetaMgr::prepare_tablet_job.before_rpc", [&](auto&& args) {
        const auto* req = try_any_cast<cloud::StartTabletJobRequest*>(args[0]);
        EXPECT_EQ(req->requester_cluster_id(), "reader");
        ASSERT_EQ(req->job().compaction_size(), 1);
        EXPECT_FALSE(req->job().compaction(0).skip_owner_check());
        checked = true;
        try_any_cast_ret<Status>(args)->second = true;
    });
    sp->enable_processing();

    CloudFullCompaction compaction(_engine, tablet);
    ASSERT_TRUE(compaction.prepare_compact().ok());
    ASSERT_TRUE(compaction.request_global_lock().ok());
    EXPECT_TRUE(checked);
}

DORIS_TEST_CONFIG(CloudCompactionTest, cumulative_start_sets_skip_owner_check) {
    config::enable_compaction_rw_separation = true;
}

TEST_F(CloudCompactionTest, cumulative_start_sets_skip_owner_check) {
    auto tablet = create_cloud_tablet_with_rowsets(
            _engine, create_cloud_compaction_test_tablet_meta(10009), 2, {2, 3});
    tablet->set_last_active_cluster_info("cluster_a", 100);
    auto compaction = create_inflight_cumu_compaction(_engine, tablet, 2, 3);

    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });
    bool expected_skip_owner_check = false;
    int prepare_calls = 0;
    sync_point->set_call_back("CloudMetaMgr::prepare_tablet_job", [&](auto&& outcome) {
        ++prepare_calls;
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        ASSERT_EQ(job.compaction_size(), 1);
        EXPECT_EQ(job.compaction(0).skip_owner_check(), expected_skip_owner_check);

        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::OK();
        result->second = true;
        auto* response = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        response->mutable_status()->set_code(cloud::MetaServiceCode::OK);
    });
    sync_point->enable_processing();

    _cluster_info->set_cloud_compute_group_id("cluster_a");
    EXPECT_TRUE(compaction->request_global_lock().ok());

    int64_t cur = tablet->fetch_add_approximate_num_rowsets(0);
    tablet->fetch_add_approximate_num_rowsets(1601 - cur);
    expected_skip_owner_check = true;
    EXPECT_TRUE(compaction->request_global_lock().ok());
    EXPECT_EQ(prepare_calls, 2);
}

DORIS_TEST_CONFIG(CloudCompactionTest, index_change_start_skips_owner_check) {
    config::enable_compaction_rw_separation = true;
}

TEST_F(CloudCompactionTest, index_change_start_skips_owner_check) {
    _cluster_info->set_cloud_compute_group_id("cluster_a");

    auto tablet = create_cloud_tablet_with_rowsets(
            _engine, create_cloud_compaction_test_tablet_meta(10010), 2, {2});
    std::vector<TOlapTableIndex> index_list;
    std::vector<TColumn> columns;
    TestableCloudIndexChangeCompaction compaction(_engine, tablet, index_list, columns);
    compaction.set_request_input(create_rowset(Version(2, 2), 1, false, 1024),
                                 cloud::TabletCompactionJobPB::CUMULATIVE);

    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });
    bool prepare_called = false;
    sync_point->set_call_back("CloudMetaMgr::prepare_tablet_job", [&](auto&& outcome) {
        prepare_called = true;
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        const auto& request = job.compaction(0);
        // BUILD INDEX is an explicit DDL, not subject to compaction read-write separation.
        EXPECT_TRUE(request.skip_owner_check());

        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::OK();
        result->second = true;
        auto* response = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        response->mutable_status()->set_code(cloud::MetaServiceCode::OK);
    });
    sync_point->enable_processing();

    // Another active compute group owns the tablet.
    tablet->set_last_active_cluster_info("cluster_b", 100);
    _cluster_info->set_cluster_status("cluster_b", cloud::ClusterStatus::NORMAL, 100);
    bool should_skip_error = false;
    EXPECT_TRUE(compaction.request_global_lock(should_skip_error).ok());
    EXPECT_FALSE(should_skip_error);
    EXPECT_TRUE(prepare_called);
}

TEST_F(CloudCompactionTest, changelog_ttl_snapshot_selects_expired_rowset) {
    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10000);
    tablet_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    BinlogConfig binlog_config(true, 10, 1024, 10, BinlogFormatPB::CHANGELOG, false);
    tablet_meta->set_binlog_config(binlog_config);
    constexpr int64_t kReferenceMs = 100000;
    const int64_t reference_tso = kReferenceMs << kTsoLogicalBits;
    _cluster_info->advance_changelog_ttl_reference_tso(reference_tso);
    auto tablet = std::make_shared<CloudTablet>(_engine, tablet_meta);
    TestableCloudCumulativeCompaction compaction(_engine, tablet);

    compaction.snapshot_changelog_ttl();
    const int64_t cutoff = changelog_ttl_cutoff_tso(reference_tso, 10);
    ASSERT_EQ(compaction._changelog_ttl_cutoff_tso, cutoff);

    auto expired = create_rowset(Version(2, 2), 1, false, 1024);
    expired->rowset_meta()->set_num_rows(1);
    expired->rowset_meta()->set_commit_tso(cutoff);
    auto retained = create_rowset(Version(3, 3), 1, false, 1024);
    retained->rowset_meta()->set_num_rows(1);
    retained->rowset_meta()->set_commit_tso(cutoff + 1);

    ASSERT_TRUE(tablet_meta->add_rs_meta(expired->rowset_meta()).ok());
    EXPECT_LE(tablet->get_cloud_cumu_compaction_score(), 0);
    EXPECT_TRUE(tablet->scan_expired_changelog_rowsets());

    EXPECT_FALSE(compaction.pick_expired_changelog_rowset({expired, retained}));
    tablet->_timestamped_version_tracker.add_version(Version(0, 1));
    tablet->_timestamped_version_tracker.add_version(expired->version());
    EXPECT_TRUE(compaction.pick_expired_changelog_rowset({expired, retained}));
    ASSERT_EQ(compaction._input_rowsets.size(), 1);
    EXPECT_EQ(compaction._input_rowsets.front(), expired);
}

TEST_F(CloudCompactionTest, changelog_ttl_cleanup_counted_as_compaction_finishes) {
    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10020);
    tablet_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    BinlogConfig binlog_config(true, 10, 1024, 10, BinlogFormatPB::CHANGELOG, false);
    tablet_meta->set_binlog_config(binlog_config);
    const int64_t reference_tso = 100000L << kTsoLogicalBits;
    _cluster_info->advance_changelog_ttl_reference_tso(reference_tso);
    const int64_t cutoff = changelog_ttl_cutoff_tso(reference_tso, 10);
    auto tablet = std::make_shared<CloudTablet>(_engine, tablet_meta);
    TestableCloudCumulativeCompaction compaction(_engine, tablet);
    compaction.snapshot_changelog_ttl();

    auto expired = create_rowset(Version(2, 2), 1, false, 1024);
    expired->rowset_meta()->set_num_rows(1);
    expired->rowset_meta()->set_commit_tso(cutoff);
    auto retained = create_rowset(Version(3, 3), 1, false, 2048);
    retained->rowset_meta()->set_num_rows(1);
    retained->rowset_meta()->set_commit_tso(cutoff + 1);
    compaction.set_input_rowsets({expired, retained});
    compaction.set_output_rowset(create_rowset(Version(2, 3), 1, false, 2048));

    auto* metrics = DorisMetrics::instance();
    // Recording the success also counts the compaction in the cumulative compaction totals, which DorisMetricsTest
    // reads as absolute values in this same process.
    const int64_t cumulative_deltas = metrics->cumulative_compaction_deltas_total->value();
    const int64_t cumulative_bytes = metrics->cumulative_compaction_bytes_total->value();
    Defer restore_cumulative_totals {[&]() {
        metrics->cumulative_compaction_deltas_total->set_value(cumulative_deltas);
        metrics->cumulative_compaction_bytes_total->set_value(cumulative_bytes);
    }};
    const int64_t successes = metrics->changelog_ttl_cleanup_success_total->value();
    const int64_t failures = metrics->changelog_ttl_cleanup_failed_total->value();
    const int64_t reclaimed_bytes = metrics->changelog_ttl_reclaimed_bytes_total->value();
    const int64_t started_s = UnixSeconds();
    compaction.record_compaction_success(std::chrono::steady_clock::now());
    EXPECT_EQ(metrics->changelog_ttl_cleanup_success_total->value(), successes + 1);
    EXPECT_EQ(metrics->changelog_ttl_cleanup_failed_total->value(), failures);
    // the expired rowset is dropped, the retained one is merged
    EXPECT_EQ(metrics->changelog_ttl_reclaimed_bytes_total->value(), reclaimed_bytes + 1024);
    const int64_t last_success_s = metrics->changelog_ttl_last_success_timestamp_seconds->value();
    EXPECT_GE(last_success_s, started_s);
    EXPECT_LE(last_success_s, UnixSeconds());

    EXPECT_FALSE(compaction.record_compaction_failure(Status::InternalError("injected")).ok());
    EXPECT_EQ(metrics->changelog_ttl_cleanup_success_total->value(), successes + 1);
    EXPECT_EQ(metrics->changelog_ttl_cleanup_failed_total->value(), failures + 1);
    EXPECT_EQ(metrics->changelog_ttl_reclaimed_bytes_total->value(), reclaimed_bytes + 1024);
    EXPECT_EQ(metrics->changelog_ttl_last_success_timestamp_seconds->value(), last_success_s);
}

DORIS_TEST_CONFIG(CloudCompactionTest,
                  changelog_ttl_prevents_cumulative_point_from_skipping_expired) {
    config::enable_parallel_cumu_compaction = true;
}

TEST_F(CloudCompactionTest, changelog_ttl_prevents_cumulative_point_from_skipping_expired) {
    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10001);
    tablet_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    tablet_meta->set_compaction_policy(std::string(CUMULATIVE_CHANGELOG_POLICY));
    BinlogConfig binlog_config(true, 1, 1024, 10, BinlogFormatPB::CHANGELOG, false);
    tablet_meta->set_binlog_config(binlog_config);
    _cluster_info->advance_changelog_ttl_reference_tso(2000L << kTsoLogicalBits);
    auto expired = create_rowset(Version(2, 2), 1, false, 128 * 1024 * 1024);
    expired->rowset_meta()->set_num_rows(1);
    expired->rowset_meta()->set_data_disk_size(128 * 1024 * 1024);
    expired->rowset_meta()->set_compaction_level(
            ChangelogCumulativeCompactionPolicy::kChangelogCompactionMaxLevel - 1);
    expired->rowset_meta()->set_commit_tso(1000L << kTsoLogicalBits);
    auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 2, {expired});

    TestableCloudCumulativeCompaction compaction(_engine, tablet);
    compaction.snapshot_changelog_ttl();
    auto st = compaction.advance_cumulative_point_before_pick(std::numeric_limits<int64_t>::max());
    EXPECT_TRUE(st.ok()) << st;
    EXPECT_EQ(tablet->cumulative_layer_point(), 2);
}

TEST_F(CloudCompactionTest, changelog_ttl_picks_expired_rowset_before_cumulative_point) {
    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10002);
    tablet_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    tablet_meta->set_compaction_policy(std::string(CUMULATIVE_CHANGELOG_POLICY));
    BinlogConfig binlog_config(true, 1, 1024, 10, BinlogFormatPB::CHANGELOG, false);
    tablet_meta->set_binlog_config(binlog_config);
    _cluster_info->advance_changelog_ttl_reference_tso(2000L << kTsoLogicalBits);
    auto expired = create_rowset(Version(2, 2), 1, false, 128 * 1024 * 1024);
    expired->rowset_meta()->set_num_rows(1);
    expired->rowset_meta()->set_data_disk_size(128 * 1024 * 1024);
    expired->rowset_meta()->set_compaction_level(
            ChangelogCumulativeCompactionPolicy::kChangelogCompactionMaxLevel - 1);
    expired->rowset_meta()->set_commit_tso(1000L << kTsoLogicalBits);
    auto initial = create_rowset(Version(0, 1), 0, false, 0);
    initial->rowset_meta()->set_num_rows(0);
    auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 3, {initial, expired});

    TestableCloudCumulativeCompaction compaction(_engine, tablet);
    ASSERT_TRUE(compaction.prepare_compact().ok());
    ASSERT_EQ(compaction._input_rowsets.size(), 2);
    EXPECT_EQ(compaction._input_rowsets.front(), initial);
    EXPECT_EQ(compaction._input_rowsets.back(), expired);
}

TEST_F(CloudCompactionTest, base_result_with_newer_cumulative_point_forces_sync) {
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });
    int64_t response_cumulative_point = 6;
    sync_point->set_call_back("CloudMetaMgr::commit_tablet_job", [&](auto&& outcome) {
        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::OK();
        result->second = true;
        auto* response = try_any_cast<cloud::FinishTabletJobResponse*>(outcome[1]);
        response->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        auto* stats = response->mutable_stats();
        stats->set_base_compaction_cnt(1);
        stats->set_cumulative_compaction_cnt(0);
        stats->set_cumulative_point(response_cumulative_point);
        stats->set_num_rowsets(1);
    });
    sync_point->enable_processing();

    auto run_case = [&](int64_t tablet_id, int64_t response_point, int64_t expected_sync_time) {
        auto input = create_rowset(Version(2, 7), 1, false, 1024);
        auto tablet = create_cloud_tablet_with_rowsets(
                _engine, create_cloud_compaction_test_tablet_meta(tablet_id), 6, {input});
        auto output = create_rowset(Version(2, 7), 1, false, 1024);
        CloudBaseCompaction compaction(_engine, tablet);
        compaction._input_rowsets = {input};
        compaction._output_rowset = output;
        response_cumulative_point = response_point;

        ASSERT_TRUE(compaction.modify_rowsets().ok());
        EXPECT_EQ(tablet->cumulative_layer_point(), 6);
        EXPECT_EQ(tablet->last_sync_rowsets_time_s, expected_sync_time);
    };

    run_case(10008, 8, 0);
    run_case(10009, 6, 1);
}

DORIS_TEST_CONFIG(CloudCompactionTest, cumulative_pick_uses_local_conflict_window) {
    config::cumulative_compaction_min_deltas = 2;
    config::enable_parallel_cumu_compaction = true;
}

TEST_F(CloudCompactionTest, cumulative_pick_uses_local_conflict_window) {
    {
        auto tablet_meta = create_cloud_compaction_test_tablet_meta(10001);
        auto tablet =
                create_cloud_tablet_with_rowsets(_engine, tablet_meta, 114,
                                                 {114, 115, 116, 117, 118, 119, 120, 121, 122, 123,
                                                  124, 125, 126, 127, 128, 129, 130, 131, 132});
        _engine._submitted_cumu_compactions[tablet->tablet_id()] = {
                create_inflight_cumu_compaction(_engine, tablet, 117, 119),
                create_inflight_cumu_compaction(_engine, tablet, 126, 130)};

        TestableCloudCumulativeCompaction compaction(_engine, tablet);
        auto st = compaction.prepare_compact();
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(compaction._input_rowsets.size(), 3);
        EXPECT_EQ(compaction._input_rowsets.front()->start_version(), 114);
        EXPECT_EQ(compaction._input_rowsets.back()->end_version(), 116);
        _engine._submitted_cumu_compactions.clear();
    }

    {
        auto tablet_meta = create_cloud_compaction_test_tablet_meta(10002);
        auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 1, {1, 2, 3, 4});
        _engine._submitted_cumu_compactions[tablet->tablet_id()] = {
                create_inflight_cumu_compaction(_engine, tablet, 1, 2)};

        TestableCloudCumulativeCompaction compaction(_engine, tablet);
        auto st = compaction.prepare_compact();
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(compaction._input_rowsets.size(), 2);
        EXPECT_EQ(compaction._input_rowsets.front()->start_version(), 3);
        EXPECT_EQ(compaction._input_rowsets.back()->end_version(), 4);
        _engine._submitted_cumu_compactions.clear();
    }

    {
        auto tablet_meta = create_cloud_compaction_test_tablet_meta(10003);
        auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 114,
                                                       {114, 115, 116, 117, 118, 119});
        _engine._submitted_cumu_compactions[tablet->tablet_id()] = {
                create_inflight_cumu_compaction(_engine, tablet, 115, 116)};

        TestableCloudCumulativeCompaction compaction(_engine, tablet);
        auto st = compaction.prepare_compact();
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(compaction._input_rowsets.size(), 3);
        EXPECT_EQ(compaction._input_rowsets.front()->start_version(), 117);
        EXPECT_EQ(compaction._input_rowsets.back()->end_version(), 119);
        _engine._submitted_cumu_compactions.clear();
    }
}

DORIS_TEST_CONFIG(CloudCompactionTest, serial_suffix_compaction_on_running_tablet_keeps_point) {
    config::enable_parallel_cumu_compaction = false;
}

TEST_F(CloudCompactionTest, serial_suffix_compaction_on_running_tablet_keeps_point) {
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });
    sync_point->set_call_back("CloudMetaMgr::commit_tablet_job", [&](auto&& outcome) {
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        ASSERT_EQ(job.compaction_size(), 1);
        EXPECT_EQ(job.compaction(0).input_cumulative_point(), 2);
        EXPECT_EQ(job.compaction(0).output_cumulative_point(), 2);

        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::InternalError("stop after checking cumulative point");
        result->second = true;
    });
    sync_point->enable_processing();

    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10007);
    auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 2, {2});
    TestableCloudCumulativeCompaction compaction(_engine, tablet);
    compaction.set_input_rowsets({create_rowset(Version(3, 22), 1, true, 20 * 1024 * 1024)});
    compaction.set_output_rowset(create_rowset(Version(3, 22), 1, false, 20 * 1024 * 1024));

    EXPECT_FALSE(compaction.test_modify_rowsets().ok());
}

DORIS_TEST_CONFIG(CloudCompactionTest, parallel_time_series_pick_preserves_raw_singletons) {
    config::enable_parallel_cumu_compaction = true;
}

TEST_F(CloudCompactionTest, parallel_time_series_pick_preserves_raw_singletons) {
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });
    bool point_update_called = false;
    sync_point->set_call_back("CloudMetaMgr::prepare_tablet_job", [&](auto&& outcome) {
        point_update_called = true;
        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::InternalError("unexpected cumulative point update");
        result->second = true;
    });
    sync_point->enable_processing();

    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10008);
    tablet_meta->set_compaction_policy(std::string(CUMULATIVE_TIME_SERIES_POLICY));
    tablet_meta->set_time_series_compaction_level_threshold(1);
    std::vector<RowsetSharedPtr> rowsets {
            create_rowset(Version(2, 2), 1, false, 1024 * 1024),
            create_rowset(Version(3, 3), 1, false, 1024 * 1024),
    };
    for (const auto& rowset : rowsets) {
        rowset->rowset_meta()->set_creation_time(UnixSeconds());
    }
    auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 2, std::move(rowsets));
    TestableCloudCumulativeCompaction compaction(_engine, tablet);

    auto st = compaction.prepare_compact();
    EXPECT_TRUE(st.is<ErrorCode::CUMULATIVE_NO_SUITABLE_VERSION>()) << st;
    EXPECT_FALSE(point_update_called);
    EXPECT_EQ(tablet->cumulative_layer_point(), 2);
}

DORIS_TEST_CONFIG(CloudCompactionTest, parallel_pick_keeps_mode_after_dynamic_config_change) {
    config::enable_parallel_cumu_compaction = true;
}

TEST_F(CloudCompactionTest, parallel_pick_keeps_mode_after_dynamic_config_change) {
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });

    bool prepare_called = false;
    sync_point->set_call_back("CloudMetaMgr::prepare_tablet_job", [&](auto&& outcome) {
        prepare_called = true;
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        ASSERT_EQ(job.compaction_size(), 1);
        const auto& compaction = job.compaction(0);
        EXPECT_EQ(compaction.type(), cloud::TabletCompactionJobPB::EMPTY_CUMULATIVE);
        ASSERT_EQ(compaction.input_versions_size(), 2);
        EXPECT_EQ(compaction.input_versions(0), 2);
        EXPECT_EQ(compaction.input_versions(1), 4);
        EXPECT_TRUE(compaction.check_input_versions_range());
        EXPECT_EQ(compaction.base_compaction_cnt(), 0);
        EXPECT_EQ(compaction.cumulative_compaction_cnt(), 0);
        // With read-write separation disabled on this BE, meta-service must not check the owner.
        EXPECT_TRUE(compaction.skip_owner_check());

        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::OK();
        result->second = true;
        auto* response = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        response->mutable_status()->set_code(cloud::MetaServiceCode::OK);
    });

    bool commit_called = false;
    sync_point->set_call_back("CloudMetaMgr::commit_tablet_job", [&](auto&& outcome) {
        commit_called = true;
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        ASSERT_EQ(job.compaction_size(), 1);
        const auto& compaction = job.compaction(0);
        EXPECT_EQ(compaction.input_cumulative_point(), 2);
        EXPECT_EQ(compaction.output_cumulative_point(), 5);

        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::OK();
        result->second = true;
        auto* response = try_any_cast<cloud::FinishTabletJobResponse*>(outcome[1]);
        response->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        auto* stats = response->mutable_stats();
        stats->set_base_compaction_cnt(0);
        stats->set_cumulative_compaction_cnt(2);
        stats->set_cumulative_point(5);
        stats->set_num_rowsets(3);
        stats->set_num_segments(3);
        stats->set_num_rows(0);
        stats->set_data_size(300 * 1024 * 1024);
    });
    sync_point->enable_processing();

    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10004);
    auto tablet =
            create_cloud_tablet_with_rowsets(_engine, tablet_meta, 2, {2, 3, 4}, 100 * 1024 * 1024);
    TestableCloudCumulativeCompaction compaction(_engine, tablet);
    test::set_config(config::enable_parallel_cumu_compaction, false);
    auto st = compaction.prepare_compact();

    EXPECT_TRUE(st.is<ErrorCode::CUMULATIVE_NO_SUITABLE_VERSION>()) << st;
    EXPECT_TRUE(prepare_called);
    EXPECT_TRUE(commit_called);
    EXPECT_EQ(tablet->cumulative_compaction_cnt(), 0);
    EXPECT_EQ(tablet->cumulative_layer_point(), 2);
    EXPECT_EQ(tablet->last_sync_rowsets_time_s, 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest,
                  parallel_pick_advances_continuous_low_prefix_through_delete) {
    config::enable_parallel_cumu_compaction = true;
}

TEST_F(CloudCompactionTest, parallel_pick_advances_continuous_low_prefix_through_delete) {
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });

    bool prepare_called = false;
    sync_point->set_call_back("CloudMetaMgr::prepare_tablet_job", [&](auto&& outcome) {
        prepare_called = true;
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        ASSERT_EQ(job.compaction_size(), 1);
        const auto& compaction = job.compaction(0);
        EXPECT_EQ(compaction.type(), cloud::TabletCompactionJobPB::EMPTY_CUMULATIVE);
        ASSERT_EQ(compaction.input_versions_size(), 2);
        EXPECT_EQ(compaction.input_versions(0), 160);
        EXPECT_EQ(compaction.input_versions(1), 162);
        EXPECT_TRUE(compaction.check_input_versions_range());

        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::OK();
        result->second = true;
        auto* response = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        response->mutable_status()->set_code(cloud::MetaServiceCode::OK);
    });

    bool commit_called = false;
    sync_point->set_call_back("CloudMetaMgr::commit_tablet_job", [&](auto&& outcome) {
        commit_called = true;
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        ASSERT_EQ(job.compaction_size(), 1);
        const auto& compaction = job.compaction(0);
        EXPECT_EQ(compaction.input_cumulative_point(), 160);
        EXPECT_EQ(compaction.output_cumulative_point(), 163);

        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::OK();
        result->second = true;
        auto* response = try_any_cast<cloud::FinishTabletJobResponse*>(outcome[1]);
        response->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        auto* stats = response->mutable_stats();
        stats->set_base_compaction_cnt(0);
        stats->set_cumulative_compaction_cnt(1);
        stats->set_cumulative_point(163);
        stats->set_num_rowsets(2);
        stats->set_num_segments(1);
        stats->set_num_rows(0);
        stats->set_data_size(1024);
    });
    sync_point->enable_processing();

    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10005);
    std::vector<RowsetSharedPtr> rowsets {
            create_rowset(Version(160, 161), 1, false, 1024),
            create_delete_rowset(Version(162, 162)),
    };
    auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 160, std::move(rowsets));
    TestableCloudCumulativeCompaction compaction(_engine, tablet);
    auto st = compaction.prepare_compact();

    EXPECT_FALSE(st.ok()) << st;
    EXPECT_TRUE(prepare_called);
    EXPECT_TRUE(commit_called);
    EXPECT_EQ(tablet->cumulative_layer_point(), 163);
}

DORIS_TEST_CONFIG(CloudCompactionTest, parallel_pick_does_not_advance_from_high_range_delete) {
    config::enable_parallel_cumu_compaction = true;
}

TEST_F(CloudCompactionTest, parallel_pick_does_not_advance_from_high_range_delete) {
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_points([&] {
        sync_point->disable_processing();
        sync_point->clear_all_call_backs();
    });
    bool prepare_called = false;
    sync_point->set_call_back("CloudMetaMgr::prepare_tablet_job", [&](auto&& outcome) {
        prepare_called = true;
        auto* result = try_any_cast_ret<Status>(outcome);
        result->first = Status::InternalError("unexpected cumulative point update");
        result->second = true;
    });
    sync_point->enable_processing();

    auto tablet_meta = create_cloud_compaction_test_tablet_meta(10006);
    std::vector<RowsetSharedPtr> rowsets {
            create_rowset(Version(100, 199), 1, false, 1024),
            create_rowset(Version(200, 300), 1, false, 1024),
            create_rowset(Version(301, 301), 1, false, 1024),
            create_delete_rowset(Version(302, 302)),
    };
    auto tablet = create_cloud_tablet_with_rowsets(_engine, tablet_meta, 100, std::move(rowsets));
    _engine._submitted_cumu_compactions[tablet->tablet_id()] = {
            create_inflight_cumu_compaction(_engine, tablet, 200, 300)};
    Defer clear_compactions([&] { _engine._submitted_cumu_compactions.clear(); });

    TestableCloudCumulativeCompaction compaction(_engine, tablet);
    auto st = compaction.prepare_compact();

    EXPECT_TRUE(st.is<ErrorCode::CUMULATIVE_NO_SUITABLE_VERSION>()) << st;
    EXPECT_FALSE(prepare_called);
    EXPECT_EQ(tablet->cumulative_layer_point(), 100);
}

TEST_F(CloudCompactionTest, test_set_storage_resource_from_input_rowsets) {
    ObjStorageResourceConfig s3_conf {
            .bucket = "bucket",
            .prefix = "prefix",
            .client = AwsObjStorageConfig {
                    .connection = {.endpoint = "endpoint"},
                    .auth = {.source = AccessKeyObjStorageAuth {.access_key = "ak",
                                                                .secret_key = "sk"}},
                    .region = "region"}};
    std::string resource_id = "10000";
    auto res = io::ObjStorageFileSystem::create(std::move(s3_conf), resource_id);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto fs = res.value();
    StorageResource storage_resource(fs);

    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    TestableCloudCompaction compaction(_engine, tablet);

    // Test case 1: All rowsets are empty (num_segments = 0) - should succeed
    {
        std::vector<RowsetSharedPtr> rowsets;

        RowsetSharedPtr rowset1 = create_rowset(Version(2, 2), 0, false, 41);
        ASSERT_TRUE(rowset1 != nullptr);
        rowset1->set_hole_rowset(true); // Mark as hole rowset since num_segments=0
        rowsets.push_back(rowset1);

        RowsetSharedPtr rowset2 = create_rowset(Version(3, 3), 0, false, 41);
        ASSERT_TRUE(rowset2 != nullptr);
        rowset2->set_hole_rowset(true); // Mark as hole rowset since num_segments=0
        rowsets.push_back(rowset2);

        compaction.set_input_rowsets(rowsets);

        RowsetWriterContext ctx;
        Status st = compaction.set_storage_resource_from_input_rowsets(ctx);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // No storage resource should be set since no rowset has resource_id
        ASSERT_FALSE(ctx.storage_resource.has_value());
    }

    // Test case 2: Backward iteration - last rowset has resource_id
    {
        std::vector<RowsetSharedPtr> rowsets;

        // First rowset: empty, no resource_id
        RowsetSharedPtr rowset1 = create_rowset(Version(2, 2), 0, false, 41);
        ASSERT_TRUE(rowset1 != nullptr);
        rowset1->set_hole_rowset(true);
        rowsets.push_back(rowset1);

        // Second rowset: empty, no resource_id
        RowsetSharedPtr rowset2 = create_rowset(Version(3, 3), 0, false, 41);
        ASSERT_TRUE(rowset2 != nullptr);
        rowset2->set_hole_rowset(true);
        rowsets.push_back(rowset2);

        // Third rowset: has resource_id (should be found during backward iteration)
        RowsetSharedPtr rowset3 = create_rowset(Version(4, 4), 1, false, 41);
        ASSERT_TRUE(rowset3 != nullptr);
        rowset3->rowset_meta()->set_remote_storage_resource(storage_resource);
        rowsets.push_back(rowset3);

        compaction.set_input_rowsets(rowsets);

        RowsetWriterContext ctx;
        Status st = compaction.set_storage_resource_from_input_rowsets(ctx);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Storage resource should be set from rowset3
        ASSERT_TRUE(ctx.storage_resource.has_value());
    }

    // Test case 3: Multiple rowsets with resource_id - should use the last one (backward iteration)
    {
        std::vector<RowsetSharedPtr> rowsets;

        // First rowset: has resource_id
        RowsetSharedPtr rowset1 = create_rowset(Version(2, 2), 1, false, 41);
        ASSERT_TRUE(rowset1 != nullptr);
        StorageResource first_resource(fs);
        rowset1->rowset_meta()->set_remote_storage_resource(first_resource);
        rowsets.push_back(rowset1);

        // Second rowset: empty, no resource_id
        RowsetSharedPtr rowset2 = create_rowset(Version(3, 3), 0, false, 41);
        ASSERT_TRUE(rowset2 != nullptr);
        rowset2->set_hole_rowset(true);
        rowsets.push_back(rowset2);

        // Third rowset: has different resource_id (should be used due to backward iteration)
        RowsetSharedPtr rowset3 = create_rowset(Version(4, 4), 1, false, 41);
        ASSERT_TRUE(rowset3 != nullptr);
        rowset3->rowset_meta()->set_remote_storage_resource(storage_resource);
        rowsets.push_back(rowset3);

        compaction.set_input_rowsets(rowsets);

        RowsetWriterContext ctx;
        Status st = compaction.set_storage_resource_from_input_rowsets(ctx);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // Storage resource should be set from rowset3 (last one with resource_id)
        ASSERT_TRUE(ctx.storage_resource.has_value());
    }

    // Test case 4: Non-empty rowset in the middle without resource_id - should fail
    {
        std::vector<RowsetSharedPtr> rowsets;

        // First rowset: has resource_id
        RowsetSharedPtr rowset1 = create_rowset(Version(2, 2), 1, false, 41);
        ASSERT_TRUE(rowset1 != nullptr);
        rowset1->rowset_meta()->set_remote_storage_resource(storage_resource);
        rowsets.push_back(rowset1);

        // Second rowset: non-empty but no resource_id (invalid)
        RowsetSharedPtr rowset2 = create_rowset(Version(3, 3), 2, false, 41);
        ASSERT_TRUE(rowset2 != nullptr);
        // Intentionally don't set resource_id
        rowsets.push_back(rowset2);

        // Third rowset: empty, no resource_id
        RowsetSharedPtr rowset3 = create_rowset(Version(4, 4), 0, false, 41);
        ASSERT_TRUE(rowset3 != nullptr);
        rowset3->set_hole_rowset(true); // Mark as hole rowset since num_segments=0
        rowsets.push_back(rowset3);

        compaction.set_input_rowsets(rowsets);

        RowsetWriterContext ctx;
        Status st = compaction.set_storage_resource_from_input_rowsets(ctx);
        ASSERT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>());
        ASSERT_TRUE(st.to_string().find("Non-empty rowset must have valid resource_id") !=
                    std::string::npos)
                << st.to_string();
    }

    // Test case 5: Empty input rowsets - should succeed
    {
        std::vector<RowsetSharedPtr> rowsets; // Empty vector

        compaction.set_input_rowsets(rowsets);

        RowsetWriterContext ctx;
        Status st = compaction.set_storage_resource_from_input_rowsets(ctx);
        ASSERT_TRUE(st.ok()) << st.to_string();
        // No storage resource should be set
        ASSERT_FALSE(ctx.storage_resource.has_value());
    }
}
DORIS_TEST_CONFIG(CloudCompactionTest, should_cache_compaction_output) {
    config::enable_file_cache_write_index_file_only = false;
    config::enable_file_cache_keep_base_compaction_output = false;
}

TEST_F(CloudCompactionTest, should_cache_compaction_output) {
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, std::make_shared<TabletMeta>());
    CloudBaseCompaction cloud_base_compaction(_engine, tablet);
    cloud_base_compaction._input_rowsets_total_size = 0;
    cloud_base_compaction._input_rowsets_cached_data_size = 0;
    cloud_base_compaction._input_rowsets_cached_index_size = 0;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), false);

    cloud_base_compaction._input_rowsets_total_size = 100;
    cloud_base_compaction._input_rowsets_cached_data_size = 0;
    cloud_base_compaction._input_rowsets_cached_index_size = 0;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), false);

    cloud_base_compaction._input_rowsets_total_size = 100;
    cloud_base_compaction._input_rowsets_cached_data_size = 70;
    cloud_base_compaction._input_rowsets_cached_index_size = 0;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), false);

    cloud_base_compaction._input_rowsets_total_size = 100;
    cloud_base_compaction._input_rowsets_cached_data_size = 0;
    cloud_base_compaction._input_rowsets_cached_index_size = 70;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), false);

    cloud_base_compaction._input_rowsets_total_size = 100;
    cloud_base_compaction._input_rowsets_cached_data_size = 0;
    cloud_base_compaction._input_rowsets_cached_index_size = 70;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), false);

    cloud_base_compaction._input_rowsets_total_size = 100;
    cloud_base_compaction._input_rowsets_cached_data_size = 80;
    cloud_base_compaction._input_rowsets_cached_index_size = 0;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), true);

    cloud_base_compaction._input_rowsets_total_size = 100;
    cloud_base_compaction._input_rowsets_cached_data_size = 0;
    cloud_base_compaction._input_rowsets_cached_index_size = 80;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), true);

    cloud_base_compaction._input_rowsets_total_size = 100;
    cloud_base_compaction._input_rowsets_cached_data_size = 50;
    cloud_base_compaction._input_rowsets_cached_index_size = 50;
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), true);

    test::set_config(config::enable_file_cache_keep_base_compaction_output, true);
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), true);

    test::set_config(config::enable_file_cache_write_index_file_only, true);
    ASSERT_EQ(cloud_base_compaction.should_cache_compaction_output(), false);
    LOG(INFO) << "should_cache_compaction_output done";
}

DORIS_TEST_CONFIG(CloudCompactionTest, single_rowset_grouped_compaction_execution_path_conditions) {
    config::enable_cloud_single_rowset_compaction = true;
    config::cloud_single_rowset_compaction_min_segments = 4;
    config::cloud_single_rowset_compaction_segment_group_size = 2;
}

TEST_F(CloudCompactionTest, single_rowset_grouped_compaction_execution_path_conditions) {
    RowsetSharedPtr candidate = create_rowset(Version(2, 2), 4, true, 1024);
    ASSERT_TRUE(candidate != nullptr);
    const auto& tablet_schema = *candidate->tablet_schema();
    EXPECT_TRUE(cloud::is_single_rowset_compaction_candidate(candidate));
    EXPECT_TRUE(cloud::should_use_single_rowset_grouped_compaction({candidate}, tablet_schema,
                                                                   CUMULATIVE_SIZE_BASED_POLICY));
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction({candidate}, tablet_schema,
                                                                    CUMULATIVE_TIME_SERIES_POLICY));

    TabletSchemaPB cluster_key_schema_pb;
    tablet_schema.to_schema_pb(&cluster_key_schema_pb);
    cluster_key_schema_pb.set_keys_type(UNIQUE_KEYS);
    cluster_key_schema_pb.add_cluster_key_uids(1);
    TabletSchema cluster_key_schema;
    cluster_key_schema.init_from_pb(cluster_key_schema_pb);
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction({candidate}, cluster_key_schema,
                                                                    CUMULATIVE_SIZE_BASED_POLICY));

    test::set_config(config::enable_cloud_single_rowset_compaction, false);
    EXPECT_TRUE(cloud::is_single_rowset_compaction_candidate(candidate));
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction({candidate}, tablet_schema,
                                                                    CUMULATIVE_SIZE_BASED_POLICY));
    test::set_config(config::enable_cloud_single_rowset_compaction, true);

    RowsetSharedPtr non_overlapping = create_rowset(Version(3, 3), 4, false, 1024);
    ASSERT_TRUE(non_overlapping != nullptr);
    EXPECT_FALSE(cloud::is_single_rowset_compaction_candidate(non_overlapping));
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction(
            {non_overlapping}, tablet_schema, CUMULATIVE_SIZE_BASED_POLICY));

    RowsetSharedPtr too_few_segments = create_rowset(Version(4, 4), 3, true, 1024);
    ASSERT_TRUE(too_few_segments != nullptr);
    EXPECT_FALSE(cloud::is_single_rowset_compaction_candidate(too_few_segments));
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction(
            {too_few_segments}, tablet_schema, CUMULATIVE_SIZE_BASED_POLICY));

    RowsetSharedPtr grouped_candidate = create_rowset(Version(5, 5), 8, true, 1024);
    ASSERT_TRUE(grouped_candidate != nullptr);
    grouped_candidate->rowset_meta()->set_segments_overlap(NONOVERLAPPING_WITHIN_GROUP);
    grouped_candidate->rowset_meta()->set_segment_group_sizes({2, 2, 2, 2});
    EXPECT_TRUE(cloud::is_single_rowset_compaction_candidate(grouped_candidate));

    RowsetSharedPtr grouped_with_too_few_groups = create_rowset(Version(6, 6), 8, true, 1024);
    ASSERT_TRUE(grouped_with_too_few_groups != nullptr);
    grouped_with_too_few_groups->rowset_meta()->set_segments_overlap(NONOVERLAPPING_WITHIN_GROUP);
    grouped_with_too_few_groups->rowset_meta()->set_segment_group_sizes({3, 3, 2});
    EXPECT_FALSE(cloud::is_single_rowset_compaction_candidate(grouped_with_too_few_groups));

    RowsetSharedPtr no_key_columns = create_rowset(Version(7, 7), 4, true, 1024, 0);
    ASSERT_TRUE(no_key_columns != nullptr);
    EXPECT_TRUE(cloud::is_single_rowset_compaction_candidate(no_key_columns));
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction(
            {no_key_columns}, *no_key_columns->tablet_schema(), CUMULATIVE_SIZE_BASED_POLICY));

    RowsetSharedPtr with_delete_predicate = create_rowset(Version(8, 8), 4, true, 1024);
    ASSERT_TRUE(with_delete_predicate != nullptr);
    DeletePredicatePB delete_predicate;
    auto* in_predicate = delete_predicate.add_in_predicates();
    in_predicate->set_column_name("c1");
    in_predicate->add_values("1");
    with_delete_predicate->rowset_meta()->set_delete_predicate(std::move(delete_predicate));
    EXPECT_FALSE(cloud::is_single_rowset_compaction_candidate(with_delete_predicate));
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction(
            {with_delete_predicate}, tablet_schema, CUMULATIVE_SIZE_BASED_POLICY));

    RowsetSharedPtr another_candidate = create_rowset(Version(9, 9), 4, true, 1024);
    ASSERT_TRUE(another_candidate != nullptr);
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction(
            {candidate, another_candidate}, tablet_schema, CUMULATIVE_SIZE_BASED_POLICY));
    EXPECT_FALSE(cloud::should_use_single_rowset_grouped_compaction({}, tablet_schema,
                                                                    CUMULATIVE_SIZE_BASED_POLICY));

    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    CloudCumulativeCompaction compaction(_engine, tablet);
    compaction._input_rowsets = {candidate};
    compaction._cur_tablet_schema = candidate->tablet_schema();
    compaction._single_rowset_compaction_segment_group_size =
            config::cloud_single_rowset_compaction_segment_group_size;
    Compaction::MergeInputRowsetsResult result;
    ASSERT_TRUE(compaction.prepare_merge_input_rowsets(&result).ok());
    EXPECT_TRUE(compaction._single_rowset_compaction_segment_group_size.has_value());
    EXPECT_TRUE(result.is_segment_grouped);
    EXPECT_EQ(result.segment_group_size, config::cloud_single_rowset_compaction_segment_group_size);

    _tablet_meta->set_compaction_policy(std::string(CUMULATIVE_TIME_SERIES_POLICY));
    CloudCumulativeCompaction time_series_compaction(_engine, tablet);
    time_series_compaction._input_rowsets = {candidate};
    time_series_compaction._cur_tablet_schema = candidate->tablet_schema();
    Compaction::MergeInputRowsetsResult time_series_result;
    ASSERT_TRUE(time_series_compaction.prepare_merge_input_rowsets(&time_series_result).ok());
    EXPECT_FALSE(time_series_compaction._single_rowset_compaction_segment_group_size.has_value());
    EXPECT_FALSE(time_series_result.is_segment_grouped);
}

TEST_F(CloudCompactionTest, single_rowset_grouped_compaction_builds_logical_group_ranges) {
    RowsetMeta overlapping_meta;
    overlapping_meta.set_num_segments(5);
    overlapping_meta.set_segments_overlap(OVERLAPPING);

    const auto overlapping_ranges = cloud::build_segment_group_merge_ranges(overlapping_meta, 2);
    expect_segment_group_merge_ranges(overlapping_ranges,
                                      {{.segment_start = 0, .segment_end = 2, .merge_way_num = 2},
                                       {.segment_start = 2, .segment_end = 4, .merge_way_num = 2},
                                       {.segment_start = 4, .segment_end = 5, .merge_way_num = 1}});

    const auto single_overlapping_range =
            cloud::build_segment_group_merge_ranges(overlapping_meta, 10);
    expect_segment_group_merge_ranges(single_overlapping_range,
                                      {{.segment_start = 0, .segment_end = 5, .merge_way_num = 5}});

    overlapping_meta.set_segments_overlap(NONOVERLAPPING);
    const auto nonoverlapping_ranges = cloud::build_segment_group_merge_ranges(overlapping_meta, 2);
    expect_segment_group_merge_ranges(nonoverlapping_ranges,
                                      {{.segment_start = 0, .segment_end = 2, .merge_way_num = 2},
                                       {.segment_start = 2, .segment_end = 4, .merge_way_num = 2},
                                       {.segment_start = 4, .segment_end = 5, .merge_way_num = 1}});

    overlapping_meta.set_segments_overlap(OVERLAP_UNKNOWN);
    const auto unknown_overlap_ranges =
            cloud::build_segment_group_merge_ranges(overlapping_meta, 2);
    expect_segment_group_merge_ranges(unknown_overlap_ranges,
                                      {{.segment_start = 0, .segment_end = 2, .merge_way_num = 2},
                                       {.segment_start = 2, .segment_end = 4, .merge_way_num = 2},
                                       {.segment_start = 4, .segment_end = 5, .merge_way_num = 1}});

    RowsetMeta grouped_meta;
    grouped_meta.set_num_segments(5);
    grouped_meta.set_segments_overlap(NONOVERLAPPING_WITHIN_GROUP);
    grouped_meta.set_segment_group_sizes({2, 2, 1});

    const auto grouped_ranges = cloud::build_segment_group_merge_ranges(grouped_meta, 2);
    expect_segment_group_merge_ranges(grouped_ranges,
                                      {{.segment_start = 0, .segment_end = 4, .merge_way_num = 2},
                                       {.segment_start = 4, .segment_end = 5, .merge_way_num = 1}});
}

TEST_F(CloudCompactionTest, single_rowset_grouped_compaction_builds_group_range_boundaries) {
    RowsetMeta grouped_meta;
    grouped_meta.set_num_segments(5);
    grouped_meta.set_segments_overlap(NONOVERLAPPING_WITHIN_GROUP);
    grouped_meta.set_segment_group_sizes({2, 2, 1});

    const auto single_range = cloud::build_segment_group_merge_ranges(grouped_meta, 10);
    expect_segment_group_merge_ranges(single_range,
                                      {{.segment_start = 0, .segment_end = 5, .merge_way_num = 3}});

    grouped_meta.set_num_segments(10);
    grouped_meta.set_segment_group_sizes({1, 2, 3, 4});
    const auto exact_ranges = cloud::build_segment_group_merge_ranges(grouped_meta, 2);
    expect_segment_group_merge_ranges(
            exact_ranges, {{.segment_start = 0, .segment_end = 3, .merge_way_num = 2},
                           {.segment_start = 3, .segment_end = 10, .merge_way_num = 2}});

    grouped_meta.set_num_segments(15);
    grouped_meta.set_segment_group_sizes({3, 1, 4, 2, 5});
    const auto irregular_ranges = cloud::build_segment_group_merge_ranges(grouped_meta, 2);
    expect_segment_group_merge_ranges(
            irregular_ranges, {{.segment_start = 0, .segment_end = 4, .merge_way_num = 2},
                               {.segment_start = 4, .segment_end = 10, .merge_way_num = 2},
                               {.segment_start = 10, .segment_end = 15, .merge_way_num = 1}});
}

TEST_F(CloudCompactionTest, single_rowset_grouped_compaction_rejects_invalid_range_input) {
    RowsetMeta rowset_meta;
    rowset_meta.set_num_segments(5);
    rowset_meta.set_segments_overlap(OVERLAPPING);
    EXPECT_DEATH(static_cast<void>(cloud::build_segment_group_merge_ranges(rowset_meta, 1)), "");

    RowsetMeta empty_rowset_meta;
    empty_rowset_meta.set_segments_overlap(OVERLAPPING);
    EXPECT_DEATH(static_cast<void>(cloud::build_segment_group_merge_ranges(empty_rowset_meta, 2)),
                 "");

    RowsetMetaPB invalid_group_layout_pb;
    invalid_group_layout_pb.set_rowset_id(1);
    invalid_group_layout_pb.set_num_segments(5);
    invalid_group_layout_pb.set_segments_overlap_pb(NONOVERLAPPING_WITHIN_GROUP);

    RowsetMeta empty_group_layout;
    ASSERT_TRUE(empty_group_layout.init_from_pb(invalid_group_layout_pb));
    EXPECT_DEATH(static_cast<void>(cloud::build_segment_group_merge_ranges(empty_group_layout, 2)),
                 "");

    invalid_group_layout_pb.add_segment_group_sizes(2);
    invalid_group_layout_pb.add_segment_group_sizes(2);
    RowsetMeta invalid_group_layout;
    ASSERT_TRUE(invalid_group_layout.init_from_pb(invalid_group_layout_pb));
    EXPECT_DEATH(
            static_cast<void>(cloud::build_segment_group_merge_ranges(invalid_group_layout, 2)),
            "");

    invalid_group_layout_pb.clear_segment_group_sizes();
    invalid_group_layout_pb.add_segment_group_sizes(2);
    invalid_group_layout_pb.add_segment_group_sizes(0);
    invalid_group_layout_pb.add_segment_group_sizes(3);
    RowsetMeta zero_sized_group_layout;
    ASSERT_TRUE(zero_sized_group_layout.init_from_pb(invalid_group_layout_pb));
    EXPECT_DEATH(
            static_cast<void>(cloud::build_segment_group_merge_ranges(zero_sized_group_layout, 2)),
            "");
}

TEST_F(CloudCompactionTest, single_rowset_grouped_compaction_calculates_cumulative_point) {
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    CloudCumulativeCompaction compaction(_engine, tablet);
    compaction._input_rowsets = {create_rowset(Version(2, 2), 5, true, 1024)};
    compaction._output_rowset = create_rowset(Version(2, 2), 5, false, 1024);
    ASSERT_TRUE(compaction._input_rowsets.front() != nullptr);
    ASSERT_TRUE(compaction._output_rowset != nullptr);
    compaction._single_rowset_compaction_segment_group_size = 2;

    EXPECT_TRUE(compaction.should_calculate_new_cumulative_point(2));
    EXPECT_FALSE(compaction.should_calculate_new_cumulative_point(1));

    compaction._output_rowset->rowset_meta()->set_segments_overlap(NONOVERLAPPING_WITHIN_GROUP);
    compaction._output_rowset->rowset_meta()->set_segment_group_sizes({2, 2, 1});
    EXPECT_FALSE(compaction.should_calculate_new_cumulative_point(2));

    compaction._single_rowset_compaction_segment_group_size.reset();
    EXPECT_TRUE(compaction.should_calculate_new_cumulative_point(1));
}

DORIS_TEST_CONFIG(CloudCompactionTest, single_rowset_grouped_compaction_uses_selection_snapshot) {
    config::enable_cloud_single_rowset_compaction = true;
    config::cloud_single_rowset_compaction_min_segments = 4;
    config::cloud_single_rowset_compaction_segment_group_size = 2;
}

TEST_F(CloudCompactionTest, single_rowset_grouped_compaction_uses_selection_snapshot) {
    std::vector<RowsetSharedPtr> rowsets;
    auto grouped_rowset = create_rowset(Version(2, 2), 4, true, 1024);
    ASSERT_TRUE(grouped_rowset != nullptr);
    rowsets.push_back(grouped_rowset);
    for (int64_t version = 3; version <= 13; ++version) {
        auto rowset = create_rowset(Version(version, version), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(std::move(rowset));
    }

    // The tablet takes the rowsets' schema. The schema object the fixture built _tablet_meta with
    // comes from the process-wide schema cache, shared by every tablet built from an identical
    // TTabletSchema, so it is replaced rather than rewritten.
    _tablet_meta->_schema = grouped_rowset->tablet_schema();
    _tablet_meta->set_compaction_policy(std::string(CUMULATIVE_SIZE_BASED_POLICY));
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    {
        std::unique_lock wlock(tablet->get_header_lock());
        tablet->add_rowsets(std::move(rowsets), false, wlock, false);
    }

    for (const int32_t invalid_group_size : {0, 1}) {
        test::set_config(config::cloud_single_rowset_compaction_segment_group_size,
                         invalid_group_size);
        CloudCumulativeCompaction invalid_config_compaction(_engine, tablet);
        ASSERT_TRUE(invalid_config_compaction.pick_rowsets_to_compact().ok());
        EXPECT_FALSE(
                invalid_config_compaction._single_rowset_compaction_segment_group_size.has_value());
    }
    test::set_config(config::cloud_single_rowset_compaction_segment_group_size, 2);

    CloudCumulativeCompaction compaction(_engine, tablet);
    ASSERT_TRUE(compaction.pick_rowsets_to_compact().ok());
    ASSERT_EQ(compaction._input_rowsets.size(), 1);
    EXPECT_EQ(compaction._input_rowsets.front(), grouped_rowset);
    ASSERT_TRUE(compaction._single_rowset_compaction_segment_group_size.has_value());
    EXPECT_EQ(*compaction._single_rowset_compaction_segment_group_size, 2);

    test::set_config(config::enable_cloud_single_rowset_compaction, false);
    test::set_config(config::cloud_single_rowset_compaction_min_segments, 5);
    test::set_config(config::cloud_single_rowset_compaction_segment_group_size, 3);

    Compaction::MergeInputRowsetsResult result;
    ASSERT_TRUE(compaction.prepare_merge_input_rowsets(&result).ok());
    EXPECT_TRUE(compaction._single_rowset_compaction_segment_group_size.has_value());
    EXPECT_TRUE(result.is_segment_grouped);
    EXPECT_EQ(result.segment_group_size, 2);
}

DORIS_TEST_CONFIG(CloudCompactionTest,
                  single_rowset_grouped_compaction_honors_notready_policy_filter) {
    config::enable_cloud_single_rowset_compaction = true;
    config::cloud_single_rowset_compaction_min_segments = 4;
    config::enable_empty_rowset_compaction = false;
}

TEST_F(CloudCompactionTest, single_rowset_grouped_compaction_honors_notready_policy_filter) {
    std::vector<RowsetSharedPtr> rowsets;
    // Keep enough older inputs mergeable after the NOTREADY policy filters versions 11 through 20.
    for (int64_t version = 2; version <= 19; ++version) {
        auto rowset = create_rowset(Version(version, version), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(std::move(rowset));
    }
    auto filtered_grouped_rowset = create_rowset(Version(20, 20), 4, true, 1024);
    ASSERT_TRUE(filtered_grouped_rowset != nullptr);
    rowsets.push_back(filtered_grouped_rowset);

    // Replaced rather than rewritten, as in single_rowset_grouped_compaction_uses_selection_snapshot.
    _tablet_meta->_schema = filtered_grouped_rowset->tablet_schema();
    _tablet_meta->set_compaction_policy(std::string(CUMULATIVE_SIZE_BASED_POLICY));
    _tablet_meta->set_tablet_state(TABLET_NOTREADY);
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    tablet->set_alter_version(1);
    {
        std::unique_lock wlock(tablet->get_header_lock());
        tablet->add_rowsets(std::move(rowsets), false, wlock, false);
    }

    CloudCumulativeCompaction compaction(_engine, tablet);
    ASSERT_TRUE(compaction.pick_rowsets_to_compact().ok());
    ASSERT_EQ(compaction._input_rowsets.size(), 9);
    EXPECT_EQ(compaction._input_rowsets.front()->version(), Version(2, 2));
    EXPECT_EQ(compaction._input_rowsets.back()->version(), Version(10, 10));
    EXPECT_FALSE(compaction._single_rowset_compaction_segment_group_size.has_value());
}

TEST_F(CloudCompactionTest, test_truncate_rowsets_by_txn_size_empty_input) {
    std::vector<RowsetSharedPtr> rowsets;
    int64_t kept_size = 100;
    int64_t truncated_size = 50;

    size_t truncated = cloud::truncate_rowsets_by_txn_size(rowsets, kept_size, truncated_size);

    ASSERT_EQ(truncated, 0);
    ASSERT_EQ(kept_size, 0);
    ASSERT_EQ(truncated_size, 0);
    ASSERT_EQ(rowsets.size(), 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest,
                  test_truncate_rowsets_by_txn_size_single_rowset_under_limit) {
    // Set a large max size
    config::compaction_txn_max_size_bytes = 1024 * 1024 * 1024; // 1GB
}

TEST_F(CloudCompactionTest, test_truncate_rowsets_by_txn_size_single_rowset_under_limit) {
    // Create a single rowset
    std::vector<RowsetSharedPtr> rowsets;
    RowsetSharedPtr rowset1 = create_rowset(Version(2, 2), 1, false, 1024);
    ASSERT_TRUE(rowset1 != nullptr);
    rowsets.push_back(rowset1);

    int64_t kept_size = 0;
    int64_t truncated_size = 0;

    size_t truncated = cloud::truncate_rowsets_by_txn_size(rowsets, kept_size, truncated_size);

    ASSERT_EQ(truncated, 0);
    ASSERT_EQ(rowsets.size(), 1);
    ASSERT_GT(kept_size, 0);
    ASSERT_EQ(truncated_size, 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest, test_truncate_rowsets_by_txn_size_multiple_rowsets_all_fit) {
    config::compaction_txn_max_size_bytes = 1024 * 1024 * 1024; // 1GB
}

TEST_F(CloudCompactionTest, test_truncate_rowsets_by_txn_size_multiple_rowsets_all_fit) {
    std::vector<RowsetSharedPtr> rowsets;
    for (int i = 0; i < 5; i++) {
        RowsetSharedPtr rowset = create_rowset(Version(i, i), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(rowset);
    }

    int64_t kept_size = 0;
    int64_t truncated_size = 0;

    size_t truncated = cloud::truncate_rowsets_by_txn_size(rowsets, kept_size, truncated_size);

    ASSERT_EQ(truncated, 0);
    ASSERT_EQ(rowsets.size(), 5);
    ASSERT_GT(kept_size, 0);
    ASSERT_EQ(truncated_size, 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest, test_truncate_rowsets_by_txn_size_exceeds_limit) {
    // Set a very small max size to force truncation
    config::compaction_txn_max_size_bytes = 50; // 50 bytes, should keep only a few rowsets
}

TEST_F(CloudCompactionTest, test_truncate_rowsets_by_txn_size_exceeds_limit) {
    std::vector<RowsetSharedPtr> rowsets;
    for (int i = 0; i < 10; i++) {
        RowsetSharedPtr rowset = create_rowset(Version(i, i), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(rowset);
    }

    int64_t kept_size = 0;
    int64_t truncated_size = 0;

    size_t truncated = cloud::truncate_rowsets_by_txn_size(rowsets, kept_size, truncated_size);

    // Should truncate some rowsets
    ASSERT_GT(truncated, 0);
    ASSERT_LT(rowsets.size(), 10);
    ASSERT_GT(rowsets.size(), 0); // At least 1 rowset kept
    ASSERT_GT(truncated_size, 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest,
                  test_truncate_rowsets_by_txn_size_first_rowset_exceeds_limit) {
    // Set max size smaller than the first rowset's metadata size
    config::compaction_txn_max_size_bytes = 1; // 1 byte
}

TEST_F(CloudCompactionTest, test_truncate_rowsets_by_txn_size_first_rowset_exceeds_limit) {
    std::vector<RowsetSharedPtr> rowsets;
    RowsetSharedPtr rowset1 = create_rowset(Version(0, 0), 1, false, 1024);
    ASSERT_TRUE(rowset1 != nullptr);
    rowsets.push_back(rowset1);

    int64_t kept_size = 0;
    int64_t truncated_size = 0;

    size_t truncated = cloud::truncate_rowsets_by_txn_size(rowsets, kept_size, truncated_size);

    // Should keep at least 1 rowset even if it exceeds the limit
    ASSERT_EQ(truncated, 0);
    ASSERT_EQ(rowsets.size(), 1);
    ASSERT_GT(kept_size, config::compaction_txn_max_size_bytes);
    ASSERT_EQ(truncated_size, 0);
}

TEST_F(CloudCompactionTest, test_truncate_rowsets_by_txn_size_exact_boundary) {
    std::vector<RowsetSharedPtr> rowsets;
    RowsetSharedPtr rowset1 = create_rowset(Version(0, 0), 1, false, 1024);
    ASSERT_TRUE(rowset1 != nullptr);
    rowsets.push_back(rowset1);

    // Get the actual size of the first rowset
    int64_t first_kept_size = 0;
    int64_t first_truncated_size = 0;

    std::vector<RowsetSharedPtr> temp_rowsets = {rowset1};
    cloud::truncate_rowsets_by_txn_size(temp_rowsets, first_kept_size, first_truncated_size);

    // Add more rowsets
    for (int i = 1; i < 5; i++) {
        RowsetSharedPtr rowset = create_rowset(Version(i, i), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(rowset);
    }

    // Set max size to exactly the size of first rowset
    test::set_config(config::compaction_txn_max_size_bytes, first_kept_size);

    int64_t kept_size = 0;
    int64_t truncated_size = 0;

    size_t truncated = cloud::truncate_rowsets_by_txn_size(rowsets, kept_size, truncated_size);

    // Should keep only 1 rowset at the boundary
    ASSERT_EQ(rowsets.size(), 1);
    ASSERT_EQ(truncated, 4);
    ASSERT_EQ(kept_size, first_kept_size);
    ASSERT_GT(truncated_size, 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest, test_truncate_rowsets_by_txn_size_output_parameters) {
    config::compaction_txn_max_size_bytes = 1024 * 1024;
}

TEST_F(CloudCompactionTest, test_truncate_rowsets_by_txn_size_output_parameters) {
    std::vector<RowsetSharedPtr> rowsets;
    for (int i = 0; i < 3; i++) {
        RowsetSharedPtr rowset = create_rowset(Version(i, i), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(rowset);
    }

    int64_t kept_size = 0;
    int64_t truncated_size = 0;

    size_t truncated = cloud::truncate_rowsets_by_txn_size(rowsets, kept_size, truncated_size);

    // Verify output parameters are set correctly
    ASSERT_EQ(truncated, 0); // All rowsets fit
    ASSERT_EQ(rowsets.size(), 3);
    ASSERT_GT(kept_size, 0);
    ASSERT_EQ(truncated_size, 0);
}

TEST_F(CloudCompactionTest, test_apply_txn_size_truncation_and_log_empty_input) {
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    TestableCloudCompaction compaction(_engine, tablet);

    // Test with empty input rowsets
    std::vector<RowsetSharedPtr> empty_rowsets;
    compaction.set_input_rowsets(empty_rowsets);

    size_t truncated = compaction.test_apply_txn_size_truncation_and_log("test_compaction");

    ASSERT_EQ(truncated, 0);
    ASSERT_EQ(compaction.get_input_rowsets().size(), 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest, test_apply_txn_size_truncation_and_log_no_truncation) {
    // Set a large max size
    config::compaction_txn_max_size_bytes = 1024 * 1024 * 1024; // 1GB
}

TEST_F(CloudCompactionTest, test_apply_txn_size_truncation_and_log_no_truncation) {
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    TestableCloudCompaction compaction(_engine, tablet);

    // Create rowsets that fit within the limit
    std::vector<RowsetSharedPtr> rowsets;
    for (int i = 0; i < 3; i++) {
        RowsetSharedPtr rowset = create_rowset(Version(i, i), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(rowset);
    }

    compaction.set_input_rowsets(rowsets);

    size_t truncated = compaction.test_apply_txn_size_truncation_and_log("test_compaction");

    ASSERT_EQ(truncated, 0);
    ASSERT_EQ(compaction.get_input_rowsets().size(), 3);
}

DORIS_TEST_CONFIG(CloudCompactionTest, test_apply_txn_size_truncation_and_log_with_truncation) {
    // Set a small max size to force truncation
    config::compaction_txn_max_size_bytes = 100; // Very small to force truncation
}

TEST_F(CloudCompactionTest, test_apply_txn_size_truncation_and_log_with_truncation) {
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    TestableCloudCompaction compaction(_engine, tablet);

    // Create multiple rowsets
    std::vector<RowsetSharedPtr> rowsets;
    for (int i = 0; i < 10; i++) {
        RowsetSharedPtr rowset = create_rowset(Version(i, i), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(rowset);
    }

    compaction.set_input_rowsets(rowsets);

    size_t truncated = compaction.test_apply_txn_size_truncation_and_log("test_compaction");

    // Should have truncated some rowsets
    ASSERT_GT(truncated, 0);
    ASSERT_LT(compaction.get_input_rowsets().size(), 10);
    ASSERT_GT(compaction.get_input_rowsets().size(), 0);
}

DORIS_TEST_CONFIG(CloudCompactionTest, test_apply_txn_size_truncation_and_log_version_range) {
    // Set a size that will keep first 5 rowsets
    config::compaction_txn_max_size_bytes = 100; // Small enough to truncate
}

TEST_F(CloudCompactionTest, test_apply_txn_size_truncation_and_log_version_range) {
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    TestableCloudCompaction compaction(_engine, tablet);

    // Create rowsets with consecutive versions
    std::vector<RowsetSharedPtr> rowsets;
    for (int i = 10; i < 20; i++) {
        RowsetSharedPtr rowset = create_rowset(Version(i, i), 1, false, 1024);
        ASSERT_TRUE(rowset != nullptr);
        rowsets.push_back(rowset);
    }

    compaction.set_input_rowsets(rowsets);

    size_t truncated = compaction.test_apply_txn_size_truncation_and_log("base_compaction");

    if (truncated > 0) {
        // Verify that the version range is adjusted correctly
        ASSERT_GT(compaction.get_input_rowsets().size(), 0);
        // First rowset should still start at version 10
        ASSERT_EQ(compaction.get_input_rowsets().front()->start_version(), 10);
        // Last rowset version should be less than 19
        ASSERT_LT(compaction.get_input_rowsets().back()->end_version(), 20);
    }
}

DORIS_TEST_CONFIG(CloudCompactionTest, test_apply_txn_size_truncation_and_log_single_large_rowset) {
    // Set max size smaller than the rowset's metadata size
    config::compaction_txn_max_size_bytes = 1;
}

TEST_F(CloudCompactionTest, test_apply_txn_size_truncation_and_log_single_large_rowset) {
    CloudTabletSPtr tablet = std::make_shared<CloudTablet>(_engine, _tablet_meta);
    TestableCloudCompaction compaction(_engine, tablet);

    // Create a single large rowset
    std::vector<RowsetSharedPtr> rowsets;
    RowsetSharedPtr rowset = create_rowset(Version(0, 0), 1, false, 1024 * 1024);
    ASSERT_TRUE(rowset != nullptr);
    rowsets.push_back(rowset);

    compaction.set_input_rowsets(rowsets);

    size_t truncated = compaction.test_apply_txn_size_truncation_and_log("cumu_compaction");

    // Should keep at least 1 rowset even if it exceeds the limit
    ASSERT_EQ(truncated, 0);
    ASSERT_EQ(compaction.get_input_rowsets().size(), 1);
}

TEST_F(CloudCompactionTest, expired_foreign_owner_does_not_displace_local_compaction) {
    test::set_config(config::enable_compaction_rw_separation, true);
    _cluster_info->set_cloud_compute_group_id("local");
    _cluster_info->set_cluster_status("other", cloud::ClusterStatus::NORMAL, UnixMillis());
    CloudTabletMgr mgr(_engine);
    auto make_tablet = [&](int64_t id, const std::string& owner, int64_t score) {
        auto tablet = std::make_shared<CloudTablet>(_engine,
                                                    create_cloud_compaction_test_tablet_meta(id));
        tablet->tablet_meta()->set_disable_auto_compaction(false);
        tablet->_approximate_cumu_num_deltas = score;
        tablet->set_last_active_cluster_info(owner, UnixMillis());
        mgr.put_tablet_for_UT(tablet);
        return tablet;
    };
    auto local = make_tablet(21001, "local", 3);
    auto foreign = make_tablet(21002, "other", 50);
    CompactionScoreStats stats;
    std::vector<CloudTabletSPtr> tablets;
    auto pick = [&](int n) {
        return mgr.get_topn_tablets_to_compact(
                n, CompactionType::CUMULATIVE_COMPACTION, [](CloudTablet*) { return false; },
                &tablets, &stats);
    };
    ASSERT_TRUE(pick(1).ok());
    EXPECT_EQ(stats.max_score, 50);
    EXPECT_EQ(tablets, std::vector<CloudTabletSPtr> {local});
    // With capacity to spare, recheck an expired owner so a change of writer is discovered.
    ASSERT_TRUE(pick(2).ok());
    EXPECT_EQ(tablets, (std::vector<CloudTabletSPtr> {local, foreign}));
    foreign->last_sync_rowsets_time_s = UnixSeconds();
    ASSERT_TRUE(pick(2).ok());
    EXPECT_EQ(tablets, std::vector<CloudTabletSPtr> {local});
}

TEST_F(CloudCompactionTest, zombie_tablet_excluded_from_score_and_candidates) {
    auto filter_out = [](CloudTablet* t) { return false; };
    CloudTabletMgr mgr(_engine);

    auto make_tablet = [&](int64_t tablet_id, TabletState state, bool has_alter_job,
                           int64_t cumu_deltas) {
        TabletMetaSharedPtr meta(new TabletMeta(
                1, 2, 15673, 15674, 4, 5, TTabletSchema(), 6, {{7, 8}}, UniqueId(9, 10),
                TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));
        meta->_tablet_id = tablet_id;
        meta->set_tablet_state(state);
        auto tablet = std::make_shared<CloudTablet>(_engine, meta);
        tablet->set_has_active_alter_job(has_alter_job);
        tablet->_approximate_cumu_num_deltas = cumu_deltas;
        tablet->tablet_meta()->set_disable_auto_compaction(false);
        mgr.put_tablet_for_UT(tablet);
        return tablet;
    };

    // A normal running tablet with a low score
    auto running = make_tablet(20001, TABLET_RUNNING, true, 3);
    // An in-progress schema change new tablet: NOT_READY with an active alter job
    auto live_shadow = make_tablet(20002, TABLET_NOTREADY, true, 50);
    // An abandoned shadow tablet: NOT_READY whose alter job has been cancelled
    auto zombie = make_tablet(20003, TABLET_NOTREADY, false, 551);

    ASSERT_FALSE(live_shadow->is_zombie_tablet());
    ASSERT_TRUE(zombie->is_zombie_tablet());

    CompactionScoreStats score_stats;
    std::vector<std::shared_ptr<CloudTablet>> tablets;
    Status st = mgr.get_topn_tablets_to_compact(10, CompactionType::CUMULATIVE_COMPACTION,
                                                filter_out, &tablets, &score_stats);
    ASSERT_EQ(st, Status::OK());
    // The zombie contributes to neither the max score nor the candidates, while
    // the in-progress schema change new tablet still counts
    ASSERT_EQ(score_stats.max_score, 50);
    ASSERT_EQ(tablets.size(), 2);
    ASSERT_EQ(tablets[0]->tablet_id(), 20002);
    for (auto& t : tablets) {
        ASSERT_NE(t->tablet_id(), 20003);
    }

    // Once the alter job of the live shadow is gone as well, it becomes a zombie
    // too and the max score falls back to the running tablet
    live_shadow->set_has_active_alter_job(false);
    st = mgr.get_topn_tablets_to_compact(10, CompactionType::CUMULATIVE_COMPACTION, filter_out,
                                         &tablets, &score_stats);
    ASSERT_EQ(st, Status::OK());
    ASSERT_EQ(score_stats.max_score, 3);
    ASSERT_EQ(tablets.size(), 1);
    ASSERT_EQ(tablets[0]->tablet_id(), 20001);
}
} // namespace doris
