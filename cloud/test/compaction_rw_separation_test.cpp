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

#include <brpc/controller.h>
#include <gen_cpp/cloud.pb.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "common/config.h"
#include "common/defer.h"
#include "cpp/sync_point.h"
#include "meta-service/meta_service.h"
#include "meta-store/keys.h"
#include "mock_resource_manager.h"

namespace doris::cloud {
// External functions from meta_service_test.cpp
extern std::unique_ptr<MetaServiceProxy> get_meta_service();
extern void create_tablet(MetaServiceProxy* meta_service, int64_t table_id, int64_t index_id,
                          int64_t partition_id, int64_t tablet_id);
extern doris::RowsetMetaCloudPB create_rowset(int64_t txn_id, int64_t tablet_id, int partition_id,
                                              int64_t version, int num_rows);

namespace {

constexpr int64_t kDbId = 1; // create_tablet() puts tablets in db 1
constexpr int64_t kTableId = 9100;
constexpr int64_t kIndexId = 9101;
constexpr int64_t kPartitionId = 9102;

// writer-a and writer-b are compute clusters. "ambiguous-node" is registered in both, so its
// loads cannot be attributed to a cluster.
void put_writer_instance(MetaServiceProxy* meta_service) {
    InstanceInfoPB instance;
    instance.set_instance_id(mock_instance);
    for (const std::string cluster_id : {"writer-a", "writer-b"}) {
        auto* cluster = instance.add_clusters();
        cluster->set_cluster_id(cluster_id);
        cluster->set_type(ClusterPB::COMPUTE);
        cluster->add_nodes()->set_cloud_unique_id(cluster_id + "-node");
        cluster->add_nodes()->set_cloud_unique_id("ambiguous-node");
    }
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(meta_service->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(instance_key({mock_instance}), instance.SerializeAsString());
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
}

int64_t begin_txn(MetaServiceProxy* meta_service, const std::string& label) {
    brpc::Controller cntl;
    BeginTxnRequest req;
    BeginTxnResponse res;
    req.set_cloud_unique_id("writer-a-node");
    auto* txn_info = req.mutable_txn_info();
    txn_info->set_db_id(kDbId);
    txn_info->set_label(label);
    txn_info->add_table_ids(kTableId);
    txn_info->set_timeout_ms(36000);
    meta_service->begin_txn(&cntl, &req, &res, nullptr);
    EXPECT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    return res.txn_id();
}

// Commits a load rowset to the tablet from the BE with the given cloud_unique_id.
// num_segments == 0 with delete_predicate models a DELETE; without it, an empty load.
doris::RowsetMetaCloudPB commit_load_rowset(MetaServiceProxy* meta_service, int64_t txn_id,
                                            int64_t tablet_id, const std::string& cloud_unique_id,
                                            int num_segments = 1, bool delete_predicate = false) {
    auto rowset = create_rowset(txn_id, tablet_id, kPartitionId, -1, 100);
    rowset.set_num_segments(num_segments);
    if (delete_predicate) {
        rowset.mutable_delete_predicate()->set_version(1);
    }
    for (bool prepare : {true, false}) {
        brpc::Controller cntl;
        CreateRowsetRequest req;
        CreateRowsetResponse res;
        req.set_cloud_unique_id(cloud_unique_id);
        req.mutable_rowset_meta()->CopyFrom(rowset);
        if (prepare) {
            meta_service->prepare_rowset(&cntl, &req, &res, nullptr);
        } else {
            meta_service->commit_rowset(&cntl, &req, &res, nullptr);
        }
        EXPECT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    return rowset;
}

doris::RowsetMetaCloudPB get_tmp_rowset(MetaServiceProxy* meta_service, int64_t txn_id,
                                        int64_t tablet_id) {
    std::unique_ptr<Transaction> txn;
    EXPECT_EQ(meta_service->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string value;
    EXPECT_EQ(txn->get(meta_rowset_tmp_key({mock_instance, txn_id, tablet_id}), &value),
              TxnErrorCode::TXN_OK);
    doris::RowsetMetaCloudPB rowset;
    EXPECT_TRUE(rowset.ParseFromString(value));
    return rowset;
}

// Returns every visible rowset of the tablet, the initial one included.
std::vector<doris::RowsetMetaCloudPB> get_visible_rowsets(MetaServiceProxy* meta_service,
                                                          int64_t tablet_id) {
    std::unique_ptr<Transaction> txn;
    EXPECT_EQ(meta_service->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::unique_ptr<RangeGetIterator> it;
    EXPECT_EQ(txn->get(meta_rowset_key({mock_instance, tablet_id, 0}),
                       meta_rowset_key({mock_instance, tablet_id, INT64_MAX}), &it),
              TxnErrorCode::TXN_OK);
    std::vector<doris::RowsetMetaCloudPB> rowsets;
    while (it->has_next()) {
        auto [k, v] = it->next();
        EXPECT_TRUE(rowsets.emplace_back().ParseFromArray(v.data(), v.size()));
    }
    return rowsets;
}

TabletStatsPB get_aggregate_stats(MetaServiceProxy* meta_service, int64_t tablet_id) {
    std::unique_ptr<Transaction> txn;
    EXPECT_EQ(meta_service->txn_kv()->create_txn(&txn), TxnErrorCode::TXN_OK);
    std::string value;
    EXPECT_EQ(
            txn->get(stats_tablet_key({mock_instance, kTableId, kIndexId, kPartitionId, tablet_id}),
                     &value),
            TxnErrorCode::TXN_OK);
    TabletStatsPB stats;
    EXPECT_TRUE(stats.ParseFromString(value));
    return stats;
}

CommitTxnResponse commit_txn(MetaServiceProxy* meta_service, int64_t txn_id, bool lazy) {
    brpc::Controller cntl;
    CommitTxnRequest req;
    CommitTxnResponse res;
    req.set_cloud_unique_id("writer-a-node");
    req.set_db_id(kDbId);
    req.set_txn_id(txn_id);
    req.set_is_2pc(false);
    req.set_enable_txn_lazy_commit(lazy);
    meta_service->commit_txn(&cntl, &req, &res, nullptr);
    return res;
}

// One tablet of a load, the BE that writes it, and the owner it should end with ("" for none).
struct LoadCase {
    int64_t tablet_id;
    std::string cloud_unique_id;
    int num_segments;
    bool delete_predicate;
    std::string expected_owner;
};

std::vector<LoadCase> load_cases(int64_t tablet_id_base) {
    return {
            {tablet_id_base, "writer-a-node", 1, false, "writer-a"},
            // A DELETE writes no segment but changes the data.
            {tablet_id_base + 1, "writer-b-node", 0, true, "writer-b"},
            // An empty load does not change the data, so it keeps the previous owner (none).
            {tablet_id_base + 2, "writer-a-node", 0, false, ""},
            // A BE that is in no compute cluster, or in more than one, owns nothing.
            {tablet_id_base + 3, "unknown-node", 1, false, ""},
            {tablet_id_base + 4, "ambiguous-node", 1, false, ""},
    };
}

void check_load_owner(bool lazy) {
    auto meta_service = get_meta_service();
    const bool old_enable_lazy_commit = config::enable_cloud_txn_lazy_commit;
    const int old_lazy_threshold = config::txn_lazy_commit_rowsets_thresold;
    const int old_fuzzy_possibility = config::cloud_txn_lazy_commit_fuzzy_possibility;
    auto* sp = SyncPoint::get_instance();
    DORIS_CLOUD_DEFER {
        config::enable_cloud_txn_lazy_commit = old_enable_lazy_commit;
        config::txn_lazy_commit_rowsets_thresold = old_lazy_threshold;
        config::cloud_txn_lazy_commit_fuzzy_possibility = old_fuzzy_possibility;
        sp->clear_all_call_backs();
        sp->disable_processing();
    };
    bool lazy_committed = false;
    sp->set_call_back("commit_txn_eventually::finish", [&](auto&&) { lazy_committed = true; });
    sp->enable_processing();
    if (lazy) {
        config::enable_cloud_txn_lazy_commit = true;
        config::txn_lazy_commit_rowsets_thresold = 0;
        config::cloud_txn_lazy_commit_fuzzy_possibility = 100;
    } else {
        config::cloud_txn_lazy_commit_fuzzy_possibility = 0;
    }
    ASSERT_NO_FATAL_FAILURE(put_writer_instance(meta_service.get()));

    const auto cases = load_cases(lazy ? 9300 : 9200);
    for (const auto& c : cases) {
        ASSERT_NO_FATAL_FAILURE(
                create_tablet(meta_service.get(), kTableId, kIndexId, kPartitionId, c.tablet_id));
    }
    const int64_t txn_id = begin_txn(meta_service.get(), lazy ? "lazy_load" : "load");
    for (const auto& c : cases) {
        commit_load_rowset(meta_service.get(), txn_id, c.tablet_id, c.cloud_unique_id,
                           c.num_segments, c.delete_predicate);
        // commit_rowset stamps the writer into the tmp rowset.
        EXPECT_EQ(get_tmp_rowset(meta_service.get(), txn_id, c.tablet_id)
                          .load_writer_cloud_unique_id(),
                  c.cloud_unique_id);
    }

    auto res = commit_txn(meta_service.get(), txn_id, lazy);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    EXPECT_EQ(lazy_committed, lazy);

    for (const auto& c : cases) {
        auto stats = get_aggregate_stats(meta_service.get(), c.tablet_id);
        EXPECT_EQ(stats.last_active_cluster_id(), c.expected_owner) << c.tablet_id;
        EXPECT_EQ(stats.has_last_active_time_ms(), !c.expected_owner.empty()) << c.tablet_id;
        // The writer never reaches a visible rowset.
        auto rowsets = get_visible_rowsets(meta_service.get(), c.tablet_id);
        ASSERT_EQ(rowsets.size(), 2) << c.tablet_id;
        for (const auto& rowset : rowsets) {
            EXPECT_FALSE(rowset.has_load_writer_cloud_unique_id()) << c.tablet_id;
        }
    }

    // A later load from another cluster moves the owner.
    const int64_t next_txn_id = begin_txn(meta_service.get(), lazy ? "lazy_load_2" : "load_2");
    commit_load_rowset(meta_service.get(), next_txn_id, cases[0].tablet_id, "writer-b-node");
    res = commit_txn(meta_service.get(), next_txn_id, lazy);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    EXPECT_EQ(get_aggregate_stats(meta_service.get(), cases[0].tablet_id).last_active_cluster_id(),
              "writer-b");
}

} // namespace

TEST(CompactionRWSeparationTest, CommitTxnSetsOwnerFromLoadWriter) {
    check_load_owner(false);
}

TEST(CompactionRWSeparationTest, LazyCommitTxnSetsOwnerFromLoadWriter) {
    check_load_owner(true);
}

TEST(CompactionRWSeparationTest, JobRowsetDoesNotRecordWriter) {
    auto meta_service = get_meta_service();
    constexpr int64_t tablet_id = 9400;
    ASSERT_NO_FATAL_FAILURE(
            create_tablet(meta_service.get(), kTableId, kIndexId, kPartitionId, tablet_id));
    // Compaction and schema change output rowsets are written under a tablet job. Their writer
    // must not be recorded: they become visible without commit_txn, which would clear it.
    {
        brpc::Controller cntl;
        StartTabletJobRequest req;
        StartTabletJobResponse res;
        req.set_cloud_unique_id("writer-a-node");
        req.mutable_job()->mutable_idx()->set_tablet_id(tablet_id);
        auto* compaction = req.mutable_job()->add_compaction();
        compaction->set_id("compaction-job");
        compaction->set_initiator("be");
        compaction->set_type(TabletCompactionJobPB::CUMULATIVE);
        compaction->set_base_compaction_cnt(0);
        compaction->set_cumulative_compaction_cnt(0);
        compaction->set_expiration(time(nullptr) + 30);
        compaction->set_lease(time(nullptr) + 20);
        meta_service->start_tablet_job(&cntl, &req, &res, nullptr);
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    auto rowset = create_rowset(9401, tablet_id, kPartitionId, 2, 100);
    for (bool prepare : {true, false}) {
        brpc::Controller cntl;
        CreateRowsetRequest req;
        CreateRowsetResponse res;
        req.set_cloud_unique_id("writer-a-node");
        req.set_tablet_job_id("compaction-job");
        req.mutable_rowset_meta()->CopyFrom(rowset);
        if (prepare) {
            meta_service->prepare_rowset(&cntl, &req, &res, nullptr);
        } else {
            meta_service->commit_rowset(&cntl, &req, &res, nullptr);
        }
        ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    }
    EXPECT_FALSE(
            get_tmp_rowset(meta_service.get(), 9401, tablet_id).has_load_writer_cloud_unique_id());
}

TEST(CompactionRWSeparationTest, CommitTxnWithoutInstanceSkipsOwner) {
    // The owner only steers compaction: a load whose writers cannot be resolved still commits.
    auto meta_service = get_meta_service();
    constexpr int64_t tablet_id = 9500;
    ASSERT_NO_FATAL_FAILURE(
            create_tablet(meta_service.get(), kTableId, kIndexId, kPartitionId, tablet_id));
    const int64_t txn_id = begin_txn(meta_service.get(), "load_without_instance");
    commit_load_rowset(meta_service.get(), txn_id, tablet_id, "writer-a-node");
    auto res = commit_txn(meta_service.get(), txn_id, false);
    ASSERT_EQ(res.status().code(), MetaServiceCode::OK) << res.status().msg();
    EXPECT_FALSE(get_aggregate_stats(meta_service.get(), tablet_id).has_last_active_cluster_id());
}

} // namespace doris::cloud
