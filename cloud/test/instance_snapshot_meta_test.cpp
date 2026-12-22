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

#include "meta-store/instance_snapshot_meta.h"

#include <gen_cpp/cloud.pb.h>
#include <gtest/gtest.h>

#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "common/logging.h"
#include "meta-service/meta_service.h"
#include "meta-store/keys.h"
#include "meta-store/mem_txn_kv.h"
#include "meta-store/versionstamp.h"
#include "resource-manager/resource_manager.h"

using namespace doris::cloud;

int main(int argc, char** argv) {
    config::log_dir = "./log/";
    if (!doris::cloud::init_glog("instance_snapshot_meta_test")) {
        std::cerr << "failed to init glog" << std::endl;
        return -1;
    }
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

namespace {

InstanceInfoPB make_instance(
        const std::string& id,
        MultiVersionStatus mv_status = MultiVersionStatus::MULTI_VERSION_DISABLED,
        const std::string& source_id = "", const std::string& source_snap_id = "",
        InstanceInfoPB::Status status = InstanceInfoPB::NORMAL,
        SnapshotCompactStatus compact_status = SnapshotCompactStatus::SNAPSHOT_COMPACT_UNSTARTED) {
    InstanceInfoPB pb;
    pb.set_instance_id(id);
    pb.set_status(status);
    pb.set_multi_version_status(mv_status);
    if (!source_id.empty()) {
        pb.set_source_instance_id(source_id);
        pb.set_source_snapshot_id(source_snap_id);
    }
    if (compact_status != SnapshotCompactStatus::SNAPSHOT_COMPACT_UNSTARTED) {
        pb.set_snapshot_compact_status(compact_status);
    }
    return pb;
}

void put_instance(TxnKv* txn_kv, const InstanceInfoPB& pb) {
    std::unique_ptr<Transaction> txn;
    ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
    txn->put(instance_key(pb.instance_id()), pb.SerializeAsString());
    ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
}

} // namespace

TEST(InstanceSnapshotMetaTest, InitLoadsMultiVersionAndSourceSnapshotInfo) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    const Versionstamp vs_a(1000, 1);
    const Versionstamp vs_b(2000, 2);

    put_instance(txn_kv.get(), make_instance("inst_a", MultiVersionStatus::MULTI_VERSION_ENABLED));
    put_instance(txn_kv.get(), make_instance("inst_b", MultiVersionStatus::MULTI_VERSION_READ_WRITE,
                                             "inst_a", vs_a.to_string(), InstanceInfoPB::DELETED));
    put_instance(txn_kv.get(), make_instance("inst_c", MultiVersionStatus::MULTI_VERSION_WRITE_ONLY,
                                             "inst_b", vs_b.to_string()));
    put_instance(txn_kv.get(),
                 make_instance("inst_compacted", MultiVersionStatus::MULTI_VERSION_READ_WRITE,
                               "inst_a", vs_a.to_string(), InstanceInfoPB::NORMAL,
                               SnapshotCompactStatus::SNAPSHOT_COMPACT_DONE));

    InstanceSnapshotMeta meta(txn_kv);
    ASSERT_EQ(meta.init(), 0);

    EXPECT_TRUE(meta.is_version_read_enabled("inst_a"));
    EXPECT_TRUE(meta.is_version_write_enabled("inst_a"));
    EXPECT_TRUE(meta.is_version_read_enabled("inst_b"));
    EXPECT_TRUE(meta.is_version_write_enabled("inst_b"));
    EXPECT_FALSE(meta.is_version_read_enabled("inst_c"));
    EXPECT_TRUE(meta.is_version_write_enabled("inst_c"));
    EXPECT_FALSE(meta.is_version_read_enabled("unknown"));
    EXPECT_FALSE(meta.is_version_write_enabled("unknown"));

    std::string src;
    Versionstamp vs;
    EXPECT_FALSE(meta.get_source_snapshot_info("inst_a", &src, &vs));

    // Deleted intermediate tombstone keeps its clone lineage after init().
    ASSERT_TRUE(meta.get_source_snapshot_info("inst_b", &src, &vs));
    EXPECT_EQ(src, "inst_a");
    EXPECT_EQ(vs, vs_a);

    ASSERT_TRUE(meta.get_source_snapshot_info("inst_c", &src, &vs));
    EXPECT_EQ(src, "inst_b");
    EXPECT_EQ(vs, vs_b);

    // Compacted instance should not expose a source snapshot link.
    EXPECT_FALSE(meta.get_source_snapshot_info("inst_compacted", &src, &vs));
}

TEST(InstanceSnapshotMetaTest, RefreshCloneChainLoadsMultiHopIncludingDeletedTombstone) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    const Versionstamp vs_a(100);
    const Versionstamp vs_b(200);

    auto inst_a = make_instance("A", MultiVersionStatus::MULTI_VERSION_READ_WRITE);
    auto inst_b = make_instance("B", MultiVersionStatus::MULTI_VERSION_READ_WRITE, "A",
                                vs_a.to_string(), InstanceInfoPB::DELETED);
    auto inst_c =
            make_instance("C", MultiVersionStatus::MULTI_VERSION_READ_WRITE, "B", vs_b.to_string());
    put_instance(txn_kv.get(), inst_a);
    put_instance(txn_kv.get(), inst_b);
    put_instance(txn_kv.get(), inst_c);

    // Without calling init(), refresh_clone_chain("C") loads C -> B(DELETED) -> A.
    InstanceSnapshotMeta meta(txn_kv);
    ASSERT_EQ(meta.refresh_clone_chain("C"), 0);

    std::string src;
    Versionstamp vs;
    ASSERT_TRUE(meta.get_source_snapshot_info("C", &src, &vs));
    EXPECT_EQ(src, "B");
    EXPECT_EQ(vs, vs_b);

    ASSERT_TRUE(meta.get_source_snapshot_info("B", &src, &vs));
    EXPECT_EQ(src, "A");
    EXPECT_EQ(vs, vs_a);

    EXPECT_FALSE(meta.get_source_snapshot_info("A", &src, &vs));
    EXPECT_TRUE(meta.is_version_read_enabled("A"));
}

TEST(InstanceSnapshotMetaTest, RefreshInstance) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    const Versionstamp vs_1(555, 3);
    auto inst = make_instance("inst_1", MultiVersionStatus::MULTI_VERSION_WRITE_ONLY, "src_1",
                              vs_1.to_string());
    put_instance(txn_kv.get(), inst);

    InstanceSnapshotMeta meta(txn_kv);
    auto [err, msg] = meta.refresh_instance("inst_1");
    ASSERT_EQ(err, TxnErrorCode::TXN_OK) << msg;
    EXPECT_FALSE(meta.is_version_read_enabled("inst_1"));
    EXPECT_TRUE(meta.is_version_write_enabled("inst_1"));

    std::string src;
    Versionstamp vs;
    ASSERT_TRUE(meta.get_source_snapshot_info("inst_1", &src, &vs));
    EXPECT_EQ(src, "src_1");
    EXPECT_EQ(vs, vs_1);
}

TEST(InstanceSnapshotMetaTest, CommitAndRefreshWithPublishesOnlyOnSuccess) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    InstanceSnapshotMeta meta(txn_kv);
    auto inst = make_instance("inst_commit", MultiVersionStatus::MULTI_VERSION_READ_WRITE);
    const std::string key = instance_key(inst.instance_id());

    // Trigger a write-write conflict so txn->commit() returns TXN_CONFLICT.
    std::unique_ptr<Transaction> conflicting_txn;
    ASSERT_EQ(txn_kv->create_txn(&conflicting_txn), TxnErrorCode::TXN_OK);
    std::string val;
    ASSERT_EQ(conflicting_txn->get(key, &val), TxnErrorCode::TXN_KEY_NOT_FOUND);
    put_instance(txn_kv.get(), make_instance("inst_commit"));
    conflicting_txn->put(key, inst.SerializeAsString());

    ASSERT_EQ(meta.commit_and_refresh_with("inst_commit", inst,
                                           [&]() { return conflicting_txn->commit(); }),
              TxnErrorCode::TXN_CONFLICT);
    EXPECT_FALSE(meta.is_version_write_enabled("inst_commit"));

    std::unique_ptr<Transaction> ok_txn;
    ASSERT_EQ(txn_kv->create_txn(&ok_txn), TxnErrorCode::TXN_OK);
    ok_txn->put(key, inst.SerializeAsString());
    ASSERT_EQ(meta.commit_and_refresh_with("inst_commit", inst, [&]() { return ok_txn->commit(); }),
              TxnErrorCode::TXN_OK);
    EXPECT_TRUE(meta.is_version_write_enabled("inst_commit"));
}

TEST(InstanceSnapshotMetaTest, CommitAndRefreshPublishesMultipleCaches) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    ResourceManager resource_mgr(txn_kv);
    InstanceSnapshotMeta meta(txn_kv);

    auto make_bootstrapped_instance = [](const std::string& id, const std::string& cuid) {
        auto inst = make_instance(id, MultiVersionStatus::MULTI_VERSION_READ_WRITE);
        auto* cluster = inst.add_clusters();
        cluster->set_type(ClusterPB::SQL);
        cluster->set_cluster_id("sql_cluster_id");
        cluster->set_cluster_name("sql_cluster");
        auto* node = cluster->add_nodes();
        node->set_cloud_unique_id(cuid);
        node->set_ip("127.0.0.1");
        node->set_edit_log_port(9010);
        return inst;
    };

    // Conflict should publish to neither cache.
    auto inst1 = make_bootstrapped_instance("inst_multi_1", "1:inst_multi_1:fe");
    const std::string key1 = instance_key(inst1.instance_id());
    std::unique_ptr<Transaction> conflicting_txn;
    ASSERT_EQ(txn_kv->create_txn(&conflicting_txn), TxnErrorCode::TXN_OK);
    std::string val;
    ASSERT_EQ(conflicting_txn->get(key1, &val), TxnErrorCode::TXN_KEY_NOT_FOUND);
    put_instance(txn_kv.get(), make_instance("inst_multi_1"));
    conflicting_txn->put(key1, inst1.SerializeAsString());

    ASSERT_EQ(commit_and_refresh(*conflicting_txn, "inst_multi_1", inst1, resource_mgr, meta),
              TxnErrorCode::TXN_CONFLICT);
    std::vector<NodeInfo> nodes;
    EXPECT_FALSE(resource_mgr.get_node("1:inst_multi_1:fe", &nodes).empty());
    EXPECT_FALSE(meta.is_version_write_enabled("inst_multi_1"));

    // Success publishes to both caches in a single commit.
    std::unique_ptr<Transaction> ok_txn1;
    ASSERT_EQ(txn_kv->create_txn(&ok_txn1), TxnErrorCode::TXN_OK);
    ok_txn1->put(key1, inst1.SerializeAsString());
    ASSERT_EQ(commit_and_refresh(*ok_txn1, "inst_multi_1", inst1, resource_mgr, meta),
              TxnErrorCode::TXN_OK);
    nodes.clear();
    EXPECT_EQ(resource_mgr.get_node("1:inst_multi_1:fe", &nodes), "");
    ASSERT_EQ(nodes.size(), 1);
    EXPECT_EQ(nodes[0].instance_id, "inst_multi_1");
    EXPECT_TRUE(meta.is_version_write_enabled("inst_multi_1"));
}

TEST(InstanceSnapshotMetaTest, RefreshCloneChainErasesMissingAncestor) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    const Versionstamp vs_a(100);
    auto inst_a = make_instance("A", MultiVersionStatus::MULTI_VERSION_READ_WRITE);
    auto inst_b =
            make_instance("B", MultiVersionStatus::MULTI_VERSION_READ_WRITE, "A", vs_a.to_string());
    put_instance(txn_kv.get(), inst_b);

    InstanceSnapshotMeta meta(txn_kv);
    meta.update_instance("A", inst_a);
    ASSERT_TRUE(meta.is_version_read_enabled("A"));

    // Ancestor A is missing in KV; refresh_clone_chain("B") should evict the stale A entry.
    ASSERT_EQ(meta.refresh_clone_chain("B"), 0);
    EXPECT_FALSE(meta.is_version_read_enabled("A"));
    std::string src;
    Versionstamp vs;
    ASSERT_TRUE(meta.get_source_snapshot_info("B", &src, &vs));
    EXPECT_EQ(src, "A");
    EXPECT_EQ(vs, vs_a);
}

TEST(InstanceSnapshotMetaTest, MetaServiceStandaloneAndSharedSnapshotMeta) {
    auto txn_kv = std::make_shared<MemTxnKv>();
    ASSERT_EQ(txn_kv->init(), 0);

    const std::string id = "ms_meta_inst";
    put_instance(txn_kv.get(), make_instance(id, MultiVersionStatus::MULTI_VERSION_READ_WRITE));

    auto resource_mgr = std::make_shared<ResourceManager>(txn_kv);
    auto rate_limiter = std::make_shared<RateLimiter>();
    auto snapshot_mgr = std::make_shared<SnapshotManager>(txn_kv);

    // 4-arg standalone overload creates a non-null private InstanceSnapshotMeta shared with
    // TxnLazyCommitter, without pre-scanning KV until explicitly refreshed.
    MetaServiceImpl standalone(txn_kv, resource_mgr, rate_limiter, snapshot_mgr);
    ASSERT_NE(standalone.snapshot_meta(), nullptr);
    EXPECT_EQ(standalone.snapshot_meta(), standalone.txn_lazy_committer()->snapshot_meta());
    EXPECT_FALSE(standalone.snapshot_meta()->is_version_read_enabled(id));
    ASSERT_EQ(standalone.snapshot_meta()->refresh_instance(id).first, TxnErrorCode::TXN_OK);
    EXPECT_TRUE(standalone.snapshot_meta()->is_version_read_enabled(id));

    // 4-arg standalone overload also tolerates null txn_kv (used by lightweight HTTP/SK tests).
    MetaServiceImpl null_kv_service(nullptr, nullptr, std::make_shared<RateLimiter>(), nullptr);
    ASSERT_NE(null_kv_service.snapshot_meta(), nullptr);
    EXPECT_EQ(null_kv_service.snapshot_meta(),
              null_kv_service.txn_lazy_committer()->snapshot_meta());
    EXPECT_FALSE(null_kv_service.snapshot_meta()->is_version_read_enabled(id));

    // 5-arg shared overload uses the injected InstanceSnapshotMeta.
    auto shared_meta = std::make_shared<InstanceSnapshotMeta>(txn_kv);
    ASSERT_EQ(shared_meta->init(), 0);
    MetaServiceImpl shared(txn_kv, resource_mgr, std::make_shared<RateLimiter>(), snapshot_mgr,
                           shared_meta);
    EXPECT_EQ(shared.snapshot_meta(), shared_meta);
    EXPECT_EQ(shared.txn_lazy_committer()->snapshot_meta(), shared_meta);
    EXPECT_TRUE(shared.snapshot_meta()->is_version_read_enabled(id));
}
