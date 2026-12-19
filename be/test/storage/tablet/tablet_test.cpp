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

#include "storage/tablet/tablet.h"

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <unistd.h>

#include <memory>

#include "common/config.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "json2pb/json_to_pb.h"
#include "runtime/exec_env.h"
#include "service/http/action/pad_rowset_action.h"
#include "service/http/http_request.h"
#include "storage/options.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/schema_change/schema_change.h"
#include "storage/storage_engine.h"
#include "storage/storage_policy.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/utils.h"
#include "testutil/creators.h"
#include "testutil/mock_rowset.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/time.h"
#include "util/uid_util.h"

using namespace std;

namespace doris {
using RowsetMetaSharedContainerPtr = std::shared_ptr<std::vector<RowsetMetaSharedPtr>>;

static std::unique_ptr<StorageEngine> k_engine;
static const std::string kTestDir = "/data_test/data/tablet_test";
static const uint32_t MAX_PATH_LEN = 1024;

class TestTablet : public testing::Test {
public:
    virtual ~TestTablet() {}

    void SetUp() override {
        _tablet_meta = new_tablet_meta(TTabletSchema());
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
            "total_disk_size": 84699,
            "data_disk_size": 84464,
            "index_disk_size": 235,
            "empty": false,
            "load_id": {
                "hi": -5350970832824939812,
                "lo": -6717994719194512122
            },
            "creation_time": 1553765670
        })";
        char buffer[MAX_PATH_LEN];
        EXPECT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        absolute_dir = std::string(buffer) + kTestDir;

        auto st = io::global_local_filesystem()->delete_directory(absolute_dir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(absolute_dir);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_TRUE(io::global_local_filesystem()
                            ->create_directory(absolute_dir + "/tablet_path")
                            .ok());

        doris::EngineOptions options;
        k_engine = std::make_unique<StorageEngine>(options);

        _data_dir = std::make_unique<DataDir>(*k_engine, absolute_dir);
        static_cast<void>(_data_dir->update_capacity());
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(absolute_dir).ok());
        k_engine.reset();
    }

    TabletMetaSharedPtr new_tablet_meta(TTabletSchema schema, bool enable_merge_on_write = false) {
        return static_cast<TabletMetaSharedPtr>(new TabletMeta(
                1, 2, 15673, 15674, 4, 5, schema, 6, {{7, 8}}, UniqueId(9, 10),
                TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F, 0, enable_merge_on_write));
    }

    void init_rs_meta(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end) {
        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);

        pb1->init_from_pb(rowset_meta_pb);
        pb1->set_tablet_schema(_tablet_meta->tablet_schema());
    }

    void init_rs_meta(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end, int64_t latest_ts) {
        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);

        pb1->init_from_pb(rowset_meta_pb);
        pb1->set_newest_write_timestamp(latest_ts);
        pb1->set_num_segments(2);
        pb1->set_tablet_schema(_tablet_meta->tablet_schema());
    }

    void init_rs_meta(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end,
                      std::vector<KeyBoundsPB> keybounds) {
        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);

        pb1->init_from_pb(rowset_meta_pb);
        pb1->set_segments_key_bounds(keybounds);
        pb1->set_num_segments(keybounds.size());
        pb1->set_tablet_schema(_tablet_meta->tablet_schema());
    }

    void init_rs_meta_resource(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end,
                               bool is_local) {
        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);
        if (!is_local) {
            rowset_meta_pb.set_resource_id("100");
        }
        pb1->init_from_pb(rowset_meta_pb);
        pb1->set_tablet_schema(_tablet_meta->tablet_schema());
    }

    void init_all_rs_meta(std::vector<RowsetMetaSharedPtr>* rs_metas) {
        RowsetMetaSharedPtr ptr1(new RowsetMeta());
        init_rs_meta(ptr1, 0, 0);
        rs_metas->push_back(ptr1);

        RowsetMetaSharedPtr ptr2(new RowsetMeta());
        init_rs_meta(ptr2, 1, 1);
        rs_metas->push_back(ptr2);

        RowsetMetaSharedPtr ptr3(new RowsetMeta());
        init_rs_meta(ptr3, 2, 5);
        rs_metas->push_back(ptr3);

        RowsetMetaSharedPtr ptr4(new RowsetMeta());
        init_rs_meta(ptr4, 6, 9);
        rs_metas->push_back(ptr4);

        RowsetMetaSharedPtr ptr5(new RowsetMeta());
        init_rs_meta(ptr5, 10, 11);
        rs_metas->push_back(ptr5);
    }

    void fetch_expired_row_rs_meta(std::vector<RowsetMetaSharedContainerPtr>* rs_metas) {
        RowsetMetaSharedContainerPtr v2(new std::vector<RowsetMetaSharedPtr>());
        RowsetMetaSharedPtr ptr1(new RowsetMeta());
        init_rs_meta(ptr1, 2, 3);
        v2->push_back(ptr1);

        RowsetMetaSharedPtr ptr2(new RowsetMeta());
        init_rs_meta(ptr2, 4, 5);
        v2->push_back(ptr2);

        RowsetMetaSharedContainerPtr v3(new std::vector<RowsetMetaSharedPtr>());
        RowsetMetaSharedPtr ptr3(new RowsetMeta());
        init_rs_meta(ptr3, 6, 6);
        v3->push_back(ptr3);

        RowsetMetaSharedPtr ptr4(new RowsetMeta());
        init_rs_meta(ptr4, 7, 8);
        v3->push_back(ptr4);

        RowsetMetaSharedContainerPtr v4(new std::vector<RowsetMetaSharedPtr>());
        RowsetMetaSharedPtr ptr5(new RowsetMeta());
        init_rs_meta(ptr5, 6, 8);
        v4->push_back(ptr5);

        RowsetMetaSharedPtr ptr6(new RowsetMeta());
        init_rs_meta(ptr6, 9, 9);
        v4->push_back(ptr6);

        RowsetMetaSharedContainerPtr v5(new std::vector<RowsetMetaSharedPtr>());
        RowsetMetaSharedPtr ptr7(new RowsetMeta());
        init_rs_meta(ptr7, 10, 10);
        v5->push_back(ptr7);

        RowsetMetaSharedPtr ptr8(new RowsetMeta());
        init_rs_meta(ptr8, 11, 11);
        v5->push_back(ptr8);

        rs_metas->push_back(v2);
        rs_metas->push_back(v3);
        rs_metas->push_back(v4);
        rs_metas->push_back(v5);
    }

    std::vector<KeyBoundsPB> convert_key_bounds(
            std::vector<std::pair<std::string, std::string>> key_pairs) {
        std::vector<KeyBoundsPB> res;
        for (auto pair : key_pairs) {
            KeyBoundsPB key_bounds;
            key_bounds.set_min_key(pair.first);
            key_bounds.set_max_key(pair.second);
            res.push_back(key_bounds);
        }
        return res;
    }

protected:
    void check_shadow_stale_cleanup(bool keep_incremental_rowset);

    std::string _json_rowset_meta;
    TabletMetaSharedPtr _tablet_meta;
    string absolute_dir;
    std::unique_ptr<DataDir> _data_dir;
};

TEST_F(TestTablet, delete_expired_stale_rowset) {
    std::vector<RowsetMetaSharedPtr> rs_metas;
    std::vector<RowsetMetaSharedContainerPtr> expired_rs_metas;

    init_all_rs_meta(&rs_metas);
    fetch_expired_row_rs_meta(&expired_rs_metas);

    for (auto& rowset : rs_metas) {
        static_cast<void>(_tablet_meta->add_rs_meta(rowset));
    }

    TabletSharedPtr _tablet(new Tablet(*k_engine, _tablet_meta, nullptr));
    static_cast<void>(_tablet->init());

    for (auto ptr : expired_rs_metas) {
        for (auto rs : *ptr) {
            _tablet->_timestamped_version_tracker.add_version(rs->version());
        }
        _tablet->_timestamped_version_tracker.add_stale_path_version(*ptr);
    }
    _tablet->delete_expired_stale_rowset();

    EXPECT_EQ(0, _tablet->_timestamped_version_tracker._stale_version_path_map.size());
    _tablet.reset();
}

TEST_F(TestTablet, ChangelogCompactionDoesNotDependOnCcrSwitch) {
    test::set_config(config::enable_feature_binlog, false);

    ASSERT_TRUE(_data_dir->init().ok());
    _tablet_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);
    TabletSharedPtr changelog_tablet(
            new Tablet(*k_engine, _tablet_meta, _data_dir.get(), CUMULATIVE_SIZE_BASED_POLICY));
    ASSERT_TRUE(changelog_tablet->init().ok());
    EXPECT_TRUE(changelog_tablet->can_do_compaction(_data_dir->path_hash(),
                                                    CompactionType::CHANGELOG_COMPACTION));
    EXPECT_FALSE(changelog_tablet->can_do_compaction(_data_dir->path_hash(),
                                                     CompactionType::CUMULATIVE_COMPACTION));

    auto data_tablet_meta = new_tablet_meta(TTabletSchema());
    data_tablet_meta->set_tablet_role(TabletRolePB::TABLET_ROLE_DATA);
    TabletSharedPtr data_tablet(
            new Tablet(*k_engine, data_tablet_meta, _data_dir.get(), CUMULATIVE_SIZE_BASED_POLICY));
    ASSERT_TRUE(data_tablet->init().ok());
    EXPECT_FALSE(data_tablet->can_do_compaction(_data_dir->path_hash(),
                                                CompactionType::CHANGELOG_COMPACTION));
}

TEST_F(TestTablet, pad_rowset) {
    std::vector<RowsetMetaSharedPtr> rs_metas;
    auto ptr1 = std::make_shared<RowsetMeta>();
    init_rs_meta(ptr1, 1, 2);
    rs_metas.push_back(ptr1);
    RowsetSharedPtr rowset1 = make_shared<BetaRowset>(nullptr, ptr1, "");

    auto ptr2 = std::make_shared<RowsetMeta>();
    init_rs_meta(ptr2, 3, 4);
    rs_metas.push_back(ptr2);
    RowsetSharedPtr rowset2 = make_shared<BetaRowset>(nullptr, ptr2, "");

    auto ptr3 = std::make_shared<RowsetMeta>();
    init_rs_meta(ptr3, 6, 7);
    rs_metas.push_back(ptr3);
    RowsetSharedPtr rowset3 = make_shared<BetaRowset>(nullptr, ptr3, "");

    for (auto& rowset : rs_metas) {
        static_cast<void>(_tablet_meta->add_rs_meta(rowset));
    }

    static_cast<void>(_data_dir->init());
    TabletSharedPtr _tablet(new Tablet(*k_engine, _tablet_meta, _data_dir.get()));
    static_cast<void>(_tablet->init());

    Version version(5, 5);
    std::vector<RowSetSplits> splits;
    ASSERT_FALSE(_tablet->capture_rs_readers(version, &splits, {}).ok());
    splits.clear();

    static_cast<void>(PadRowsetAction::_pad_rowset(_tablet.get(), version));
    ASSERT_TRUE(_tablet->capture_rs_readers(version, &splits, {}).ok());
}

TEST_F(TestTablet, cooldown_policy) {
    std::vector<RowsetMetaSharedPtr> rs_metas;
    RowsetMetaSharedPtr ptr1(new RowsetMeta());
    init_rs_meta(ptr1, 0, 2, 200);
    rs_metas.push_back(ptr1);
    RowsetSharedPtr rowset1 = make_shared<BetaRowset>(nullptr, ptr1, "");

    RowsetMetaSharedPtr ptr2(new RowsetMeta());
    init_rs_meta(ptr2, 3, 4, 600);
    rs_metas.push_back(ptr2);
    RowsetSharedPtr rowset2 = make_shared<BetaRowset>(nullptr, ptr2, "");

    RowsetMetaSharedPtr ptr3(new RowsetMeta());
    init_rs_meta(ptr3, 5, 5, 800);
    rs_metas.push_back(ptr3);
    RowsetSharedPtr rowset3 = make_shared<BetaRowset>(nullptr, ptr3, "");

    RowsetMetaSharedPtr ptr4(new RowsetMeta());
    init_rs_meta(ptr4, 6, 7, 1400);
    rs_metas.push_back(ptr4);
    RowsetSharedPtr rowset4 = make_shared<BetaRowset>(nullptr, ptr4, "");

    RowsetMetaSharedPtr ptr5(new RowsetMeta());
    init_rs_meta(ptr5, 8, 9, 2000);
    rs_metas.push_back(ptr5);
    RowsetSharedPtr rowset5 = make_shared<BetaRowset>(nullptr, ptr5, "");

    for (auto& rowset : rs_metas) {
        static_cast<void>(_tablet_meta->add_rs_meta(rowset));
    }

    TabletSharedPtr _tablet(new Tablet(*k_engine, _tablet_meta, nullptr));
    static_cast<void>(_tablet->init());
    constexpr int64_t storage_policy_id = 10000;
    _tablet->set_storage_policy_id(storage_policy_id);

    _tablet->_rs_version_map[ptr1->version()] = rowset1;
    _tablet->_rs_version_map[ptr2->version()] = rowset2;
    _tablet->_rs_version_map[ptr3->version()] = rowset3;
    _tablet->_rs_version_map[ptr4->version()] = rowset4;
    _tablet->_rs_version_map[ptr5->version()] = rowset5;

    _tablet->set_cumulative_layer_point(20);

    {
        auto storage_policy = std::make_shared<StoragePolicy>();
        storage_policy->cooldown_datetime = 250;
        storage_policy->cooldown_ttl = -1;
        put_storage_policy(storage_policy_id, storage_policy);

        int64_t cooldown_timestamp = -1;
        size_t file_size = -1;
        auto ret = _tablet->need_cooldown(&cooldown_timestamp, &file_size);
        ASSERT_EQ(ret, rowset1);
        ASSERT_EQ(cooldown_timestamp, 250);
        ASSERT_EQ(file_size, 84699);
    }

    {
        auto storage_policy = std::make_shared<StoragePolicy>();
        storage_policy->cooldown_datetime = -1;
        storage_policy->cooldown_ttl = 3600;
        put_storage_policy(storage_policy_id, storage_policy);

        int64_t cooldown_timestamp = -1;
        size_t file_size = -1;
        auto ret = _tablet->need_cooldown(&cooldown_timestamp, &file_size);
        ASSERT_EQ(ret, rowset1);
        ASSERT_EQ(cooldown_timestamp, 3800);
        ASSERT_EQ(file_size, 84699);
    }

    // Use one reference time for both the policy inputs and the expected deadline.
    const int64_t now = UnixSeconds();
    {
        auto storage_policy = std::make_shared<StoragePolicy>();
        storage_policy->cooldown_datetime = now + 100;
        storage_policy->cooldown_ttl = -1;
        put_storage_policy(storage_policy_id, storage_policy);

        int64_t cooldown_timestamp = -1;
        size_t file_size = -1;
        auto ret = _tablet->need_cooldown(&cooldown_timestamp, &file_size);
        ASSERT_FALSE(ret != nullptr);
        ASSERT_EQ(cooldown_timestamp, -1);
        ASSERT_EQ(file_size, -1);
    }

    {
        auto storage_policy = std::make_shared<StoragePolicy>();
        storage_policy->cooldown_datetime = now + 100;
        storage_policy->cooldown_ttl = now - 250;
        put_storage_policy(storage_policy_id, storage_policy);

        int64_t cooldown_timestamp = -1;
        size_t file_size = -1;
        auto ret = _tablet->need_cooldown(&cooldown_timestamp, &file_size);
        ASSERT_EQ(ret, rowset1);
        ASSERT_EQ(cooldown_timestamp, now - 50);
        ASSERT_EQ(file_size, 84699);
    }
}

TEST_F(TestTablet, get_local_versions) {
    // 10 remote rowsets
    for (int i = 1; i <= 10; i++) {
        auto ptr = std::make_shared<RowsetMeta>();
        init_rs_meta_resource(ptr, i, i, false);
        static_cast<void>(_tablet_meta->add_rs_meta(ptr));
    }

    // 20 local rowsets
    for (int i = 11; i <= 30; i++) {
        auto ptr = std::make_shared<RowsetMeta>();
        init_rs_meta_resource(ptr, i, i, true);
        static_cast<void>(_tablet_meta->add_rs_meta(ptr));
    }

    static_cast<void>(_data_dir->init());
    TabletSharedPtr _tablet(new Tablet(*k_engine, _tablet_meta, _data_dir.get()));
    static_cast<void>(_tablet->init());
    const auto& local_versions = _tablet->get_all_local_versions();
    ASSERT_EQ(local_versions.size(), 20);
}

void TestTablet::check_shadow_stale_cleanup(bool keep_incremental_rowset) {
    ASSERT_TRUE(_data_dir->init().ok());

    auto register_tablet = [&](int64_t id, TabletState state,
                               std::initializer_list<Version> versions) {
        auto req = testutil::create_tablet_request(id, 567997577, 2, 1, TKeysType::UNIQUE_KEYS,
                                                   {{"k", TPrimitiveType::INT, true}});
        TabletMeta meta(1, 2, id, id + 1000, 4, 567997577, req.tablet_schema, 6, {{7, 8}},
                        UniqueId(id, 10), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F, 0,
                        true);
        meta.set_tablet_state(state);
        RowsetMetaPB pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &pb);
        pb.set_tablet_id(id);
        pb.set_num_rows(0);
        pb.set_empty(true);
        int64_t rs_id = id * 100;
        auto rowset = [&](Version v) {
            pb.set_rowset_id(rs_id++);
            pb.set_start_version(v.first);
            pb.set_end_version(v.second);
            auto rs = std::make_shared<RowsetMeta>();
            rs->init_from_pb(pb);
            rs->set_tablet_schema(meta.tablet_schema());
            return rs;
        };
        for (auto v : versions) {
            ASSERT_TRUE(meta.add_rs_meta(rowset(v)).ok());
        }
        if (state == TABLET_NOTREADY && keep_incremental_rowset) {
            ASSERT_TRUE(meta.add_rs_meta(rowset({6, 6})).ok());
        }
        std::string data;
        meta.serialize(&data);
        auto st = k_engine->tablet_manager()->load_tablet_from_meta(
                _data_dir.get(), id, meta.schema_hash(), data, false, true, false, false);
        ASSERT_TRUE(st.ok()) << st;
        if (state == TABLET_NOTREADY) {
            // MoW skips stale metadata on load, so compact [2-3] and [4-4] after registration.
            auto tablet = k_engine->tablet_manager()->get_tablet(id);
            ASSERT_NE(tablet, nullptr);
            std::lock_guard lock(tablet->get_header_lock());
            std::vector<RowsetSharedPtr> add(1);
            ASSERT_TRUE(tablet->create_rowset(rowset({2, 4}), &add.front()).ok());
            std::vector<RowsetSharedPtr> del {tablet->rowset_map().at({2, 3}),
                                              tablet->rowset_map().at({4, 4})};
            ASSERT_TRUE(tablet->modify_rowsets(add, del).ok());
            ASSERT_EQ(1, tablet->stale_rowset_map().count({2, 3}));
        }
    };
    ASSERT_NO_FATAL_FAILURE(
            register_tablet(20011, TABLET_RUNNING, {{0, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}}));
    ASSERT_NO_FATAL_FAILURE(
            register_tablet(20012, TABLET_NOTREADY, {{0, 1}, {2, 3}, {4, 4}, {5, 5}}));
    auto shadow = k_engine->tablet_manager()->get_tablet(20012);

    TAlterTabletReqV2 req;
    req.__set_base_tablet_id(20011);
    req.__set_new_tablet_id(20012);
    req.__set_alter_version(5);
    req.__set_alter_tablet_type(TAlterTabletType::SCHEMA_CHANGE);
    req.__set_desc_tbl(TDescriptorTable());

    SchemaChangeJob job(*k_engine, req, "ut_clear_stale_rowsets");
    Status st = job.process_alter_tablet(req);

    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(shadow->tablet_state(), TABLET_RUNNING);
    std::shared_lock lock(shadow->get_header_lock());
    EXPECT_TRUE(shadow->stale_rowset_map().empty());
    EXPECT_TRUE(shadow->tablet_meta()->all_stale_rs_metas().empty());
    // A leftover [2-3] edge would bypass the converted [2-2] and [3-3] rowsets.
    RowsetIdUnorderedSet ids;
    st = shadow->get_all_rs_id_unlocked(keep_incremental_rowset ? 6 : 5, &ids);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(ids.size(), keep_incremental_rowset ? 5 : 4);
}

TEST_F(TestTablet, schema_change_clears_shadow_stale_rowsets) {
    check_shadow_stale_cleanup(true);
}

TEST_F(TestTablet, schema_change_clears_shadow_stale_rowsets_without_incremental_data) {
    check_shadow_stale_cleanup(false);
}

} // namespace doris
