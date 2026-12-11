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

#include <chrono>
#include <memory>
#include <thread>

#include "common/config.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "json2pb/json_to_pb.h"
#include "runtime/exec_env.h"
#include "service/http/action/pad_rowset_action.h"
#include "service/http/http_request.h"
#include "storage/options.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/schema_change/schema_change.h"
#include "storage/storage_engine.h"
#include "storage/storage_policy.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/utils.h"
#include "testutil/mock_rowset.h"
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
    const bool old_enable_feature_binlog = config::enable_feature_binlog;
    Defer restore_config {[&]() { config::enable_feature_binlog = old_enable_feature_binlog; }};
    config::enable_feature_binlog = false;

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
    sleep(30);

    {
        auto storage_policy = std::make_shared<StoragePolicy>();
        storage_policy->cooldown_datetime = 250;
        storage_policy->cooldown_ttl = -1;
        put_storage_policy(storage_policy_id, storage_policy);

        int64_t cooldown_timestamp = -1;
        size_t file_size = -1;
        auto ret = _tablet->need_cooldown(&cooldown_timestamp, &file_size);
        ASSERT_TRUE(ret != nullptr);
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
        ASSERT_TRUE(ret != nullptr);
        ASSERT_EQ(cooldown_timestamp, 3800);
        ASSERT_EQ(file_size, 84699);
    }

    {
        auto storage_policy = std::make_shared<StoragePolicy>();
        storage_policy->cooldown_datetime = UnixSeconds() + 100;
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
        storage_policy->cooldown_datetime = UnixSeconds() + 100;
        storage_policy->cooldown_ttl = UnixSeconds() - 250;
        put_storage_policy(storage_policy_id, storage_policy);

        int64_t cooldown_timestamp = -1;
        size_t file_size = -1;
        auto ret = _tablet->need_cooldown(&cooldown_timestamp, &file_size);
        // the rowset with earliest version woule be picked up to do cooldown of which the timestamp
        // is UnixSeconds() - 250
        int64_t expect_cooldown_timestamp = UnixSeconds() - 50;
        ASSERT_TRUE(ret != nullptr);
        ASSERT_EQ(cooldown_timestamp, expect_cooldown_timestamp);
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

TEST_F(TestTablet, rebuild_schema_change_max_missing_version) {
    static_cast<void>(_data_dir->init());

    auto make_tablet = [&](const std::vector<std::pair<int64_t, int64_t>>& versions) {
        auto meta = new_tablet_meta(TTabletSchema(), true);
        int64_t rs_id = 1000;
        for (const auto& [start, end] : versions) {
            auto ptr = std::make_shared<RowsetMeta>();
            RowsetMetaPB pb;
            json2pb::JsonToProtoMessage(_json_rowset_meta, &pb);
            pb.set_rowset_id(rs_id++);
            pb.set_start_version(start);
            pb.set_end_version(end);
            pb.set_num_rows(0);
            pb.set_num_segments(0);
            pb.set_empty(true);
            ptr->init_from_pb(pb);
            ptr->set_tablet_schema(meta->tablet_schema());
            static_cast<void>(meta->add_rs_meta(ptr));
        }
        TabletSharedPtr tablet(new Tablet(*k_engine, meta, _data_dir.get()));
        static_cast<void>(tablet->init());
        return tablet;
    };

    // 1. Huge version span: [0, 1] and [10000001, 10000001] -> watermark 10000000 without
    //    materializing per-version gaps.
    {
        auto tablet = make_tablet({{0, 1}, {10000001, 10000001}});
        std::lock_guard wrlock(tablet->get_header_lock());
        tablet->rebuild_schema_change_max_missing_version_unlocked();
        EXPECT_EQ(tablet->schema_change_max_missing_version_unlocked(), 10000000);
    }

    // 2. Multiple gaps: [0, 1], [3, 3], [5, 5] -> watermark 4.
    {
        auto tablet = make_tablet({{0, 1}, {3, 3}, {5, 5}});
        std::lock_guard wrlock(tablet->get_header_lock());
        tablet->rebuild_schema_change_max_missing_version_unlocked();
        EXPECT_EQ(tablet->schema_change_max_missing_version_unlocked(), 4);
    }

    // 3. Contiguous versions: [0, 1], [2, 2] -> watermark stays -1.
    {
        auto tablet = make_tablet({{0, 1}, {2, 2}});
        std::lock_guard wrlock(tablet->get_header_lock());
        tablet->rebuild_schema_change_max_missing_version_unlocked();
        EXPECT_EQ(tablet->schema_change_max_missing_version_unlocked(), -1);
    }

    // 4. Empty rowsets -> watermark stays -1.
    {
        auto tablet = make_tablet({});
        std::lock_guard wrlock(tablet->get_header_lock());
        tablet->rebuild_schema_change_max_missing_version_unlocked();
        EXPECT_EQ(tablet->schema_change_max_missing_version_unlocked(), -1);
    }
}

TEST_F(TestTablet, schema_change_waits_for_base_to_catch_up_watermark) {
    static_cast<void>(_data_dir->init());

    TTabletSchema tschema;
    tschema.__set_short_key_column_count(1);
    tschema.__set_schema_hash(567997577);
    tschema.__set_keys_type(TKeysType::UNIQUE_KEYS);
    tschema.__set_storage_type(TStorageType::COLUMN);
    TColumn k_col;
    k_col.__set_column_name("k");
    k_col.__set_is_key(true);
    k_col.__set_col_unique_id(0);
    k_col.column_type.__set_type(TPrimitiveType::INT);
    tschema.columns.push_back(k_col);

    auto make_empty_rs_meta = [&](int64_t tablet_id, int64_t rs_id, int64_t start, int64_t end,
                                  const TabletSchemaSPtr& schema) {
        auto ptr = std::make_shared<RowsetMeta>();
        RowsetMetaPB pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &pb);
        pb.set_tablet_id(tablet_id);
        pb.set_rowset_id(rs_id);
        pb.set_start_version(start);
        pb.set_end_version(end);
        pb.set_num_rows(0);
        pb.set_num_segments(0);
        pb.set_empty(true);
        ptr->init_from_pb(pb);
        ptr->set_tablet_schema(schema);
        return ptr;
    };

    auto register_tablet = [&](int64_t tablet_id, TabletState state,
                               const std::vector<std::pair<int64_t, int64_t>>& versions) {
        auto meta = TabletMetaSharedPtr(
                new TabletMeta(1, 2, tablet_id, tablet_id + 1000, 4, 567997577, tschema, 6,
                               {{7, 8}}, UniqueId(tablet_id, 10), TTabletType::TABLET_TYPE_DISK,
                               TCompressionType::LZ4F, 0, true));
        meta->set_tablet_state(state);
        int64_t rs_id = tablet_id * 100;
        for (const auto& [start, end] : versions) {
            static_cast<void>(meta->add_rs_meta(
                    make_empty_rs_meta(tablet_id, rs_id++, start, end, meta->tablet_schema())));
        }
        std::string meta_binary;
        meta->serialize(&meta_binary);
        auto st = k_engine->tablet_manager()->load_tablet_from_meta(
                _data_dir.get(), tablet_id, meta->schema_hash(), meta_binary, false, true, false,
                false);
        EXPECT_TRUE(st.ok()) << st;
        auto tablet = k_engine->tablet_manager()->get_tablet(tablet_id);
        EXPECT_NE(tablet, nullptr);
        return tablet;
    };

    auto base_tablet = register_tablet(20001, TABLET_RUNNING, {{0, 5}});
    auto new_tablet = register_tablet(20002, TABLET_NOTREADY, {{0, 1}, {4, 4}, {5, 5}});
    {
        std::lock_guard wrlock(new_tablet->get_header_lock());
        new_tablet->update_schema_change_max_missing_version_unlocked(6);
    }

    // Case A: base(5) >= alter_version(5) but < required_version(6).
    // ALTER should freeze conversion_started, wait outside tablet locks, and proceed once v6 lands.
    std::atomic<bool> observed_frozen {false};
    std::thread publisher([&]() {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            {
                std::shared_lock rdlock(new_tablet->get_header_lock());
                if (new_tablet->schema_change_conversion_started_unlocked()) {
                    observed_frozen.store(true);
                    break;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        auto rs6_meta = make_empty_rs_meta(20001, 2000199, 6, 6, base_tablet->tablet_schema());
        RowsetSharedPtr rs6;
        auto create_st = RowsetFactory::create_rowset(base_tablet->tablet_schema(),
                                                      base_tablet->tablet_path(), rs6_meta, &rs6);
        EXPECT_TRUE(create_st.ok()) << create_st;
        auto add_st = base_tablet->add_inc_rowset(rs6);
        EXPECT_TRUE(add_st.ok()) << add_st;
    });

    TAlterTabletReqV2 req;
    req.__set_base_tablet_id(20001);
    req.__set_new_tablet_id(20002);
    req.__set_alter_version(5);
    req.__set_alter_tablet_type(TAlterTabletType::SCHEMA_CHANGE);
    req.__set_desc_tbl(TDescriptorTable());

    SchemaChangeJob job(*k_engine, req, "ut_wait_watermark");
    Status st = job.process_alter_tablet(req);
    publisher.join();

    EXPECT_TRUE(observed_frozen.load());
    EXPECT_EQ(st.to_string().find("is less than required version"), std::string::npos) << st;
    // Historical preparation should have passed the version check and cleared shadow rowsets <= 6.
    {
        std::shared_lock rdlock(new_tablet->get_header_lock());
        EXPECT_TRUE(new_tablet->schema_change_conversion_started_unlocked());
        EXPECT_EQ(new_tablet->get_rowset_by_version(Version(4, 4)), nullptr);
        EXPECT_EQ(new_tablet->get_rowset_by_version(Version(5, 5)), nullptr);
    }

    // Case B: base(6) < request.alter_version(8) and < required_version(9).
    // Must fail fast without waiting and report both required_version and request alter_version.
    auto new_tablet_b = register_tablet(20003, TABLET_NOTREADY, {{0, 1}});
    {
        std::lock_guard wrlock(new_tablet_b->get_header_lock());
        new_tablet_b->update_schema_change_max_missing_version_unlocked(9);
    }
    TAlterTabletReqV2 req_b;
    req_b.__set_base_tablet_id(20001);
    req_b.__set_new_tablet_id(20003);
    req_b.__set_alter_version(8);
    req_b.__set_alter_tablet_type(TAlterTabletType::SCHEMA_CHANGE);
    req_b.__set_desc_tbl(TDescriptorTable());

    auto t0 = std::chrono::steady_clock::now();
    SchemaChangeJob job_b(*k_engine, req_b, "ut_fail_fast");
    Status st_b = job_b.process_alter_tablet(req_b);
    auto elapsed = std::chrono::steady_clock::now() - t0;

    EXPECT_FALSE(st_b.ok());
    EXPECT_LT(elapsed, std::chrono::seconds(2));
    EXPECT_NE(st_b.to_string().find("max version=6"), std::string::npos) << st_b;
    EXPECT_NE(st_b.to_string().find("required version=9"), std::string::npos) << st_b;
    EXPECT_NE(st_b.to_string().find("request alter_version=8"), std::string::npos) << st_b;
}

} // namespace doris
