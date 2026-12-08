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

#include "storage/snapshot/snapshot_manager.h"

#include <gen_cpp/AgentService_types.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/status.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "storage/data_dir.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/options.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"
#include "util/uid_util.h"

namespace doris {
class SnapshotManagerTest : public testing::Test {
public:
    virtual void SetUp() {
        _engine_data_path = "./ut_dir/snapshot_manager_test";
        auto st = io::global_local_filesystem()->delete_directory(_engine_data_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(_engine_data_path);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_TRUE(
                io::global_local_filesystem()->create_directory(_engine_data_path + "/meta").ok());

        EngineOptions options;
        options.backend_uid = UniqueId::gen_uid();
        auto engine = std::make_unique<StorageEngine>(options);
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
        _engine = &ExecEnv::GetInstance()->storage_engine().to_local();
        _data_dir = new DataDir(*_engine, _engine_data_path, 1000000000);
        static_cast<void>(_data_dir->init());
    }

    virtual void TearDown() {
        SAFE_DELETE(_data_dir);
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_engine_data_path).ok());
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        _engine = nullptr;
    }

protected:
    StorageEngine* _engine = nullptr;
    DataDir* _data_dir = nullptr;
    std::string _engine_data_path;
};

DORIS_TEST_SUITE_CONFIG(SnapshotManagerTest) {
    config::tablet_map_shard_size = 1;
    config::txn_map_shard_size = 1;
    config::txn_shard_size = 1;
}

TEST_F(SnapshotManagerTest, TestMakeSnapshotInvalidParameters) {
    TSnapshotRequest request;
    request.tablet_id = 10001;
    request.schema_hash = 12345;

    std::string* null_snapshot_path = nullptr;
    bool allow_incremental_clone = false;

    Status status = _engine->snapshot_mgr()->make_snapshot(request, null_snapshot_path,
                                                           &allow_incremental_clone);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
}

TEST_F(SnapshotManagerTest, TestReleaseSnapshotInvalidPath) {
    std::string invalid_path = "/invalid/snapshot/path";

    Status status = _engine->snapshot_mgr()->release_snapshot(invalid_path);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::CE_CMD_PARAMS_ERROR);
}

TEST_F(SnapshotManagerTest, TestConvertRowsetIdsInvalidDir) {
    std::string non_existent_dir = "/non/existent/dir";
    int64_t tablet_id = 10003;
    int64_t replica_id = 1;
    int64_t table_id = 1000;
    int64_t partition_id = 100;
    int32_t schema_hash = 54321;

    auto result = _engine->snapshot_mgr()->convert_rowset_ids(
            non_existent_dir, tablet_id, replica_id, table_id, partition_id, schema_hash);
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::DIR_NOT_EXIST);
}

TEST_F(SnapshotManagerTest, ConvertRowsetIdsPreservesCommitTso) {
    const std::vector<std::optional<TsoRange>> cases = {std::nullopt, TsoRange(-1, -1),
                                                        TsoRange(100, 100), TsoRange(100, 200)};
    for (size_t i = 0; i < cases.size(); ++i) {
        SCOPED_TRACE(i);
        const auto clone_dir = _engine_data_path + "/commit_tso_" + std::to_string(i);
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(clone_dir).ok());
        auto tablet_meta = testutil::create_tablet_meta_pb(10006, 12346, 1, 1000, 100);
        auto* schema = tablet_meta.mutable_schema();
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(1024);
        schema->set_compress_kind(COMPRESS_LZ4);
        testutil::add_column_pb(schema, 0, "k1", "INT", true, false);

        RowsetMetaPB source;
        source.set_rowset_id(0);
        source.set_rowset_id_v2(_engine->next_rowset_id().to_string());
        source.set_tablet_id(10006);
        source.set_tablet_schema_hash(12346);
        source.set_rowset_type(BETA_ROWSET);
        source.set_rowset_state(VISIBLE);
        source.set_start_version(7);
        source.set_end_version(
                cases[i].has_value() && cases[i]->start_tso() != cases[i]->end_tso() ? 8 : 7);
        source.set_num_rows(0);
        source.set_num_segments(0);
        source.set_empty(true);
        source.set_segments_overlap_pb(NONOVERLAPPING);
        source.mutable_tablet_schema()->CopyFrom(*schema);
        if (cases[i].has_value()) {
            source.mutable_commit_tso()->set_start_tso(cases[i]->start_tso());
            source.mutable_commit_tso()->set_end_tso(cases[i]->end_tso());
        }
        tablet_meta.add_rs_metas()->CopyFrom(source);
        auto* stale = tablet_meta.add_stale_rs_metas();
        stale->CopyFrom(source);
        stale->set_rowset_id_v2(_engine->next_rowset_id().to_string());
        stale->set_start_version(3);
        stale->set_end_version(source.start_version() == source.end_version() ? 3 : 4);

        const auto meta_file = clone_dir + "/20006.hdr";
        ASSERT_TRUE(TabletMeta::save(meta_file, tablet_meta).ok());
        auto result =
                _engine->snapshot_mgr()->convert_rowset_ids(clone_dir, 20006, 2, 2000, 200, 65432);
        ASSERT_TRUE(result.has_value()) << result.error();
        TabletMetaPB converted;
        ASSERT_TRUE(TabletMeta::load_from_file(meta_file, &converted).ok());
        ASSERT_EQ(1, converted.rs_metas_size());
        ASSERT_EQ(1, converted.stale_rs_metas_size());
        auto check = [](const RowsetMetaPB& before, const RowsetMetaPB& after) {
            EXPECT_NE(before.rowset_id_v2(), after.rowset_id_v2());
            EXPECT_EQ(before.has_commit_tso(), after.has_commit_tso());
            EXPECT_EQ(before.commit_tso().SerializeAsString(),
                      after.commit_tso().SerializeAsString());
            EXPECT_EQ(before.start_version(), after.start_version());
            EXPECT_EQ(before.end_version(), after.end_version());
        };
        check(source, converted.rs_metas(0));
        check(tablet_meta.stale_rs_metas(0), converted.stale_rs_metas(0));
    }
}

TEST_F(SnapshotManagerTest, TestConvertRowsetIdsNormal) {
    std::string clone_dir = _engine_data_path + "/clone_dir_local";
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(clone_dir).ok());

    TabletMetaPB tablet_meta_pb = testutil::create_tablet_meta_pb(10006, 12346, 1, 1000, 100);

    TabletSchemaPB* schema_pb = tablet_meta_pb.mutable_schema();
    schema_pb->set_num_short_key_columns(1);
    schema_pb->set_num_rows_per_row_block(1024);
    schema_pb->set_compress_kind(COMPRESS_LZ4);

    // column 0
    testutil::add_column_pb(schema_pb, 0, "k1", "INT", true, false);
    // column 1
    testutil::add_column_pb(schema_pb, 1, "v1", "INT", false, true);

    // index 0
    TabletIndexPB* index_pb = schema_pb->add_index();
    index_pb->set_index_id(1001);
    index_pb->set_index_name("test_index");
    index_pb->set_index_type(IndexType::BITMAP);
    index_pb->add_col_unique_id(0);

    // rowset meta 0
    RowsetMetaPB* rowset_meta = tablet_meta_pb.add_rs_metas();
    rowset_meta->set_rowset_id(10001);
    rowset_meta->set_rowset_id_v2("02000000000000010001");
    rowset_meta->set_tablet_id(10006);
    rowset_meta->set_tablet_schema_hash(12346);
    rowset_meta->set_rowset_type(BETA_ROWSET);
    rowset_meta->set_rowset_state(VISIBLE);
    rowset_meta->set_start_version(0);
    rowset_meta->set_end_version(1);
    rowset_meta->set_num_rows(100);
    rowset_meta->set_total_disk_size(1024);
    rowset_meta->set_data_disk_size(1000);
    rowset_meta->set_index_disk_size(24);
    rowset_meta->set_empty(false);

    TabletSchemaPB* rowset_schema = rowset_meta->mutable_tablet_schema();
    rowset_schema->CopyFrom(*schema_pb);

    // new ids
    int64_t tablet_id = 20006;
    int64_t replica_id = 2;
    int64_t table_id = 2000;
    int64_t partition_id = 200;
    int32_t schema_hash = 65432;

    // save the meta file
    std::string meta_file = clone_dir + "/" + std::to_string(tablet_id) + ".hdr";
    EXPECT_TRUE(TabletMeta::save(meta_file, tablet_meta_pb).ok());

    TCreateTabletReq create_tablet_req;
    create_tablet_req.__set_tablet_id(tablet_id);
    create_tablet_req.__set_replica_id(replica_id);
    create_tablet_req.__set_table_id(table_id);
    create_tablet_req.__set_partition_id(partition_id);
    create_tablet_req.__set_version(1);

    TTabletSchema tablet_schema;
    tablet_schema.__set_schema_hash(schema_hash);
    tablet_schema.__set_short_key_column_count(schema_pb->num_short_key_columns());
    tablet_schema.__set_keys_type(TKeysType::AGG_KEYS);
    tablet_schema.__set_storage_type(TStorageType::COLUMN);

    std::vector<TColumn> columns;
    for (int i = 0; i < schema_pb->column_size(); i++) {
        const ColumnPB& column_pb = schema_pb->column(i);
        TColumn tcolumn;
        tcolumn.__set_column_name(column_pb.name());
        tcolumn.__set_is_key(column_pb.is_key());
        TColumnType col_type;
        col_type.__set_type(TPrimitiveType::INT);
        tcolumn.__set_column_type(col_type);
        tcolumn.__set_is_allow_null(column_pb.is_nullable());
        if (!column_pb.is_key()) {
            tcolumn.__set_aggregation_type(TAggregationType::SUM);
        }
        columns.push_back(tcolumn);
    }
    tablet_schema.__set_columns(columns);

    std::vector<TOlapTableIndex> indexes;
    for (int i = 0; i < schema_pb->index_size(); i++) {
        TOlapTableIndex tindex;
        tindex.__set_index_id(2001 + i);
        tindex.__set_index_name("test_index");
        tindex.__set_index_type(TIndexType::BITMAP);
        tindex.__set_columns({"k1"});
        tindex.__set_column_unique_ids({0});
        indexes.push_back(tindex);
    }
    tablet_schema.__set_indexes(indexes);

    create_tablet_req.__set_tablet_schema(tablet_schema);
    std::vector<DataDir*> stores;
    stores.push_back(_data_dir);
    RuntimeProfile profile("CreateTablet");

    Status status = _engine->tablet_manager()->create_tablet(create_tablet_req, stores, &profile);
    EXPECT_TRUE(status.ok()) << "Failed to create tablet: " << status;

    auto result = _engine->snapshot_mgr()->convert_rowset_ids(clone_dir, tablet_id, replica_id,
                                                              table_id, partition_id, schema_hash);
    EXPECT_TRUE(result.has_value());

    TabletMetaPB converted_meta_pb;
    EXPECT_TRUE(TabletMeta::load_from_file(meta_file, &converted_meta_pb).ok());

    EXPECT_EQ(converted_meta_pb.tablet_id(), tablet_id);
    EXPECT_EQ(converted_meta_pb.schema_hash(), schema_hash);
    EXPECT_EQ(converted_meta_pb.replica_id(), replica_id);
    EXPECT_EQ(converted_meta_pb.table_id(), table_id);
    EXPECT_EQ(converted_meta_pb.partition_id(), partition_id);

    // verify schema
    EXPECT_EQ(converted_meta_pb.schema().num_short_key_columns(), 1);
    EXPECT_EQ(converted_meta_pb.schema().column_size(), 2);

    // verify index
    EXPECT_EQ(converted_meta_pb.schema().index_size(), 1);
    const TabletIndexPB& converted_index = converted_meta_pb.schema().index(0);
    EXPECT_EQ(converted_index.index_id(), 2001);
    EXPECT_EQ(converted_index.index_name(), "test_index");
    EXPECT_EQ(converted_index.index_type(), IndexType::BITMAP);
    EXPECT_EQ(converted_index.col_unique_id_size(), 1);
    EXPECT_EQ(converted_index.col_unique_id(0), 0);

    // verify rowset meta
    EXPECT_EQ(converted_meta_pb.rs_metas_size(), 1);
    const RowsetMetaPB& converted_rowset_meta = converted_meta_pb.rs_metas(0);
    EXPECT_NE(converted_rowset_meta.rowset_id(), 10001);
    EXPECT_NE(converted_rowset_meta.rowset_id_v2(), "02000000000000010001");
    EXPECT_EQ(converted_rowset_meta.tablet_id(), tablet_id);
    EXPECT_EQ(converted_rowset_meta.rowset_type(), BETA_ROWSET);
    EXPECT_EQ(converted_rowset_meta.rowset_state(), VISIBLE);
    EXPECT_EQ(converted_rowset_meta.start_version(), 0);
    EXPECT_EQ(converted_rowset_meta.end_version(), 1);
    EXPECT_EQ(converted_rowset_meta.num_rows(), 100);
    EXPECT_EQ(converted_rowset_meta.total_disk_size(), 1024);
    EXPECT_TRUE(converted_rowset_meta.has_tablet_schema());

    // verify rowset schema
    const TabletSchemaPB& converted_rowset_schema = converted_rowset_meta.tablet_schema();
    EXPECT_EQ(converted_rowset_schema.num_short_key_columns(), 1);
    EXPECT_EQ(converted_rowset_schema.column_size(), 2);
    EXPECT_EQ(converted_rowset_schema.index_size(), 1);

    // verify rowset index
    const TabletIndexPB& converted_rowset_index = converted_rowset_schema.index(0);
    EXPECT_EQ(converted_rowset_index.index_id(), 2001);
    EXPECT_EQ(converted_rowset_index.index_name(), "test_index");
    EXPECT_EQ(converted_rowset_index.index_type(), IndexType::BITMAP);
    EXPECT_EQ(converted_rowset_index.col_unique_id_size(), 1);
    EXPECT_EQ(converted_rowset_index.col_unique_id(0), 0);
}

TEST_F(SnapshotManagerTest, ConvertDualInvertedIndexesIntoExistingTablet) {
    for (bool restore : {false, true}) {
        SCOPED_TRACE(restore);
        const int64_t tablet_id = restore ? 20007 : 20006;
        const int64_t source_id = restore ? 10006 : tablet_id;
        const auto clone_dir = _engine_data_path + "/clone_" + std::to_string(tablet_id);
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(clone_dir).ok());
        auto meta = testutil::create_tablet_meta_pb(source_id, 12346, 1, 1000, 100);
        auto* schema = meta.mutable_schema();
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(1024);
        schema->set_compress_kind(COMPRESS_LZ4);
        testutil::add_column_pb(schema, 0, "c0", "INT", true, false);
        testutil::add_column_pb(schema, 1, "c1", "STRING", false, false);
        for (int i = 0; i < 2; ++i) {
            auto* index = schema->add_index();
            index->set_index_id(1001 + i);
            index->set_index_name(i == 0 ? "idx_c1" : "idx_c1_ci");
            index->set_index_type(IndexType::INVERTED);
            index->add_col_unique_id(1);
            if (i == 1) {
                (*index->mutable_properties())["normalizer"] = "lowercase_normalizer";
            }
        }
        auto request = testutil::create_tablet_request(
                tablet_id, 12346, 100, 1, TKeysType::DUP_KEYS,
                {{"c0", TPrimitiveType::INT, true}, {"c1", TPrimitiveType::STRING, false}});
        request.__set_replica_id(2);
        request.__set_table_id(1000);
        std::vector<TOlapTableIndex> indexes;
        // Reverse the target order: mapping must not depend on the first index.
        for (int i : {1, 0}) {
            TOlapTableIndex index;
            index.__set_index_id(2001 + i);
            index.__set_index_name(schema->index(i).index_name());
            index.__set_index_type(TIndexType::INVERTED);
            index.__set_columns({"c1"});
            index.__set_column_unique_ids({1});
            if (i == 1) {
                index.__set_properties({{"normalizer", "lowercase_normalizer"}});
            }
            indexes.push_back(index);
        }
        request.tablet_schema.__set_indexes(indexes);
        RuntimeProfile profile("CreateTablet");
        ASSERT_TRUE(_engine->tablet_manager()->create_tablet(request, {_data_dir}, &profile).ok());
        ASSERT_NE(nullptr, _engine->tablet_manager()->get_tablet(tablet_id));

        // Only missing versions are copied into an already existing target tablet.
        RowsetMetaPB rowset;
        rowset.set_rowset_id(0);
        rowset.set_rowset_id_v2(_engine->next_rowset_id().to_string());
        rowset.set_tablet_id(source_id);
        rowset.set_tablet_schema_hash(12346);
        rowset.set_rowset_type(BETA_ROWSET);
        rowset.set_rowset_state(VISIBLE);
        rowset.set_start_version(7);
        rowset.set_end_version(7);
        rowset.set_num_rows(0);
        rowset.set_num_segments(0);
        rowset.set_empty(true);
        rowset.set_segments_overlap_pb(NONOVERLAPPING);
        rowset.mutable_tablet_schema()->CopyFrom(*schema);
        meta.add_rs_metas()->CopyFrom(rowset);
        auto* stale = meta.add_stale_rs_metas();
        stale->CopyFrom(rowset);
        stale->set_rowset_id_v2(_engine->next_rowset_id().to_string());
        stale->set_start_version(3);
        stale->set_end_version(3);
        const auto meta_file = clone_dir + "/" + std::to_string(tablet_id) + ".hdr";
        ASSERT_TRUE(TabletMeta::save(meta_file, meta).ok());
        auto result = _engine->snapshot_mgr()->convert_rowset_ids(clone_dir, tablet_id, 2, 1000,
                                                                  100, 12346);
        ASSERT_TRUE(result.has_value()) << result.error();
        TabletMetaPB converted;
        ASSERT_TRUE(TabletMeta::load_from_file(meta_file, &converted).ok());
        ASSERT_EQ(1, converted.rs_metas_size());
        ASSERT_EQ(1, converted.stale_rs_metas_size());
        for (const auto* converted_schema :
             {&converted.schema(), &converted.rs_metas(0).tablet_schema(),
              &converted.stale_rs_metas(0).tablet_schema()}) {
            ASSERT_EQ(2, converted_schema->index_size());
            EXPECT_EQ(restore ? 2001 : 1001, converted_schema->index(0).index_id());
            EXPECT_EQ(restore ? 2002 : 1002, converted_schema->index(1).index_id());
            EXPECT_NE(converted_schema->index(0).index_id(), converted_schema->index(1).index_id());
            EXPECT_EQ("idx_c1", converted_schema->index(0).index_name());
            EXPECT_EQ("idx_c1_ci", converted_schema->index(1).index_name());
            EXPECT_EQ("lowercase_normalizer",
                      converted_schema->index(1).properties().at("normalizer"));
        }
    }
}

TEST_F(SnapshotManagerTest, RenameDualInvertedIndexesByDefinition) {
    TabletSchemaPB source;
    for (int i = 0; i < 2; ++i) {
        auto* index = source.add_index();
        index->set_index_id(1001 + i);
        index->set_index_name(i == 0 ? "idx_c1" : "idx_c1_ci");
        index->set_index_type(IndexType::INVERTED);
        index->add_col_unique_id(1);
        if (i == 1) {
            (*index->mutable_properties())["normalizer"] = "lowercase_normalizer";
        }
    }
    for (int scenario = 0; scenario < 4; ++scenario) {
        SCOPED_TRACE(scenario);
        auto target_pb = source;
        target_pb.mutable_index(0)->set_index_id(2001);
        target_pb.mutable_index(1)->set_index_id(2002);
        if (scenario == 1) {
            target_pb.mutable_index(1)->set_index_name("idx_c1_other");
        } else if (scenario == 2) {
            (*target_pb.mutable_index(1)->mutable_properties())["normalizer"] = "other_normalizer";
        } else if (scenario == 3) {
            target_pb.mutable_index(1)->set_index_suffix_name("other_path");
        }
        target_pb.mutable_index()->SwapElements(0, 1);
        auto target = std::make_shared<TabletSchema>();
        target->init_from_pb(target_pb);
        auto converted = source;
        ASSERT_TRUE(_engine->snapshot_mgr()->_rename_index_ids(converted, target).ok());
        EXPECT_EQ(2001, converted.index(0).index_id());
        EXPECT_EQ(scenario == 0 ? 2002 : 1002, converted.index(1).index_id());
        EXPECT_NE(converted.index(0).index_id(), converted.index(1).index_id());
    }
    auto converted = source;
    ASSERT_TRUE(_engine->snapshot_mgr()->_rename_index_ids(converted, nullptr).ok());
    EXPECT_EQ(source.SerializeAsString(), converted.SerializeAsString());
}

TEST_F(SnapshotManagerTest, RenamePartiallyMatchedIndexesWithOverlappingIds) {
    TabletSchemaPB source;
    for (int i = 0; i < 2; ++i) {
        auto* index = source.add_index();
        index->set_index_id(1001 + i);
        index->set_index_name(i == 0 ? "idx_c1" : "idx_c2");
        index->set_index_type(IndexType::INVERTED);
        index->add_col_unique_id(1 + i);
    }
    // Exercise both source and target orders: b may be visited before a is remapped.
    for (bool reverse_source : {false, true}) {
        for (bool reverse_target : {false, true}) {
            for (int scenario = 0; scenario < 4; ++scenario) {
                SCOPED_TRACE(testing::Message()
                             << reverse_source << "," << reverse_target << "," << scenario);
                auto target_pb = source;
                target_pb.mutable_index(0)->set_index_id(1002);
                target_pb.mutable_index(1)->set_index_id(1003);
                (*target_pb.mutable_index(1)->mutable_properties())["normalizer"] =
                        "lowercase_normalizer";
                if (scenario == 1) {
                    // No legacy target for b: its retained ID collides with a's matched ID.
                    target_pb.mutable_index()->RemoveLast();
                } else if (scenario == 3) {
                    // Equal IDs with different suffixes are distinct directory identities.
                    target_pb.mutable_index(0)->set_index_suffix_name("path");
                }
                if (reverse_target) {
                    target_pb.mutable_index()->SwapElements(0, target_pb.index_size() - 1);
                }
                auto target = std::make_shared<TabletSchema>();
                target->init_from_pb(target_pb);
                auto converted = source;
                if (scenario == 2) {
                    auto* index = converted.add_index();
                    index->CopyFrom(source.index(0));
                    // A retained third index already occupies the legacy target ID.
                    index->set_index_id(1003);
                    index->set_index_name("idx_c3");
                    index->set_col_unique_id(0, 3);
                } else if (scenario == 3) {
                    converted.mutable_index(0)->set_index_suffix_name("path");
                }
                if (reverse_source) {
                    converted.mutable_index()->SwapElements(0, 1);
                }
                auto original = converted;
                auto status = _engine->snapshot_mgr()->_rename_index_ids(converted, target);
                if (scenario == 1 || scenario == 2) {
                    EXPECT_FALSE(status.ok());
                    EXPECT_NE(status.to_string().find("duplicate index identity"),
                              std::string::npos);
                    EXPECT_EQ(original.SerializeAsString(), converted.SerializeAsString());
                } else {
                    ASSERT_TRUE(status.ok()) << status;
                    const auto& a = converted.index(reverse_source ? 1 : 0);
                    const auto& b = converted.index(reverse_source ? 0 : 1);
                    EXPECT_EQ(1002, a.index_id());
                    EXPECT_EQ(scenario == 0 ? 1003 : 1002, b.index_id());
                    EXPECT_TRUE(a.index_id() != b.index_id() ||
                                a.index_suffix_name() != b.index_suffix_name());
                    original.mutable_index(reverse_source ? 1 : 0)->set_index_id(a.index_id());
                    original.mutable_index(reverse_source ? 0 : 1)->set_index_id(b.index_id());
                    EXPECT_EQ(original.SerializeAsString(), converted.SerializeAsString());
                }
            }
        }
    }
}

} // namespace doris
