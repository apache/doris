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

#include "common/config.h"
#include "common/status.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "storage/data_dir.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/options.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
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

    // verify index: snapshot's secondary index_id must be preserved as-is
    EXPECT_EQ(converted_meta_pb.schema().index_size(), 1);
    const TabletIndexPB& converted_index = converted_meta_pb.schema().index(0);
    EXPECT_EQ(converted_index.index_id(), 1001);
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
    EXPECT_EQ(converted_rowset_index.index_id(), 1001);
    EXPECT_EQ(converted_rowset_index.index_name(), "test_index");
    EXPECT_EQ(converted_rowset_index.index_type(), IndexType::BITMAP);
    EXPECT_EQ(converted_rowset_index.col_unique_id_size(), 1);
    EXPECT_EQ(converted_rowset_index.col_unique_id(0), 0);
}

TEST_F(SnapshotManagerTest, ConvertRowsetIdsPreservesMultipleInvertedIndexesOnSameColumn) {
    std::string clone_dir = _engine_data_path + "/clone_dir_multi_inverted_idx";
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(clone_dir).ok());

    TabletMetaPB tablet_meta_pb = testutil::create_tablet_meta_pb(10007, 12347, 1, 1001, 101);
    TabletSchemaPB* schema_pb = tablet_meta_pb.mutable_schema();
    schema_pb->set_keys_type(KeysType::UNIQUE_KEYS);
    schema_pb->set_num_short_key_columns(1);
    schema_pb->set_num_rows_per_row_block(1024);
    schema_pb->set_compress_kind(COMPRESS_LZ4);

    testutil::add_column_pb(schema_pb, 0, "k1", "INT", true, false);
    testutil::add_column_pb(schema_pb, 1, "txt", "STRING", false, true);

    TabletIndexPB* idx_icu = schema_pb->add_index();
    idx_icu->set_index_id(3001);
    idx_icu->set_index_name("idx_icu");
    idx_icu->set_index_type(IndexType::INVERTED);
    idx_icu->add_col_unique_id(1);
    (*idx_icu->mutable_properties())["analyzer"] = "icu";

    TabletIndexPB* idx_bigram = schema_pb->add_index();
    idx_bigram->set_index_id(3002);
    idx_bigram->set_index_name("idx_bigram");
    idx_bigram->set_index_type(IndexType::INVERTED);
    idx_bigram->add_col_unique_id(1);
    (*idx_bigram->mutable_properties())["analyzer"] = "bigram";

    auto populate_rowset = [&](RowsetMetaPB* rs_meta, int64_t start_v, int64_t end_v) {
        rs_meta->set_rowset_id(0);
        rs_meta->set_rowset_id_v2(_engine->next_rowset_id().to_string());
        rs_meta->set_tablet_id(10007);
        rs_meta->set_tablet_schema_hash(12347);
        rs_meta->set_rowset_type(BETA_ROWSET);
        rs_meta->set_rowset_state(VISIBLE);
        rs_meta->set_start_version(start_v);
        rs_meta->set_end_version(end_v);
        rs_meta->set_num_rows(0);
        rs_meta->set_num_segments(0);
        rs_meta->set_empty(true);
        rs_meta->set_segments_overlap_pb(NONOVERLAPPING);
        rs_meta->mutable_tablet_schema()->CopyFrom(*schema_pb);
    };

    populate_rowset(tablet_meta_pb.add_rs_metas(), 2, 2);
    populate_rowset(tablet_meta_pb.add_stale_rs_metas(), 3, 3);

    int64_t target_tablet_id = 20007;
    int64_t replica_id = 2;
    int64_t table_id = 2001;
    int64_t partition_id = 201;
    int32_t schema_hash = 12347;

    std::string meta_file = clone_dir + "/" + std::to_string(target_tablet_id) + ".hdr";
    ASSERT_TRUE(TabletMeta::save(meta_file, tablet_meta_pb).ok());

    // Create existing local target tablet with the same two inverted indexes on column `txt` (uid=1),
    // matching incremental clone onto an existing replica.
    TCreateTabletReq create_tablet_req;
    create_tablet_req.__set_tablet_id(target_tablet_id);
    create_tablet_req.__set_replica_id(replica_id);
    create_tablet_req.__set_table_id(table_id);
    create_tablet_req.__set_partition_id(partition_id);
    create_tablet_req.__set_version(1);

    TTabletSchema tschema;
    tschema.__set_schema_hash(schema_hash);
    tschema.__set_short_key_column_count(1);
    tschema.__set_keys_type(TKeysType::UNIQUE_KEYS);
    tschema.__set_storage_type(TStorageType::COLUMN);

    TColumn col_k1;
    col_k1.__set_column_name("k1");
    col_k1.__set_col_unique_id(0);
    col_k1.__set_is_key(true);
    col_k1.__set_is_allow_null(false);
    TColumnType int_type;
    int_type.__set_type(TPrimitiveType::INT);
    col_k1.__set_column_type(int_type);

    TColumn col_txt;
    col_txt.__set_column_name("txt");
    col_txt.__set_col_unique_id(1);
    col_txt.__set_is_key(false);
    col_txt.__set_is_allow_null(true);
    col_txt.__set_aggregation_type(TAggregationType::REPLACE);
    TColumnType string_type;
    string_type.__set_type(TPrimitiveType::STRING);
    col_txt.__set_column_type(string_type);
    tschema.__set_columns({col_k1, col_txt});

    TOlapTableIndex tidx1;
    tidx1.__set_index_id(3001);
    tidx1.__set_index_name("idx_icu");
    tidx1.__set_index_type(TIndexType::INVERTED);
    tidx1.__set_columns({"txt"});
    tidx1.__set_column_unique_ids({1});
    tidx1.__set_properties({{"analyzer", "icu"}});

    TOlapTableIndex tidx2;
    tidx2.__set_index_id(3002);
    tidx2.__set_index_name("idx_bigram");
    tidx2.__set_index_type(TIndexType::INVERTED);
    tidx2.__set_columns({"txt"});
    tidx2.__set_column_unique_ids({1});
    tidx2.__set_properties({{"analyzer", "bigram"}});
    tschema.__set_indexes({tidx1, tidx2});

    create_tablet_req.__set_tablet_schema(tschema);
    std::vector<DataDir*> stores = {_data_dir};
    RuntimeProfile profile("CreateTabletMultiIdx");
    ASSERT_TRUE(_engine->tablet_manager()->create_tablet(create_tablet_req, stores, &profile).ok());

    auto result = _engine->snapshot_mgr()->convert_rowset_ids(
            clone_dir, target_tablet_id, replica_id, table_id, partition_id, schema_hash);
    ASSERT_TRUE(result.has_value()) << result.error();

    TabletMetaPB converted_meta_pb;
    ASSERT_TRUE(TabletMeta::load_from_file(meta_file, &converted_meta_pb).ok());

    auto check_two_indexes = [](const TabletSchemaPB& schema) {
        ASSERT_EQ(schema.index_size(), 2);
        EXPECT_EQ(schema.index(0).index_id(), 3001);
        EXPECT_EQ(schema.index(0).index_name(), "idx_icu");
        EXPECT_EQ(schema.index(1).index_id(), 3002);
        EXPECT_EQ(schema.index(1).index_name(), "idx_bigram");
    };

    check_two_indexes(converted_meta_pb.schema());
    ASSERT_EQ(converted_meta_pb.rs_metas_size(), 1);
    check_two_indexes(converted_meta_pb.rs_metas(0).tablet_schema());
    ASSERT_EQ(converted_meta_pb.stale_rs_metas_size(), 1);
    check_two_indexes(converted_meta_pb.stale_rs_metas(0).tablet_schema());
}


TEST_F(SnapshotManagerTest, ConvertRowsetIdsPreservesOverlapAndAggregatedKeyBounds) {
    test::set_config(config::segments_key_bounds_truncation_threshold, -1);
    test::set_config(config::enable_file_cache, false);

    auto make_bound = [](const std::string& min_k, const std::string& max_k) {
        KeyBoundsPB kb;
        kb.set_min_key(min_k);
        kb.set_max_key(max_k);
        return kb;
    };

    auto create_placeholder_segments = [](const std::string& dir, const std::string& rs_id,
                                          int num_segments) {
        for (int s = 0; s < num_segments; ++s) {
            io::FileWriterPtr fw;
            std::string path = fmt::format("{}/{}_{}.dat", dir, rs_id, s);
            ASSERT_TRUE(io::global_local_filesystem()->create_file(path, &fw).ok()) << path;
            ASSERT_TRUE(fw->append("dummy").ok());
            ASSERT_TRUE(fw->close().ok());
        }
    };

    struct Case {
        std::string name;
        bool is_mow;
        int num_segments;
        SegmentsOverlapPB src_overlap;
        bool src_aggregated;
        std::vector<KeyBoundsPB> src_bounds;
        bool dst_agg_config;
        bool check_seg_num;
        SegmentsOverlapPB expect_overlap;
        bool expect_aggregated;
        int expect_bounds_size;
        std::string expect_first_min;
        std::string expect_first_max;
    };

    std::vector<Case> cases = {
            // 0. Default production config (check_segment_when_build_rowset_meta=false):
            //    multi-segment OVERLAPPING non-MOW rowset with aggregated bounds cloned onto
            //    dst BE with aggregation enabled.
            {"agg_overlapping_dst_agg_on_default_check_off",
             false,
             3,
             OVERLAPPING,
             true,
             {make_bound("k00", "k99")},
             true,
             false,
             OVERLAPPING,
             true,
             1,
             "k00",
             "k99"},
            // 1. Core repro with check_segment_when_build_rowset_meta=true.
            {"agg_overlapping_dst_agg_on",
             false,
             3,
             OVERLAPPING,
             true,
             {make_bound("k00", "k99")},
             true,
             true,
             OVERLAPPING,
             true,
             1,
             "k00",
             "k99"},
            // 2. Cross-config clone: aggregated OVERLAPPING source -> non-aggregated dst BE.
            //    Must preserve BOTH OVERLAPPING and segments_key_bounds_aggregated=true.
            {"agg_overlapping_dst_agg_off",
             false,
             3,
             OVERLAPPING,
             true,
             {make_bound("k00", "k99")},
             false,
             true,
             OVERLAPPING,
             true,
             1,
             "k00",
             "k99"},
            // 3. Multi-segment NONOVERLAPPING with aggregated bounds -> stays NONOVERLAPPING.
            {"agg_nonoverlapping_dst_agg_on",
             false,
             3,
             NONOVERLAPPING,
             true,
             {make_bound("k00", "k99")},
             true,
             true,
             NONOVERLAPPING,
             true,
             1,
             "k00",
             "k99"},
            // 4. Reverse cross-config: per-segment overlapping bounds (src agg=false)
            //    cloned onto dst agg=true BE -> stays OVERLAPPING and aggregates to [k01, k90].
            {"per_seg_overlapping_dst_agg_on",
             false,
             3,
             OVERLAPPING,
             false,
             {make_bound("k10", "k50"), make_bound("k01", "k80"), make_bound("k30", "k90")},
             true,
             true,
             OVERLAPPING,
             true,
             1,
             "k01",
             "k90"},
            // 5. Per-segment non-overlapping bounds cloned onto dst agg=true BE
            //    -> inferred NONOVERLAPPING and aggregated to [k01, k90].
            {"per_seg_nonoverlapping_dst_agg_on",
             false,
             3,
             OVERLAP_UNKNOWN,
             false,
             {make_bound("k01", "k20"), make_bound("k30", "k50"), make_bound("k60", "k90")},
             true,
             true,
             NONOVERLAPPING,
             true,
             1,
             "k01",
             "k90"},
            // 6. Single-segment rowset with aggregated bounds -> preserves NONOVERLAPPING.
            {"single_seg_agg",
             false,
             1,
             NONOVERLAPPING,
             true,
             {make_bound("k10", "k20")},
             true,
             true,
             NONOVERLAPPING,
             true,
             1,
             "k10",
             "k20"},
            // 7. MOW table with per-segment overlapping bounds -> preserves OVERLAPPING and
            //    never aggregates bounds even when enable_aggregate_non_mow_key_bounds=true.
            {"mow_per_seg_overlapping_dst_agg_on",
             true,
             3,
             OVERLAPPING,
             false,
             {make_bound("k10", "k50"), make_bound("k20", "k80"), make_bound("k30", "k90")},
             true,
             true,
             OVERLAPPING,
             false,
             3,
             "k10",
             "k50"},
    };

    for (size_t i = 0; i < cases.size(); ++i) {
        const auto& c = cases[i];
        SCOPED_TRACE(c.name);
        test::set_config(config::enable_aggregate_non_mow_key_bounds, c.dst_agg_config);
        test::set_config(config::check_segment_when_build_rowset_meta, c.check_seg_num);

        const std::string clone_dir = _engine_data_path + "/clone_kb_" + c.name;
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(clone_dir).ok());

        const int64_t src_tablet_id = 30000 + static_cast<int64_t>(i);
        const int64_t dst_tablet_id = 40000 + static_cast<int64_t>(i);
        const int32_t schema_hash = 65432;
        auto tablet_meta = testutil::create_tablet_meta_pb(src_tablet_id, schema_hash, 1, 1000, 100);
        tablet_meta.set_enable_unique_key_merge_on_write(c.is_mow);
        auto* schema = tablet_meta.mutable_schema();
        schema->set_keys_type(c.is_mow ? UNIQUE_KEYS : DUP_KEYS);
        schema->set_num_short_key_columns(1);
        schema->set_num_rows_per_row_block(1024);
        schema->set_compress_kind(COMPRESS_LZ4);
        testutil::add_column_pb(schema, 0, "k1", "INT", true, false);
        testutil::add_column_pb(schema, 1, "v1", "INT", false, true);

        const std::string src_rs_id = _engine->next_rowset_id().to_string();
        create_placeholder_segments(clone_dir, src_rs_id, c.num_segments);

        auto* rs = tablet_meta.add_rs_metas();
        rs->set_rowset_id(0);
        rs->set_rowset_id_v2(src_rs_id);
        rs->set_tablet_id(src_tablet_id);
        rs->set_tablet_schema_hash(schema_hash);
        rs->set_rowset_type(BETA_ROWSET);
        rs->set_rowset_state(VISIBLE);
        rs->set_start_version(4);
        rs->set_end_version(4);
        rs->set_num_rows(c.num_segments * 100);
        rs->set_num_segments(c.num_segments);
        rs->set_empty(false);
        rs->set_segments_overlap_pb(c.src_overlap);
        rs->set_segments_key_bounds_aggregated(c.src_aggregated);
        for (int s = 0; s < c.num_segments; ++s) {
            rs->add_num_segment_rows(100);
        }
        for (const auto& kb : c.src_bounds) {
            rs->add_segments_key_bounds()->CopyFrom(kb);
        }
        rs->mutable_tablet_schema()->CopyFrom(*schema);

        const std::string meta_file = fmt::format("{}/{}.hdr", clone_dir, dst_tablet_id);
        ASSERT_TRUE(TabletMeta::save(meta_file, tablet_meta).ok());

        auto result = _engine->snapshot_mgr()->convert_rowset_ids(
                clone_dir, dst_tablet_id, 2, 2000, 200, schema_hash);
        ASSERT_TRUE(result.has_value()) << c.name << ": " << result.error();

        TabletMetaPB converted;
        ASSERT_TRUE(TabletMeta::load_from_file(meta_file, &converted).ok());
        ASSERT_EQ(1, converted.rs_metas_size());
        const auto& out_rs = converted.rs_metas(0);
        EXPECT_NE(src_rs_id, out_rs.rowset_id_v2());
        EXPECT_EQ(c.num_segments, out_rs.num_segments());
        EXPECT_EQ(c.expect_overlap, out_rs.segments_overlap_pb());
        EXPECT_EQ(c.expect_aggregated, out_rs.segments_key_bounds_aggregated());
        ASSERT_EQ(c.expect_bounds_size, out_rs.segments_key_bounds_size());
        EXPECT_EQ(c.expect_first_min, out_rs.segments_key_bounds(0).min_key());
        EXPECT_EQ(c.expect_first_max, out_rs.segments_key_bounds(0).max_key());
    }
}

TEST_F(SnapshotManagerTest, AddRowsetForLinkedSchemaChangePreservesOverlapWhenAggregated) {
    test::set_config(config::segments_key_bounds_truncation_threshold, -1);

    const std::string src_dir = _engine_data_path + "/linked_sc_src";
    const std::string dst_dir = _engine_data_path + "/linked_sc_dst";
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(src_dir).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(dst_dir).ok());

    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(DUP_KEYS);
    schema_pb.set_num_short_key_columns(1);
    schema_pb.set_num_rows_per_row_block(1024);
    schema_pb.set_compress_kind(COMPRESS_LZ4);
    testutil::add_column_pb(&schema_pb, 0, "k1", "INT", true, false);
    testutil::add_column_pb(&schema_pb, 1, "v1", "INT", false, true);
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);

    auto run_linked_sc = [&](const std::string& tag, bool src_aggregated, bool dst_agg_config,
                             bool check_seg_num) {
        SCOPED_TRACE(tag);
        test::set_config(config::enable_aggregate_non_mow_key_bounds, dst_agg_config);
        test::set_config(config::check_segment_when_build_rowset_meta, check_seg_num);

        RowsetId src_rs_id = _engine->next_rowset_id();
        for (int s = 0; s < 3; ++s) {
            io::FileWriterPtr fw;
            std::string path = fmt::format("{}/{}_{}.dat", src_dir, src_rs_id.to_string(), s);
            ASSERT_TRUE(io::global_local_filesystem()->create_file(path, &fw).ok());
            ASSERT_TRUE(fw->append("dummy").ok());
            ASSERT_TRUE(fw->close().ok());
        }

        RowsetMetaPB rs_pb;
        rs_pb.set_rowset_id(0);
        rs_pb.set_rowset_id_v2(src_rs_id.to_string());
        rs_pb.set_tablet_id(50001);
        rs_pb.set_tablet_schema_hash(12345);
        rs_pb.set_rowset_type(BETA_ROWSET);
        rs_pb.set_rowset_state(VISIBLE);
        rs_pb.set_start_version(4);
        rs_pb.set_end_version(4);
        rs_pb.set_num_rows(300);
        rs_pb.set_num_segments(3);
        rs_pb.set_empty(false);
        rs_pb.set_segments_overlap_pb(OVERLAPPING);
        rs_pb.set_segments_key_bounds_aggregated(src_aggregated);
        for (int s = 0; s < 3; ++s) {
            rs_pb.add_num_segment_rows(100);
        }
        auto* kb = rs_pb.add_segments_key_bounds();
        kb->set_min_key("a00");
        kb->set_max_key("z99");
        rs_pb.mutable_tablet_schema()->CopyFrom(schema_pb);

        auto src_meta = std::make_shared<RowsetMeta>();
        src_meta->init_from_pb(rs_pb);
        RowsetSharedPtr src_rowset;
        ASSERT_TRUE(RowsetFactory::create_rowset(schema, src_dir, src_meta, &src_rowset).ok());

        RowsetWriterContext ctx;
        ctx.rowset_id = _engine->next_rowset_id();
        ctx.tablet_id = 50002;
        ctx.tablet_schema_hash = 12345;
        ctx.partition_id = 100;
        ctx.rowset_type = BETA_ROWSET;
        ctx.rowset_state = VISIBLE;
        ctx.tablet_path = dst_dir;
        ctx.tablet_schema = schema;
        ctx.version = Version(4, 4);
        ctx.segments_overlap = src_meta->segments_overlap();
        ctx.enable_unique_key_merge_on_write = false;

        auto writer_res = RowsetFactory::create_rowset_writer(*_engine, ctx, false);
        ASSERT_TRUE(writer_res.has_value()) << writer_res.error();
        auto writer = std::move(writer_res).value();
        ASSERT_TRUE(writer->add_rowset_for_linked_schema_change(src_rowset).ok());
        RowsetSharedPtr dst_rowset;
        Status build_st = writer->build(dst_rowset);
        ASSERT_TRUE(build_st.ok()) << tag << ": " << build_st;
        EXPECT_EQ(3, dst_rowset->num_segments());
        EXPECT_EQ(OVERLAPPING, dst_rowset->rowset_meta()->segments_overlap());
        EXPECT_TRUE(dst_rowset->rowset_meta()->is_segments_overlapping());
        EXPECT_EQ(1, dst_rowset->rowset_meta()->get_segments_key_bounds().size());
        if (src_aggregated || dst_agg_config) {
            EXPECT_TRUE(dst_rowset->rowset_meta()->is_segments_key_bounds_aggregated());
        }
    };

    run_linked_sc("agg_src_dst_agg_on", true, true, true);
    run_linked_sc("agg_src_dst_agg_off", true, false, true);
    // Legacy inconsistent rowset (3 segments, 1 key bound, aggregated=false) must still not
    // overwrite OVERLAPPING to NONOVERLAPPING.
    run_linked_sc("legacy_size_mismatch_dst_agg_off", false, false, false);
}

} // namespace doris
