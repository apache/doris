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
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>
#include <stdlib.h>
#include <unistd.h>

#include <array>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "io/fs/local_file_system.h"
#include "load/memtable/memtable_memory_limiter.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "storage/changelog.h"
#include "storage/data_dir.h"
#include "storage/rowset_builder.h"
#include "storage/segment/vertical_segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta_manager.h"
#include "storage/tablet_info.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"

namespace doris {

static StorageEngine* engine_ref = nullptr;

static Status open_engine() {
    std::vector<StorePath> paths;
    paths.emplace_back(config::storage_root_path, -1);

    EngineOptions options;
    options.store_paths = paths;
    auto engine = std::make_unique<StorageEngine>(options);
    RETURN_IF_ERROR(engine->open());
    engine_ref = engine.get();
    ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
    return Status::OK();
}

static Status set_up() {
    RETURN_IF_ERROR(io::global_local_filesystem()->delete_directory(config::storage_root_path));
    RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(config::storage_root_path));
    ExecEnv::GetInstance()->set_memtable_memory_limiter(new MemTableMemoryLimiter());
    return open_engine();
}

static Status restart_engine() {
    engine_ref = nullptr;
    ExecEnv::GetInstance()->set_storage_engine(nullptr);
    return open_engine();
}

static void tear_down() {
    ExecEnv* exec_env = doris::ExecEnv::GetInstance();
    exec_env->set_memtable_memory_limiter(nullptr);
    engine_ref = nullptr;
    exec_env->set_storage_engine(nullptr);
    EXPECT_EQ(system("rm -rf ./data_test"), 0);
    static_cast<void>(io::global_local_filesystem()->delete_directory(
            std::string(getenv("DORIS_HOME")) + "/" + UNUSED_PREFIX));
}

class GroupRowsetBuilderTest : public ::testing::Test {
public:
    static void SetUpTestSuite() {
        const auto status = set_up();
        ASSERT_TRUE(status.ok()) << status;
    }
    static void TearDownTestSuite() { tear_down(); }
};

// The suite's storage engine lives in ./data_test; restart_engine() opens it there again.
DORIS_TEST_SUITE_CONFIG(GroupRowsetBuilderTest) {
    config::storage_root_path = std::filesystem::current_path().string() + "/data_test";
}

TEST_F(GroupRowsetBuilderTest, buildWithChangelogMeta) {
    std::unique_ptr<RuntimeProfile> profile = std::make_unique<RuntimeProfile>("CreateTablet");
    auto request = testutil::create_tablet_request(
            10010, 270068390, 10001, 1, TKeysType::UNIQUE_KEYS,
            {{"k1", TPrimitiveType::INT, true}, {"v1", TPrimitiveType::INT, false}});
    request.__set_enable_unique_key_merge_on_write(true);
    testutil::enable_changelog(&request);
    Status res = engine_ref->create_tablet(request, profile.get());
    ASSERT_TRUE(res.ok());

    TabletSharedPtr tablet = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_TRUE(tablet != nullptr);

    auto changelog_request = request;
    changelog_request.tablet_id = 10011;
    auto changelog_tablet_schema = testutil::create_changelog_tablet_schema(
            request.tablet_schema, request.tablet_schema.schema_hash + 1);
    changelog_request.tablet_schema = changelog_tablet_schema;
    res = engine_ref->create_tablet(changelog_request, profile.get());
    ASSERT_TRUE(res.ok());
    TabletSharedPtr changelog_tablet =
            engine_ref->tablet_manager()->get_tablet(changelog_request.tablet_id);
    ASSERT_TRUE(changelog_tablet != nullptr);

    PUniqueId load_id;
    load_id.set_hi(0);
    load_id.set_lo(0);
    const int64_t index_id = 10001;
    const int64_t changelog_index_id = 10002;

    TDescriptorTable tdesc_tbl =
            testutil::create_descriptor_table({{TYPE_INT, "k1", false}, {TYPE_INT, "v1", false}});
    auto param = testutil::create_table_schema_param(
            tdesc_tbl, index_id, request.tablet_schema.schema_hash, request.tablet_schema.columns,
            changelog_index_id, changelog_tablet_schema.schema_hash,
            &changelog_tablet_schema.columns);
    ASSERT_NE(param, nullptr);

    WriteRequest data_req;
    data_req.tablet_id = request.tablet_id;
    data_req.schema_hash = request.tablet_schema.schema_hash;
    data_req.txn_id = 20010;
    data_req.partition_id = request.partition_id;
    data_req.index_id = index_id;
    data_req.load_id = load_id;
    data_req.table_schema_param = param;
    data_req.write_req_type = WriteRequestType::DATA;

    WriteRequest changelog_req = data_req;
    changelog_req.tablet_id = changelog_request.tablet_id;
    changelog_req.index_id = changelog_index_id;
    changelog_req.schema_hash = changelog_tablet_schema.schema_hash;
    changelog_req.write_req_type = WriteRequestType::CHANGELOG;

    WriteRequest group_req = data_req;
    group_req.write_req_type = WriteRequestType::GROUP;

    GroupRowsetBuilder builder(*engine_ref, group_req, data_req, changelog_req, profile.get());
    ASSERT_TRUE(builder.init().ok());
    ASSERT_TRUE(builder.rowset_writer()->flush().ok());
    ASSERT_TRUE(builder.build_rowset().ok());

    auto changelog_meta = builder.changelog_builder()->rowset()->rowset_meta();
    auto data_meta = builder.txn_rowset_builder()->rowset()->rowset_meta();
    ASSERT_TRUE(changelog_meta->is_changelog());
    ASSERT_FALSE(data_meta->is_changelog());
    ASSERT_EQ(changelog_tablet_schema.schema_hash, changelog_meta->tablet_schema_hash());
    ASSERT_EQ(request.tablet_schema.schema_hash, data_meta->tablet_schema_hash());
    ASSERT_EQ(changelog_index_id, changelog_meta->index_id());
    ASSERT_EQ(index_id, data_meta->index_id());

    // Changelog schema must contain LSN column so that the derive stage can locate it.
    ASSERT_GE(changelog_meta->tablet_schema()->changelog_lsn_col_idx(), 0);

    res = engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    ASSERT_TRUE(res.ok());
    res = engine_ref->tablet_manager()->drop_tablet(changelog_request.tablet_id,
                                                    changelog_request.replica_id, false);
    ASSERT_TRUE(res.ok());
}

TEST_F(GroupRowsetBuilderTest, recoverMultipleChangelogPairsInOneTxn) {
    constexpr int64_t partition_id = 10100;
    constexpr int64_t txn_id = 20100;
    constexpr int64_t index_id = 30100;
    constexpr int64_t changelog_index_id = 30101;
    constexpr int32_t schema_hash = 40100;
    constexpr int32_t changelog_schema_hash = 40101;
    constexpr std::array<std::pair<int64_t, int64_t>, 2> tablet_pairs = {std::pair {10100, 10101},
                                                                         std::pair {10200, 10201}};

    auto base_request = testutil::create_tablet_request(
            0, schema_hash, partition_id, 1, TKeysType::UNIQUE_KEYS,
            {{"k1", TPrimitiveType::INT, true}, {"v1", TPrimitiveType::INT, false}});
    base_request.__set_enable_unique_key_merge_on_write(true);
    testutil::enable_changelog(&base_request);
    auto changelog_schema = testutil::create_changelog_tablet_schema(base_request.tablet_schema,
                                                                     changelog_schema_hash);

    RuntimeProfile profile("CreateTablet");
    for (const auto& [base_tablet_id, changelog_tablet_id] : tablet_pairs) {
        base_request.tablet_id = base_tablet_id;
        ASSERT_TRUE(engine_ref->create_tablet(base_request, &profile).ok());

        auto changelog_request = base_request;
        changelog_request.tablet_id = changelog_tablet_id;
        changelog_request.tablet_schema = changelog_schema;
        changelog_request.__set_base_tablet_id(base_tablet_id);
        changelog_request.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);
        ASSERT_TRUE(engine_ref->create_tablet(changelog_request, &profile).ok());

        auto base_tablet = engine_ref->tablet_manager()->get_tablet(base_tablet_id);
        ASSERT_NE(base_tablet, nullptr);
        TabletMetaPB in_memory_meta_pb;
        base_tablet->tablet_meta()->to_meta_pb(&in_memory_meta_pb, false);
        EXPECT_EQ(in_memory_meta_pb.changelog_tablet_id(), changelog_tablet_id);

        TabletMetaSharedPtr persisted_meta = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(base_tablet->data_dir(), base_tablet_id,
                                                schema_hash, persisted_meta)
                            .ok());
        TabletMetaPB persisted_meta_pb;
        persisted_meta->to_meta_pb(&persisted_meta_pb, false);
        EXPECT_EQ(persisted_meta_pb.changelog_tablet_id(), changelog_tablet_id);
    }

    TDescriptorTable tdesc_tbl =
            testutil::create_descriptor_table({{TYPE_INT, "k1", false}, {TYPE_INT, "v1", false}});
    auto schema_param = testutil::create_table_schema_param(
            tdesc_tbl, index_id, schema_hash, base_request.tablet_schema.columns,
            changelog_index_id, changelog_schema_hash, &changelog_schema.columns);
    ASSERT_NE(schema_param, nullptr);

    PUniqueId load_id;
    load_id.set_hi(0);
    load_id.set_lo(1);
    for (const auto& [base_tablet_id, changelog_tablet_id] : tablet_pairs) {
        WriteRequest data_req;
        data_req.tablet_id = base_tablet_id;
        data_req.schema_hash = schema_hash;
        data_req.txn_id = txn_id;
        data_req.partition_id = partition_id;
        data_req.index_id = index_id;
        data_req.load_id = load_id;
        data_req.table_schema_param = schema_param;
        data_req.write_req_type = WriteRequestType::DATA;

        WriteRequest changelog_req = data_req;
        changelog_req.tablet_id = changelog_tablet_id;
        changelog_req.index_id = changelog_index_id;
        changelog_req.schema_hash = changelog_schema_hash;
        changelog_req.write_req_type = WriteRequestType::CHANGELOG;

        WriteRequest group_req = data_req;
        group_req.write_req_type = WriteRequestType::GROUP;

        GroupRowsetBuilder builder(*engine_ref, group_req, data_req, changelog_req, &profile);
        ASSERT_TRUE(builder.init().ok());
        ASSERT_TRUE(builder.rowset_writer()->flush().ok());
        ASSERT_TRUE(builder.build_rowset().ok());
        ASSERT_TRUE(builder.commit_txn().ok());
    }

    const auto restart_status = restart_engine();
    ASSERT_TRUE(restart_status.ok()) << restart_status;

    std::map<TabletInfo, RowsetSharedPtr> rowsets;
    std::map<TabletInfo, std::shared_ptr<TabletTxnInfo>> txn_infos;
    engine_ref->txn_manager()->get_txn_related_tablets(txn_id, partition_id, &rowsets, &txn_infos);
    ASSERT_EQ(txn_infos.size(), tablet_pairs.size());
    for (const auto& [base_tablet_id, changelog_tablet_id] : tablet_pairs) {
        auto base_tablet = engine_ref->tablet_manager()->get_tablet(base_tablet_id);
        ASSERT_NE(base_tablet, nullptr);
        auto txn_info = txn_infos.find(base_tablet->get_tablet_info());
        ASSERT_NE(txn_info, txn_infos.end());
        ASSERT_NE(txn_info->second->attach_changelog.tablet, nullptr);
        ASSERT_NE(txn_info->second->attach_changelog.rowset, nullptr);
        EXPECT_EQ(txn_info->second->attach_changelog.tablet->tablet_id(), changelog_tablet_id);
        EXPECT_EQ(txn_info->second->attach_changelog.rowset->rowset_meta()->tablet_id(),
                  changelog_tablet_id);
    }
}

TEST_F(GroupRowsetBuilderTest, MappingRequiredOnlyForPositiveSourceRelationship) {
    const auto descriptors = testutil::create_descriptor_table({});
    TOlapTableSchemaParam wire;
    wire.db_id = 1;
    wire.table_id = 2;
    wire.version = 1;
    wire.tuple_desc = descriptors.tupleDescriptors[0];
    wire.indexes.resize(1);
    wire.indexes[0].id = 10;
    wire.indexes[0].schema_hash = 0;
    // FE sets this field on ordinary indexes too; explicit zero is ordinary.
    wire.indexes[0].__set_changelog_index_id(0);
    TOlapTableIndexSchema target;
    target.id = 20;
    target.schema_hash = 0;
    target.__set_changelog_index_id(20);
    wire.__set_changelog_index_schemas({target});
    OlapTableSchemaParam ordinary;
    ASSERT_TRUE(ordinary.init(wire).ok());
    POlapTableSchemaParam encoded;
    ordinary.to_protobuf(&encoded);
    encoded.mutable_indexes(0)->set_changelog_index_id(0);
    encoded.mutable_changelog_index_schemas(0)->set_changelog_index_id(20);
    OlapTableSchemaParam recovered;
    EXPECT_TRUE(recovered.init(encoded).ok());

    wire.indexes[0].__set_changelog_index_id(20);
    OlapTableSchemaParam missing_thrift;
    EXPECT_FALSE(missing_thrift.init(wire).ok());
    encoded.mutable_indexes(0)->set_changelog_index_id(20);
    OlapTableSchemaParam missing_protobuf;
    EXPECT_FALSE(missing_protobuf.init(encoded).ok());
}

} // namespace doris
