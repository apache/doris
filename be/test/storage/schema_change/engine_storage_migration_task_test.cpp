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

#include "storage/task/engine_storage_migration_task.h"

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/internal_service.pb.h>
#include <gen_cpp/types.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <random>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "cpp/sync_point.h"
#include "gtest/gtest_pred_impl.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/fs/local_file_system.h"
#include "load/delta_writer/delta_writer.h"
#include "load/memtable/memtable_memory_limiter.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/thread_context.h"
#include "storage/changelog.h"
#include "storage/data_dir.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/options.h"
#include "storage/rowset/rowset_meta_manager.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset_builder.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet_info.h"
#include "storage/task/engine_publish_version_task.h"
#include "storage/txn/txn_manager.h"
#include "testutil/column_helper.h"
#include "testutil/creators.h"
#include "testutil/mock_rowset.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

namespace doris {
class OlapMeta;

static const uint32_t MAX_PATH_LEN = 1024;

static StorageEngine* engine_ref = nullptr;
static std::unique_ptr<io::FileCacheFactory> file_cache_factory;
static io::FileCacheFactory* previous_file_cache_factory = nullptr;
static std::string path1;
static std::string path2;

static void set_up() {
    char buffer[MAX_PATH_LEN];
    EXPECT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
    path1 = std::string(buffer) + "/data_test_1";
    path2 = std::string(buffer) + "/data_test_2";
    auto st = io::global_local_filesystem()->delete_directory(path1);
    ASSERT_TRUE(st.ok()) << st;
    st = io::global_local_filesystem()->create_directory(path1);
    ASSERT_TRUE(st.ok()) << st;
    st = io::global_local_filesystem()->delete_directory(path2);
    ASSERT_TRUE(st.ok()) << st;
    st = io::global_local_filesystem()->create_directory(path2);
    ASSERT_TRUE(st.ok()) << st;
    std::vector<StorePath> paths;
    paths.emplace_back(path1, -1);
    paths.emplace_back(path2, -1);

    doris::EngineOptions options;
    options.store_paths = paths;
    auto engine = std::make_unique<StorageEngine>(options);
    engine_ref = engine.get();
    Status s = engine->open();
    EXPECT_TRUE(s.ok()) << s;
    ExecEnv* exec_env = doris::ExecEnv::GetInstance();
    previous_file_cache_factory = exec_env->file_cache_factory();
    file_cache_factory = std::make_unique<io::FileCacheFactory>();
    exec_env->set_file_cache_factory(file_cache_factory.get());
    auto cache_settings = io::get_file_cache_settings(1024 * 1024, 0, 80, 10, 10, 0, "memory");
    st = file_cache_factory->create_file_cache("memory", cache_settings);
    ASSERT_TRUE(st.ok()) << st;
    exec_env->set_memtable_memory_limiter(new MemTableMemoryLimiter());
    exec_env->set_storage_engine(std::move(engine));
}

static void tear_down() {
    ExecEnv* exec_env = doris::ExecEnv::GetInstance();
    exec_env->set_memtable_memory_limiter(nullptr);
    engine_ref = nullptr;
    exec_env->set_storage_engine(nullptr);
    exec_env->set_file_cache_factory(previous_file_cache_factory);
    file_cache_factory.reset();
    previous_file_cache_factory = nullptr;
    EXPECT_EQ(system("rm -rf ./data_test_1"), 0);
    EXPECT_EQ(system("rm -rf ./data_test_2"), 0);
    EXPECT_TRUE(io::global_local_filesystem()
                        ->delete_directory(std::string(getenv("DORIS_HOME")) + "/" + UNUSED_PREFIX)
                        .ok());
}

static void create_tablet_request_with_sequence_col(int64_t tablet_id, int32_t schema_hash,
                                                    TCreateTabletReq* request) {
    request->tablet_id = tablet_id;
    request->__set_version(1);
    request->partition_id = 10001;
    request->tablet_schema.schema_hash = schema_hash;
    request->tablet_schema.short_key_column_count = 2;
    request->tablet_schema.keys_type = TKeysType::UNIQUE_KEYS;
    request->tablet_schema.storage_type = TStorageType::COLUMN;
    request->tablet_schema.__set_sequence_col_idx(2);

    TColumn k1;
    k1.column_name = "k1";
    k1.__set_is_key(true);
    k1.column_type.type = TPrimitiveType::TINYINT;
    request->tablet_schema.columns.push_back(k1);

    TColumn k2;
    k2.column_name = "k2";
    k2.__set_is_key(true);
    k2.column_type.type = TPrimitiveType::SMALLINT;
    request->tablet_schema.columns.push_back(k2);

    TColumn sequence_col;
    sequence_col.column_name = SEQUENCE_COL;
    sequence_col.__set_is_key(false);
    sequence_col.column_type.type = TPrimitiveType::INT;
    sequence_col.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(sequence_col);

    TColumn v1;
    v1.column_name = "v1";
    v1.__set_is_key(false);
    v1.column_type.type = TPrimitiveType::DATETIME;
    v1.__set_aggregation_type(TAggregationType::REPLACE);
    request->tablet_schema.columns.push_back(v1);
}

static TDescriptorTable create_descriptor_tablet_with_sequence_col() {
    TDescriptorTableBuilder dtb;
    TTupleDescriptorBuilder tuple_builder;

    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_TINYINT).column_name("k1").column_pos(0).build());
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_SMALLINT).column_name("k2").column_pos(1).build());
    tuple_builder.add_slot(TSlotDescriptorBuilder()
                                   .type(TYPE_INT)
                                   .column_name(SEQUENCE_COL)
                                   .column_pos(2)
                                   .build());
    tuple_builder.add_slot(
            TSlotDescriptorBuilder().type(TYPE_DATETIME).column_name("v1").column_pos(3).build());
    tuple_builder.build(&dtb);

    return dtb.desc_tbl();
}

class TestEngineStorageMigrationTask : public ::testing::Test {
public:
    TestEngineStorageMigrationTask() = default;
    ~TestEngineStorageMigrationTask() override = default;
    static void SetUpTestSuite() { set_up(); }

    static void TearDownTestSuite() { tear_down(); }

protected:
    struct ChangelogGroupLoadContext {
        TCreateTabletReq base_request;
        TCreateTabletReq changelog_request;
        TabletSharedPtr base_tablet;
        TabletSharedPtr changelog_tablet;
        std::shared_ptr<OlapTableSchemaParam> schema_param;
        WriteRequest data_request;
        WriteRequest changelog_request_for_write;
        WriteRequest group_request;
    };

    void create_changelog_group_load_context(int64_t base_tablet_id, int64_t changelog_tablet_id,
                                             int64_t transaction_id,
                                             ChangelogGroupLoadContext* context,
                                             bool need_historical_value = false) {
        RuntimeProfile create_tablet_profile("CreateChangelogTablets");
        context->base_request = testutil::create_tablet_request(
                base_tablet_id, base_tablet_id + 1000, base_tablet_id + 2000, 1,
                TKeysType::UNIQUE_KEYS,
                {{"k1", TPrimitiveType::INT, true}, {"v1", TPrimitiveType::INT, false}});
        context->base_request.__set_enable_unique_key_merge_on_write(true);
        testutil::enable_changelog(&context->base_request);
        context->base_request.binlog_config.__set_need_historical_value(need_historical_value);
        if (need_historical_value) {
            context->base_request.tablet_schema.columns[1].__set_aggregation_type(
                    TAggregationType::REPLACE);
            auto delete_sign = testutil::create_tablet_column({std::string(DELETE_SIGN),
                                                               TPrimitiveType::TINYINT, false, true,
                                                               TAggregationType::REPLACE});
            delete_sign.__set_visible(false);
            delete_sign.__set_default_value("0");
            delete_sign.__set_col_unique_id(context->base_request.tablet_schema.columns.size());
            context->base_request.tablet_schema.columns.push_back(std::move(delete_sign));
        }
        Status status = engine_ref->create_tablet(context->base_request, &create_tablet_profile);
        ASSERT_TRUE(status.ok()) << status;

        context->base_tablet =
                engine_ref->tablet_manager()->get_tablet(context->base_request.tablet_id);
        ASSERT_NE(context->base_tablet, nullptr);

        context->changelog_request = context->base_request;
        context->changelog_request.tablet_id = changelog_tablet_id;
        context->changelog_request.tablet_schema = testutil::create_changelog_tablet_schema(
                context->base_request.tablet_schema,
                context->base_request.tablet_schema.schema_hash + 1);
        if (need_historical_value) {
            context->changelog_request.tablet_schema.columns[1].__set_is_allow_null(true);
            auto before_column = testutil::create_tablet_column(
                    {changelog::build_before_column_name("v1"), TPrimitiveType::INT, false, true,
                     TAggregationType::NONE, true});
            auto& columns = context->changelog_request.tablet_schema.columns;
            // The system columns already have UIDs; inserting BEFORE must preserve them.
            before_column.__set_col_unique_id(columns.size());
            columns.insert(columns.begin() + 2, std::move(before_column));
        }
        context->changelog_request.__set_base_tablet_id(base_tablet_id);
        context->changelog_request.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);
        status = engine_ref->create_tablet(context->changelog_request, &create_tablet_profile);
        ASSERT_TRUE(status.ok()) << status;

        context->changelog_tablet = engine_ref->tablet_manager()->get_tablet(changelog_tablet_id);
        ASSERT_NE(context->changelog_tablet, nullptr);
        ASSERT_TRUE(context->changelog_tablet->is_changelog_tablet());
        ASSERT_EQ(context->base_tablet->data_dir(), context->changelog_tablet->data_dir());

        const int64_t index_id = base_tablet_id + 3000;
        const int64_t changelog_index_id = base_tablet_id + 4000;
        TDescriptorTable descriptor_table = testutil::create_descriptor_table(
                {{TYPE_INT, "k1", false}, {TYPE_INT, "v1", false}});
        if (need_historical_value) {
            descriptor_table = testutil::create_descriptor_table(
                    {{TYPE_INT, "k1", false},
                     {TYPE_INT, "v1", false},
                     {TYPE_TINYINT, std::string(DELETE_SIGN), false}});
        }
        context->schema_param = testutil::create_table_schema_param(
                descriptor_table, index_id, context->base_request.tablet_schema.schema_hash,
                context->base_request.tablet_schema.columns, changelog_index_id,
                context->changelog_request.tablet_schema.schema_hash,
                &context->changelog_request.tablet_schema.columns);
        ASSERT_NE(context->schema_param, nullptr);

        context->data_request.tablet_id = base_tablet_id;
        context->data_request.schema_hash = context->base_request.tablet_schema.schema_hash;
        context->data_request.txn_id = transaction_id;
        context->data_request.partition_id = context->base_request.partition_id;
        context->data_request.index_id = index_id;
        context->data_request.changelog_tablet_id = changelog_tablet_id;
        context->data_request.load_id.set_hi(transaction_id);
        context->data_request.load_id.set_lo(transaction_id);
        context->data_request.table_schema_param = context->schema_param;
        context->data_request.write_req_type = WriteRequestType::DATA;

        context->changelog_request_for_write = context->data_request;
        context->changelog_request_for_write.tablet_id = changelog_tablet_id;
        context->changelog_request_for_write.schema_hash =
                context->changelog_request.tablet_schema.schema_hash;
        context->changelog_request_for_write.index_id = changelog_index_id;
        context->changelog_request_for_write.write_req_type = WriteRequestType::CHANGELOG;

        context->group_request = context->data_request;
        context->group_request.write_req_type = WriteRequestType::GROUP;
    }

    static DataDir* other_store(const TabletSharedPtr& tablet) {
        if (tablet->data_dir()->path() == path1) {
            return engine_ref->get_store(path2);
        }
        return engine_ref->get_store(path1);
    }

    static Status migrate(const TabletSharedPtr& tablet, DataDir* dest_store) {
        EngineStorageMigrationTask migration_task(*engine_ref, tablet, dest_store);
        return migration_task.execute();
    }

    static TCreateTabletReq ccr_tablet_request(int64_t tablet_id) {
        auto request = testutil::create_tablet_request(
                tablet_id, 270068377, 10001, 1, TKeysType::DUP_KEYS,
                {{"k", TPrimitiveType::INT, true}, {"v", TPrimitiveType::BIGINT, false}});
        TBinlogConfig binlog_config;
        binlog_config.__set_enable(true);
        binlog_config.__set_binlog_format(TBinlogFormat::STATEMENT_AND_SNAPSHOT);
        request.__set_binlog_config(binlog_config);
        return request;
    }

    static Status load_and_publish(const TabletSharedPtr& tablet, int64_t txn_id, int64_t version,
                                   const Block& block) {
        RowsetSharedPtr rowset;
        {
            auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD,
                                                            "MigrationConcurrentLoad");
            SCOPED_ATTACH_TASK(tracker);
            WriteRequest request;
            request.tablet_id = tablet->tablet_id();
            request.schema_hash = tablet->schema_hash();
            request.partition_id = tablet->partition_id();
            request.txn_id = txn_id;
            request.table_schema_param = std::make_shared<OlapTableSchemaParam>();
            RuntimeProfile profile("MigrationConcurrentLoad");
            RowsetBuilder builder(*engine_ref, request, &profile);
            RETURN_IF_ERROR(builder.init());
            RETURN_IF_ERROR(builder.rowset_writer()->add_block(&block));
            RETURN_IF_ERROR(builder.rowset_writer()->flush());
            RETURN_IF_ERROR(builder.build_rowset());
            RETURN_IF_ERROR(builder.commit_txn());
            rowset = builder.rowset();
        }

        // TabletPublishTxnTask::handle attaches its own mem tracker.
        TabletPublishTxnTask publish_task(*engine_ref, nullptr, tablet, rowset, {},
                                          tablet->partition_id(), txn_id, Version(version, version),
                                          tablet->get_tablet_info(), 0);
        publish_task.handle();
        auto status = publish_task.result();
        if (!status.ok()) {
            // This test publisher never retries. Release the committed txn so migration
            // can leave its unfinished-txn poll and the caller can report the publish error.
            engine_ref->txn_manager()->remove_txn_tablet_info(
                    tablet->partition_id(), txn_id, tablet->tablet_id(), tablet->tablet_uid());
        }
        return status;
    }

    // Publish version 2 on the newly created tablet immediately after the initial copy.
    static Result<int> migrate_with_tail_load(const TabletSharedPtr& tablet, DataDir* dest_store,
                                              int64_t txn_id, const Block& block) {
        int unlocked_rounds = 0;
        Status publish_status;
        auto* points = SyncPoint::get_instance();
        SyncPoint::CallbackGuard guard;
        points->set_call_back(
                "EngineStorageMigrationTask::_migrate:after_copy",
                [&](auto&&) {
                    if (++unlocked_rounds == 1) {
                        publish_status = load_and_publish(tablet, txn_id, 2, block);
                    }
                },
                &guard);
        points->enable_processing();
        Defer disable_points {[&] { points->disable_processing(); }};

        auto migration_status = migrate(tablet, dest_store);
        RETURN_IF_ERROR_RESULT(publish_status);
        RETURN_IF_ERROR_RESULT(migration_status);
        return unlocked_rounds;
    }

    static void assert_related_transaction(const ChangelogGroupLoadContext& context,
                                           bool expected) {
        int64_t found_partition_id = -1;
        std::set<int64_t> transaction_ids;
        engine_ref->txn_manager()->get_tablet_related_txns(context.changelog_tablet->tablet_id(),
                                                           context.changelog_tablet->tablet_uid(),
                                                           &found_partition_id, &transaction_ids);
        if (expected) {
            ASSERT_EQ(found_partition_id, context.data_request.partition_id);
            ASSERT_EQ(transaction_ids, std::set<int64_t> {context.data_request.txn_id});
        } else {
            ASSERT_TRUE(transaction_ids.empty());
        }
    }

    static void publish_group_transaction(const ChangelogGroupLoadContext& context, int64_t version,
                                          int64_t commit_tso) {
        std::map<TabletInfo, RowsetSharedPtr> tablet_related_rowsets;
        std::map<TabletInfo, std::shared_ptr<TabletTxnInfo>> tablet_related_txn_infos;
        engine_ref->txn_manager()->get_txn_related_tablets(
                context.data_request.txn_id, context.data_request.partition_id,
                &tablet_related_rowsets, &tablet_related_txn_infos);

        const TabletInfo base_tablet_info = context.base_tablet->get_tablet_info();
        auto rowset_it = tablet_related_rowsets.find(base_tablet_info);
        auto txn_info_it = tablet_related_txn_infos.find(base_tablet_info);
        ASSERT_NE(rowset_it, tablet_related_rowsets.end());
        ASSERT_NE(txn_info_it, tablet_related_txn_infos.end());
        ASSERT_EQ(txn_info_it->second->attach_changelog.tablet.get(),
                  context.changelog_tablet.get());
        ASSERT_NE(txn_info_it->second->attach_changelog.rowset, nullptr);

        TabletPublishTxnTask publish_task(*engine_ref, nullptr, context.base_tablet,
                                          rowset_it->second, txn_info_it->second->attach_changelog,
                                          context.data_request.partition_id,
                                          context.data_request.txn_id, Version(version, version),
                                          base_tablet_info, commit_tso);
        publish_task.handle();
        ASSERT_TRUE(publish_task.result().ok()) << publish_task.result();
    }

    static void drop_changelog_group(const ChangelogGroupLoadContext& context) {
        Status status = engine_ref->tablet_manager()->drop_tablet(
                context.changelog_request.tablet_id, context.changelog_request.replica_id, false);
        ASSERT_TRUE(status.ok()) << status;
        status = engine_ref->tablet_manager()->drop_tablet(context.base_request.tablet_id,
                                                           context.base_request.replica_id, false);
        ASSERT_TRUE(status.ok()) << status;
    }

    static void build_group_upsert(const ChangelogGroupLoadContext& context, int32_t key,
                                   int32_t value, RowsetSharedPtr* changelog_rowset) {
        RuntimeProfile profile("PublishChangelogRowCount");
        GroupRowsetBuilder builder(*engine_ref, context.group_request, context.data_request,
                                   context.changelog_request_for_write, &profile);
        ASSERT_TRUE(builder.init().ok());
        auto& changelog_context = const_cast<RowsetWriterContext&>(
                builder.changelog_builder()->rowset_writer()->context());
        changelog_context.allocated_lsn_map =
                std::make_shared<segment_v2::SegmentAllocatedLsnMap>();
        changelog_context.insert_segment_allocated_lsns(
                0, std::make_shared<std::vector<int64_t>>(1, context.data_request.txn_id));

        Block block = context.base_tablet->tablet_schema()->create_storage_block();
        {
            auto columns_guard = block.mutate_columns_scoped();
            auto& columns = columns_guard.mutable_columns();
            columns[0]->insert(Field::create_field<PrimitiveType::TYPE_INT>(key));
            columns[1]->insert(Field::create_field<PrimitiveType::TYPE_INT>(value));
            columns[2]->insert(Field::create_field<PrimitiveType::TYPE_TINYINT>(0));
        }
        Status status = builder.rowset_writer()->flush_single_block(&block);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(builder.build_rowset().ok());
        ASSERT_TRUE(builder.submit_calc_delete_bitmap_task().ok());
        ASSERT_TRUE(builder.wait_calc_delete_bitmap().ok());
        ASSERT_TRUE(builder.commit_txn().ok());
        *changelog_rowset = builder.changelog_builder()->rowset();
    }
};

// The two data dirs set_up() creates and builds the engine on, in SetUpTestSuite().
DORIS_TEST_SUITE_CONFIG(TestEngineStorageMigrationTask) {
    const std::string cwd = std::filesystem::current_path().string();
    config::storage_root_path = cwd + "/data_test_1;" + cwd + "/data_test_2";
    config::min_file_descriptor_number = 1000;
}

DORIS_TEST_CONFIG(TestEngineStorageMigrationTask, changelog_publish_reports_final_mow_rows) {
    // This fixture opens local stores without initializing the file cache.
    config::enable_file_cache = false;
}

TEST_F(TestEngineStorageMigrationTask, changelog_publish_reports_final_mow_rows) {
    ASSERT_TRUE(ThreadPoolBuilder("PublishChangelogRowCount")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&engine_ref->_tablet_publish_txn_thread_pool)
                        .ok());
    ChangelogGroupLoadContext first;
    create_changelog_group_load_context(13005, 13006, 23005, &first, true);
    ChangelogGroupLoadContext second = first;
    for (auto* request :
         {&second.data_request, &second.changelog_request_for_write, &second.group_request}) {
        request->txn_id = 23006;
        request->load_id.set_hi(23006);
        request->load_id.set_lo(23006);
    }
    // Both writes flush against the initial empty version. The second publish must rewrite
    // its changelog with the first transaction's historical value, appending another segment.
    RowsetSharedPtr first_changelog;
    RowsetSharedPtr second_changelog;
    ASSERT_NO_FATAL_FAILURE(build_group_upsert(first, 1, 10, &first_changelog));
    ASSERT_NO_FATAL_FAILURE(build_group_upsert(second, 1, 20, &second_changelog));
    ASSERT_EQ(second_changelog->num_rows(), 1);
    const auto initial_segments = second_changelog->num_segments();

    // Publish the same index and column identities that were prepared for both writes.
    const auto& source_index = *first.schema_param->indexes().at(0);
    ASSERT_NE(source_index.changelog_column_mappings, nullptr);
    const auto& prepared = *source_index.changelog_column_mappings;
    TChangelogWriteColumnMappings mappings;
    mappings.__set_need_historical_value(prepared.need_historical_value());
    mappings.__set_entries({});
    for (const auto& entry : prepared.entries()) {
        TChangelogWriteColumnMapping column;
        column.__set_source_column_unique_id(entry.source_column_unique_id());
        column.__set_current_column_unique_id(entry.current_column_unique_id());
        if (entry.has_before_column_unique_id()) {
            column.__set_before_column_unique_id(entry.before_column_unique_id());
        }
        mappings.entries.push_back(std::move(column));
    }
    TChangelogIndexWriteSnapshot snapshot;
    snapshot.__set_source_index_id(source_index.index_id);
    snapshot.__set_mappings(mappings);

    auto publish = [&](int64_t txn_id, int64_t version,
                       std::map<TTableId, std::map<TTabletId, int64_t>>* delta_rows) {
        TPublishVersionRequest request;
        request.__set_transaction_id(txn_id);
        request.__set_base_tablet_ids({first.base_tablet->tablet_id()});
        request.__set_changelog_column_mappings({snapshot});
        TPartitionVersionInfo partition;
        partition.__set_partition_id(first.data_request.partition_id);
        partition.__set_version(version);
        partition.__set_commit_tso(version * 100);
        request.__set_partition_version_infos({partition});
        std::set<TTabletId> errors;
        std::map<TTabletId, TVersion> successes;
        std::vector<DiscontinuousVersionTablet> discontinuous;
        EnginePublishVersionTask task(*engine_ref, request, &errors, &successes, &discontinuous,
                                      delta_rows);
        Status status = task.execute();
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(errors.empty());
    };
    std::map<TTableId, std::map<TTabletId, int64_t>> delta_rows;
    ASSERT_NO_FATAL_FAILURE(publish(first.data_request.txn_id, 2, &delta_rows));
    EXPECT_EQ(delta_rows.at(first.base_tablet->get_table_id())
                      .at(first.changelog_tablet->tablet_id()),
              first_changelog->num_rows());
    delta_rows.clear();
    ASSERT_NO_FATAL_FAILURE(publish(second.data_request.txn_id, 3, &delta_rows));
    ASSERT_GT(second_changelog->num_segments(), initial_segments);
    ASSERT_GT(second_changelog->num_rows(), 1);
    const auto& tablet_rows = delta_rows.at(first.base_tablet->get_table_id());
    ASSERT_EQ(tablet_rows.size(), 2);
    EXPECT_EQ(tablet_rows.at(first.base_tablet->tablet_id()), 1);
    EXPECT_EQ(tablet_rows.at(first.changelog_tablet->tablet_id()), second_changelog->num_rows());

    // A retried publish has no committed rowsets left to report, so it must not re-add the delta.
    delta_rows.clear();
    ASSERT_NO_FATAL_FAILURE(publish(second.data_request.txn_id, 3, &delta_rows));
    EXPECT_TRUE(delta_rows.empty());
    drop_changelog_group(first);
    engine_ref->_tablet_publish_txn_thread_pool.reset();
}

TEST_F(TestEngineStorageMigrationTask, remaining_size_budget) {
    const auto request = ccr_tablet_request(18005);
    RuntimeProfile profile("TailSizeBudget");
    auto status = engine_ref->create_tablet(request, &profile);
    ASSERT_TRUE(status.ok()) << status;
    auto tablet = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(tablet, nullptr);
    EngineStorageMigrationTask task(*engine_ref, tablet, other_store(tablet));
    constexpr int64_t mib = 1024 * 1024;
    struct Case {
        int32_t threshold_mib;
        int64_t data_bytes;
        int64_t index_bytes;
        bool fits;
    };
    for (const auto& c :
         std::vector<Case> {{0, 0, 0, false},
                            {-1, 1, 0, false},
                            {1, mib - 2, 1, true},
                            {1, mib - 1, 1, false},
                            {10, 0, -1, false},
                            {std::numeric_limits<int32_t>::max(), mib * mib, 0, true},
                            {1, std::numeric_limits<int64_t>::max(), 1, false}}) {
        SCOPED_TRACE(c.threshold_mib);
        test::set_config(config::migration_remaining_size_threshold_mb, c.threshold_mib);
        auto meta = std::make_shared<RowsetMeta>();
        meta->set_version({2, 2});
        meta->set_data_disk_size(c.data_bytes);
        meta->set_index_disk_size(c.index_bytes);
        RowsetSharedPtr tail;
        ASSERT_TRUE(MockRowset::create_rowset(tablet->tablet_schema(), meta, &tail).ok());
        auto fits = task._tail_copy_fits({tail});
        ASSERT_TRUE(fits.has_value()) << fits.error();
        EXPECT_EQ(*fits, c.fits);
    }
    status =
            engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    EXPECT_TRUE(status.ok()) << status;
}

DORIS_TEST_CONFIG(TestEngineStorageMigrationTask, ordinary_table_finishes_with_concurrent_load) {
    config::migration_remaining_size_threshold_mb = 1;
}

TEST_F(TestEngineStorageMigrationTask, ordinary_table_finishes_with_concurrent_load) {
    auto request = testutil::create_tablet_request(
            14005, 270068377, 10001, 1, TKeysType::DUP_KEYS,
            {{"k", TPrimitiveType::INT, true}, {"v", TPrimitiveType::INT, false}});
    RuntimeProfile profile("CreateMigrationTablet");
    auto status = engine_ref->create_tablet(request, &profile);
    ASSERT_TRUE(status.ok()) << status;
    auto tablet = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(tablet, nullptr);
    auto* dest_store = other_store(tablet);

    const auto block = ColumnHelper::create_block<DataTypeInt32>({1}, {2});
    auto rounds = migrate_with_tail_load(tablet, dest_store, 24006, block);
    ASSERT_TRUE(rounds.has_value()) << rounds.error();
    EXPECT_EQ(*rounds, 1);
    auto migrated = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(migrated, nullptr);
    EXPECT_NE(migrated.get(), tablet.get());
    EXPECT_EQ(migrated->data_dir(), dest_store);
    EXPECT_EQ(migrated->num_rows(), 1);
    auto rowset = migrated->get_rowset_by_version(Version(2, 2));
    ASSERT_NE(rowset, nullptr);
    EXPECT_TRUE(rowset->check_file_exist().ok());

    status =
            engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    EXPECT_TRUE(status.ok()) << status;
}

DORIS_TEST_CONFIG(TestEngineStorageMigrationTask, oversized_ccr_tail_is_copied_unlocked) {
    config::enable_feature_binlog = true;
    config::migration_remaining_size_threshold_mb = 1;
}

TEST_F(TestEngineStorageMigrationTask, oversized_ccr_tail_is_copied_unlocked) {
    auto request = ccr_tablet_request(15005);
    request.__set_compression_type(TCompressionType::NO_COMPRESSION);
    RuntimeProfile profile("OversizedCcrTail");
    auto status = engine_ref->create_tablet(request, &profile);
    ASSERT_TRUE(status.ok()) << status;
    auto tablet = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(tablet, nullptr);
    auto* dest_store = other_store(tablet);

    // The BIGINT values alone occupy 576 KiB. Sequential keys leave the live rowset below 1 MiB.
    std::vector<int32_t> keys(72 * 1024);
    std::iota(keys.begin(), keys.end(), 0);
    std::vector<int64_t> values(keys.size());
    std::mt19937_64 rng(42);
    std::generate(values.begin(), values.end(), [&] { return static_cast<int64_t>(rng() >> 1); });
    const Block block({ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt32>(keys),
                                             std::make_shared<DataTypeInt32>(), "k"),
                       ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt64>(values),
                                             std::make_shared<DataTypeInt64>(), "v")});

    auto rounds = migrate_with_tail_load(tablet, dest_store, 25005, block);
    ASSERT_TRUE(rounds.has_value()) << rounds.error();
    auto migrated = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(migrated, nullptr);
    ASSERT_EQ(migrated->data_dir(), dest_store);
    EXPECT_EQ(migrated->num_rows(), block.rows());

    // The retained metadata describes version 2 as it was published, before migration
    // assigned the live rowset a new id. Both budget inputs come from this one publish.
    const auto [source_id, segments] = migrated->get_binlog_info("2");
    ASSERT_EQ(segments, 1);
    RowsetMetaPB original;
    ASSERT_TRUE(original.ParseFromString(migrated->get_rowset_binlog_meta("2", source_id)));
    constexpr int64_t budget = 1024 * 1024;
    const auto live_bytes = original.data_disk_size() + original.index_disk_size();
    ASSERT_LT(live_bytes, budget);
    ASSERT_GE(live_bytes + original.total_disk_size(), budget);
    EXPECT_EQ(*rounds, 2);

    // The destination must have the same segment under its live and retained names.
    auto rowset = migrated->get_rowset_by_version(Version(2, 2));
    ASSERT_NE(rowset, nullptr);
    auto live_file = rowset->segment_path(0);
    ASSERT_TRUE(live_file.has_value()) << live_file.error();
    std::string live_checksum, binlog_checksum;
    const auto& fs = io::global_local_filesystem();
    status = fs->md5sum(*live_file, &live_checksum);
    ASSERT_TRUE(status.ok()) << status;
    status = fs->md5sum(migrated->get_segment_filepath(source_id, 0), &binlog_checksum);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(binlog_checksum, live_checksum);

    status =
            engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    EXPECT_TRUE(status.ok()) << status;
}

DORIS_TEST_CONFIG(TestEngineStorageMigrationTask, compacted_tail_uses_retained_rowset_sizes) {
    config::enable_feature_binlog = true;
    config::migration_remaining_size_threshold_mb = 1;
}

TEST_F(TestEngineStorageMigrationTask, compacted_tail_uses_retained_rowset_sizes) {
    const auto request = ccr_tablet_request(16005);
    RuntimeProfile profile("CcrBudget");
    auto status = engine_ref->create_tablet(request, &profile);
    ASSERT_TRUE(status.ok()) << status;
    auto tablet = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(tablet, nullptr);

    // Persist the original rowset metadata only. Estimation must not need the files.
    constexpr int64_t kib = 1024;
    RowsetMetaPB original;
    original.set_partition_id(tablet->partition_id());
    original.set_tablet_id(tablet->tablet_id());
    original.set_rowset_id(0);
    original.set_num_segments(1);
    for (int64_t version = 2; version <= 6; ++version) {
        const auto id = engine_ref->next_rowset_id();
        original.set_rowset_id_v2(id.to_string());
        original.set_start_version(version);
        original.set_end_version(version);
        original.set_total_disk_size(400 * kib);
        if (version == 4) {
            original.clear_total_disk_size(); // Legacy rowset with no estimate.
        } else if (version == 5) {
            original.set_total_disk_size(-1);
        } else if (version == 6) {
            original.set_total_disk_size(0); // A nonempty segment cannot occupy zero bytes.
        }
        status = RowsetMetaManager::save(tablet->data_dir()->get_meta(), tablet->tablet_uid(), id,
                                         original, true);
        ASSERT_TRUE(status.ok()) << status;
    }
    auto binlog_config = tablet->tablet_meta()->binlog_config();
    // Disabling CCR leaves the original rowsets' binlogs in storage.
    binlog_config.set_enable(false);
    ASSERT_TRUE(tablet->set_binlog_config(binlog_config).ok());

    EngineStorageMigrationTask task(*engine_ref, tablet, other_store(tablet));
    struct Case {
        Version range;
        int64_t live_bytes;
        bool fits;
    };
    for (const auto& c : std::vector<Case> {{{2, 3}, 224 * kib - 1, true},
                                            {{2, 3}, 224 * kib, false},
                                            {{3, 3}, 224 * kib, true},
                                            {{4, 4}, 0, false},
                                            {{5, 5}, 0, false},
                                            {{6, 6}, 0, false},
                                            {{7, 7}, 0, true}}) {
        SCOPED_TRACE(c.range.to_string());
        auto meta = std::make_shared<RowsetMeta>();
        meta->set_version(c.range);
        meta->set_data_disk_size(c.live_bytes);
        RowsetSharedPtr tail;
        ASSERT_TRUE(MockRowset::create_rowset(tablet->tablet_schema(), meta, &tail).ok());
        auto fits = task._tail_copy_fits({tail});
        ASSERT_TRUE(fits.has_value()) << fits.error();
        EXPECT_EQ(*fits, c.fits);
    }
    status =
            engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    EXPECT_TRUE(status.ok()) << status;
}

DORIS_TEST_CONFIG(TestEngineStorageMigrationTask, fitting_tail_refreshes_binlogs_after_live_copy) {
    config::enable_feature_binlog = true;
    config::migration_remaining_size_threshold_mb = 1;
}

TEST_F(TestEngineStorageMigrationTask, fitting_tail_refreshes_binlogs_after_live_copy) {
    const auto request = ccr_tablet_request(19005);
    RuntimeProfile profile("CcrTailCopy");
    auto status = engine_ref->create_tablet(request, &profile);
    ASSERT_TRUE(status.ok()) << status;
    auto tablet = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(tablet, nullptr);
    auto* dest_store = other_store(tablet);

    int unlocked_rounds = 0;
    Status publish_status;
    auto* points = SyncPoint::get_instance();
    SyncPoint::CallbackGuard publish_guard, expiry_guard;
    points->set_call_back(
            "EngineStorageMigrationTask::_migrate:after_copy",
            [&](auto&&) {
                if (++unlocked_rounds == 1) {
                    const Block block(
                            {ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt32>({1}),
                                                   std::make_shared<DataTypeInt32>(), "k"),
                             ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt64>({2}),
                                                   std::make_shared<DataTypeInt64>(), "v")});
                    for (int64_t version : {2, 3, 4}) {
                        publish_status = load_and_publish(tablet, 28005 + version, version, block);
                        if (!publish_status.ok()) {
                            return;
                        }
                        ASSERT_EQ(tablet->get_binlog_filepath(std::to_string(version)).size(), 1);
                    }
                }
            },
            &publish_guard);
    points->set_call_back(
            "EngineStorageMigrationTask::after_live_copy",
            [&](auto&&) {
                if (unlocked_rounds == 1) {
                    // Version 2 expires after sizing. Both later versions must still move.
                    tablet->gc_binlogs(2);
                }
            },
            &expiry_guard);
    points->enable_processing();
    Defer disable_points {[&] { points->disable_processing(); }};

    status = migrate(tablet, dest_store);
    ASSERT_TRUE(publish_status.ok()) << publish_status;
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(unlocked_rounds, 1);
    auto migrated = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    ASSERT_NE(migrated, nullptr);
    EXPECT_EQ(migrated->data_dir(), dest_store);
    EXPECT_EQ(migrated->num_rows(), 3);
    EXPECT_TRUE(migrated->get_binlog_filepath("2").empty());
    for (int64_t version : {3, 4}) {
        SCOPED_TRACE(version);
        const auto key = std::to_string(version);
        const auto [rowset_id, segments] = migrated->get_binlog_info(key);
        ASSERT_EQ(segments, 1);
        RowsetMetaPB meta;
        ASSERT_TRUE(meta.ParseFromString(migrated->get_rowset_binlog_meta(key, rowset_id)));
        EXPECT_EQ(meta.start_version(), version);
        EXPECT_EQ(meta.end_version(), version);
        EXPECT_TRUE(std::filesystem::exists(migrated->get_segment_filepath(rowset_id, 0)));
    }

    status =
            engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    EXPECT_TRUE(status.ok()) << status;
}

// The two-way migration scenario intentionally keeps setup, publish, and both migrations together.
// NOLINTNEXTLINE(readability-function-size, readability-function-cognitive-complexity)
TEST_F(TestEngineStorageMigrationTask, write_and_migration) {
    std::unique_ptr<RuntimeProfile> profile;
    profile = std::make_unique<RuntimeProfile>("CreateTablet");
    TCreateTabletReq request;
    create_tablet_request_with_sequence_col(10005, 270068377, &request);
    Status res = engine_ref->create_tablet(request, profile.get());
    EXPECT_EQ(Status::OK(), res);

    TDescriptorTable tdesc_tbl = create_descriptor_tablet_with_sequence_col();
    ObjectPool obj_pool;
    DescriptorTbl* desc_tbl = nullptr;
    static_cast<void>(DescriptorTbl::create(&obj_pool, tdesc_tbl, &desc_tbl));
    TupleDescriptor* tuple_desc = desc_tbl->get_tuple_descriptor(0);
    auto param = std::make_shared<OlapTableSchemaParam>();

    PUniqueId load_id;
    load_id.set_hi(0);
    load_id.set_lo(0);
    WriteRequest write_req;
    write_req.tablet_id = 10005;
    write_req.schema_hash = 270068377;
    write_req.txn_id = 20003;
    write_req.partition_id = 30003;
    write_req.load_id = load_id;
    write_req.tuple_desc = tuple_desc;
    write_req.slots = &(tuple_desc->slots());
    write_req.is_high_priority = false;
    write_req.table_schema_param = param;

    profile = std::make_unique<RuntimeProfile>("LoadChannels");
    auto delta_writer =
            std::make_unique<DeltaWriter>(*engine_ref, write_req, profile.get(), TUniqueId {});

    res = delta_writer->close();
    EXPECT_EQ(Status::OK(), res);
    res = delta_writer->build_rowset();
    EXPECT_EQ(Status::OK(), res);
    res = delta_writer->commit_txn();
    EXPECT_EQ(Status::OK(), res);

    // publish version success
    TabletSharedPtr tablet = engine_ref->tablet_manager()->get_tablet(write_req.tablet_id);
    OlapMeta* meta = tablet->data_dir()->get_meta();
    Version version;
    version.first = tablet->get_rowset_with_max_version()->end_version() + 1;
    version.second = tablet->get_rowset_with_max_version()->end_version() + 1;
    std::map<TabletInfo, RowsetSharedPtr> tablet_related_rs;
    engine_ref->txn_manager()->get_txn_related_tablets(write_req.txn_id, write_req.partition_id,
                                                       &tablet_related_rs);
    for (auto& tablet_rs : tablet_related_rs) {
        RowsetSharedPtr rowset = tablet_rs.second;
        TabletPublishStatistics stats;
        std::shared_ptr<TabletTxnInfo> extend_tablet_txn_info_lifetime = nullptr;
        res = engine_ref->txn_manager()->publish_txn(
                meta, write_req.partition_id, write_req.txn_id, tablet->tablet_id(),
                tablet->tablet_uid(), version, &stats, extend_tablet_txn_info_lifetime);
        EXPECT_EQ(Status::OK(), res);
        res = tablet->add_inc_rowset(rowset);
        EXPECT_EQ(Status::OK(), res);
    }
    EXPECT_EQ(0, tablet->num_rows());
    // we should sleep 1 second for the migrated tablet has different time with the current tablet
    sleep(1);

    // test case 1
    // prepare
    DataDir* dest_store = nullptr;
    if (tablet->data_dir()->path() == path1) {
        dest_store = engine_ref->get_store(path2);
    } else if (tablet->data_dir()->path() == path2) {
        dest_store = engine_ref->get_store(path1);
    }
    EXPECT_NE(dest_store, nullptr);
    // migrating
    EngineStorageMigrationTask engine_task(*engine_ref, tablet, dest_store);
    res = engine_task.execute();
    EXPECT_EQ(Status::OK(), res);
    // reget the tablet from manager after migration
    TabletSharedPtr tablet2 = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    // check path
    EXPECT_EQ(tablet2->data_dir()->path(), dest_store->path());
    // check rows
    EXPECT_EQ(0, tablet2->num_rows());
    // tablet2 should not equal to tablet
    EXPECT_NE(tablet2, tablet);

    // test case 2
    // migrate tablet2 back to the tablet's path
    // sleep 1 second for update time
    sleep(1);
    dest_store = engine_ref->get_store(tablet->data_dir()->path());
    EXPECT_NE(dest_store, nullptr);
    EXPECT_NE(dest_store->path(), tablet2->data_dir()->path());
    EngineStorageMigrationTask engine_task2(*engine_ref, tablet2, dest_store);
    res = engine_task2.execute();
    EXPECT_EQ(Status::OK(), res);
    TabletSharedPtr tablet3 = engine_ref->tablet_manager()->get_tablet(request.tablet_id);
    // check path
    EXPECT_EQ(tablet3->data_dir()->path(), tablet->data_dir()->path());
    // check rows
    EXPECT_EQ(0, tablet3->num_rows());
    // orgi_tablet should not equal to new_tablet and tablet
    EXPECT_NE(tablet3, tablet2);
    EXPECT_NE(tablet3, tablet);
    // test case 2 end

    res = engine_ref->tablet_manager()->drop_tablet(request.tablet_id, request.replica_id, false);
    EXPECT_EQ(Status::OK(), res);
}

TEST_F(TestEngineStorageMigrationTask, changelog_prepared_txn_blocks_migration) {
    ChangelogGroupLoadContext context;
    create_changelog_group_load_context(11005, 11006, 21005, &context);
    DataDir* dest_store = other_store(context.changelog_tablet);
    ASSERT_NE(dest_store, nullptr);
    ASSERT_NE(dest_store, context.changelog_tablet->data_dir());

    {
        RuntimeProfile load_profile("PreparedChangelogGroupLoad");
        GroupRowsetBuilder builder(*engine_ref, context.group_request, context.data_request,
                                   context.changelog_request_for_write, &load_profile);
        Status status = builder.init();
        ASSERT_TRUE(status.ok()) << status;
        assert_related_transaction(context, true);

        status = engine_ref->txn_manager()->attach_changelog_tablet_to_txn(
                context.data_request.partition_id, context.data_request.txn_id,
                context.base_tablet->get_tablet_info(), context.changelog_tablet);
        ASSERT_TRUE(status.ok()) << status;

        status = engine_ref->txn_manager()->attach_changelog_tablet_to_txn(
                context.data_request.partition_id, context.data_request.txn_id,
                context.base_tablet->get_tablet_info(), context.base_tablet);
        ASSERT_TRUE(status.is<ErrorCode::PUSH_TRANSACTION_ALREADY_EXIST>()) << status;

        status = engine_ref->txn_manager()->attach_changelog_tablet_to_txn(
                context.data_request.partition_id, context.data_request.txn_id + 1,
                context.base_tablet->get_tablet_info(), context.changelog_tablet);
        ASSERT_TRUE(status.is<ErrorCode::TRANSACTION_NOT_EXIST>()) << status;

        const TabletUid old_uid = context.changelog_tablet->tablet_uid();
        const std::string old_path = context.changelog_tablet->tablet_path();
        status = migrate(context.changelog_tablet, dest_store);
        ASSERT_FALSE(status.ok());
        ASSERT_NE(status.to_string().find("unfinished txns"), std::string::npos) << status;

        TabletSharedPtr current_tablet = engine_ref->tablet_manager()->get_tablet(
                context.changelog_tablet->tablet_id(), old_uid);
        ASSERT_EQ(current_tablet.get(), context.changelog_tablet.get());
        ASSERT_EQ(current_tablet->tablet_uid(), old_uid);
        ASSERT_EQ(current_tablet->tablet_path(), old_path);
    }

    // Destroying an uncommitted group builder rolls back the base transaction and removes the
    // attached changelog relation.
    assert_related_transaction(context, false);
    drop_changelog_group(context);
}

TEST_F(TestEngineStorageMigrationTask, changelog_committed_txn_blocks_migration_until_publish) {
    ChangelogGroupLoadContext context;
    create_changelog_group_load_context(12005, 12006, 22005, &context);
    DataDir* dest_store = other_store(context.changelog_tablet);
    ASSERT_NE(dest_store, nullptr);
    ASSERT_NE(dest_store, context.changelog_tablet->data_dir());

    RuntimeProfile load_profile("CommittedChangelogGroupLoad");
    GroupRowsetBuilder builder(*engine_ref, context.group_request, context.data_request,
                               context.changelog_request_for_write, &load_profile);
    Status status = builder.init();
    ASSERT_TRUE(status.ok()) << status;
    status = builder.rowset_writer()->flush();
    ASSERT_TRUE(status.ok()) << status;
    status = builder.build_rowset();
    ASSERT_TRUE(status.ok()) << status;
    status = builder.commit_txn();
    ASSERT_TRUE(status.ok()) << status;
    assert_related_transaction(context, true);

    const TabletUid old_uid = context.changelog_tablet->tablet_uid();
    const std::string old_path = context.changelog_tablet->tablet_path();
    status = migrate(context.changelog_tablet, dest_store);
    ASSERT_FALSE(status.ok());
    ASSERT_NE(status.to_string().find("unfinished txns"), std::string::npos) << status;

    TabletSharedPtr current_tablet = engine_ref->tablet_manager()->get_tablet(
            context.changelog_tablet->tablet_id(), old_uid);
    ASSERT_EQ(current_tablet.get(), context.changelog_tablet.get());
    ASSERT_EQ(current_tablet->tablet_uid(), old_uid);
    ASSERT_EQ(current_tablet->tablet_path(), old_path);

    constexpr int64_t publish_version = 2;
    constexpr int64_t commit_tso = 123456;
    ASSERT_NO_FATAL_FAILURE(publish_group_transaction(context, publish_version, commit_tso));
    assert_related_transaction(context, false);
    const Version version(publish_version, publish_version);
    auto base_rowset = context.base_tablet->get_rowset_by_version(version);
    ASSERT_NE(base_rowset, nullptr);
    EXPECT_EQ(base_rowset->commit_tso(), TsoRange(commit_tso, commit_tso));
    auto changelog_rowset = context.changelog_tablet->get_rowset_by_version(version);
    ASSERT_NE(changelog_rowset, nullptr);
    EXPECT_EQ(changelog_rowset->commit_tso(), TsoRange(commit_tso, commit_tso));

    // Give the reloaded tablet a newer creation time than the source tablet.
    sleep(1);
    EngineStorageMigrationTask migration_task(*engine_ref, context.changelog_tablet, dest_store);
    status = migration_task.execute();
    ASSERT_TRUE(status.ok()) << status;

    TabletSharedPtr migrated_tablet =
            engine_ref->tablet_manager()->get_tablet(context.changelog_tablet->tablet_id());
    ASSERT_NE(migrated_tablet, nullptr);
    ASSERT_NE(migrated_tablet.get(), context.changelog_tablet.get());
    ASSERT_NE(migrated_tablet->tablet_uid(), old_uid);
    ASSERT_EQ(migrated_tablet->data_dir(), dest_store);
    auto migrated_rowset = migrated_tablet->get_rowset_by_version(version);
    ASSERT_NE(migrated_rowset, nullptr);
    EXPECT_EQ(migrated_rowset->commit_tso(), TsoRange(commit_tso, commit_tso));

    drop_changelog_group(context);
}

} // namespace doris
