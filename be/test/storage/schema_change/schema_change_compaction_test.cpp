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

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <future>
#include <map>
#include <thread>

#include "agent/be_exec_version_manager.h"
#include "cpp/sync_point.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "storage/compaction/cumulative_compaction.h"
#include "storage/data_dir.h"
#include "storage/delete/calc_delete_bitmap_executor.h"
#include "storage/iterator/block_reader.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset_builder.h"
#include "storage/schema_change/schema_change.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta_manager.h"
#include "storage/tablet_info.h"
#include "storage/task/engine_publish_version_task.h"
#include "storage/txn/txn_manager.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {
namespace {

class SchemaChangeCompactionTest : public testing::Test {
protected:
    void SetUp() override {
        test::set_config(config::enable_file_cache, false);
        const auto root = temp_dir.path().string();
        auto engine = std::make_unique<StorageEngine>(EngineOptions {});
        _engine = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
        auto dir = std::make_unique<DataDir>(*_engine, root);
        ASSERT_TRUE(dir->init(true).ok());
        store = dir.get();
        _engine->_store_map.emplace(root, std::move(dir));
        for (auto* executor : {&_engine->_calc_delete_bitmap_executor,
                               &_engine->_calc_delete_bitmap_executor_for_load}) {
            *executor = std::make_unique<CalcDeleteBitmapExecutor>();
            (*executor)->init("SchemaChangeBitmap", 2);
        }
    }

    void TearDown() override { ExecEnv::GetInstance()->set_storage_engine(nullptr); }

    TabletSharedPtr make_tablet(int64_t id, bool shadow) {
        TabletSchemaPB pb;
        pb.set_keys_type(UNIQUE_KEYS);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(1024);
        auto column = [&](int uid, const std::string& name, const char* type, int length,
                          bool hidden) {
            auto* c = pb.add_column();
            c->set_unique_id(uid);
            c->set_name(name);
            c->set_type(type);
            c->set_length(length);
            c->set_index_length(length);
            c->set_is_key(uid == 0);
            c->set_is_nullable(false);
            c->set_visible(!hidden);
            if (uid != 0) {
                c->set_default_value("0");
                c->set_aggregation(hidden ? "REPLACE" : "NONE");
            }
        };
        column(0, "k", "INT", 4, false);
        column(1, "v", "INT", 4, false);
        if (shadow) column(4, "added", "INT", 4, false);
        pb.set_delete_sign_idx(pb.column_size());
        column(2, DELETE_SIGN, "TINYINT", 1, true);
        pb.set_version_col_idx(pb.column_size());
        column(3, VERSION_COL, "BIGINT", 8, true);
        pb.set_next_column_unique_id(5);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        auto meta = std::make_shared<TabletMeta>(schema);
        meta->_tablet_id = id;
        meta->_schema_hash = 30237;
        meta->_table_id = 30237;
        EXPECT_TRUE(meta->set_partition_id(30237).ok());
        meta->set_tablet_uid(TabletUid(id, 1));
        meta->set_enable_unique_key_merge_on_write(true);
        meta->_delete_bitmap = std::make_shared<DeleteBitmap>(id);
        meta->set_tablet_state(shadow ? TABLET_NOTREADY : TABLET_RUNNING);
        auto tab = std::make_shared<Tablet>(*_engine, meta, store);
        EXPECT_TRUE(tab->init().ok());
        EXPECT_TRUE(std::filesystem::create_directories(tab->tablet_path()));
        RuntimeProfile profile("register tablet");
        std::unique_lock lock(_engine->tablet_manager()->_get_tablets_shard_lock(id));
        EXPECT_TRUE(_engine->tablet_manager()
                            ->_add_tablet_unlocked(id, tab, true, false, &profile)
                            .ok());
        return tab;
    }

    Status write_version(const TabletSharedPtr& tab, Version version,
                         RowsetSharedPtr* pending = nullptr) {
        RowsetWriterContext ctx;
        ctx.rowset_id = _engine->next_rowset_id();
        ctx.rowset_type = BETA_ROWSET;
        ctx.rowset_state = pending ? PREPARED : VISIBLE;
        ctx.tablet_schema = tab->tablet_schema();
        ctx.tablet_path = tab->tablet_path();
        ctx.tablet_id = tab->tablet_id();
        ctx.tablet_uid = tab->tablet_uid();
        ctx.partition_id = tab->partition_id();
        ctx.tablet = tab;
        ctx.data_dir = store;
        ctx.version = version;
        ctx.txn_id = 30237;
        ctx.segments_overlap = NONOVERLAPPING;
        ctx.enable_unique_key_merge_on_write = true;
        ctx.write_type = DataWriteType::TYPE_DIRECT;
        auto res = RowsetFactory::create_rowset_writer(*_engine, ctx, false);
        if (!res.has_value()) return res.error();
        auto writer = std::move(res).value();
        if (version.first > 0) {
            Block block = ctx.tablet_schema->create_storage_block();
            auto cols = std::move(block).mutate_columns();
            // Every version updates key zero and inserts one distinct key.
            int32_t v = version.second;
            for (int32_t key : {0, v}) {
                cols[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                cols[1]->insert_data(reinterpret_cast<const char*>(&v), sizeof(v));
                for (size_t i = 2; i < cols.size(); ++i) cols[i]->insert_default();
            }
            block.set_columns(std::move(cols));
            RETURN_IF_ERROR(writer->add_block(&block));
        }
        RETURN_IF_ERROR(writer->flush());
        RowsetSharedPtr rs;
        RETURN_IF_ERROR(writer->build(rs));
        if (pending) {
            *pending = rs;
            return Status::OK();
        }
        RETURN_IF_ERROR(tab->add_rowset(rs));
        if (tab->tablet_state() == TABLET_RUNNING && rs->num_segments() > 0) {
            std::lock_guard update(tab->get_rowset_update_lock());
            std::shared_lock header(tab->get_header_lock());
            RETURN_IF_ERROR(BaseTablet::update_delete_bitmap_without_lock(tab, rs));
        }
        auto visible = std::make_shared<VersionWithTime>();
        visible->version.store(version.second);
        tab->set_visible_version(visible);
        return Status::OK();
    }

    Status query(const TabletSharedPtr& tab, std::map<std::string, std::string>* rows) {
        auto schema = std::make_shared<TabletSchema>();
        schema->copy_from(*tab->tablet_schema());
        auto projected = std::make_shared<ReadSchema>(
                project_columns_by_ordinal(schema->columns(), std::vector<ColumnId> {0, 1}));
        RETURN_IF_ERROR(projected->init_from_tablet_schema(*schema, false));
        TabletReader::ReaderParams params;
        params.tablet = tab;
        params.tablet_schema = schema;
        params.read_schema = projected;
        params.reader_type = ReaderType::READER_QUERY;
        params.version = {0, tab->max_version().second};
        auto source = tab->capture_read_source(params.version, CaptureRowsetOps {});
        if (!source.has_value()) return source.error();
        params.set_read_source(std::move(source).value());
        params.delete_bitmap = tab->tablet_meta()->delete_bitmap_ptr();
        RuntimeState state;
        state.set_exec_env(ExecEnv::GetInstance());
        params.runtime_state = &state;
        BlockReader reader;
        RETURN_IF_ERROR(reader.init(params));
        bool eof = false;
        rows->clear();
        while (!eof) {
            Block block = projected->create_read_block();
            RETURN_IF_ERROR(reader.next_block_with_aggregation(&block, &eof));
            const auto key_pos = projected->ordinal_by_uid(0),
                       value_pos = projected->ordinal_by_uid(1);
            for (size_t row = 0; row < block.rows(); ++row) {
                auto& k = block.get_by_position(key_pos);
                auto& v = block.get_by_position(value_pos);
                auto key = k.type->to_string(*k.column, row);
                if (!rows->emplace(key, v.type->to_string(*v.column, row)).second)
                    return Status::InternalError("duplicate visible key: {}", key);
            }
        }
        return Status::OK();
    }

    void interleave(bool check_atomicity);
    StorageEngine* _engine = nullptr;
    DataDir* store = nullptr;
    test::ScopedTempDirectory temp_dir {"schema_change_compaction_ut"};
};

void SchemaChangeCompactionTest::interleave(bool check_atomicity) {
    auto base = make_tablet(9537001, false);
    auto shadow = make_tablet(9537002, true);
    ASSERT_TRUE(write_version(base, {0, 1}).ok());
    ASSERT_TRUE(write_version(shadow, {0, 1}).ok());
    for (int v = 2; v <= 25; ++v) {
        if (v <= 5) ASSERT_TRUE(write_version(base, {v, v}).ok());
        ASSERT_TRUE(write_version(shadow, {v, v}).ok());
    }
    TAlterTabletReqV2 req;
    req.__set_base_tablet_id(base->tablet_id());
    req.__set_new_tablet_id(shadow->tablet_id());
    req.__set_alter_version(1);
    req.__set_desc_tbl(TDescriptorTable {});
    req.__set_alter_tablet_type(TAlterTabletType::SCHEMA_CHANGE);
    req.__set_be_exec_version(BeExecVersionManager::get_newest_version());
    auto* sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard catchup, before, snapshot, update;
    bool first = true;
    sp->set_call_back(
            "SchemaChangeJob:after_catchup_rowset",
            [&](auto&& args) {
                if (first && shadow->tablet_meta()->delete_bitmap().cardinality() >= 23) {
                    auto* ret = try_any_cast_ret<Status>(args);
                    *ret = {Status::InternalError("interrupt bitmap catchup for retry"), true};
                }
            },
            &catchup);
    sp->enable_processing();
    Defer disable([&] { sp->disable_processing(); });
    SchemaChangeJob initial(*_engine, req, "initial");
    const auto initial_status = initial.process_alter_tablet(req);
    ASSERT_TRUE(initial_status.is<ErrorCode::INTERNAL_ERROR>()) << initial_status;
    ASSERT_GE(shadow->tablet_meta()->delete_bitmap().cardinality(), 23);
    ASSERT_EQ(shadow->tablet_state(), TABLET_NOTREADY);
    first = false;

    // Double writes on a NOTREADY tablet defer delete-bitmap calculation to publish.
    RowsetSharedPtr pending;
    ASSERT_TRUE(write_version(shadow, {26, 26}, &pending).ok());
    WriteRequest write;
    write.txn_id = 30237;
    write.table_schema_param = std::make_shared<OlapTableSchemaParam>();
    RowsetBuilder builder(*_engine, write, nullptr);
    builder._tablet = shadow;
    std::shared_ptr<MowContext> mow;
    ASSERT_TRUE(builder.init_mow_context(mow).ok());
    auto targets = *builder._rowset_ids;
    auto bitmap = builder.get_delete_bitmap();
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(std::static_pointer_cast<BetaRowset>(pending)->load_segments(&segments).ok());
    ASSERT_TRUE(BaseTablet::commit_phase_update_delete_bitmap(shadow, pending, targets, bitmap,
                                                              segments, write.txn_id, nullptr)
                        .ok());
    ASSERT_TRUE(targets.empty());
    ASSERT_EQ(bitmap->cardinality(), 0);
    auto* txns = _engine->txn_manager();
    PUniqueId load;
    load.set_hi(0);
    load.set_lo(30237);
    ASSERT_TRUE(txns->prepare_txn(shadow->partition_id(), 30237, shadow->tablet_id(),
                                  shadow->tablet_uid(), load)
                        .ok());
    ASSERT_TRUE(txns->commit_txn(store->get_meta(), shadow->partition_id(), 30237,
                                 shadow->tablet_id(), shadow->tablet_uid(), load, pending, {},
                                 false)
                        .ok());
    txns->set_txn_related_delete_bitmap(shadow->partition_id(), 30237, shadow->tablet_id(),
                                        shadow->tablet_uid(), true, bitmap, targets, nullptr);

    std::promise<void> before_delete, removed, resume_delete, resume_convert;
    auto before_ready = before_delete.get_future();
    auto removed_ready = removed.get_future();
    auto delete_allowed = resume_delete.get_future();
    auto convert_allowed = resume_convert.get_future();
    bool released_delete = false;
    sp->set_call_back(
            "SchemaChangeJob:before_capture_versions",
            [&](auto&&) {
                before_delete.set_value();
                delete_allowed.wait();
            },
            &before);
    sp->set_call_back(
            "SchemaChangeJob:after_capture_versions",
            [&](auto&&) {
                removed.set_value();
                convert_allowed.wait();
            },
            &snapshot);
    sp->set_call_back(
            "CompactionMixin::modify_rowsets:before_mow_update",
            [&](auto&&) {
                resume_delete.set_value();
                released_delete = true;
                EXPECT_EQ(removed_ready.wait_for(std::chrono::seconds(30)),
                          std::future_status::ready);
            },
            &update);
    Status retry_status;
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, "schema-change retry");
    std::thread retry([&] {
        SCOPED_ATTACH_TASK(tracker);
        SchemaChangeJob job(*_engine, req, "retry");
        retry_status = job.process_alter_tablet(req);
    });
    bool released_convert = false;
    Defer join([&] {
        if (!released_delete) resume_delete.set_value();
        if (!released_convert) resume_convert.set_value();
        if (retry.joinable()) retry.join();
    });
    ASSERT_EQ(before_ready.wait_for(std::chrono::seconds(30)), std::future_status::ready);
    CumulativeCompaction compact(*_engine, shadow);
    auto st = compact.prepare_compact();
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_GT(compact._input_rowsets.size(), 1);
    st = compact.execute_compact();
    ASSERT_TRUE(st.is<ErrorCode::DELETE_VERSION_ERROR>()) << st;
    ASSERT_NE(compact._output_rowset, nullptr);
    const auto rejected = compact._output_rowset->rowset_id();
    auto check_state = [&] {
        EXPECT_FALSE(shadow->rowset_exists_unlocked(compact._output_rowset));
        CommitTabletTxnInfoVec info;
        txns->get_all_commit_tablet_txn_info_by_tablet(*shadow, &info);
        ASSERT_EQ(info.size(), 1);
        EXPECT_TRUE(info.front().rowset_ids.empty());
        EXPECT_EQ(info.front().delete_bitmap->cardinality(), 0);
    };
    ASSERT_TRUE(std::any_of(compact._input_rowsets.begin(), compact._input_rowsets.end(),
                            [&](const auto& rs) { return !shadow->rowset_exists_unlocked(rs); }));
    check_state();
    resume_convert.set_value();
    released_convert = true;
    retry.join();
    ASSERT_TRUE(retry_status.ok()) << retry_status;
    ASSERT_EQ(shadow->tablet_state(), TABLET_RUNNING);
    check_state();
    std::map<std::string, std::string> expected, actual;
    for (int v = 2; v <= 25; ++v) expected[std::to_string(v)] = std::to_string(v);
    expected["0"] = "25";
    ASSERT_TRUE(query(shadow, &actual).ok());
    EXPECT_EQ(actual, expected);
    shadow->save_meta();
    auto saved = std::make_shared<TabletMeta>();
    ASSERT_TRUE(
            TabletMetaManager::get_meta(store, shadow->tablet_id(), shadow->schema_hash(), saved)
                    .ok());
    if (check_atomicity) {
        for (auto* meta : {shadow->tablet_meta().get(), saved.get()}) {
            SCOPED_TRACE(meta == saved.get() ? "reloaded metadata" : "in-memory metadata");
            size_t orphan_rows = 0;
            for (const auto& [key, bits] : meta->delete_bitmap().snapshot().delete_bitmap) {
                if (std::get<0>(key) == rejected) orphan_rows += bits.cardinality();
            }
            EXPECT_EQ(orphan_rows, 0) << "unpublished output " << rejected.to_string();
        }
    }
    TabletPublishStatistics stats;
    std::shared_ptr<TabletTxnInfo> info;
    st = txns->publish_txn(shadow->partition_id(), shadow, 30237, {26, 26}, &stats, info);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(shadow->add_inc_rowset(pending).ok());
    expected["0"] = "26";
    expected["26"] = "26";
    ASSERT_TRUE(query(shadow, &actual).ok());
    EXPECT_EQ(actual, expected);
}

TEST_F(SchemaChangeCompactionTest, RejectsStaleInputsAndPublishesPendingWrite) {
    interleave(false);
}
TEST_F(SchemaChangeCompactionTest, DISABLED_RejectedOutputLeavesNoDeleteBitmap) {
    interleave(true);
}
} // namespace
} // namespace doris
