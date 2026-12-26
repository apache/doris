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
#include <unistd.h>

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "cloud/cloud_engine_calc_delete_bitmap_task.h"
#include "cloud/cloud_rowset_builder.h"
#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablet.h"
#include "cloud/cloud_tablet_mgr.h"
#include "cloud/cloud_txn_delete_bitmap_cache.h"
#include "common/cast_set.h"
#include "common/config.h"
#include "core/block/block.h"
#include "core/field.h"
#include "cpp/sync_point.h"
#include "exec/sink/autoinc_buffer.h"
#include "io/fs/local_file_system.h"
#include "io/fs/remote_file_system.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_profile.h"
#include "storage/changelog.h"
#include "storage/partial_update_info.h"
#include "storage/rowset/group_rowset_writer.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/storage_policy.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/uid_util.h"

namespace doris {
namespace {

constexpr uint32_t MAX_PATH_LEN = 1024;
constexpr std::string_view kStorageRootDir = "/ut_dir/cloud_group_rowset_builder_writer_test";
constexpr int64_t kDataTabletId = 10010;
constexpr int64_t kChangelogTabletId = 10011;
constexpr int64_t kDataIndexId = 10001;
constexpr int64_t kChangelogIndexId = 10002;

class LocalRemoteFileSystem final : public io::RemoteFileSystem {
public:
    explicit LocalRemoteFileSystem(std::string root_path)
            : RemoteFileSystem(std::move(root_path), "cloud_group_rowset_test_fs",
                               io::FileSystemType::BROKER) {}

private:
    Status create_file_impl(const io::Path& file, io::FileWriterPtr* writer,
                            const io::FileWriterOptions* opts) override {
        return io::global_local_filesystem()->create_file(file, writer, opts);
    }

    Status create_directory_impl(const io::Path& dir, bool failed_if_exists) override {
        return io::global_local_filesystem()->create_directory(dir, failed_if_exists);
    }

    Status delete_file_impl(const io::Path& file) override {
        return io::global_local_filesystem()->delete_file(file);
    }

    Status batch_delete_impl(const std::vector<io::Path>& files) override {
        return io::global_local_filesystem()->batch_delete(files);
    }

    Status delete_directory_impl(const io::Path& dir) override {
        return io::global_local_filesystem()->delete_directory(dir);
    }

    Status exists_impl(const io::Path& path, bool* res) const override {
        return io::global_local_filesystem()->exists(path, res);
    }

    Status file_size_impl(const io::Path& file, int64_t* file_size) const override {
        return io::global_local_filesystem()->file_size(file, file_size);
    }

    Status list_impl(const io::Path& dir, bool only_file, std::vector<io::FileInfo>* files,
                     bool* exists) override {
        return io::global_local_filesystem()->list(dir, only_file, files, exists);
    }

    Status rename_impl(const io::Path& orig_name, const io::Path& new_name) override {
        return io::global_local_filesystem()->rename(orig_name, new_name);
    }

    Status upload_impl(const io::Path& local_file, const io::Path& remote_file) override {
        return io::global_local_filesystem()->link_file(local_file, remote_file);
    }

    Status batch_upload_impl(const std::vector<io::Path>& local_files,
                             const std::vector<io::Path>& remote_files) override {
        DCHECK_EQ(local_files.size(), remote_files.size());
        for (size_t i = 0; i < local_files.size(); ++i) {
            RETURN_IF_ERROR(upload_impl(local_files[i], remote_files[i]));
        }
        return Status::OK();
    }

    Status download_impl(const io::Path& remote_file, const io::Path& local_file) override {
        return io::global_local_filesystem()->link_file(remote_file, local_file);
    }

    Status open_file_internal(const io::Path& file, io::FileReaderSPtr* reader,
                              const io::FileReaderOptions& opts) override {
        return io::global_local_filesystem()->open_file(file, reader, &opts);
    }
};

TabletMetaSharedPtr create_tablet_meta(const TCreateTabletReq& request, TabletRolePB tablet_role) {
    std::unordered_map<uint32_t, uint32_t> col_idx_to_unique_id;
    for (uint32_t col_idx = 0; col_idx < request.tablet_schema.columns.size(); ++col_idx) {
        col_idx_to_unique_id[col_idx] = col_idx;
    }
    auto tablet_meta = TabletMeta::create(request, TabletUid::gen_uid(), 0,
                                          cast_set<uint32_t>(request.tablet_schema.columns.size()),
                                          col_idx_to_unique_id);
    tablet_meta->set_tablet_role(tablet_role);
    return tablet_meta;
}

void add_initial_rowset(const CloudTabletSPtr& tablet, int64_t version) {
    auto rs_meta = std::make_shared<RowsetMeta>();
    rs_meta->set_rowset_type(BETA_ROWSET);
    rs_meta->set_rowset_state(VISIBLE);
    rs_meta->set_tablet_id(tablet->tablet_id());
    rs_meta->set_tablet_schema_hash(tablet->schema_hash());
    rs_meta->set_version(Version(0, version));
    rs_meta->set_segments_overlap(OVERLAP_UNKNOWN);
    rs_meta->set_tablet_schema(tablet->tablet_schema());
    RowsetSharedPtr rowset;
    ASSERT_TRUE(RowsetFactory::create_rowset(tablet->tablet_schema(), "", rs_meta, &rowset).ok());
    std::unique_lock<BthreadSharedMutex> meta_lock(tablet->get_header_lock());
    tablet->add_rowsets({rowset}, false, meta_lock);
    tablet->set_cumulative_layer_point(version + 1);
}

} // namespace

class CloudGroupRowsetBuilderWriterTest : public testing::Test {
protected:
    void SetUp() override {
        char buffer[MAX_PATH_LEN];
        ASSERT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        _storage_root_path = std::string(buffer) + std::string(kStorageRootDir);
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_storage_root_path).ok());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(_storage_root_path).ok());
        ASSERT_TRUE(
                io::global_local_filesystem()->create_directory(_storage_root_path + "/data").ok());

        _engine = std::make_unique<CloudStorageEngine>(EngineOptions {});
        _engine->init_calc_delete_bitmap_executor_for_UT();
        _engine->set_latest_fs(std::make_shared<LocalRemoteFileSystem>(_storage_root_path));

        _request = testutil::create_tablet_request(
                kDataTabletId, 270068390, 10001, 1, TKeysType::UNIQUE_KEYS,
                {{"k1", TPrimitiveType::INT, true}, {"v1", TPrimitiveType::INT, false}});
        _request.__set_enable_unique_key_merge_on_write(true);
        testutil::enable_changelog(&_request);

        _changelog_request = _request;
        _changelog_request.tablet_id = kChangelogTabletId;
        _changelog_request.tablet_schema = testutil::create_changelog_tablet_schema(
                _request.tablet_schema, _request.tablet_schema.schema_hash + 1);
        _changelog_request.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);

        auto data_meta = create_tablet_meta(_request, TabletRolePB::TABLET_ROLE_DATA);
        auto changelog_meta =
                create_tablet_meta(_changelog_request, TabletRolePB::TABLET_ROLE_CHANGELOG);
        _tablet = std::make_shared<CloudTablet>(*_engine, data_meta);
        _changelog_tablet = std::make_shared<CloudTablet>(*_engine, changelog_meta);
        add_initial_rowset(_tablet, _request.version);
        add_initial_rowset(_changelog_tablet, _changelog_request.version);
        _engine->tablet_mgr().put_tablet_for_UT(_tablet);
        _engine->tablet_mgr().put_tablet_for_UT(_changelog_tablet);
        create_remote_tablet_dir(kDataTabletId);
        create_remote_tablet_dir(kChangelogTabletId);
    }

    void TearDown() override {
        _tablet.reset();
        _changelog_tablet.reset();
        _engine.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_storage_root_path).ok());
    }

    void create_remote_tablet_dir(int64_t tablet_id) {
        ASSERT_TRUE(
                io::global_local_filesystem()
                        ->create_directory(fmt::format("{}/data/{}", _storage_root_path, tablet_id))
                        .ok());
    }

    std::shared_ptr<OlapTableSchemaParam> create_schema_param() {
        TDescriptorTable tdesc_tbl = testutil::create_descriptor_table(
                {{TYPE_INT, "k1", false}, {TYPE_INT, "v1", false}});
        return testutil::create_table_schema_param(
                tdesc_tbl, kDataIndexId, _request.tablet_schema.schema_hash,
                _request.tablet_schema.columns, kChangelogIndexId,
                _changelog_request.tablet_schema.schema_hash,
                &_changelog_request.tablet_schema.columns);
    }

    void init_write_requests(WriteRequest* data_req, WriteRequest* changelog_req,
                             WriteRequest* group_req) {
        PUniqueId load_id;
        load_id.set_hi(0);
        load_id.set_lo(0);

        *data_req = {};
        data_req->tablet_id = _request.tablet_id;
        data_req->schema_hash = _request.tablet_schema.schema_hash;
        data_req->txn_id = 20010;
        data_req->partition_id = _request.partition_id;
        data_req->index_id = kDataIndexId;
        data_req->load_id = load_id;
        data_req->table_schema_param = create_schema_param();
        data_req->write_req_type = WriteRequestType::DATA;

        *changelog_req = *data_req;
        changelog_req->tablet_id = _changelog_request.tablet_id;
        changelog_req->index_id = kChangelogIndexId;
        changelog_req->schema_hash = _changelog_request.tablet_schema.schema_hash;
        changelog_req->write_req_type = WriteRequestType::CHANGELOG;

        *group_req = *data_req;
        group_req->write_req_type = WriteRequestType::GROUP;
    }

    Block create_block(int start_key, int num_rows) const {
        Block block = _tablet->tablet_schema()->create_storage_block();
        {
            auto columns_guard = block.mutate_columns_scoped();
            auto& columns = columns_guard.mutable_columns();
            for (int i = 0; i < num_rows; ++i) {
                columns[0]->insert(Field::create_field<PrimitiveType::TYPE_INT>(start_key + i));
                columns[1]->insert(
                        Field::create_field<PrimitiveType::TYPE_INT>((start_key + i) * 10));
            }
        }
        return block;
    }

    Status create_group_writer(std::unique_ptr<GroupRowsetWriter>* group_writer, int num_rows) {
        RowsetWriterContext data_context;
        data_context.rowset_state = PREPARED;
        data_context.segments_overlap = OVERLAPPING;
        data_context.tablet_schema = _tablet->tablet_schema();
        data_context.tablet = _tablet;
        data_context.tablet_schema_hash = _request.tablet_schema.schema_hash;
        data_context.max_rows_per_segment = 1024;
        data_context.write_type = DataWriteType::TYPE_DIRECT;
        data_context.storage_resource = _engine->get_storage_resource("");
        auto data_writer_res = _tablet->create_rowset_writer(data_context, false);
        if (!data_writer_res.has_value()) {
            return data_writer_res.error();
        }

        RowsetWriterContext changelog_context;
        changelog_context.rowset_state = PREPARED;
        changelog_context.segments_overlap = NONOVERLAPPING;
        changelog_context.tablet_schema = _changelog_tablet->tablet_schema();
        changelog_context.tablet = _changelog_tablet;
        changelog_context.tablet_schema_hash = _changelog_request.tablet_schema.schema_hash;
        changelog_context.max_rows_per_segment = 1024;
        changelog_context.write_type = DataWriteType::TYPE_DIRECT;
        changelog_context.storage_resource = _engine->get_storage_resource("");
        changelog_context.write_changelog_opt().enable = true;
        auto& cfg = changelog_context.write_changelog_opt().write_changelog_config();
        cfg.source.base_tablet = _tablet;
        cfg.source.source_write_type = DataWriteType::TYPE_DIRECT;
        RETURN_IF_ERROR(testutil::resolve_test_changelog_layout(changelog_context,
                                                                _tablet->tablet_schema()));
        auto lsn_buffer = AutoIncIDBuffer::create_shared(1, 1, kChangelogLsnAutoIncId);
        lsn_buffer->append_range_for_test(1000, num_rows);
        std::vector<int64_t> allocated_lsns;
        RETURN_IF_ERROR(allocate_lsn(lsn_buffer, num_rows, allocated_lsns));
        auto lsn_ids = std::make_shared<std::vector<int64_t>>(allocated_lsns.begin(),
                                                              allocated_lsns.end());

        auto changelog_writer_res =
                _changelog_tablet->create_rowset_writer(changelog_context, false);
        if (!changelog_writer_res.has_value()) {
            return changelog_writer_res.error();
        }

        *group_writer = std::make_unique<GroupRowsetWriter>();
        (*group_writer)
                ->set_data_writer(
                        std::shared_ptr<RowsetWriter>(std::move(data_writer_res.value())));
        (*group_writer)
                ->set_changelog_writer(
                        std::shared_ptr<RowsetWriter>(std::move(changelog_writer_res.value())));
        RETURN_IF_ERROR((*group_writer)->init((*group_writer)->data_writer()->context()));
        auto& group_changelog_ctx =
                const_cast<RowsetWriterContext&>((*group_writer)->changelog_writer()->context());
        group_changelog_ctx.insert_segment_allocated_lsns(0, lsn_ids);
        return Status::OK();
    }

    void assert_rowset_meta(const RowsetSharedPtr& data_rowset,
                            const RowsetSharedPtr& changelog_rowset) {
        ASSERT_FALSE(data_rowset->rowset_meta()->is_changelog());
        ASSERT_EQ(data_rowset->rowset_meta()->tablet_id(), _tablet->tablet_id());
        ASSERT_EQ(data_rowset->rowset_meta()->tablet_schema_hash(),
                  _request.tablet_schema.schema_hash);

        ASSERT_TRUE(changelog_rowset->rowset_meta()->is_changelog());
        ASSERT_EQ(changelog_rowset->rowset_meta()->tablet_id(), _changelog_tablet->tablet_id());
        ASSERT_EQ(changelog_rowset->rowset_meta()->tablet_schema_hash(),
                  _changelog_request.tablet_schema.schema_hash);
        ASSERT_GE(changelog_rowset->rowset_meta()->tablet_schema()->field_index(CHANGELOG_LSN_COL),
                  0);
    }

    std::unique_ptr<CloudStorageEngine> _engine;
    CloudTabletSPtr _tablet;
    CloudTabletSPtr _changelog_tablet;
    TCreateTabletReq _request;
    TCreateTabletReq _changelog_request;
    std::string _storage_root_path;
};

DORIS_TEST_SUITE_CONFIG(CloudGroupRowsetBuilderWriterTest) {
    config::cloud_mow_sync_rowsets_when_load_txn_begin = false;
}

TEST_F(CloudGroupRowsetBuilderWriterTest, builderBuildsChangelogMeta) {
    WriteRequest data_req;
    WriteRequest changelog_req;
    WriteRequest group_req;
    init_write_requests(&data_req, &changelog_req, &group_req);

    RuntimeProfile profile("CloudGroupRowsetBuilderWriterTest");
    CloudGroupRowsetBuilder builder(*_engine, group_req, data_req, changelog_req, &profile);
    builder.set_skip_writing_rowset_metadata(true);
    auto st = builder.init();
    ASSERT_TRUE(st.ok()) << st;

    ASSERT_TRUE(builder.rowset_writer()->flush().ok());
    ASSERT_TRUE(builder.build_rowset().ok());

    assert_rowset_meta(builder.data_builder()->rowset(), builder.changelog_builder()->rowset());
}

TEST_F(CloudGroupRowsetBuilderWriterTest, writerBuildsChangelogMeta) {
    std::unique_ptr<GroupRowsetWriter> group_writer;
    auto st = create_group_writer(&group_writer, 2);
    ASSERT_TRUE(st.ok()) << st;

    auto block = create_block(100, 2);
    st = group_writer->flush_single_block(&block);
    ASSERT_TRUE(st.ok()) << st;

    std::vector<RowsetSharedPtr> rowsets;
    st = group_writer->build_rowsets(rowsets);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(2, rowsets.size());

    assert_rowset_meta(rowsets[0], rowsets[1]);
}

TEST_F(CloudGroupRowsetBuilderWriterTest, RetryPersistsBothRowsetsBeforeBitmaps) {
    _engine->_txn_delete_bitmap_cache = std::make_unique<CloudTxnDeleteBitmapCache>(1024 * 1024);
    auto& cache = _engine->txn_delete_bitmap_cache();
    ASSERT_TRUE(cache.init().ok());
    std::unique_ptr<GroupRowsetWriter> writer;
    ASSERT_TRUE(create_group_writer(&writer, 2).ok());
    auto block = create_block(100, 2);
    ASSERT_TRUE(writer->flush_single_block(&block).ok());
    std::vector<RowsetSharedPtr> rowsets;
    ASSERT_TRUE(writer->build_rowsets(rowsets).ok());
    TabletTxnInfo txn;
    txn.rowset = rowsets.at(0);
    txn.attach_changelog.tablet = _changelog_tablet;
    txn.attach_changelog.rowset = rowsets.at(1);
    txn.partial_update_info = std::make_shared<PartialUpdateInfo>();
    constexpr int64_t txn_id = 992;
    for (const auto& rs : rowsets) {
        auto id = rs->rowset_meta()->tablet_id();
        cache.set_tablet_txn_info(txn_id, id, std::make_shared<DeleteBitmap>(id), {}, rs, INT64_MAX,
                                  txn.partial_update_info, txn.attach_changelog);
    }
    auto* sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard meta_guard, bitmap_guard;
    sp->enable_processing();
    Defer disable {[&] { sp->disable_processing(); }};
    enum class Write { META, BITMAP };
    using Calls = std::vector<std::pair<Write, int64_t>>;
    Calls calls;
    bool fail_base = true;
    sp->set_call_back(
            "CloudMetaMgr::do_update_tmp_rowset",
            [&](auto&& args) {
                auto* meta = try_any_cast<const RowsetMeta*>(args[0]);
                calls.emplace_back(Write::META, meta->tablet_id());
                auto* result = try_any_cast<std::pair<Status, bool>*>(args.back());
                result->first = fail_base && meta->tablet_id() == kDataTabletId
                                        ? Status::InternalError("injected base metadata failure")
                                        : Status::OK();
                result->second = true;
            },
            &meta_guard);
    sp->set_call_back(
            "CloudTablet::save_delete_bitmap_to_ms",
            [&](auto&& args) {
                calls.emplace_back(Write::BITMAP, try_any_cast<CloudTablet*>(args[0])->tablet_id());
                *try_any_cast<std::pair<Status, bool>*>(args.back()) = {Status::OK(), true};
            },
            &bitmap_guard);
    auto save = [&]() -> Status {
        int64_t expiration;
        TxnPublishInfo previous;
        RETURN_IF_ERROR(cache.get_tablet_txn_info(txn_id, kDataTabletId, &txn.rowset,
                                                  &txn.delete_bitmap, &txn.rowset_ids, &expiration,
                                                  &txn.partial_update_info, &txn.publish_status,
                                                  &previous, &txn.attach_changelog));
        return _tablet->save_delete_bitmap(&txn, txn_id, txn.delete_bitmap, writer.get(), {});
    };
    ASSERT_FALSE(save().ok());
    const Calls metas {{Write::META, kChangelogTabletId}, {Write::META, kDataTabletId}};
    const Calls bitmaps {{Write::BITMAP, kChangelogTabletId}, {Write::BITMAP, kDataTabletId}};
    EXPECT_EQ(calls, metas);
    EXPECT_EQ(*txn.publish_status, PublishStatus::PREPARE);
    // The replacement segments are already in the cached rowsets. This retry writes no rows.
    ASSERT_TRUE(create_group_writer(&writer, 2).ok());
    ASSERT_EQ(writer->num_rows(), 0);
    calls.clear();
    fail_base = false;
    ASSERT_TRUE(save().ok());
    Calls expected = metas;
    expected.insert(expected.end(), bitmaps.begin(), bitmaps.end());
    EXPECT_EQ(calls, expected);
    EXPECT_EQ(*txn.publish_status, PublishStatus::SUCCEED);
    calls.clear();
    ASSERT_TRUE(save().ok());
    EXPECT_EQ(calls, bitmaps);
}

TEST_F(CloudGroupRowsetBuilderWriterTest, ReplayRebuildsDependentSubtransactionBitmaps) {
    test::set_config(config::enable_file_cache, false);
    _engine->_txn_delete_bitmap_cache = std::make_unique<CloudTxnDeleteBitmapCache>(1024 * 1024);
    auto& cache = _engine->txn_delete_bitmap_cache();
    ASSERT_TRUE(cache.init().ok());
    const std::vector<int64_t> ids {1001, 1002, 1003};
    const int64_t version = _tablet->max_version_unlocked() + 1;
    CloudTabletCalcDeleteBitmapTask task(*_engine, kDataTabletId, 1000, version, ids);
    task.set_compaction_stats(_tablet->base_compaction_cnt(), _tablet->cumulative_compaction_cnt(),
                              _tablet->cumulative_layer_point());
    std::vector<RowsetSharedPtr> rows;
    for (size_t i = 0; i < ids.size(); ++i) {
        std::unique_ptr<GroupRowsetWriter> writer;
        ASSERT_TRUE(create_group_writer(&writer, 2).ok());
        // Each rowset overlaps the last key of its predecessor: [99,100], [100,101], [101,102].
        auto block = create_block(99 + i, 2);
        ASSERT_TRUE(writer->flush_single_block(&block).ok());
        std::vector<RowsetSharedPtr> pair;
        ASSERT_TRUE(writer->build_rowsets(pair).ok());
        rows.push_back(pair.front());
        auto bitmap = std::make_shared<DeleteBitmap>(kDataTabletId);
        if (i > 0) {
            // Simulate an earlier calculation against a stale physical address.
            bitmap->add({rows[i - 1]->rowset_id(), 0, DeleteBitmap::TEMP_VERSION_COMMON}, 0);
        }
        cache.set_tablet_txn_info(ids[i], kDataTabletId, bitmap, {}, rows.back(), INT64_MAX,
                                  nullptr);
        TxnPublishInfo info {.publish_version = version + static_cast<int64_t>(i),
                             .base_compaction_cnt = _tablet->base_compaction_cnt(),
                             .cumulative_compaction_cnt = _tablet->cumulative_compaction_cnt(),
                             .cumulative_point = _tablet->cumulative_layer_point()};
        ASSERT_TRUE(cache.update_tablet_txn_info(ids[i], kDataTabletId, bitmap, {},
                                                 PublishStatus::SUCCEED, info)
                            .ok());
    }
    auto* sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sp->enable_processing();
    Defer disable {[&] { sp->disable_processing(); }};
    bool interrupt = true;
    sp->set_call_back(
            "CloudTablet::save_delete_bitmap_to_ms",
            [&](auto&& args) {
                auto* result = try_any_cast<std::pair<Status, bool>*>(args.back());
                *result = {interrupt ? Status::InternalError("interrupt replay") : Status::OK(),
                           true};
            },
            &guard);

    cache.erase_delete_bitmap(ids.front(), kDataTabletId);
    const auto interrupted = task.handle(0);
    ASSERT_NE(interrupted.to_string().find("interrupt replay"), std::string::npos) << interrupted;
    // Invalidation must survive an interruption, before the next child has run.
    DeleteBitmapPtr bitmap;
    for (size_t i = 1; i < ids.size(); ++i) {
        ASSERT_TRUE(cache.get_delete_bitmap(ids[i], kDataTabletId, &bitmap, nullptr, nullptr)
                            .is<ErrorCode::NOT_FOUND>());
    }
    interrupt = false;
    auto st = task.handle(0);
    ASSERT_TRUE(st.ok()) << st;
    for (size_t i = 1; i < ids.size(); ++i) {
        ASSERT_TRUE(cache.get_delete_bitmap(ids[i], kDataTabletId, &bitmap, nullptr, nullptr).ok());
        const DeleteBitmap::BitmapKey key {rows[i - 1]->rowset_id(), 0,
                                           DeleteBitmap::TEMP_VERSION_COMMON};
        EXPECT_TRUE(bitmap->contains(key, 1));
        EXPECT_FALSE(bitmap->contains(key, 0));
    }
    // A replay with the same inputs reuses the computed masks.
    auto saved = bitmap;
    ASSERT_TRUE(task.handle(0).ok());
    ASSERT_TRUE(cache.get_delete_bitmap(ids.back(), kDataTabletId, &bitmap, nullptr, nullptr).ok());
    EXPECT_EQ(saved, bitmap);
}

TEST_F(CloudGroupRowsetBuilderWriterTest, MappingSurvivesBitmapEviction) {
    CloudTxnDeleteBitmapCache cache(1024 * 1024);
    ASSERT_TRUE(cache.init().ok());
    ChangelogTxnInfo attached;
    attached.column_mappings = std::make_shared<const PChangelogWriteColumnMappings>(
            testutil::create_changelog_mapping(*_tablet->tablet_schema(),
                                               *_changelog_tablet->tablet_schema(), false));
    const auto snapshot = attached.column_mappings;
    constexpr int64_t txn_id = 991;
    const auto tablet_id = _tablet->tablet_id();
    RowsetId flush_id;
    flush_id.init(123);
    cache.set_tablet_txn_info(txn_id, tablet_id, std::make_shared<DeleteBitmap>(tablet_id),
                              {flush_id}, nullptr, INT64_MAX, nullptr, attached);
    attached = {};
    RowsetSharedPtr rowset;
    DeleteBitmapPtr bitmap;
    RowsetIdUnorderedSet rowset_ids {flush_id};
    int64_t expiration;
    std::shared_ptr<PartialUpdateInfo> partial_update;
    std::shared_ptr<PublishStatus> publish_status;
    TxnPublishInfo publish_info;
    ChangelogTxnInfo recovered;
    {
        // Only the initial publish lookup should lose the flush snapshot. A cache
        // consistency check using get_delete_bitmap must still see the entry.
        test::set_config(config::enable_debug_points, true);
        const auto* point = "CloudTxnDeleteBitmapCache::get_tablet_txn_info.cache_miss";
        DebugPoints::instance()->add_with_params(point, {{"tablet_id", std::to_string(tablet_id)}});
        Defer remove {[&] { DebugPoints::instance()->remove(point); }};
        ASSERT_TRUE(cache.get_delete_bitmap(txn_id, tablet_id, &bitmap, nullptr, nullptr).ok());
        ASSERT_TRUE(cache.get_tablet_txn_info(txn_id, tablet_id, &rowset, &bitmap, &rowset_ids,
                                              &expiration, &partial_update, &publish_status,
                                              &publish_info, &recovered)
                            .ok());
    }
    EXPECT_TRUE(rowset_ids.empty());
    EXPECT_EQ(recovered.column_mappings, snapshot);
    EXPECT_EQ(*publish_status, PublishStatus::INIT);
    EXPECT_TRUE(bitmap != nullptr);
    // Losing the LRU entry invalidates the bitmap, but must not forget a pending metadata write.
    for (auto state : {PublishStatus::PREPARE, PublishStatus::SUCCEED}) {
        ASSERT_TRUE(
                cache.update_tablet_txn_info(txn_id, tablet_id, bitmap, {flush_id}, state).ok());
        cache.erase_delete_bitmap(txn_id, tablet_id);
        ASSERT_TRUE(cache.get_tablet_txn_info(txn_id, tablet_id, &rowset, &bitmap, &rowset_ids,
                                              &expiration, &partial_update, &publish_status,
                                              &publish_info, &recovered)
                            .ok());
        EXPECT_EQ(*publish_status, state == PublishStatus::PREPARE ? state : PublishStatus::INIT);
        EXPECT_TRUE(rowset_ids.empty());
        EXPECT_EQ(recovered.column_mappings, snapshot);
    }
    cache.remove_unused_tablet_txn_info(txn_id, tablet_id);
    EXPECT_TRUE(cache.get_tablet_txn_info(txn_id, tablet_id, &rowset, &bitmap, &rowset_ids,
                                          &expiration, &partial_update, &publish_status,
                                          &publish_info, &recovered)
                        .is<ErrorCode::NOT_FOUND>());
}

} // namespace doris
