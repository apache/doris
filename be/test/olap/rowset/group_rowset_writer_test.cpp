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

#include "storage/rowset/group_rowset_writer.h"

#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "core/block/block.h"
#include "core/field.h"
#include "exec/sink/autoinc_buffer.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "storage/changelog.h"
#include "storage/olap_define.h"
#include "storage/partial_update_info.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "testutil/creators.h"
#include "util/debug_points.h"

namespace doris {

namespace {

constexpr uint32_t MAX_PATH_LEN = 1024;
constexpr std::string_view kStorageRootDir = "/ut_dir/group_rowset_writer_test";

} // namespace

class GroupRowsetWriterTest : public testing::Test {
protected:
    void SetUp() override {
        _saved_aggregate_non_mow_key_bounds = config::enable_aggregate_non_mow_key_bounds;
        config::enable_aggregate_non_mow_key_bounds = true;

        char buffer[MAX_PATH_LEN];
        getcwd(buffer, MAX_PATH_LEN);

        _storage_root_path = std::string(buffer) + std::string(kStorageRootDir);
        config::storage_root_path = _storage_root_path;
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_storage_root_path).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(_storage_root_path).ok());

        std::vector<StorePath> paths;
        paths.emplace_back(_storage_root_path, -1);
        EngineOptions options;
        options.store_paths = paths;
        auto engine = std::make_unique<StorageEngine>(options);
        auto* engine_ptr = engine.get();
        ASSERT_TRUE(engine_ptr->open().ok());
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        _request = testutil::create_tablet_request(
                10010, 270068390, 10001, 2, TKeysType::UNIQUE_KEYS,
                {{"k1", TPrimitiveType::INT, true},
                 {"__DORIS_TEST_HIDDEN_KEY__", TPrimitiveType::BIGINT, true},
                 {"__DORIS_TEST_HIDDEN_VALUE__", TPrimitiveType::INT, false},
                 {"v1", TPrimitiveType::INT, false},
                 {"v2", TPrimitiveType::BIGINT, false},
                 {std::string(DELETE_SIGN), TPrimitiveType::TINYINT, false}});
        _request.tablet_schema.columns[1].__set_visible(false);
        _request.tablet_schema.columns[2].__set_visible(false);
        _request.tablet_schema.columns[5].__set_visible(false);
        _request.tablet_schema.columns[5].__set_default_value("0");
        _request.tablet_schema.columns[2].__set_is_allow_null(true);
        _request.tablet_schema.columns[3].__set_default_value("7");
        _request.tablet_schema.columns[4].__set_is_allow_null(true);
        _request.__set_enable_unique_key_merge_on_write(true);
        testutil::enable_changelog(&_request);
        auto profile = std::make_unique<RuntimeProfile>("GroupRowsetWriterTest");
        ASSERT_TRUE(engine_ptr->create_tablet(_request, profile.get()).ok());
        _tablet = engine_ptr->tablet_manager()->get_tablet(_request.tablet_id);
        ASSERT_TRUE(_tablet != nullptr);
        ASSERT_TRUE(_tablet->need_read_delete_bitmap());
        _changelog_request = _request;
        _changelog_request.tablet_id = 10011;
        _changelog_request.tablet_schema = testutil::create_changelog_tablet_schema(
                _request.tablet_schema, _request.tablet_schema.schema_hash + 1);
        _changelog_request.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);
        ASSERT_TRUE(engine_ptr->create_tablet(_changelog_request, profile.get()).ok());
        _changelog_tablet = engine_ptr->tablet_manager()->get_tablet(_changelog_request.tablet_id);
        ASSERT_TRUE(_changelog_tablet != nullptr);
        ASSERT_TRUE(_changelog_tablet->need_read_delete_bitmap());

        config::enable_debug_points = true;
    }

    void TearDown() override {
        DebugPoints::instance()->clear();
        config::enable_debug_points = false;
        _tablet.reset();
        _changelog_tablet.reset();
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_storage_root_path).ok());
        config::enable_aggregate_non_mow_key_bounds = _saved_aggregate_non_mow_key_bounds;
    }

    Block create_block(int start_key, int num_rows) const {
        Block block = _tablet->tablet_schema()->create_storage_block();
        {
            auto columns_guard = block.mutate_columns_scoped();
            auto& columns = columns_guard.mutable_columns();
            for (int i = 0; i < num_rows; ++i) {
                columns[0]->insert(Field::create_field<PrimitiveType::TYPE_INT>(start_key + i));
                columns[1]->insert(Field::create_field<PrimitiveType::TYPE_BIGINT>(
                        static_cast<int64_t>(1000 + start_key + i)));
                columns[2]->insert(Field::create_field<PrimitiveType::TYPE_INT>(
                        static_cast<int32_t>(10000 + start_key + i)));
                columns[3]->insert(
                        Field::create_field<PrimitiveType::TYPE_INT>((start_key + i) * 10));
                columns[4]->insert(Field::create_field<PrimitiveType::TYPE_BIGINT>(
                        static_cast<int64_t>((start_key + i) * 100)));
                columns[5]->insert(Field::create_field<PrimitiveType::TYPE_TINYINT>(0));
            }
        }
        return block;
    }

    Block create_partial_update_block() const {
        Block block = _tablet->tablet_schema()->create_storage_block({0, 1, 2, 3});
        auto columns_guard = block.mutate_columns_scoped();
        auto& columns = columns_guard.mutable_columns();
        columns[0]->insert(Field::create_field<PrimitiveType::TYPE_INT>(1));
        columns[1]->insert(Field::create_field<PrimitiveType::TYPE_BIGINT>(1001));
        columns[2]->insert(Field::create_field<PrimitiveType::TYPE_INT>(200));
        columns[3]->insert(Field::create_field<PrimitiveType::TYPE_INT>(20));
        return block;
    }

    std::shared_ptr<MowContext> create_mow_context() const {
        return std::make_shared<MowContext>(1, 1, std::make_shared<RowsetIdUnorderedSet>(),
                                            std::vector<RowsetSharedPtr> {}, nullptr);
    }

    Result<std::unique_ptr<RowsetWriter>> create_partial_update_changelog_writer(
            const std::shared_ptr<PartialUpdateInfo>& partial_update_info, size_t num_rows,
            const std::shared_ptr<MowContext>& mow_context) {
        RowsetWriterContext changelog_context;
        changelog_context.tablet = _changelog_tablet;
        changelog_context.tablet_schema = _changelog_tablet->tablet_schema();
        changelog_context.rowset_state = PREPARED;
        changelog_context.segments_overlap = NONOVERLAPPING;
        changelog_context.max_rows_per_segment = 1024;
        changelog_context.write_type = DataWriteType::TYPE_DIRECT;
        changelog_context.partial_update_info = partial_update_info;
        changelog_context.mow_context = mow_context;
        changelog_context.write_changelog_opt().enable = true;
        auto& changelog_options = changelog_context.write_changelog_opt().write_changelog_config();
        changelog_options.source.base_tablet = _tablet;
        changelog_options.source.tablet_schema = _tablet->tablet_schema();
        changelog_options.source.partial_update_info = partial_update_info;
        changelog_options.source.mow_context = mow_context;
        changelog_options.source.source_write_type = DataWriteType::TYPE_DIRECT;
        RETURN_IF_ERROR_RESULT(testutil::resolve_test_changelog_layout(changelog_context));

        auto lsn_buffer = AutoIncIDBuffer::create_shared(1, 1, kChangelogLsnAutoIncId);
        lsn_buffer->append_range_for_test(1000, num_rows);
        auto lsn_ids = std::make_shared<std::vector<int64_t>>();
        RETURN_IF_ERROR_RESULT(allocate_lsn(lsn_buffer, num_rows, *lsn_ids));
        changelog_context.allocated_lsn_map =
                std::make_shared<segment_v2::SegmentAllocatedLsnMap>();
        changelog_context.insert_segment_allocated_lsns(0, lsn_ids);
        return _changelog_tablet->create_rowset_writer(changelog_context, false);
    }

    Result<std::unique_ptr<GroupRowsetWriter>> create_partial_update_group_writer(
            const std::shared_ptr<PartialUpdateInfo>& partial_update_info, size_t num_rows) {
        auto mow_context = create_mow_context();
        RowsetWriterContext data_context;
        data_context.tablet = _tablet;
        data_context.tablet_schema = _tablet->tablet_schema();
        data_context.rowset_state = PREPARED;
        data_context.segments_overlap = OVERLAPPING;
        data_context.max_rows_per_segment = 1024;
        data_context.write_type = DataWriteType::TYPE_DIRECT;
        data_context.partial_update_info = partial_update_info;
        data_context.mow_context = mow_context;
        auto data_writer_result = _tablet->create_rowset_writer(data_context, false);
        if (!data_writer_result.has_value()) {
            return unexpected(data_writer_result.error());
        }

        auto changelog_writer_result =
                create_partial_update_changelog_writer(partial_update_info, num_rows, mow_context);
        if (!changelog_writer_result.has_value()) {
            return unexpected(changelog_writer_result.error());
        }

        auto group_writer = std::make_unique<GroupRowsetWriter>();
        group_writer->set_data_writer(
                std::shared_ptr<RowsetWriter>(std::move(data_writer_result.value())));
        group_writer->set_changelog_writer(
                std::shared_ptr<RowsetWriter>(std::move(changelog_writer_result.value())));
        auto& changelog_context =
                const_cast<RowsetWriterContext&>(group_writer->changelog_writer()->context());
        auto batch = changelog_context.take_segment_batch(0);
        RETURN_IF_ERROR_RESULT(group_writer->init(group_writer->data_writer()->context()));
        changelog_context.insert_segment_allocated_lsns(0, std::move(batch.lsns),
                                                        std::move(batch.predecessors));
        return group_writer;
    }

    Status create_group_rowset_writer(std::unique_ptr<GroupRowsetWriter>* group_writer,
                                      RowsetId* data_rowset_id, size_t num_rows) {
        RowsetWriterContext data_context;
        data_context.tablet = _tablet;
        data_context.tablet_schema = _tablet->tablet_schema();
        data_context.rowset_state = PREPARED;
        data_context.segments_overlap = OVERLAPPING;
        data_context.max_rows_per_segment = 1024;
        data_context.write_type = DataWriteType::TYPE_DIRECT;
        data_context.is_transient_rowset_writer = true;
        *data_rowset_id = ExecEnv::GetInstance()->storage_engine().next_rowset_id();
        auto data_writer_res =
                _tablet->create_transient_rowset_writer(data_context, *data_rowset_id);
        if (!data_writer_res.has_value()) {
            return data_writer_res.error();
        }

        RowsetWriterContext changelog_context;
        changelog_context.tablet = _changelog_tablet;
        changelog_context.tablet_schema = _changelog_tablet->tablet_schema();
        changelog_context.rowset_state = PREPARED;
        changelog_context.segments_overlap = NONOVERLAPPING;
        changelog_context.max_rows_per_segment = 1024;
        changelog_context.write_type = DataWriteType::TYPE_DIRECT;
        changelog_context.is_transient_rowset_writer = true;
        changelog_context.write_changelog_opt().enable = true;
        auto& cfg = changelog_context.write_changelog_opt().write_changelog_config();
        cfg.source.tablet_schema = _tablet->tablet_schema();
        cfg.source.base_tablet = _tablet;
        cfg.source.is_transient_rowset_writer = true;
        cfg.source.source_write_type = DataWriteType::TYPE_DIRECT;
        RETURN_IF_ERROR(testutil::resolve_test_changelog_layout(changelog_context));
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

    bool file_exists(const std::string& path) const {
        bool exists = false;
        EXPECT_TRUE(io::global_local_filesystem()->exists(path, &exists).ok());
        return exists;
    }

    TabletSharedPtr _tablet;
    TabletSharedPtr _changelog_tablet;
    TCreateTabletReq _request;
    TCreateTabletReq _changelog_request;
    std::string _storage_root_path;
    bool _saved_aggregate_non_mow_key_bounds = false;
};

TEST_F(GroupRowsetWriterTest, sub_writer_rollback) {
    std::unique_ptr<GroupRowsetWriter> group_writer;
    RowsetId data_rowset_id;
    auto st = create_group_rowset_writer(&group_writer, &data_rowset_id, 2);
    ASSERT_TRUE(st.ok()) << st;

    auto block = create_block(100, 2);
    st = group_writer->flush_single_block(&block);
    ASSERT_TRUE(st.ok()) << st;

    const auto transient_segment_path =
            local_segment_path(_tablet->tablet_path(), data_rowset_id.to_string(), 0);
    ASSERT_TRUE(file_exists(transient_segment_path));

    DebugPoints::instance()->add("GroupRowsetWriter::build_rowsets.changelog_build_failed");
    std::vector<RowsetSharedPtr> rowsets;
    st = group_writer->build_rowsets(rowsets);
    DebugPoints::instance()->remove("GroupRowsetWriter::build_rowsets.changelog_build_failed");

    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(rowsets.empty());
    group_writer.reset();
    bool removed = false;
    for (int i = 0; i < 3; ++i) {
        if (!file_exists(transient_segment_path)) {
            removed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    EXPECT_TRUE(removed);
}

TEST_F(GroupRowsetWriterTest, success) {
    std::unique_ptr<GroupRowsetWriter> group_writer;
    RowsetId data_rowset_id;
    auto st = create_group_rowset_writer(&group_writer, &data_rowset_id, 2);
    ASSERT_TRUE(st.ok()) << st;

    auto block = create_block(100, 2);
    st = group_writer->flush_single_block(&block);
    ASSERT_TRUE(st.ok()) << st;

    std::vector<RowsetSharedPtr> rowsets;
    st = group_writer->build_rowsets(rowsets);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(2, rowsets.size());

    const auto data_segment_path =
            local_segment_path(_tablet->tablet_path(), data_rowset_id.to_string(), 0);
    const auto changelog_segment_path = local_segment_path(_changelog_tablet->tablet_path(),
                                                           rowsets[1]->rowset_id().to_string(), 0);
    EXPECT_TRUE(file_exists(data_segment_path));
    EXPECT_TRUE(file_exists(changelog_segment_path));

    ASSERT_FALSE(rowsets[0]->rowset_meta()->is_changelog());
    ASSERT_EQ(rowsets[0]->rowset_meta()->tablet_id(), _tablet->tablet_id());
    ASSERT_EQ(rowsets[0]->rowset_meta()->tablet_schema_hash(), _request.tablet_schema.schema_hash);
    ASSERT_TRUE(rowsets[1]->rowset_meta()->is_changelog());
    ASSERT_EQ(rowsets[1]->rowset_meta()->tablet_id(), _changelog_tablet->tablet_id());
    ASSERT_EQ(rowsets[1]->rowset_meta()->tablet_schema_hash(),
              _changelog_request.tablet_schema.schema_hash);
    ASSERT_GE(rowsets[1]->rowset_meta()->tablet_schema()->field_index(CHANGELOG_LSN_COL), 0);
    EXPECT_FALSE(rowsets[1]->rowset_meta()->is_segments_key_bounds_aggregated());
    std::vector<KeyBoundsPB> changelog_key_bounds;
    rowsets[1]->rowset_meta()->get_segments_key_bounds(&changelog_key_bounds);
    EXPECT_EQ(changelog_key_bounds.size(), rowsets[1]->num_segments());
}

TEST_F(GroupRowsetWriterTest, partialUpdateSkipsHiddenNonKeyColumns) {
    ASSERT_EQ(1, _changelog_tablet->tablet_schema()->field_index("__DORIS_TEST_HIDDEN_KEY__"));
    ASSERT_EQ(-1, _changelog_tablet->tablet_schema()->field_index("__DORIS_TEST_HIDDEN_VALUE__"));
    ASSERT_EQ(-1, _changelog_tablet->tablet_schema()->field_index(DELETE_SIGN));

    auto partial_update_info = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(
            partial_update_info
                    ->init(_tablet->tablet_id(), 1, *_tablet->tablet_schema(),
                           UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                           PartialUpdateNewRowPolicyPB::APPEND,
                           {"k1", "__DORIS_TEST_HIDDEN_KEY__", "__DORIS_TEST_HIDDEN_VALUE__", "v1"},
                           false, 0, 0, "", "")
                    .ok());
    EXPECT_EQ((std::vector<uint32_t> {0, 1, 2, 3}), partial_update_info->update_cids);
    EXPECT_EQ((std::vector<uint32_t> {4, 5}), partial_update_info->missing_cids);

    auto changelog_writer_res =
            create_partial_update_changelog_writer(partial_update_info, 1, create_mow_context());
    ASSERT_TRUE(changelog_writer_res.has_value());
    auto changelog_writer = std::move(changelog_writer_res.value());

    Block block = create_partial_update_block();
    ASSERT_TRUE(changelog_writer->flush_single_block(&block).ok());

    RowsetSharedPtr changelog_rowset;
    ASSERT_TRUE(changelog_writer->build(changelog_rowset).ok());
    ASSERT_EQ(1, changelog_rowset->num_segments());

    const auto& changelog_schema = _changelog_tablet->tablet_schema();
    ASSERT_EQ(7, changelog_schema->num_columns());
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    // Read schema covers all changelog columns in order.
    auto read_schema = std::make_shared<ReadSchema>(changelog_schema->columns());
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*changelog_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());

    RowsetReaderSharedPtr rowset_reader;
    ASSERT_TRUE(changelog_rowset->create_reader(&rowset_reader).ok());
    ASSERT_TRUE(rowset_reader->init(&reader_context).ok());

    Block output_block = read_schema->create_read_block();
    auto status = rowset_reader->next_batch(&output_block);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(1, output_block.rows());
    ASSERT_EQ(read_schema->num_block_columns(), output_block.columns());

    EXPECT_EQ(1, (*output_block.get_by_position(0).column)[0].get<TYPE_INT>());
    EXPECT_EQ(1001, (*output_block.get_by_position(1).column)[0].get<TYPE_BIGINT>());
    EXPECT_EQ(20, (*output_block.get_by_position(2).column)[0].get<TYPE_INT>());
    EXPECT_TRUE(output_block.get_by_position(3).column->is_null_at(0));
    EXPECT_TRUE(output_block.get_by_position(4).column->is_null_at(0));
    EXPECT_EQ(1000, (*output_block.get_by_position(5).column)[0].get<TYPE_BIGINT>());
    EXPECT_EQ(static_cast<int64_t>(ChangelogOp::APPEND),
              (*output_block.get_by_position(6).column)[0].get<TYPE_BIGINT>());

    Block eof_block = read_schema->create_read_block();
    status = rowset_reader->next_batch(&eof_block);
    EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest assertions inflate it.
TEST_F(GroupRowsetWriterTest, keyOnlyFixedPartialUpdatePreservesNarrowBlock) {
    auto partial_update_info = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(partial_update_info
                        ->init(_tablet->tablet_id(), 1, *_tablet->tablet_schema(),
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND,
                               {"k1", "__DORIS_TEST_HIDDEN_KEY__"}, false, 0, 0, "", "")
                        .ok());
    EXPECT_EQ((std::vector<uint32_t> {0, 1}), partial_update_info->update_cids);
    ASSERT_EQ(_tablet->tablet_schema()->num_key_columns(), partial_update_info->update_cids.size());

    auto group_writer_result = create_partial_update_group_writer(partial_update_info, 2);
    ASSERT_TRUE(group_writer_result.has_value()) << group_writer_result.error();
    auto group_writer = std::move(group_writer_result.value());

    Block block = _tablet->tablet_schema()->create_storage_block(partial_update_info->update_cids);
    {
        auto columns_guard = block.mutate_columns_scoped();
        auto& columns = columns_guard.mutable_columns();
        for (const auto& [key, hidden_key] :
             std::array<std::pair<int32_t, int64_t>, 2> {{{1, 1001}, {4, 1004}}}) {
            columns[0]->insert(Field::create_field<PrimitiveType::TYPE_INT>(key));
            columns[1]->insert(Field::create_field<PrimitiveType::TYPE_BIGINT>(hidden_key));
        }
    }
    ASSERT_EQ(block.columns(), _tablet->tablet_schema()->num_key_columns());
    auto status = group_writer->flush_single_block(&block);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(block.columns(), _tablet->tablet_schema()->num_key_columns());

    std::vector<RowsetSharedPtr> rowsets;
    status = group_writer->build_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(2, rowsets.size());

    const auto& changelog_schema = _changelog_tablet->tablet_schema();
    auto read_schema = std::make_shared<ReadSchema>(project_columns_by_ordinal(
            changelog_schema->columns(), std::vector<ColumnId> {0, 1, 2, 3, 4, 5, 6}));
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*changelog_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());

    RowsetReaderSharedPtr rowset_reader;
    ASSERT_TRUE(rowsets[1]->create_reader(&rowset_reader).ok());
    ASSERT_TRUE(rowset_reader->init(&reader_context).ok());

    Block output_block = changelog_schema->create_storage_block();
    status = rowset_reader->next_batch(&output_block);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(2, output_block.rows());
    for (size_t row = 0; row < output_block.rows(); ++row) {
        const int32_t expected_key = row == 0 ? 1 : 4;
        const int64_t expected_hidden_key = row == 0 ? 1001 : 1004;
        EXPECT_EQ(expected_key, (*output_block.get_by_position(0).column)[row].get<TYPE_INT>());
        EXPECT_EQ(expected_hidden_key,
                  (*output_block.get_by_position(1).column)[row].get<TYPE_BIGINT>());
        EXPECT_EQ(7, (*output_block.get_by_position(2).column)[row].get<TYPE_INT>());
        EXPECT_TRUE(output_block.get_by_position(3).column->is_null_at(row));
        EXPECT_EQ(1000 + row, (*output_block.get_by_position(5).column)[row].get<TYPE_BIGINT>());
        EXPECT_EQ(static_cast<int64_t>(ChangelogOp::APPEND),
                  (*output_block.get_by_position(6).column)[row].get<TYPE_BIGINT>());
    }

    Block eof_block = changelog_schema->create_storage_block();
    status = rowset_reader->next_batch(&eof_block);
    EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
}

TEST_F(GroupRowsetWriterTest, keyOnlyFixedPartialUpdateRejectsInvalidWidths) {
    auto partial_update_info = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(partial_update_info
                        ->init(_tablet->tablet_id(), 1, *_tablet->tablet_schema(),
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND,
                               {"k1", "__DORIS_TEST_HIDDEN_KEY__"}, false, 0, 0, "", "")
                        .ok());

    auto too_narrow_writer_result =
            create_partial_update_changelog_writer(partial_update_info, 1, create_mow_context());
    ASSERT_TRUE(too_narrow_writer_result.has_value()) << too_narrow_writer_result.error();
    auto too_narrow_writer = std::move(too_narrow_writer_result.value());
    Block too_narrow = _tablet->tablet_schema()->create_storage_block({0});
    too_narrow.get_by_position(0).column->assert_mutable()->insert(
            Field::create_field<PrimitiveType::TYPE_INT>(1));
    auto status = too_narrow_writer->flush_single_block(&too_narrow);
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    EXPECT_NE(std::string::npos,
              status.to_string().find("illegal partial update block columns: 1"));
    EXPECT_NE(std::string::npos, status.to_string().find("total schema columns: 6"));

    auto full_width_writer_result =
            create_partial_update_changelog_writer(partial_update_info, 1, create_mow_context());
    ASSERT_TRUE(full_width_writer_result.has_value()) << full_width_writer_result.error();
    auto full_width_writer = std::move(full_width_writer_result.value());
    Block full_width = create_block(10, 1);
    status = full_width_writer->flush_single_block(&full_width);
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    EXPECT_NE(std::string::npos,
              status.to_string().find("illegal partial update block columns: 6"));
    EXPECT_NE(std::string::npos, status.to_string().find("total schema columns: 6"));
}

} // namespace doris
