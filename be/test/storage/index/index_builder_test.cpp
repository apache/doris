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

#include "storage/task/index_builder.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <optional>
#include <set>
#include <type_traits>

#include "common/config.h"
#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "storage/index/ann/ann_index_storage.h"
#include "storage/index/clucene_terms.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/snii/snii_query_oracle.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/comparison_predicate.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/segment/array_index_input.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/storage_engine.h"
#include "storage/storage_layout.h"
#include "storage/tablet/tablet_fwd.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/tablet/tablet_schema_helper.h"
#include "storage/utils.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {
using namespace testing;

class ScopedIndexBuilderDebugPoints {
public:
    ScopedIndexBuilderDebugPoints() : _debug_points_enabled(config::enable_debug_points) {
        test::set_config(config::enable_debug_points, true);
        DebugPoints::instance()->clear();
    }

    ~ScopedIndexBuilderDebugPoints() {
        DebugPoints::instance()->clear();
        test::set_config(config::enable_debug_points, _debug_points_enabled);
    }

    void enable(const std::string& name) { DebugPoints::instance()->add(name); }

private:
    bool _debug_points_enabled;
};

class IndexBuilderTest : public ::testing::Test {
    // Puts back the TmpFileDirs that SetUp replaces; first member, so destroyed last.
    test::ScopedTmpFileDirs _tmp_file_dirs_scope;

protected:
    void SetUp() override {
        char buffer[MAX_PATH_LEN];
        ASSERT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        _current_dir = std::string(buffer);
        _absolute_dir = _current_dir + "/" + std::string(dest_dir);
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(_absolute_dir).ok());

        std::vector<StorePath> paths;
        paths.emplace_back(config::storage_root_path, -1);

        // tmp dir
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tmp_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(tmp_dir).ok());
        paths.emplace_back(std::string(tmp_dir), 1024000000);
        auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
        EXPECT_TRUE(tmp_file_dirs->init().ok());
        _tmp_file_dirs_scope.install(std::move(tmp_file_dirs));

        // use memory limit
        int64_t inverted_index_cache_limit = 0;
        _inverted_index_searcher_cache = std::unique_ptr<segment_v2::InvertedIndexSearcherCache>(
                InvertedIndexSearcherCache::create_global_instance(inverted_index_cache_limit,
                                                                   256));

        ExecEnv::GetInstance()->set_inverted_index_searcher_cache(
                _inverted_index_searcher_cache.get());
        doris::EngineOptions options;
        options.store_paths = paths;

        auto engine = std::make_unique<StorageEngine>(options);
        _engine_ref = engine.get();
        _data_dir = std::make_unique<DataDir>(*_engine_ref, _absolute_dir);
        ASSERT_TRUE(_data_dir->update_capacity().ok());
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        _tablet_meta = create_tablet_meta();

        // Create tablet meta
        // auto* tablet_schema = _tablet_meta->mutable_tablet_schema();
        _tablet_schema = std::make_shared<TabletSchema>();
        create_tablet_schema(_tablet_schema, KeysType::DUP_KEYS);
        // Initialize tablet
        _tablet = std::make_shared<Tablet>(*_engine_ref, _tablet_meta, _data_dir.get());
        ASSERT_TRUE(_tablet->init().ok());
    }

    void TearDown() override {
        // The tablet refers to the engine, and the searcher cache goes back only after both are
        // gone. The files go last, so a failed delete cannot skip putting ExecEnv back.
        _tablet.reset();
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        ExecEnv::GetInstance()->set_inverted_index_searcher_cache(_previous_searcher_cache);
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
    }

    void create_tablet_schema(TabletSchemaSPtr tablet_schema, KeysType keystype,
                              int num_value_col = 1) {
        // Set basic properties of TabletSchema directly
        tablet_schema->_keys_type = keystype;
        tablet_schema->_inverted_index_storage_format = InvertedIndexStorageFormatPB::V2;

        // Create the first key column
        TabletColumn column_1;
        column_1.set_type(FieldType::OLAP_FIELD_TYPE_INT);
        column_1.set_unique_id(1);
        column_1.set_name("k1");
        column_1.set_is_key(true);
        column_1.set_index_length(4);
        tablet_schema->append_column(column_1);

        // Create the second key column
        TabletColumn column_2;
        column_2.set_type(FieldType::OLAP_FIELD_TYPE_INT);
        column_2.set_unique_id(2);
        column_2.set_name("k2");
        column_2.set_is_key(false);
        tablet_schema->append_column(column_2);
    }

    static void check_ann_directories(const RowsetSharedPtr& rowset, const std::set<int64_t>& ids) {
        auto path = rowset->segment_path(0);
        ASSERT_TRUE(path.has_value()) << path.error();
        auto prefix = segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(path.value());
        segment_v2::IndexFileReader reader(io::global_local_filesystem(), std::string(prefix),
                                           InvertedIndexStorageFormatPB::V2);
        ASSERT_TRUE(reader.init().ok());
        auto dirs = reader.get_all_directories();
        ASSERT_TRUE(dirs.has_value()) << dirs.error();
        ASSERT_EQ(dirs->size(), ids.size());
        const auto& schema = *rowset->tablet_schema();
        for (auto id : ids) {
            ASSERT_TRUE(dirs->contains({id, ""}));
            const auto* index = schema.ann_index(schema.column(0), id);
            ASSERT_NE(index, nullptr);
            auto source = reader.open_ann_source(index, nullptr);
            ASSERT_TRUE(source.has_value()) << source.error();
            auto file = source.value()->open_input("ann.faiss");
            ASSERT_TRUE(file.has_value()) << file.error();
            EXPECT_GT(file.value()->length(), 0);
        }
    }

    TabletSchemaSPtr create_ann_tablet_schema() {
        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(DUP_KEYS);
        tablet_schema->init_from_pb(tablet_schema_pb);
        // Set basic properties of TabletSchema directly
        tablet_schema->_inverted_index_storage_format = InvertedIndexStorageFormatPB::V2;

        TabletColumn array_column;
        array_column.set_name("arr1");
        array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
        array_column.set_unique_id(1);
        array_column.set_length(0);
        array_column.set_index_length(0);
        array_column.set_is_nullable(false);

        TabletColumn child_column;
        child_column.set_name("arr_sub_float");
        child_column.set_type(FieldType::OLAP_FIELD_TYPE_FLOAT);
        child_column.set_length(INT_MAX);
        array_column.add_sub_column(child_column);
        tablet_schema->append_column(array_column);
        return tablet_schema;
    }

    TabletMetaSharedPtr create_tablet_meta() {
        TabletMetaPB tablet_meta_pb;
        tablet_meta_pb.set_table_id(1);
        tablet_meta_pb.set_tablet_id(15673);
        tablet_meta_pb.set_schema_hash(567997577);
        tablet_meta_pb.set_shard_id(0);
        tablet_meta_pb.set_creation_time(1575351212);

        TabletMetaSharedPtr tablet_meta(new TabletMeta());
        tablet_meta->init_from_pb(tablet_meta_pb);
        return tablet_meta;
    }

    RowsetWriterContext single_index_writer_context(const std::string& tablet_path,
                                                    Version version) {
        RowsetWriterContext writer_context;
        writer_context.rowset_id = _engine_ref->next_rowset_id();
        writer_context.tablet_id = _tablet->tablet_id();
        writer_context.tablet_schema_hash = _tablet_meta->schema_hash();
        writer_context.partition_id = 10;
        writer_context.rowset_type = BETA_ROWSET;
        writer_context.tablet_path = tablet_path;
        writer_context.rowset_state = VISIBLE;
        writer_context.tablet_schema = _tablet_schema;
        writer_context.version = version;
        return writer_context;
    }

    void prepare_single_index_build(int64_t tablet_dir_id, bool with_commit_tso = false) {
        if (with_commit_tso) {
            _tablet_schema->append_column(*create_commit_tso_column(3));
        }
        auto tablet_path = _absolute_dir + "/" + std::to_string(tablet_dir_id);
        _tablet->_tablet_path = tablet_path;
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

        RowsetSharedPtr rowset;
        ASSERT_NO_FATAL_FAILURE(add_rowset_with_rows(Version(10, 10), with_commit_tso, &rowset));

        TOlapTableIndex index;
        index.index_id = 101;
        index.index_name = "k1_index";
        index.columns.emplace_back("k1");
        index.column_unique_ids.push_back(1);
        index.index_type = TIndexType::INVERTED;
        _alter_indexes.push_back(std::move(index));
    }

    Status build_single_index() {
        IndexBuilder builder(*_engine_ref, _tablet, _columns, _alter_indexes, false);
        RETURN_IF_ERROR(builder.init());
        return builder.do_build_inverted_index();
    }

    // Adds a rowset with eight rows.
    void add_rowset_with_rows(Version version, bool with_commit_tso, RowsetSharedPtr* rowset) {
        auto writer_context = single_index_writer_context(_tablet->tablet_path(), version);
        auto result = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
        ASSERT_TRUE(result.has_value()) << result.error();
        auto rowset_writer = std::move(result).value();

        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        for (int i = 0; i < 8; ++i) {
            int32_t k1 = i * 10;
            int32_t k2 = i;
            columns[0]->insert_data(reinterpret_cast<const char*>(&k1), sizeof(k1));
            columns[1]->insert_data(reinterpret_cast<const char*>(&k2), sizeof(k2));
            if (with_commit_tso) {
                columns[2]->insert_default();
            }
        }
        block.set_columns(std::move(columns));
        ASSERT_TRUE(rowset_writer->add_block(&block).ok());
        ASSERT_TRUE(rowset_writer->flush().ok());
        ASSERT_TRUE(rowset_writer->build(*rowset).ok());
        ASSERT_TRUE(_tablet->add_rowset(*rowset).ok());
    }

    // Adds a rowset without rows, such as the [0-1] rowset a tablet starts with.
    void add_empty_rowset(Version version, RowsetSharedPtr* rowset) {
        auto writer_context = single_index_writer_context(_tablet->tablet_path(), version);
        auto result = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
        ASSERT_TRUE(result.has_value()) << result.error();
        ASSERT_TRUE(result.value()->build(*rowset).ok());
        ASSERT_EQ((*rowset)->num_segments(), 0);
        ASSERT_TRUE(_tablet->add_rowset(*rowset).ok());
    }

    // One SNII inverted index for the schema/plan helpers below.
    struct SniiIndexSpec {
        int64_t index_id;
        std::string_view index_name;
        int32_t column_unique_id;
        std::map<std::string, std::string> properties = {
                {"parser", "english"}, {"lower_case", "true"}, {"support_phrase", "true"}};
        // false leaves col_unique_ids empty, reproducing a malformed index meta
        // that binds to no column.
        bool bind_column = true;
    };

    // SNII schema with k1(uid 1, key) + body_a(uid 2) + body_b(uid 3) and the
    // given inverted indexes.
    static TabletSchemaSPtr create_snii_schema(const std::vector<SniiIndexSpec>& indexes) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::SNII);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        TabletColumn key_column;
        key_column.set_unique_id(1);
        key_column.set_name("k1");
        key_column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
        key_column.set_length(4);
        key_column.set_index_length(4);
        key_column.set_is_key(true);
        key_column.set_is_nullable(false);
        tablet_schema->append_column(key_column);

        for (const auto& [unique_id, name] : {std::pair<int32_t, std::string_view> {2, "body_a"},
                                              std::pair<int32_t, std::string_view> {3, "body_b"}}) {
            TabletColumn column;
            column.set_unique_id(unique_id);
            column.set_name(std::string(name));
            column.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
            column.set_length(65535);
            column.set_is_nullable(false);
            tablet_schema->append_column(column);
        }

        for (const auto& spec : indexes) {
            TabletIndex index;
            index._index_id = spec.index_id;
            index._index_name = spec.index_name;
            index._index_type = IndexType::INVERTED;
            if (spec.bind_column) {
                index._col_unique_ids.push_back(spec.column_unique_id);
            }
            for (const auto& [key, value] : spec.properties) {
                index._properties[key] = value;
            }
            tablet_schema->append_index(std::move(index));
        }
        return tablet_schema;
    }

    static TabletSchemaSPtr create_snii_drop_schema() {
        return create_snii_schema(
                {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2},
                 SniiIndexSpec {.index_id = 2, .index_name = "idx_b", .column_unique_id = 3}});
    }

    Status create_snii_drop_tablet(const TabletSchemaSPtr& tablet_schema,
                                   const std::string& tablet_path, TabletSharedPtr* tablet) {
        RETURN_IF_ERROR(io::global_local_filesystem()->delete_directory(tablet_path));
        RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(tablet_path));
        auto tablet_meta = create_tablet_meta();
        tablet_meta->_schema = tablet_schema;
        *tablet = std::make_shared<Tablet>(*_engine_ref, tablet_meta, _data_dir.get());
        (*tablet)->_tablet_path = tablet_path;
        return (*tablet)->init();
    }

    Status create_snii_source_rowset(const TabletSharedPtr& tablet,
                                     const TabletSchemaSPtr& tablet_schema,
                                     const std::string& tablet_path,
                                     RowsetSharedPtr* rowset) const {
        RowsetWriterContext writer_context;
        writer_context.rowset_id = _engine_ref->next_rowset_id();
        writer_context.tablet_id = tablet->tablet_id();
        writer_context.tablet_schema_hash = tablet->schema_hash();
        writer_context.partition_id = 10;
        writer_context.rowset_type = BETA_ROWSET;
        writer_context.tablet_path = tablet_path;
        writer_context.rowset_state = VISIBLE;
        writer_context.tablet_schema = tablet_schema;
        writer_context.version = Version(10, 10);

        auto rowset_writer =
                DORIS_TRY(RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false));
        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        const std::vector<std::string> dropped_values = {"drop alpha", "drop beta"};
        const std::vector<std::string> surviving_values = {"keep alpha", "keep beta"};
        for (int32_t i = 0; i < 2; ++i) {
            columns[0]->insert_data(reinterpret_cast<const char*>(&i), sizeof(i));
            columns[1]->insert_data(dropped_values[i].data(), dropped_values[i].size());
            columns[2]->insert_data(surviving_values[i].data(), surviving_values[i].size());
        }
        block = tablet_schema->create_storage_block();
        block.set_columns(std::move(columns));
        RETURN_IF_ERROR(rowset_writer->add_block(&block));
        RETURN_IF_ERROR(rowset_writer->flush());
        RETURN_IF_ERROR(rowset_writer->build(*rowset));
        return tablet->add_rowset(*rowset);
    }

    static TOlapTableIndex create_drop_index(int64_t index_id, std::string index_name,
                                             std::string column_name, int32_t column_unique_id) {
        TOlapTableIndex index;
        index.index_id = index_id;
        index.index_name = std::move(index_name);
        index.index_type = TIndexType::INVERTED;
        index.columns.emplace_back(std::move(column_name));
        index.column_unique_ids.push_back(column_unique_id);
        return index;
    }

    Status drop_snii_index(const TabletSharedPtr& tablet, TOlapTableIndex index,
                           RowsetSharedPtr* output_rowset) const {
        std::vector<TOlapTableIndex> drop_indexes {std::move(index)};
        IndexBuilder builder(*_engine_ref, tablet, _columns, drop_indexes, true);
        RETURN_IF_ERROR(builder.init());
        RETURN_IF_ERROR(builder.do_build_inverted_index());
        DORIS_CHECK_EQ(builder._output_rowsets.size(), 1);
        *output_rowset = builder._output_rowsets.front();
        return Status::OK();
    }

    static TOlapTableIndex create_build_index(int64_t index_id, std::string index_name,
                                              std::string column_name, int32_t column_unique_id,
                                              std::map<std::string, std::string> properties) {
        TOlapTableIndex index = create_drop_index(index_id, std::move(index_name),
                                                  std::move(column_name), column_unique_id);
        index.__set_properties(properties);
        return index;
    }

    // Runs a BUILD INDEX task; rowsets whose schema already carries every
    // requested index are skipped upstream (pick_candidate_rowsets), so the
    // output may legitimately be empty.
    Status build_snii_index(const TabletSharedPtr& tablet, std::vector<TOlapTableIndex> indexes,
                            std::vector<RowsetSharedPtr>* output_rowsets) const {
        IndexBuilder builder(*_engine_ref, tablet, _columns, indexes, false);
        RETURN_IF_ERROR(builder.init());
        RETURN_IF_ERROR(builder.do_build_inverted_index());
        *output_rowsets = builder._output_rowsets;
        return Status::OK();
    }

    // More [] rows than one BUILD INDEX read batch (block_row_max) holds, so the builder's
    // first block is all [].
    static int32_t empty_rows_before_items() {
        OlapReaderStatistics stats;
        const StorageReadOptions options(stats);
        return static_cast<int32_t>(options.block_row_max) + 32;
    }

    // A tablet whose NOT NULL ARRAY<VARCHAR> column `tags` (unique id 2) holds
    // empty_rows_before_items() rows of [], then ["a"] and ["b", "a"], in one rowset.
    void create_rows_after_all_empty_block(InvertedIndexStorageFormatPB format, int64_t id,
                                           TabletSharedPtr* tablet) {
        const auto tablet_path = _absolute_dir + "/" + std::to_string(id);
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(format);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        TabletColumn key_column;
        key_column.set_unique_id(1);
        key_column.set_name("k1");
        key_column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
        key_column.set_length(4);
        key_column.set_index_length(4);
        key_column.set_is_key(true);
        key_column.set_is_nullable(false);
        tablet_schema->append_column(key_column);

        TabletColumn array_column;
        array_column.set_unique_id(2);
        array_column.set_name("tags");
        array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
        array_column.set_is_nullable(false);
        TabletColumn item_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                 FieldType::OLAP_FIELD_TYPE_VARCHAR, true);
        item_column.set_length(64);
        array_column.add_sub_column(item_column);
        tablet_schema->append_column(array_column);

        ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, tablet).ok());

        RowsetWriterContext writer_context;
        writer_context.rowset_id = _engine_ref->next_rowset_id();
        writer_context.tablet_id = (*tablet)->tablet_id();
        writer_context.tablet_schema_hash = (*tablet)->schema_hash();
        writer_context.partition_id = 10;
        writer_context.rowset_type = BETA_ROWSET;
        writer_context.tablet_path = tablet_path;
        writer_context.rowset_state = VISIBLE;
        writer_context.tablet_schema = tablet_schema;
        writer_context.version = Version(10, 10);
        auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
        ASSERT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();

        const int32_t empty_rows = empty_rows_before_items();
        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        for (int32_t i = 0; i < empty_rows + 2; ++i) {
            columns[0]->insert_data(reinterpret_cast<const char*>(&i), sizeof(i));
            Array arr;
            if (i == empty_rows) {
                arr.push_back(Field::create_field<TYPE_STRING>("a"));
            } else if (i == empty_rows + 1) {
                arr.push_back(Field::create_field<TYPE_STRING>("b"));
                arr.push_back(Field::create_field<TYPE_STRING>("a"));
            }
            columns[1]->insert(Field::create_field<TYPE_ARRAY>(arr));
        }
        block = tablet_schema->create_storage_block();
        block.set_columns(std::move(columns));
        ASSERT_TRUE(rowset_writer->add_block(&block).ok());
        ASSERT_TRUE(rowset_writer->flush().ok());
        RowsetSharedPtr source_rowset;
        ASSERT_TRUE(rowset_writer->build(source_rowset).ok());
        ASSERT_TRUE((*tablet)->add_rowset(source_rowset).ok());
    }

    // Every term of the CLucene index index_id on rowset's first segment, in term order, each
    // with the documents holding it.
    static std::vector<std::pair<std::string, std::vector<int>>> clucene_terms(
            const RowsetSharedPtr& rowset, int32_t column_unique_id, int64_t index_id) {
        const TabletIndex* index_meta = nullptr;
        for (const auto* candidate : rowset->tablet_schema()->inverted_indexs(column_unique_id)) {
            if (candidate->index_id() == index_id) {
                index_meta = candidate;
            }
        }
        EXPECT_NE(index_meta, nullptr) << "index " << index_id << " missing from the schema";
        auto segment_path = rowset->segment_path(0);
        EXPECT_TRUE(segment_path.has_value()) << segment_path.error();
        if (index_meta == nullptr || !segment_path.has_value()) {
            return {};
        }
        return segment_v2::clucene_terms(
                std::string {segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        segment_path.value())},
                rowset->tablet_schema()->get_inverted_index_storage_format(), index_meta);
    }

    static std::string snii_index_path_of(const RowsetSharedPtr& rowset) {
        auto segment_path = rowset->segment_path(0);
        EXPECT_TRUE(segment_path.has_value()) << segment_path.error();
        return segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        segment_path.value()));
    }

    static std::unique_ptr<segment_v2::IndexFileReader> open_snii_reader(
            const RowsetSharedPtr& rowset, int64_t tablet_id) {
        auto segment_path = rowset->segment_path(0);
        EXPECT_TRUE(segment_path.has_value()) << segment_path.error();
        const std::string index_path_prefix {
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        segment_path.value())};
        auto reader = std::make_unique<segment_v2::IndexFileReader>(
                io::global_local_filesystem(), index_path_prefix,
                InvertedIndexStorageFormatPB::SNII, InvertedIndexFileInfo(), tablet_id);
        EXPECT_TRUE(reader->init().ok());
        return reader;
    }

    // Asserts term -> docids through the logical index (index_id) of rowset.
    static void assert_snii_term(const RowsetSharedPtr& rowset, int64_t tablet_id,
                                 int32_t column_unique_id, int64_t index_id,
                                 const std::string& term,
                                 const std::vector<uint32_t>& expected_docids) {
        auto reader = open_snii_reader(rowset, tablet_id);
        const auto index_metas = rowset->tablet_schema()->inverted_indexs(column_unique_id);
        const TabletIndex* index_meta = nullptr;
        for (const auto* candidate : index_metas) {
            if (candidate->index_id() == index_id) {
                index_meta = candidate;
            }
        }
        ASSERT_NE(index_meta, nullptr) << "index " << index_id << " missing from output schema";
        auto logical_index = reader->open_snii_index(index_meta);
        ASSERT_TRUE(logical_index.has_value()) << logical_index.error();
        std::vector<uint32_t> docids;
        ASSERT_TRUE(snii::query::term_query(*logical_index.value(), term, &docids).ok());
        EXPECT_EQ(docids, expected_docids) << "term=" << term << " index_id=" << index_id;
    }

    // Asserts the output container carries the source's valid physical prefix
    // byte for byte (which also pins that the prefix was copied exactly once:
    // a second copy would displace every inherited section reference).
    static void assert_snii_inherited_prefix(
            const RowsetSharedPtr& source_rowset, const RowsetSharedPtr& output_rowset,
            int64_t tablet_id, const std::vector<snii::reader::LogicalIndexKey>& inherit_keys,
            uint32_t doc_count) {
        auto source_reader = open_snii_reader(source_rowset, tablet_id);
        snii::reader::SniiRewriteSnapshot snapshot;
        ASSERT_TRUE(source_reader->prepare_snii_rewrite_snapshot(inherit_keys, doc_count, &snapshot)
                            .ok());
        ASSERT_GT(snapshot.physical_prefix_end(), 0U);

        const auto read_all = [](const std::string& path) {
            io::FileReaderSPtr file_reader;
            EXPECT_TRUE(io::global_local_filesystem()->open_file(path, &file_reader).ok());
            std::string content(file_reader->size(), '\0');
            size_t bytes_read = 0;
            Slice slice(content);
            EXPECT_TRUE(file_reader->read_at(0, slice, &bytes_read).ok());
            EXPECT_EQ(bytes_read, content.size());
            return content;
        };
        const std::string source_bytes = read_all(snii_index_path_of(source_rowset));
        const std::string output_bytes = read_all(snii_index_path_of(output_rowset));
        ASSERT_GE(source_bytes.size(), snapshot.physical_prefix_end());
        ASSERT_GE(output_bytes.size(), snapshot.physical_prefix_end());
        EXPECT_EQ(source_bytes.substr(0, snapshot.physical_prefix_end()),
                  output_bytes.substr(0, snapshot.physical_prefix_end()))
                << "inherited physical prefix must be byte-identical";
    }

    static void assert_snii_surviving_index(const RowsetSharedPtr& source_rowset,
                                            const RowsetSharedPtr& output_rowset) {
        const auto& output_schema = output_rowset->tablet_schema();
        EXPECT_FALSE(output_schema->has_inverted_index_with_index_id(1));
        ASSERT_TRUE(output_schema->has_inverted_index_with_index_id(2));
        EXPECT_EQ(output_rowset->index_disk_size(), source_rowset->index_disk_size());
        EXPECT_EQ(output_rowset->data_disk_size(), source_rowset->data_disk_size());
        EXPECT_EQ(output_rowset->total_disk_size(), source_rowset->total_disk_size());

        auto source_segment_path = source_rowset->segment_path(0);
        ASSERT_TRUE(source_segment_path.has_value()) << source_segment_path.error();
        auto output_segment_path = output_rowset->segment_path(0);
        ASSERT_TRUE(output_segment_path.has_value()) << output_segment_path.error();
        const auto source_index_path = segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        source_segment_path.value()));
        const auto output_index_path = segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        output_segment_path.value()));
        std::error_code equivalent_error;
        EXPECT_TRUE(
                std::filesystem::equivalent(source_index_path, output_index_path, equivalent_error))
                << equivalent_error.message();
    }

    static void assert_snii_term_query(const RowsetSharedPtr& rowset, int64_t tablet_id) {
        auto segment_path = rowset->segment_path(0);
        ASSERT_TRUE(segment_path.has_value()) << segment_path.error();
        const std::string index_path_prefix {
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        segment_path.value())};
        segment_v2::IndexFileReader index_file_reader(
                io::global_local_filesystem(), index_path_prefix,
                InvertedIndexStorageFormatPB::SNII, InvertedIndexFileInfo(), tablet_id);
        ASSERT_TRUE(index_file_reader.init().ok());

        const auto& surviving_indexes = rowset->tablet_schema()->inverted_indexs(3);
        ASSERT_EQ(surviving_indexes.size(), 1);
        auto logical_index = index_file_reader.open_snii_index(surviving_indexes.front());
        ASSERT_TRUE(logical_index.has_value()) << logical_index.error();
        std::vector<uint32_t> docids;
        ASSERT_TRUE(snii::query::term_query(*logical_index.value(), "keep", &docids).ok());
        EXPECT_EQ(docids, (std::vector<uint32_t> {0, 1}));
    }

    static void assert_last_snii_index_dropped(const RowsetSharedPtr& source_rowset,
                                               const RowsetSharedPtr& rowset) {
        EXPECT_FALSE(rowset->tablet_schema()->has_inverted_index());
        EXPECT_EQ(rowset->index_disk_size(), 0);
        EXPECT_EQ(rowset->data_disk_size(), source_rowset->data_disk_size());
        EXPECT_EQ(rowset->total_disk_size(), source_rowset->data_disk_size());
        auto segment_path = rowset->segment_path(0);
        ASSERT_TRUE(segment_path.has_value()) << segment_path.error();
        const auto index_path = segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        segment_path.value()));
        bool index_exists = true;
        ASSERT_TRUE(io::global_local_filesystem()->exists(index_path, &index_exists).ok());
        EXPECT_FALSE(index_exists);
    }

    // Builds a k2 index over a rowset whose schema owns a k1 index that was never
    // written, and returns the index ids present in the output rowset's index
    // file. `leave_empty_index_file` picks between the two shapes a source
    // segment with no index content can have on disk: a zero-byte file or no file
    // at all. Both are read as INVERTED_INDEX_FILE_NOT_FOUND.
    //
    // The rowset is written BEFORE the schema gains k1, so k1 has no content
    // anywhere and nothing can be lost by either shape. That is not an artifact
    // of the test: a zero-byte index file is only ever produced when no logical
    // index opened a directory, and every non-VARIANT index opens its directory
    // eagerly in IndexColumnWriter::create(). A zero-byte file therefore cannot
    // be a former home of some other index's data.
    std::set<int64_t> build_k2_index_over_unwritten_k1(int64_t tablet_id, int64_t source_tablet_id,
                                                       bool leave_empty_index_file) {
        auto tablet_path = _absolute_dir + "/" + std::to_string(tablet_id);
        _tablet->_tablet_path = tablet_path;
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

        RowsetSharedPtr rowset;
        RowsetWriterContext writer_context;
        writer_context.rowset_id = _engine_ref->next_rowset_id();
        writer_context.tablet_id = source_tablet_id;
        writer_context.tablet_schema_hash = 567997577;
        writer_context.partition_id = 10;
        writer_context.rowset_type = BETA_ROWSET;
        writer_context.tablet_path = _absolute_dir + "/" + std::to_string(source_tablet_id);
        writer_context.rowset_state = VISIBLE;
        writer_context.tablet_schema = _tablet_schema;
        writer_context.version.first = 10;
        writer_context.version.second = 10;
        EXPECT_TRUE(
                io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

        auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        {
            Block block = _tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int i = 0; i < 1000; ++i) {
                int32_t k1 = i * 10;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                int32_t k2 = i % 100;
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
            }
            block.set_columns(std::move(columns));
            EXPECT_TRUE(rowset_writer->add_block(&block).ok());
            EXPECT_TRUE(rowset_writer->flush().ok());
            EXPECT_TRUE(rowset_writer->build(rowset).ok());
            EXPECT_TRUE(_tablet->add_rowset(rowset).ok());
        }

        // The schema gains k1 only now, so the rowset owns an index whose content
        // was never written -- the same state an all-NULL VARIANT column leaves.
        TabletIndex k1_index;
        k1_index._index_id = 1;
        k1_index._index_name = "k1_index";
        k1_index._index_type = IndexType::INVERTED;
        k1_index._col_unique_ids.push_back(1);
        _tablet_schema->append_index(std::move(k1_index));

        auto segment_path = rowset->segment_path(0);
        EXPECT_TRUE(segment_path.has_value()) << segment_path.error();
        const std::string source_prefix {
                segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        segment_path.value())};
        const auto source_index_path =
                segment_v2::InvertedIndexDescriptor::get_index_file_path_v2(source_prefix);
        bool exists = true;
        EXPECT_TRUE(io::global_local_filesystem()->exists(source_index_path, &exists).ok());
        EXPECT_FALSE(exists) << "an index-less rowset must not have written an index file";
        if (leave_empty_index_file) {
            io::FileWriterPtr empty;
            EXPECT_TRUE(io::global_local_filesystem()->create_file(source_index_path, &empty).ok());
            EXPECT_TRUE(empty->close().ok());
        }
        {
            auto reader = std::make_unique<segment_v2::IndexFileReader>(
                    io::global_local_filesystem(), source_prefix, InvertedIndexStorageFormatPB::V2);
            auto st = reader->init();
            EXPECT_TRUE(st.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>()) << st;
        }

        TOlapTableIndex k2_index;
        k2_index.index_id = 2;
        k2_index.columns.emplace_back("k2");
        k2_index.index_name = "k2_index";
        k2_index.index_type = TIndexType::INVERTED;
        _alter_indexes.clear();
        _alter_indexes.push_back(k2_index);

        IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                             _alter_indexes, false);
        EXPECT_TRUE(builder.init().ok());
        auto status = builder.do_build_inverted_index();
        EXPECT_TRUE(status.ok()) << status.to_string();

        std::set<int64_t> output_index_ids;
        EXPECT_EQ(builder._output_rowsets.size(), 1);
        if (builder._output_rowsets.empty()) {
            return output_index_ids;
        }
        auto output_segment_path = builder._output_rowsets[0]->segment_path(0);
        EXPECT_TRUE(output_segment_path.has_value()) << output_segment_path.error();
        auto reader = std::make_unique<segment_v2::IndexFileReader>(
                io::global_local_filesystem(),
                std::string {segment_v2::InvertedIndexDescriptor::get_index_file_path_prefix(
                        output_segment_path.value())},
                InvertedIndexStorageFormatPB::V2);
        EXPECT_TRUE(reader->init().ok());
        auto dirs = reader->get_all_directories();
        EXPECT_TRUE(dirs.has_value());
        if (dirs.has_value()) {
            for (const auto& [key, _] : dirs.value()) {
                output_index_ids.insert(key.first);
            }
        }
        return output_index_ids;
    }

    StorageEngine* _engine_ref = nullptr;
    TabletSharedPtr _tablet;
    TabletMetaSharedPtr _tablet_meta;
    TabletSchemaSPtr _tablet_schema;
    std::vector<TColumn> _columns;
    std::vector<doris::TOlapTableIndex> _alter_indexes;
    std::unique_ptr<DataDir> _data_dir = nullptr;
    std::string _current_dir;
    std::string _absolute_dir;
    std::unique_ptr<InvertedIndexSearcherCache> _inverted_index_searcher_cache;
    // ExecEnv's searcher cache before SetUp installed _inverted_index_searcher_cache, which the
    // fixture frees. Without putting it back, a later case in the process that reaches
    // InvertedIndexSearcherCache::instance() without installing its own (BetaRowset::remove()
    // does when it drops an indexed rowset) uses freed memory instead of failing on null.
    InvertedIndexSearcherCache* _previous_searcher_cache =
            ExecEnv::GetInstance()->get_inverted_index_searcher_cache();

    constexpr static uint32_t MAX_PATH_LEN = 1024;
    constexpr static std::string_view dest_dir = "./ut_dir/index_builder_test";
    constexpr static std::string_view tmp_dir = "./ut_dir/index_builder_test";
};

TEST_F(IndexBuilderTest, BasicBuildTest) {
    // 1. Prepare test data
    TOlapTableIndex index;
    index.index_id = 1;
    index.columns.emplace_back("col1");
    _alter_indexes.push_back(index);

    // 2. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 3. Verify initialization
    auto status = builder.init();
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(builder._alter_index_ids.size(), 1);
}

class IndexBuilderCommitTsoTest : public IndexBuilderTest,
                                  public testing::WithParamInterface<std::optional<TsoRange>> {
protected:
    void check_rowset(const RowsetSharedPtr& rowset) {
        const auto& tso = GetParam();
        EXPECT_EQ(tso.has_value(), rowset->rowset_meta()->has_commit_tso());
        if (tso.has_value()) {
            EXPECT_EQ(*tso, rowset->rowset_meta()->commit_tso());
        }
        // Open a fresh segment so an old cached constant reader cannot hide lost metadata.
        auto segment_path = rowset->segment(0).path();
        ASSERT_TRUE(segment_path.has_value()) << segment_path.error();
        segment_v2::SegmentSharedPtr segment;
        auto st = segment_v2::Segment::open(
                io::global_local_filesystem(), segment_path.value(), _tablet->tablet_id(), 0,
                rowset->rowset_id(), rowset->tablet_schema(), io::FileReaderOptions {}, &segment);
        ASSERT_TRUE(st.ok()) << st;
        OlapReaderStatistics stats;
        StorageReadOptions options(stats);
        options.version = rowset->version();
        options.commit_tso = rowset->rowset_meta()->commit_tso();
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        segment_v2::ColumnIteratorUPtr iter;
        st = segment->new_column_iterator(rowset->tablet_schema()->column(2), &iter, &options);
        // Published singleton rowsets with absent or [-1, -1] TSOs must reject reads,
        // even though index build/drop must preserve that metadata unchanged.
        if (!tso.has_value() || tso->end_tso() == -1) {
            EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
            EXPECT_NE(st.to_string().find("requires a valid commit tso"), std::string::npos) << st;
            return;
        }
        ASSERT_TRUE(st.ok()) << st;
        const int64_t expected_tso = tso->end_tso();
        segment_v2::ColumnIteratorOptions iter_options;
        iter_options.stats = &stats;
        iter_options.file_reader = segment->file_reader().get();
        iter_options.io_ctx.reader_type = ReaderType::READER_QUERY;
        ASSERT_TRUE(iter->init(iter_options).ok());
        ASSERT_TRUE(iter->seek_to_ordinal(0).ok());
        MutableColumnPtr values = ColumnInt64::create();
        size_t rows = 8;
        bool has_null = true;
        st = iter->next_batch(&rows, values, &has_null);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(8, rows);
        ASSERT_EQ(8, values->size());
        EXPECT_FALSE(has_null);
        const auto& column = assert_cast<const ColumnInt64&>(*values);
        for (size_t i = 0; i < rows; ++i) {
            EXPECT_EQ(expected_tso, column.get_element(i));
        }
        auto read_schema = std::make_shared<ReadSchema>(rowset->tablet_schema()->columns());
        auto predicate = AndBlockColumnPredicate::create_shared();
        std::shared_ptr<ColumnPredicate> greater_than_zero =
                std::make_shared<ComparisonPredicateBase<TYPE_BIGINT, PredicateType::GT>>(
                        2, COMMIT_TSO_COL, Field::create_field<TYPE_BIGINT>(0));
        predicate->add_column_predicate(
                SingleColumnBlockPredicate::create_unique(greater_than_zero));
        options.col_id_to_predicates.emplace(2, predicate);
        std::unique_ptr<RowwiseIterator> filtered;
        st = segment->new_iterator(read_schema, options, &filtered);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(expected_tso == 0, filtered->empty());
    }
};

TEST_P(IndexBuilderCommitTsoTest, BuildPreservesCommitTso) {
    ASSERT_NO_FATAL_FAILURE(prepare_single_index_build(16605, true));
    auto source = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(source, nullptr);
    if (GetParam().has_value()) {
        source->rowset_meta()->set_commit_tso(*GetParam());
    }

    ASSERT_NO_FATAL_FAILURE(check_rowset(source));
    auto st = build_single_index();
    ASSERT_TRUE(st.ok()) << st;
    auto built = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(built, nullptr);
    EXPECT_NE(source->rowset_id(), built->rowset_id());
    ASSERT_NO_FATAL_FAILURE(check_rowset(built));
}

TEST_P(IndexBuilderCommitTsoTest, DropPreservesCommitTso) {
    ASSERT_NO_FATAL_FAILURE(prepare_single_index_build(16606, true));
    // Seed the TSO after building the index so DROP has a valid input even on the old implementation.
    auto st = build_single_index();
    ASSERT_TRUE(st.ok()) << st;
    auto source = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(source, nullptr);
    if (GetParam().has_value()) {
        source->rowset_meta()->set_commit_tso(*GetParam());
    }
    ASSERT_NO_FATAL_FAILURE(check_rowset(source));

    IndexBuilder drop_builder(*_engine_ref, _tablet, _columns, _alter_indexes, true);
    ASSERT_TRUE(drop_builder.init().ok());
    st = drop_builder.do_build_inverted_index();
    ASSERT_TRUE(st.ok()) << st;
    auto dropped = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(dropped, nullptr);
    EXPECT_NE(source->rowset_id(), dropped->rowset_id());
    ASSERT_NO_FATAL_FAILURE(check_rowset(dropped));
}

INSTANTIATE_TEST_SUITE_P(CommitTso, IndexBuilderCommitTsoTest,
                         testing::Values(std::optional<TsoRange> {},
                                         std::optional<TsoRange> {TsoRange(-1, -1)},
                                         std::optional<TsoRange> {TsoRange(100, 100)}));

TEST_F(IndexBuilderTest, HandleSingleRowsetPreservesOrdinaryAppendFailure) {
    prepare_single_index_build(16604);
    ScopedIndexBuilderDebugPoints debug_points;
    debug_points.enable("IndexBuilder::handle_single_rowset_write_inverted_index_data_error");

    auto status = build_single_index();

    EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
    EXPECT_EQ(status.msg(), "debug point: handle_single_rowset_write_inverted_index_data_error");
}

// A storage policy moved a rowset with data to remote storage. BUILD INDEX cannot write index
// files there, so it must fail and name the rowset instead of skipping it and reporting success.
TEST_F(IndexBuilderTest, BuildFailsOnCooledRowsetWithData) {
    ASSERT_NO_FATAL_FAILURE(prepare_single_index_build(16607));
    auto source = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(source, nullptr);
    ASSERT_GT(source->num_segments(), 0);
    source->rowset_meta()->set_resource_id("remote_resource");
    ASSERT_FALSE(source->is_local());

    auto status = build_single_index();

    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>()) << status;
    EXPECT_THAT(status.msg(), HasSubstr(fmt::format("tablet_id={}", _tablet->tablet_id())));
    EXPECT_THAT(status.msg(), HasSubstr(source->rowset_id().to_string()));
    EXPECT_THAT(status.msg(), HasSubstr("[10-10]"));
    auto current = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(current, nullptr);
    EXPECT_EQ(current->rowset_id(), source->rowset_id());
    EXPECT_FALSE(current->tablet_schema()->has_inverted_index_with_index_id(101));
}

// A tablet that keeps receiving loads has its older rowsets cooled and its newer ones local.
// The failed build must not index the local rowsets either, so it changes nothing on the tablet.
TEST_F(IndexBuilderTest, BuildFailsOnCooledRowsetWithoutIndexingLocalRowsets) {
    ASSERT_NO_FATAL_FAILURE(prepare_single_index_build(16611));
    auto cooled = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(cooled, nullptr);
    cooled->rowset_meta()->set_resource_id("remote_resource");
    RowsetSharedPtr local;
    ASSERT_NO_FATAL_FAILURE(add_rowset_with_rows(Version(11, 11), false, &local));
    ASSERT_TRUE(local->is_local());

    auto status = build_single_index();

    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>()) << status;
    auto current = _tablet->get_rowset_by_version(Version(11, 11));
    ASSERT_NE(current, nullptr);
    EXPECT_EQ(current->rowset_id(), local->rowset_id());
    EXPECT_FALSE(current->tablet_schema()->has_inverted_index_with_index_id(101));
}

// Cooldown also moves rowsets without rows, such as [0-1]. They have no data to index, so the
// build still covers the local rowsets and succeeds.
TEST_F(IndexBuilderTest, BuildSkipsCooledEmptyRowset) {
    ASSERT_NO_FATAL_FAILURE(prepare_single_index_build(16608));
    RowsetSharedPtr empty_rowset;
    ASSERT_NO_FATAL_FAILURE(add_empty_rowset(Version(0, 1), &empty_rowset));
    empty_rowset->rowset_meta()->set_resource_id("remote_resource");
    auto source = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(source, nullptr);

    auto status = build_single_index();

    ASSERT_TRUE(status.ok()) << status;
    auto built = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(built, nullptr);
    EXPECT_NE(built->rowset_id(), source->rowset_id());
    EXPECT_TRUE(built->tablet_schema()->has_inverted_index_with_index_id(101));
    auto cooled = _tablet->get_rowset_by_version(Version(0, 1));
    ASSERT_NE(cooled, nullptr);
    EXPECT_EQ(cooled->rowset_id(), empty_rowset->rowset_id());
}

// A rowset cooled after its index was built has nothing left to build, so a resent task succeeds.
TEST_F(IndexBuilderTest, BuildSkipsCooledRowsetThatHasTheIndex) {
    ASSERT_NO_FATAL_FAILURE(prepare_single_index_build(16609));
    auto status = build_single_index();
    ASSERT_TRUE(status.ok()) << status;
    auto built = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(built, nullptr);
    ASSERT_TRUE(built->tablet_schema()->has_inverted_index_with_index_id(101));
    built->rowset_meta()->set_resource_id("remote_resource");

    status = build_single_index();

    EXPECT_TRUE(status.ok()) << status;
    auto current = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(current, nullptr);
    EXPECT_EQ(current->rowset_id(), built->rowset_id());
}

// DROP INDEX skips a cooled rowset that has the index instead of failing, and leaves the remote
// rowset as it is.
TEST_F(IndexBuilderTest, DropSkipsCooledRowset) {
    ASSERT_NO_FATAL_FAILURE(prepare_single_index_build(16610));
    auto status = build_single_index();
    ASSERT_TRUE(status.ok()) << status;
    auto built = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(built, nullptr);
    ASSERT_GT(built->num_segments(), 0);
    built->rowset_meta()->set_resource_id("remote_resource");

    IndexBuilder drop_builder(*_engine_ref, _tablet, _columns, _alter_indexes, true);
    ASSERT_TRUE(drop_builder.init().ok());
    status = drop_builder.do_build_inverted_index();

    EXPECT_TRUE(status.ok()) << status;
    auto current = _tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(current, nullptr);
    EXPECT_EQ(current->rowset_id(), built->rowset_id());
}

TEST_F(IndexBuilderTest, DropInvertedIndexTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(15676);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. First add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    _tablet_schema->append_index(std::move(initial_index));

    // 3. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15676;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 4. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 5. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 6. Verify index exists before dropping
    EXPECT_TRUE(_tablet_schema->has_inverted_index());
    EXPECT_TRUE(_tablet_schema->has_inverted_index_with_index_id(1));

    // 7. Prepare index for dropping
    TOlapTableIndex drop_index;
    drop_index.index_type = TIndexType::INVERTED;
    drop_index.index_id = 1;
    drop_index.columns.emplace_back("k1");
    _alter_indexes.push_back(drop_index);

    // 8. Create IndexBuilder with drop operation
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, true);

    // 9. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);

    // 10. Execute drop operation
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 11. Verify the index has been removed
    // check old tablet path and new tablet path
    bool exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet_path, &exists).ok());
    EXPECT_TRUE(exists);

    // Check files in old and new directories
    std::vector<io::FileInfo> files;
    bool dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->list(tablet_path, true, &files, &dir_exists).ok());
    EXPECT_TRUE(dir_exists);
    ASSERT_EQ(builder._output_rowsets.size(), 1);
    const std::string source_rowset_id = rowset->rowset_id().to_string();
    const std::string new_rowset_id = builder._output_rowsets[0]->rowset_id().to_string();
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : files) {
        const std::string& filename = file.file_name;
        if (filename == source_rowset_id + "_0.idx") {
            old_idx_file_count++;
        }
        if (filename == source_rowset_id + "_0.dat") {
            old_dat_file_count++;
        }
        if (filename == new_rowset_id + "_0.idx") {
            new_idx_file_count++;
        }
        if (filename == new_rowset_id + "_0.dat") {
            new_dat_file_count++;
        }
    }
    // The index should have been removed. Dropping the last index leaves a schema
    // that owns no index file at all, so the output rowset must carry none --
    // nothing would ever link, copy, upload or remove it.
    EXPECT_EQ(old_idx_file_count, 1) << "Tablet path should have 1 .idx file before drop";
    EXPECT_EQ(old_dat_file_count, 1) << "Tablet path should have 1 .dat file before drop";
    EXPECT_EQ(new_idx_file_count, 0) << "Tablet path should have no .idx file after drop";
    EXPECT_EQ(new_dat_file_count, 1) << "Tablet path should have 1 .dat file after drop";

    //auto tablet_schema = _tablet->tablet_schema();
    //EXPECT_FALSE(tablet_schema->has_inverted_index_with_index_id(1));
}

TEST_F(IndexBuilderTest, DropAnnIndexTest) {
    // prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(15676);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    RowsetSharedPtr rowset;

    // Create test ann index properties
    std::map<std::string, std::string> properties;
    properties["index_type"] = "hnsw";
    properties["metric_type"] = "l2_distance";
    properties["dim"] = "4";
    properties["max_degree"] = "16";

    // First add an initial index to the schema (for arr1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "arr1_index";
    initial_index._index_type = IndexType::ANN;
    initial_index._col_unique_ids.push_back(1); // unique_id for arr1
    initial_index._properties = properties;

    _tablet_schema = create_ann_tablet_schema();
    _tablet_schema->append_index(std::move(initial_index));

    // 3. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15676;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // Write data to the rowset
    {
        DataTypePtr inner_float = std::make_shared<DataTypeFloat32>();
        DataTypePtr array_type = std::make_shared<DataTypeArray>(inner_float);

        // create a MutableColumnPtr
        MutableColumnPtr col = array_type->create_column();
        // row0
        {
            Array arr;
            arr.push_back(Field::create_field<TYPE_FLOAT>(1.0F));
            arr.push_back(Field::create_field<TYPE_FLOAT>(2.0F));
            arr.push_back(Field::create_field<TYPE_FLOAT>(3.0F));
            arr.push_back(Field::create_field<TYPE_FLOAT>(4.0F));
            col->insert(Field::create_field<TYPE_ARRAY>(arr));
        }
        // row1
        {
            Array arr;
            arr.push_back(Field::create_field<TYPE_FLOAT>(5.0F));
            arr.push_back(Field::create_field<TYPE_FLOAT>(6.0F));
            arr.push_back(Field::create_field<TYPE_FLOAT>(7.0F));
            arr.push_back(Field::create_field<TYPE_FLOAT>(8.0F));
            col->insert(Field::create_field<TYPE_ARRAY>(arr));
        }
        // wrap the constructed column into a ColumnWithTypeAndName
        ColumnPtr column_array = std::move(col);
        ColumnWithTypeAndName type_and_name(column_array, array_type, "arr1");

        // construct Block (containing only this column), with 2 rows
        Block block;
        block.insert(type_and_name);

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // Verify index exists before dropping
    EXPECT_TRUE(_tablet_schema->has_ann_index());
    EXPECT_TRUE(_tablet_schema->has_inverted_index_with_index_id(1));

    // Prepare index for dropping
    TOlapTableIndex drop_index;
    drop_index.index_type = TIndexType::type::ANN;
    drop_index.index_id = 1;
    drop_index.index_name = "arr1_index";
    drop_index.columns.emplace_back("arr1");
    _alter_indexes.clear();
    _alter_indexes.push_back(drop_index);

    // Create IndexBuilder with drop operation
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, true);

    // Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);

    // Execute drop operation
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // Verify the index has been removed
    // check old tablet path and new tablet path
    bool exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet_path, &exists).ok());
    EXPECT_TRUE(exists);

    // Check files in old and new directories
    std::vector<io::FileInfo> files;
    bool dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->list(tablet_path, true, &files, &dir_exists).ok());
    EXPECT_TRUE(dir_exists);
    ASSERT_EQ(builder._output_rowsets.size(), 1);
    const std::string source_rowset_id = rowset->rowset_id().to_string();
    const std::string new_rowset_id = builder._output_rowsets[0]->rowset_id().to_string();
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : files) {
        const std::string& filename = file.file_name;
        if (filename == source_rowset_id + "_0.idx") {
            old_idx_file_count++;
        }
        if (filename == source_rowset_id + "_0.dat") {
            old_dat_file_count++;
        }
        if (filename == new_rowset_id + "_0.idx") {
            new_idx_file_count++;
        }
        if (filename == new_rowset_id + "_0.dat") {
            new_dat_file_count++;
        }
    }
    // The index should have been removed
    EXPECT_EQ(old_idx_file_count, 1) << "Tablet path should have 1 .idx file before drop";
    EXPECT_EQ(old_dat_file_count, 1) << "Tablet path should have 1 .dat file before drop";
    EXPECT_EQ(new_idx_file_count, 0) << "Tablet path should have no .idx file after drop";
    EXPECT_EQ(new_dat_file_count, 1) << "Tablet path should have 1 .dat file after drop";
}

TEST_F(IndexBuilderTest, BuildInvertedIndexAfterWritingDataTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14673);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15673;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15673);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 3. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 4. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns according to the schema
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 5. Prepare index for building
    TOlapTableIndex index1;
    index1.index_id = 1;
    index1.columns.emplace_back("k1");
    index1.index_name = "k1_index";
    index1.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index1);

    TOlapTableIndex index2;
    index2.index_id = 2;
    index2.columns.emplace_back("k2");
    index2.index_name = "k2_index";
    index2.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index2);

    // 6. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 7. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 2);

    // 8. Build index
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // check old tablet path and new tablet path
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15673);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14673);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int idx_file_count = 0;
    int dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            dat_file_count++;
        }
    }
    EXPECT_EQ(idx_file_count, 0) << "Old directory should contain exactly 0 .idx file";
    EXPECT_EQ(dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    EXPECT_EQ(new_idx_file_count, 1) << "New directory should contain exactly 1 .idx files";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";

    // 9. Verify the result (indexes should be built successfully)
    //auto tablet_schema = _tablet->tablet_schema();
    //EXPECT_TRUE(tablet_schema->has_inverted_index_with_index_id(1));
    //EXPECT_TRUE(tablet_schema->has_inverted_index_with_index_id(2));
}

// A schema can own an inverted index whose index file holds nothing: an all-NULL
// VARIANT column extracts no subcolumn, so no logical index directory is ever
// opened and the file is closed with nothing in it. ALTER on such a rowset must
// read that exactly like a rowset written before any index existed -- there is
// nothing to carry over, and every requested index is built from the raw columns.
TEST_F(IndexBuilderTest, BuildIndexOverEmptyIndexFileTest) {
    // Without tolerating the empty index file this fails the whole ALTER with
    // [E-6003]inverted index file ... is empty.
    EXPECT_EQ(build_k2_index_over_unwritten_k1(14695, 15695, true), (std::set<int64_t> {2}));
}

// The same rowset with NO index file at all. This path has tolerated
// INVERTED_INDEX_FILE_NOT_FOUND for years, and it produces exactly the same
// output: the requested index is built, and an index the source never held is
// not invented. Pinning both together is the point -- an empty index file is
// being read the way a missing one already was, not given new semantics.
TEST_F(IndexBuilderTest, BuildIndexOverMissingIndexFileTest) {
    EXPECT_EQ(build_k2_index_over_unwritten_k1(14696, 15696, false), (std::set<int64_t> {2}));
}

TEST_F(IndexBuilderTest, BuildAnnIndexAfterWritingDataTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14686);
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 100;

    // 2. Use ANN schema with array<float> column
    auto ann_schema = create_ann_tablet_schema();

    // 3. Update schema in tablet meta
    TabletMetaPB tablet_meta_pb;
    _tablet_meta->to_meta_pb(&tablet_meta_pb, false);

    TabletSchemaPB ann_schema_pb;
    ann_schema->to_schema_pb(&ann_schema_pb);
    tablet_meta_pb.mutable_schema()->CopyFrom(ann_schema_pb);

    _tablet_meta->init_from_pb(tablet_meta_pb);

    // 4. Reinitialize tablet to use new schema
    _tablet = std::make_shared<Tablet>(*_engine_ref, _tablet_meta, _data_dir.get());
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(_tablet->init().ok());

    _tablet_schema = ann_schema;

    // 3. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15686;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15686);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 4. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 5. Write data to the rowset with float arrays
    {
        DataTypePtr inner_float = std::make_shared<DataTypeFloat32>();
        DataTypePtr array_type = std::make_shared<DataTypeArray>(inner_float);

        // create a MutableColumnPtr
        MutableColumnPtr col = array_type->create_column();

        // Add data for each row - arrays of 4 floats (matching dim=4 in properties)
        for (int i = 0; i < num_rows; ++i) {
            Array arr;
            // Create 4-dimensional float vectors
            arr.push_back(Field::create_field<TYPE_FLOAT>(static_cast<float>(i % 10)));
            arr.push_back(Field::create_field<TYPE_FLOAT>(static_cast<float>((i + 1) % 10)));
            arr.push_back(Field::create_field<TYPE_FLOAT>(static_cast<float>((i + 2) % 10)));
            arr.push_back(Field::create_field<TYPE_FLOAT>(static_cast<float>((i + 3) % 10)));
            col->insert(Field::create_field<TYPE_ARRAY>(arr));
        }

        // wrap the constructed column into a ColumnWithTypeAndName
        ColumnPtr column_array = std::move(col);
        ColumnWithTypeAndName type_and_name(column_array, array_type, "arr1");

        // construct Block (containing only this column), with num_rows rows
        Block block;
        block.insert(type_and_name);

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 6. Prepare ANN index for building
    std::map<std::string, std::string> properties;
    properties["index_type"] = "hnsw";
    properties["metric_type"] = "l2_distance";
    properties["dim"] = "4";
    properties["max_degree"] = "16";

    TOlapTableIndex ann_index;
    ann_index.__set_index_id(1);
    ann_index.__set_columns({"arr1"});
    ann_index.__set_index_name("arr1_ann_index");
    ann_index.__set_index_type(TIndexType::ANN);
    // NOTE: wrong way, it doesn't set __isset.properties flag
    // ann_index.properties = properties;
    ann_index.__set_properties(properties);
    _alter_indexes.push_back(ann_index);

    // 7. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 8. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);

    // 9. Build ANN index
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 10. Check paths and files
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15686);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14686);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int idx_file_count = 0;
    int dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            dat_file_count++;
        }
    }
    EXPECT_EQ(idx_file_count, 0) << "Old directory should contain exactly 0 .idx file";
    EXPECT_EQ(dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    EXPECT_EQ(new_idx_file_count, 1) << "New directory should contain exactly 1 .idx files";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";

    // Force the order where a replacement BUILD reaches the tablet before the old DROP.
    auto replacement = ann_index;
    replacement.__set_index_id(2);
    replacement.__set_index_name("replacement");
    replacement.properties["metric_type"] = "inner_product";
    IndexBuilder rebuild(*_engine_ref, _tablet, _columns, {replacement});
    ASSERT_TRUE(rebuild.init().ok());
    const auto conflict = rebuild.do_build_inverted_index();
    ASSERT_TRUE(conflict.is<ErrorCode::INVALID_ARGUMENT>()) << conflict;
    EXPECT_THAT(conflict.msg(), testing::HasSubstr("column arr1 already has ANN index 1"));
    EXPECT_TRUE(rebuild._output_rowsets.empty());
    ASSERT_EQ(builder._output_rowsets.size(), 1U);
    const auto& schema = *builder._output_rowsets.front()->tablet_schema();
    EXPECT_TRUE(schema.has_inverted_index_with_index_id(1));
    EXPECT_FALSE(schema.has_inverted_index_with_index_id(2));

    // The old DROP was cancelled. Recreate the original definition with a new ID to
    // recover it, then DROP that ID before building a different definition.
    auto restored = ann_index;
    restored.__set_index_id(3);
    IndexBuilder restore(*_engine_ref, _tablet, _columns, {restored});
    ASSERT_TRUE(restore.init().ok());
    status = restore.do_build_inverted_index();
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(restore._output_rowsets.size(), 1);
    EXPECT_FALSE(
            restore._output_rowsets.front()->tablet_schema()->has_inverted_index_with_index_id(1));
    ASSERT_NO_FATAL_FAILURE(check_ann_directories(restore._output_rowsets.front(), {3}));

    IndexBuilder drop(*_engine_ref, _tablet, _columns, {restored}, true);
    ASSERT_TRUE(drop.init().ok());
    ASSERT_TRUE(drop.do_build_inverted_index().ok());
    IndexBuilder retry(*_engine_ref, _tablet, _columns, {replacement});
    ASSERT_TRUE(retry.init().ok());
    status = retry.do_build_inverted_index();
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(retry._output_rowsets.size(), 1);
    ASSERT_NO_FATAL_FAILURE(check_ann_directories(retry._output_rowsets.front(), {2}));
}

TEST_F(IndexBuilderTest, DropSecondAnnIndexOnSameColumn) {
    // Write two real V2 directories. The segment writer only builds one ANN index per
    // column, so use two identical vectors and then bind both IDs to arr1 in the fixture.
    _tablet_schema = create_ann_tablet_schema();
    auto second = _tablet_schema->column(0);
    second.set_name("arr2");
    second.set_unique_id(2);
    _tablet_schema->append_column(second);
    for (int id : {1, 2}) {
        auto request = create_build_index(
                id, fmt::format("idx_{}", id), fmt::format("arr{}", id), id,
                {{"index_type", "hnsw"}, {"metric_type", "l2_distance"}, {"dim", "4"}});
        request.__set_index_type(TIndexType::ANN);
        TabletIndex index;
        index.init_from_thrift(request, std::vector<int32_t> {id});
        _tablet_schema->append_index(std::move(index));
    }
    _tablet->_tablet_path = _absolute_dir + "/15704";
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(_tablet->tablet_path()).ok());
    auto context = single_index_writer_context(_tablet->tablet_path(), Version(10, 10));
    auto writer = RowsetFactory::create_rowset_writer(*_engine_ref, context, false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    auto block = _tablet_schema->create_storage_block();
    auto columns = std::move(block).mutate_columns();
    Array values;
    for (float value : {1.F, 2.F, 3.F, 4.F}) {
        values.push_back(Field::create_field<TYPE_FLOAT>(value));
    }
    for (auto& column : columns) {
        column->insert(Field::create_field<TYPE_ARRAY>(values));
    }
    block = _tablet_schema->create_storage_block();
    block.set_columns(std::move(columns));
    ASSERT_TRUE(writer.value()->add_block(&block).ok());
    ASSERT_TRUE(writer.value()->flush().ok());
    RowsetSharedPtr rowset;
    ASSERT_TRUE(writer.value()->build(rowset).ok());
    TabletSchemaPB legacy;
    _tablet_schema->to_schema_pb(&legacy);
    legacy.mutable_index(1)->set_col_unique_id(0, 1);
    rowset->_schema = std::make_shared<TabletSchema>();
    rowset->_schema->init_from_pb(legacy);
    ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    ASSERT_NO_FATAL_FAILURE(check_ann_directories(rowset, {1, 2}));

    auto drop = create_drop_index(2, "idx_2", "arr1", 1);
    drop.__set_index_type(TIndexType::ANN);
    IndexBuilder builder(*_engine_ref, _tablet, _columns, {drop}, true);
    ASSERT_TRUE(builder.init().ok());
    auto st = builder.do_build_inverted_index();
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(builder._output_rowsets.size(), 1);
    const auto& output = builder._output_rowsets.front();
    EXPECT_FALSE(output->tablet_schema()->has_inverted_index_with_index_id(2));
    ASSERT_NO_FATAL_FAILURE(check_ann_directories(output, {1}));
}

TEST_F(IndexBuilderTest, AnnLookupMatchesRequestedIdOnSameColumn) {
    auto schema = create_ann_tablet_schema();
    for (int64_t id : {1, 2}) {
        auto request = create_build_index(id, fmt::format("idx_{}", id), "arr1", 1, {});
        request.__set_index_type(TIndexType::ANN);
        TabletIndex index;
        index.init_from_thrift(request, {1});
        schema->append_index(std::move(index));
    }
    const auto& column = schema->column(0);
    const auto* second = schema->ann_index(column, 2);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(second->index_id(), 2);
    EXPECT_EQ(schema->ann_index(column, 3), nullptr);
    EXPECT_EQ(schema->ann_index(2, "", 2), nullptr);
}

TEST_F(IndexBuilderTest, MissingIndexWriterReturnsError) {
    IndexBuilder builder(*_engine_ref, _tablet, {}, {});
    auto schema = create_ann_tablet_schema();
    Block block = schema->create_storage_block();
    const auto status =
            builder._write_inverted_index_data(ReadSchema(schema->columns()), {{7, 42}}, &block);
    ASSERT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
    EXPECT_THAT(status.msg(), testing::HasSubstr("segment 7, index 42"));
    EXPECT_TRUE(builder._index_column_writers.empty());
}

TEST_F(IndexBuilderTest, BuildIndexSkipsMissingColumnBeforeProjectedColumn) {
    TabletSharedPtr tablet;
    ASSERT_NO_FATAL_FAILURE(
            create_rows_after_all_empty_block(InvertedIndexStorageFormatPB::V2, 15704, &tablet));
    std::vector<RowsetSharedPtr> output;
    const auto status = build_snii_index(tablet,
                                         {create_build_index(1, "idx_missing", "missing", -1, {}),
                                          create_build_index(2, "idx_tags", "tags", 2, {})},
                                         &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.size(), 1U);
    EXPECT_FALSE(output.front()->tablet_schema()->has_inverted_index_with_index_id(1));
    const int first = empty_rows_before_items();
    EXPECT_EQ(clucene_terms(output.front(), 2, 2),
              (std::vector<std::pair<std::string, std::vector<int>>> {{"a", {first, first + 1}},
                                                                      {"b", {first + 1}}}));
}

TEST_F(IndexBuilderTest, AddIndexWhenOneExistsTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14675);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. First add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    _tablet_schema->append_index(std::move(initial_index));

    // 3. Create rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15675;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15675);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 4. Create rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 5. Write data to rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add block to rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add rowset to tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 6. Prepare new index information (only add for k2 column)
    TOlapTableIndex new_index;
    new_index.index_id = 2; // New index ID is 2
    new_index.columns.emplace_back("k2");
    new_index.index_name = "k2_index";
    new_index.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(new_index);

    // 7. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 8. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1); // Only one new index needs to be built

    // 9. Build index
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // check old tablet path and new tablet path
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15675);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14675);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int idx_file_count = 0;
    int dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            dat_file_count++;
        }
    }
    EXPECT_EQ(idx_file_count, 1) << "Old directory should contain exactly 1 .idx file";
    EXPECT_EQ(dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    EXPECT_EQ(new_idx_file_count, 1) << "New directory should contain exactly 1 .idx files";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";

    // 10. Verify results (both indexes should exist)
    // Verify initial index (k1) still exists
    //EXPECT_TRUE(_tablet_schema->has_inverted_index_with_index_id(1));
    // Verify newly added index (k2) is successfully built
    //EXPECT_TRUE(_tablet_schema->has_inverted_index_with_index_id(2));
}

TEST_F(IndexBuilderTest, AddIndexWhenOneExistsTestV1) {
    // 1. Create new schema using V1 format
    auto v1_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(v1_schema, KeysType::DUP_KEYS);

    // 2. Modify to V1 format
    v1_schema->_inverted_index_storage_format = InvertedIndexStorageFormatPB::V1;

    // 3. First add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    v1_schema->append_index(std::move(initial_index));

    // 4. Update schema in tablet
    TabletMetaPB tablet_meta_pb;
    _tablet_meta->to_meta_pb(&tablet_meta_pb, false);

    TabletSchemaPB v1_schema_pb;
    v1_schema->to_schema_pb(&v1_schema_pb);
    tablet_meta_pb.mutable_schema()->CopyFrom(v1_schema_pb);

    _tablet_meta->init_from_pb(tablet_meta_pb);

    // Reinitialize tablet to use new schema
    _tablet = std::make_shared<Tablet>(*_engine_ref, _tablet_meta, _data_dir.get());
    ASSERT_TRUE(_tablet->init().ok());
    auto tablet_path = _absolute_dir + "/" + std::to_string(14674);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 5. Prepare data
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 6. Create rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15674;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15674);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = v1_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 7. Create rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 8. Write data to rowset
    {
        Block block = v1_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add block to rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add rowset to tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 9. Clear existing index list, prepare new index
    _alter_indexes.clear();

    // 10. Prepare new index information (only add for k2 column)
    TOlapTableIndex new_index;
    new_index.index_id = 2; // New index ID is 2
    new_index.columns.emplace_back("k2");
    new_index.index_name = "k2_index";
    new_index.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(new_index);

    // 11. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 12. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1); // Only one new index needs to be built

    // 13. Build index
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // check old tablet path and new tablet path
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15674);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14674);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int idx_file_count = 0;
    int dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            dat_file_count++;
        }
    }
    EXPECT_EQ(idx_file_count, 1) << "Old directory should contain exactly 1 .idx file";
    EXPECT_EQ(dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    EXPECT_EQ(new_idx_file_count, 2) << "New directory should contain exactly 2 .idx files";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";
    // 14. Verify results (both indexes should exist)
    // Verify initial index (k1) still exists
    //EXPECT_TRUE(v1_schema->has_inverted_index_with_index_id(1));
    // Verify newly added index (k2) is successfully built
    //EXPECT_TRUE(_tablet->tablet_schema()->has_inverted_index_with_index_id(2));

    // 15. Confirm storage format is still V1
    //EXPECT_EQ(v1_schema->_inverted_index_storage_format, InvertedIndexStorageFormatPB::V1);
}

TEST_F(IndexBuilderTest, MultiSegmentBuildIndexTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14677);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int rows_per_segment = 500;
    const int num_segments = 3;

    // 2. Create a rowset writer context with segment size set to trigger multiple segments
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15677;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15677);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;
    // Set small segment size to ensure we create multiple segments
    writer_context.max_rows_per_segment = rows_per_segment;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 3. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 4. Write data to the rowset in multiple batches to ensure we get multiple segments
    for (int segment = 0; segment < num_segments; segment++) {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < rows_per_segment; ++i) {
            // k1 column (int) - make values different across segments
            int32_t k1 = (segment * rows_per_segment + i) * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = (segment * rows_per_segment + i) % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush to ensure we create a new segment
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();
    }

    // 5. Build the rowset
    ASSERT_TRUE(rowset_writer->build(rowset).ok());

    // Verify we have the expected number of segments
    ASSERT_EQ(rowset->num_segments(), num_segments)
            << "Rowset should have " << num_segments << " segments but has "
            << rowset->num_segments();

    // 6. Add the rowset to the tablet
    ASSERT_TRUE(_tablet->add_rowset(rowset).ok());

    // 7. Prepare indexes for building
    TOlapTableIndex index1;
    index1.index_id = 1;
    index1.columns.emplace_back("k1");
    index1.index_name = "k1_index";
    index1.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index1);

    TOlapTableIndex index2;
    index2.index_id = 2;
    index2.columns.emplace_back("k2");
    index2.index_name = "k2_index";
    index2.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index2);

    // 8. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 9. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 2);

    // 10. Build indexes
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 11. Check paths and files
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15677);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14677);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // 12. Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            old_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            old_dat_file_count++;
        }
    }
    EXPECT_EQ(old_idx_file_count, 0) << "Old directory should contain exactly 0 .idx files";
    EXPECT_EQ(old_dat_file_count, num_segments)
            << "Old directory should contain exactly " << num_segments << " .dat files";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    EXPECT_EQ(new_idx_file_count, num_segments)
            << "New directory should contain exactly " << num_segments << " .idx files";
    EXPECT_EQ(new_dat_file_count, num_segments)
            << "New directory should contain exactly " << num_segments << " .dat files";
}

TEST_F(IndexBuilderTest, NonExistentColumnIndexTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14678);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15678;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15678);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 3. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 4. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 5. Prepare indexes for building - including one for a non-existent column
    _alter_indexes.clear();

    // Index for non-existent column "k3"
    TOlapTableIndex index2;
    index2.index_id = 2;
    index2.columns.emplace_back("k3"); // This column doesn't exist in the schema
    index2.index_name = "k3_index";
    index2.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index2);

    // 6. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 7. Initialize and verify
    auto status = builder.init();
    // The init should succeed, as we'll skip non-existent columns later
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 8. Build indexes - should only build for existing columns
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 9. Check paths and files
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15678);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14678);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // 10. Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            old_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            old_dat_file_count++;
        }
    }
    EXPECT_EQ(old_idx_file_count, 0) << "Old directory should contain exactly 0 .idx files";
    EXPECT_EQ(old_dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    // Should only have index for k1, not for non-existent k3
    EXPECT_EQ(new_idx_file_count, 0)
            << "New directory should contain exactly 0 .idx file for the existing column";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";

    // 11. Verify logs in the output to confirm k3 index was skipped
    // This would require examining the log output which isn't easily done in unit tests,
    // but the file count verification above should be sufficient to confirm behavior
}

TEST_F(IndexBuilderTest, RenameColumnIndexTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14679);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());
    auto schema = std::make_shared<TabletSchema>();

    schema->_keys_type = KeysType::UNIQUE_KEYS;
    schema->_inverted_index_storage_format = InvertedIndexStorageFormatPB::V2;

    // Create the first key column
    TabletColumn column_1;
    column_1.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    column_1.set_unique_id(1);
    column_1.set_name("k1");
    column_1.set_is_key(true);
    column_1.set_index_length(4);
    schema->append_column(column_1);

    // Create the second key column
    TabletColumn column_2;
    column_2.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    // not sequential unique_id
    column_2.set_unique_id(3);
    column_2.set_name("k2");
    column_2.set_is_key(false);
    schema->append_column(column_2);

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. First add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    schema->append_index(std::move(initial_index));

    // 3. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15679;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15679);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 4. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 5. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 6. Prepare indexes for building - valid k2 and non-existent k3
    _alter_indexes.clear();

    // Index for rename column "k2" to "k3"
    TOlapTableIndex index2;
    index2.index_id = 3;
    index2.columns.emplace_back("k3"); // This column doesn't exist in the schema
    index2.index_name = "k3_index";
    index2.index_type = TIndexType::INVERTED;
    index2.column_unique_ids.push_back(3);
    index2.__isset.column_unique_ids = true;
    _alter_indexes.push_back(index2);

    // 7. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 8. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1); // Only k1 is considered for building

    // 9. Build indexes - should only build for existing columns
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 10. Check paths and files
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15679);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14679);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // 11. Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            old_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            old_dat_file_count++;
        }
    }
    EXPECT_EQ(old_idx_file_count, 1)
            << "Old directory should contain exactly 1 .idx file for the original k1 index";
    EXPECT_EQ(old_dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    // Should have 2 index files: original k1 index and new k2 index (k3 should be skipped)
    EXPECT_EQ(new_idx_file_count, 1)
            << "New directory should contain exactly 1 .idx files (for k1 and k2, not k3)";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";

    // 12. Verify the tablet schema - would need to examine tablet_schema here
    // k1 and k2 indexes should exist, k3 index should not
    // Note: In production code, additional verification of schema would be done here
}
TEST_F(IndexBuilderTest, AddNonExistentColumnIndexWhenOneExistsTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14679);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. First add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    _tablet_schema->append_index(std::move(initial_index));

    // 3. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15679;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15679);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 4. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 5. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 6. Prepare indexes for building - valid k2 and non-existent k3
    _alter_indexes.clear();

    // Index for non-existent column "k3"
    TOlapTableIndex index2;
    index2.index_id = 3;
    index2.columns.emplace_back("k3"); // This column doesn't exist in the schema
    index2.index_name = "k3_index";
    index2.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index2);

    // 7. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 8. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1); // Only k1 is considered for building

    // 9. Build indexes - should only build for existing columns
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 10. Check paths and files
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15679);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14679);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // 11. Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            old_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            old_dat_file_count++;
        }
    }
    EXPECT_EQ(old_idx_file_count, 1)
            << "Old directory should contain exactly 1 .idx file for the original k1 index";
    EXPECT_EQ(old_dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    // Should have 2 index files: original k1 index and new k2 index (k3 should be skipped)
    EXPECT_EQ(new_idx_file_count, 1)
            << "New directory should contain exactly 1 .idx files (for k1 and k2, not k3)";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";

    // 12. Verify the tablet schema - would need to examine tablet_schema here
    // k1 and k2 indexes should exist, k3 index should not
    // Note: In production code, additional verification of schema would be done here
}

TEST_F(IndexBuilderTest, AddNonExistentColumnIndexWhenOneExistsTestV1) {
    // 1. Create new schema using V1 format
    auto v1_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(v1_schema, KeysType::DUP_KEYS);

    // 2. Modify to V1 format
    v1_schema->_inverted_index_storage_format = InvertedIndexStorageFormatPB::V1;

    // 3. First add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    v1_schema->append_index(std::move(initial_index));

    // 4. Update schema in tablet
    TabletMetaPB tablet_meta_pb;
    _tablet_meta->to_meta_pb(&tablet_meta_pb, false);

    TabletSchemaPB v1_schema_pb;
    v1_schema->to_schema_pb(&v1_schema_pb);
    tablet_meta_pb.mutable_schema()->CopyFrom(v1_schema_pb);

    _tablet_meta->init_from_pb(tablet_meta_pb);

    // 5. Reinitialize tablet to use new schema
    _tablet = std::make_shared<Tablet>(*_engine_ref, _tablet_meta, _data_dir.get());
    ASSERT_TRUE(_tablet->init().ok());
    auto tablet_path = _absolute_dir + "/" + std::to_string(14680);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 6. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 7. Create rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15680;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15680);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = v1_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 8. Create rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 9. Write data to rowset
    {
        Block block = v1_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add block to rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add rowset to tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 10. Prepare indexes for building - valid k2 and non-existent k3
    _alter_indexes.clear();

    // Index for non-existent column "k3"
    TOlapTableIndex index2;
    index2.index_id = 3;
    index2.columns.emplace_back("k3"); // This column doesn't exist in the schema
    index2.index_name = "k3_index";
    index2.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index2);

    // Add column information for the non-existent column
    _columns.clear(); // Clear previous column info
    TColumn non_existent_column;
    non_existent_column.column_name = "k3";
    non_existent_column.column_type.type = TPrimitiveType::INT;
    _columns.push_back(non_existent_column);

    // 11. Create IndexBuilder
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 12. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);
    // 13. Build indexes - should only build for existing columns
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 14. Check paths and files
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15680);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14680);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // 15. Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : old_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            old_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            old_dat_file_count++;
        }
    }
    EXPECT_EQ(old_idx_file_count, 1)
            << "Old directory should contain exactly 1 .idx file for the original k1 index";
    EXPECT_EQ(old_dat_file_count, 1) << "Old directory should contain exactly 1 .dat file";

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
        if (filename.find(".dat") != std::string::npos) {
            new_dat_file_count++;
        }
    }
    // Should have 2 index files: original k1 index and new k2 index (k3 should be skipped)
    EXPECT_EQ(new_idx_file_count, 1)
            << "New directory should contain exactly 1 .idx files (for k1 and k2, not k3)";
    EXPECT_EQ(new_dat_file_count, 1) << "New directory should contain exactly 1 .dat file";

    // 16. Confirm storage format is still V1
    EXPECT_EQ(v1_schema->_inverted_index_storage_format, InvertedIndexStorageFormatPB::V1);
}

TEST_F(IndexBuilderTest, NonNullIndexDataTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14681);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15681;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15681);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 3. Create a rowset writer with non-null values
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 4. Write non-null data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns with no null values
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 5. Prepare indexes for building - only use non-nullable fields
    TOlapTableIndex index1;
    index1.index_id = 1;
    index1.columns.emplace_back("k1");
    index1.index_name = "k1_index";
    index1.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index1);

    // 6. Force columns to be treated as non-null by modifying schema
    TabletSchemaSPtr non_null_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(non_null_schema, KeysType::DUP_KEYS);
    // Set the second column to be non-nullable explicitly
    TabletColumn& k2_column = non_null_schema->mutable_column(1);
    k2_column.set_is_nullable(false);

    // 7. Create IndexBuilder with the modified schema
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, false);

    // 8. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);

    // 9. Build index - should take _add_column without a null map
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 10. Verify results
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15681);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14681);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);

    // 11. Check files in old and new directories
    std::vector<io::FileInfo> old_files;
    bool old_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(old_tablet_path, true, &old_files, &old_dir_exists)
                        .ok());
    EXPECT_TRUE(old_dir_exists);

    std::vector<io::FileInfo> new_files;
    bool new_dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()
                        ->list(new_tablet_path, true, &new_files, &new_dir_exists)
                        .ok());
    EXPECT_TRUE(new_dir_exists);
    int new_idx_file_count = 0;
    for (const auto& file : new_files) {
        std::string filename = file.file_name;
        if (filename.find(".idx") != std::string::npos) {
            new_idx_file_count++;
        }
    }
    EXPECT_EQ(new_idx_file_count, 1) << "Should have created 1 index file";
}

TEST_F(IndexBuilderTest, NonExistentColumnUniqueIdTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14682);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15682;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = _absolute_dir + "/" + std::to_string(15682);
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 3. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 4. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 5. First add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    _tablet_schema->append_index(std::move(initial_index));

    // 6. Prepare indexes for building - specifying column by unique_id that doesn't exist
    _alter_indexes.clear();

    // Use drop operation to test column_unique_ids path
    TOlapTableIndex drop_index;
    drop_index.index_id = 1;
    drop_index.columns.emplace_back("non_existent_column");
    drop_index.column_unique_ids.push_back(999); // This unique ID doesn't exist
    _alter_indexes.push_back(drop_index);

    // 7. Create IndexBuilder with drop operation
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, true);

    // 8. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);

    // 9. Execute drop operation - should handle non-existent column gracefully
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 10. Verify paths exists - operations should complete without errors
    auto old_tablet_path = _absolute_dir + "/" + std::to_string(15682);
    auto new_tablet_path = _absolute_dir + "/" + std::to_string(14682);
    bool old_exists = false;
    bool new_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(old_tablet_path, &old_exists).ok());
    EXPECT_TRUE(old_exists);
    EXPECT_TRUE(io::global_local_filesystem()->exists(new_tablet_path, &new_exists).ok());
    EXPECT_TRUE(new_exists);
}

TEST_F(IndexBuilderTest, DropIndexV1FormatTest) {
    // 1. Create new schema using V1 format
    auto v1_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(v1_schema, KeysType::DUP_KEYS);

    // 2. Modify to V1 format
    v1_schema->_inverted_index_storage_format = InvertedIndexStorageFormatPB::V1;

    // 3. Add an initial index to the schema (for k1 column)
    TabletIndex initial_index;
    initial_index._index_id = 1;
    initial_index._index_name = "k1_index";
    initial_index._index_type = IndexType::INVERTED;
    initial_index._col_unique_ids.push_back(1); // unique_id for k1
    v1_schema->append_index(std::move(initial_index));

    // 4. Update schema in tablet
    TabletMetaPB tablet_meta_pb;
    _tablet_meta->to_meta_pb(&tablet_meta_pb, false);

    TabletSchemaPB v1_schema_pb;
    v1_schema->to_schema_pb(&v1_schema_pb);
    tablet_meta_pb.mutable_schema()->CopyFrom(v1_schema_pb);

    _tablet_meta->init_from_pb(tablet_meta_pb);

    // 5. Reinitialize tablet to use new schema
    _tablet = std::make_shared<Tablet>(*_engine_ref, _tablet_meta, _data_dir.get());
    ASSERT_TRUE(_tablet->init().ok());
    auto tablet_path = _absolute_dir + "/" + std::to_string(15683);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 6. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 7. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15683;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = v1_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 8. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 9. Write data to the rowset
    {
        Block block = v1_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 10. Prepare to drop the k1 index
    _alter_indexes.clear();
    TOlapTableIndex drop_index;
    drop_index.index_id = 1;
    drop_index.columns.emplace_back("k1");
    drop_index.index_name = "k1_index";
    drop_index.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(drop_index);

    // 11. Create IndexBuilder with drop operation
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, true);

    // 12. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);

    // 13. Execute drop operation
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 14. Verify paths exists
    bool exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet_path, &exists).ok());
    EXPECT_TRUE(exists);

    // 15. Verify the index has been removed
    std::vector<io::FileInfo> files;
    bool dir_exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->list(tablet_path, true, &files, &dir_exists).ok());
    EXPECT_TRUE(dir_exists);

    // Verify no index files in the new directory
    ASSERT_EQ(builder._output_rowsets.size(), 1);
    const std::string source_rowset_id = rowset->rowset_id().to_string();
    const std::string new_rowset_id = builder._output_rowsets[0]->rowset_id().to_string();
    int new_idx_file_count = 0;
    int new_dat_file_count = 0;
    int old_idx_file_count = 0;
    int old_dat_file_count = 0;
    for (const auto& file : files) {
        const std::string& filename = file.file_name;
        if (filename == source_rowset_id + "_0_1.idx") {
            old_idx_file_count++;
        }
        if (filename == source_rowset_id + "_0.dat") {
            old_dat_file_count++;
        }
        if (filename == new_rowset_id + "_0_1.idx") {
            new_idx_file_count++;
        }
        if (filename == new_rowset_id + "_0.dat") {
            new_dat_file_count++;
        }
    }
    // The index should have been removed
    EXPECT_EQ(old_idx_file_count, 1) << "Tablet path should have 1 .idx file before drop";
    EXPECT_EQ(old_dat_file_count, 1) << "Tablet path should have 1 .dat file before drop";
    EXPECT_EQ(new_idx_file_count, 0) << "Tablet path should have no .idx file after drop";
    EXPECT_EQ(new_dat_file_count, 1) << "Tablet path should have 1 .dat file after drop";
}

TEST_F(IndexBuilderTest, ResourceCleanupTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(15684);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15684;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 3. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 4. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 5. Prepare indexes for building
    TOlapTableIndex index1;
    index1.index_id = 1;
    index1.columns.emplace_back("k1");
    index1.index_name = "k1_index";
    index1.index_type = TIndexType::INVERTED;
    _alter_indexes.push_back(index1);

    // Create a custom IndexBuilder with a spy function to test resource cleanup
    class TestIndexBuilder : public IndexBuilder {
    public:
        TestIndexBuilder(StorageEngine& engine, TabletSharedPtr tablet,
                         const std::vector<TColumn>& columns,
                         const std::vector<doris::TOlapTableIndex>& alter_inverted_indexes,
                         bool is_drop_op)
                : IndexBuilder(engine, tablet, columns, alter_inverted_indexes, is_drop_op) {}

        ~TestIndexBuilder() override = default;
        // Override update_inverted_index_info to inject failure
        Status update_inverted_index_info() override {
            RETURN_IF_ERROR(IndexBuilder::update_inverted_index_info());
            // Create a fake error to trigger cleanup
            return Status::Error<ErrorCode::INTERNAL_ERROR>("Simulated error for testing cleanup");
        }
    };

    // 6. Create our test builder
    TestIndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                             _alter_indexes, false);

    // 7. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);

    // 8. Build index - should fail with our simulated error
    status = builder.do_build_inverted_index();
    EXPECT_FALSE(status.ok()) << "Expected failure, but got success";
    EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << "Expected internal error";
    EXPECT_EQ(status.to_string(), "[INTERNAL_ERROR]Simulated error for testing cleanup")
            << "Error message doesn't match expected";

    // Verify the paths haven't been modified since the operation failed
    bool exists = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet_path, &exists).ok());
    EXPECT_TRUE(exists);

    ASSERT_EQ(builder._output_rowsets.size(), 1);
    EXPECT_TRUE(
            _engine_ref->check_rowset_id_in_unused_rowsets(builder._output_rowsets[0]->rowset_id()))
            << "Rowset id should be in unused rowsets";
}

TEST_F(IndexBuilderTest, ArrayTypeIndexTest) {
    // 1. Prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14685);
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 2. Create tablet schema with array type
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn column_1(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                          FieldType::OLAP_FIELD_TYPE_INT, true);
    column_1.set_unique_id(1);
    column_1.set_is_key(true);
    column_1.set_name("k1");
    column_1.set_index_length(4);
    tablet_schema->append_column(column_1);

    // Array type column
    TabletColumn column_2;
    column_2.set_unique_id(2);
    column_2.set_is_key(false);
    column_2.set_name("array_col");
    column_2.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    column_2.set_is_nullable(false);
    // Add a primitive type for array items
    TabletColumn array_item_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                   FieldType::OLAP_FIELD_TYPE_VARCHAR, true);
    array_item_column.set_is_key(false);
    array_item_column.set_length(64);
    column_2.add_sub_column(array_item_column);
    tablet_schema->append_column(column_2);

    // 3. Create tablet
    auto tablet_meta = create_tablet_meta();
    auto tablet = std::make_shared<Tablet>(*_engine_ref, tablet_meta, _data_dir.get());
    tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(tablet->init().ok());

    // 4. Add inverted index for array column
    _columns.clear();
    TColumn tc1;
    tc1.column_name = "array_col";
    _columns.push_back(tc1);

    _alter_indexes.clear();
    TOlapTableIndex tt_index;
    tt_index.index_id = 1;
    tt_index.index_name = "array_index";
    tt_index.columns.emplace_back("array_col");
    tt_index.column_unique_ids.push_back(2);
    tt_index.index_type = TIndexType::type::INVERTED;
    _alter_indexes.push_back(tt_index);

    // 5. Create a rowset writer
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 14685;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 6. Create rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 7. Create data block and write data
    {
        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Prepare columns for k1 and array_col
        for (int i = 0; i < 1000; i++) {
            // k1 column (int)
            int32_t k1 = i;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // array_col column
            // Create array data with 1-5 elements
            int array_size = i % 5 + 1;

            // For array type, we need to create a complex nested column structure
            auto& array_col = static_cast<ColumnArray&>(*columns[1]);
            Array arr;
            // Add string elements to the array
            for (int j = 0; j < array_size; j++) {
                std::string val = "item_" + std::to_string(i) + "_" + std::to_string(j);
                arr.push_back(Field::create_field<TYPE_STRING>(val));
            }
            array_col.insert(Field::create_field<TYPE_ARRAY>(arr));
        }

        block.set_columns(std::move(columns));

        // Add block to rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();
    }

    // 8. Build rowset
    RowsetSharedPtr rowset;
    ASSERT_TRUE(rowset_writer->build(rowset).ok());
    ASSERT_TRUE(rowset != nullptr);
    ASSERT_TRUE(tablet->add_rowset(rowset).ok());

    // 9. Initialize and build inverted index
    IndexBuilder builder(*_engine_ref, tablet, _columns, _alter_indexes, false);
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();

    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 10. Verify that the index has been created
    ASSERT_EQ(builder._output_rowsets.size(), 1);
    std::string segment_path = local_segment_path(
            tablet->tablet_path(), builder._output_rowsets[0]->rowset_id().to_string(), 0);

    if (tablet_schema->get_inverted_index_storage_format() == InvertedIndexStorageFormatPB::V1) {
        // V1 format
        auto index_path = InvertedIndexDescriptor::get_index_file_path_v1(
                InvertedIndexDescriptor::get_index_file_path_prefix(segment_path), 1, "");
        bool exists = false;
        EXPECT_TRUE(io::global_local_filesystem()->exists(index_path, &exists).ok());
        EXPECT_TRUE(exists) << "Index file not found: " << index_path;
    } else {
        // V2+ format
        auto index_path = InvertedIndexDescriptor::get_index_file_path_v2(
                InvertedIndexDescriptor::get_index_file_path_prefix(segment_path));
        bool exists = false;
        EXPECT_TRUE(io::global_local_filesystem()->exists(index_path, &exists).ok());
        EXPECT_TRUE(exists) << "Index file not found: " << index_path;
    }
}

// The values an index writer is fed, std::nullopt for a NULL row or item.
class RecordingIndexColumnWriter final : public segment_v2::IndexColumnWriter {
public:
    Status init() override { return Status::OK(); }
    explicit RecordingIndexColumnWriter(FieldType type = FieldType::OLAP_FIELD_TYPE_CHAR)
            : _type(type) {}
    Status add_values(const uint8_t* data, size_t n) override {
        last_values = data;
        max_batch_size = std::max(max_batch_size, n);
        for (size_t i = 0; i < n; ++i) {
            if (field_is_slice_type(_type)) {
                values.emplace_back(reinterpret_cast<const Slice*>(data)[i].to_string());
            } else {
                const size_t width = field_type_size(_type);
                values.emplace_back(
                        std::string(reinterpret_cast<const char*>(data) + i * width, width));
            }
        }
        return Status::OK();
    }
    Status add_array_values(size_t field_size, const uint8_t* data, const uint8_t* null_map,
                            const uint64_t* offsets_ptr, size_t num_rows) override {
        const auto* offsets = offsets_ptr;
        const auto* cells = reinterpret_cast<const char*>(data);
        EXPECT_NE(data, nullptr);
        last_values = data;
        array_batch_rows.push_back(num_rows);
        array_nulls.resize(array_nulls.size() + num_rows, 0);
        for (size_t i = 0; i < num_rows; ++i) {
            array_sizes.push_back(offsets[i + 1] - offsets[i]);
        }
        max_batch_size = std::max<size_t>(max_batch_size, offsets[num_rows] - offsets[0]);
        for (uint64_t j = 0; j < offsets[num_rows] - offsets[0]; ++j) {
            if (null_map != nullptr && null_map[j] != 0) {
                values.emplace_back(std::nullopt);
            } else {
                if (field_is_slice_type(_type)) {
                    values.emplace_back(reinterpret_cast<const Slice*>(data)[j].to_string());
                } else {
                    values.emplace_back(std::string(cells + j * field_size, field_size));
                }
            }
        }
        return Status::OK();
    }
    Status add_nulls(uint32_t count) override {
        values.insert(values.end(), count, std::nullopt);
        return Status::OK();
    }
    Status add_array_nulls(const uint8_t* null_map, size_t num_rows) override {
        std::copy(null_map, null_map + num_rows, array_nulls.end() - num_rows);
        return Status::OK();
    }
    Status finish() override { return Status::OK(); }
    int64_t size() const override { return 0; }
    void close_on_error() override {}

    std::vector<std::optional<std::string>> values;
    size_t max_batch_size = 0;
    const uint8_t* last_values = nullptr;
    std::vector<size_t> array_batch_rows;
    std::vector<size_t> array_sizes;
    std::vector<uint8_t> array_nulls;

private:
    FieldType _type;
};

TEST(ArrayIndexInputTest, FeedsWholeRowsAsOneBatch) {
    constexpr size_t first_item = 3;
    const std::vector<uint64_t> row_offsets {500, 501, 501, 1101, 2601, 2601, 2603};
    const std::vector<uint8_t> outer_nulls {0, 1, 0, 0, 1, 0};
    auto offsets = ColumnOffset64::create();
    offsets->get_data().assign(row_offsets.begin(), row_offsets.end());
    auto dates = ColumnDate::create();
    auto nulls = ColumnUInt8::create();
    std::vector<std::optional<std::string>> expected;
    const size_t n = row_offsets.back() - row_offsets.front();
    for (size_t i = 0; i < first_item + n; ++i) {
        const VecDateTimeValue value(false, TIME_DATE, 0, 0, 0, 2024, 1,
                                     static_cast<uint8_t>(i % 28 + 1));
        dates->insert_value(value);
        const bool is_null = i == 0 || i == first_item + 605;
        nulls->insert_value(is_null);
        if (i < first_item) {
            continue;
        }
        if (is_null) {
            expected.emplace_back(std::nullopt);
        } else {
            const auto stored = StorageLayout<FieldType::OLAP_FIELD_TYPE_DATE>::to_storage(value);
            expected.emplace_back(
                    std::string(reinterpret_cast<const char*>(&stored), sizeof(stored)));
        }
    }
    auto items = ColumnNullable::create(std::move(dates), std::move(nulls));
    StorageBuffers buffer;
    RecordingIndexColumnWriter writer(FieldType::OLAP_FIELD_TYPE_DATE);
    ASSERT_TRUE(segment_v2::feed_array_index(&writer, FieldType::OLAP_FIELD_TYPE_DATE, *items,
                                             first_item, *offsets, outer_nulls.data(), buffer)
                        .ok());
    EXPECT_EQ(writer.values, expected);
    EXPECT_EQ(writer.array_batch_rows, (std::vector<size_t> {6}));
    EXPECT_EQ(writer.array_sizes, (std::vector<size_t> {1, 0, 600, 1500, 0, 2}));
    EXPECT_EQ(writer.array_nulls, outer_nulls);
    EXPECT_EQ(writer.max_batch_size, n);
    EXPECT_EQ(buffer.bytes.size(), n * sizeof(uint24_t));
}

TEST(ArrayIndexInputTest, EmptyRowsStillAdvanceDocumentsAndNullPositions) {
    constexpr size_t rows = 2051;
    auto items = ColumnInt32::create();
    auto offsets = ColumnOffset64::create(rows + 1, 900);
    std::vector<uint8_t> nulls(rows, 0);
    nulls[1024] = nulls[rows - 1] = 1;
    StorageBuffers buffer;
    RecordingIndexColumnWriter writer(FieldType::OLAP_FIELD_TYPE_INT);
    ASSERT_TRUE(segment_v2::feed_array_index(&writer, FieldType::OLAP_FIELD_TYPE_INT, *items, 0,
                                             *offsets, nulls.data(), buffer)
                        .ok());
    EXPECT_TRUE(writer.values.empty());
    EXPECT_EQ(writer.array_batch_rows, (std::vector<size_t> {rows}));
    EXPECT_EQ(writer.array_sizes, std::vector<size_t>(rows, 0));
    EXPECT_EQ(writer.array_nulls, nulls);
    // No element is read, but the SNII BKD writer requires a non-null value pointer.
    EXPECT_NE(writer.last_values, nullptr);
}

TEST(ArrayIndexInputTest, BorrowsUnchangedFixedWidthItems) {
    auto items = ColumnInt32::create();
    for (int32_t value : {1, 2, 10, 20, 30}) {
        items->insert_value(value);
    }
    auto offsets = ColumnOffset64::create();
    for (uint64_t value : {100, 102, 103}) {
        offsets->insert_value(value);
    }
    StorageBuffers buffer;
    RecordingIndexColumnWriter writer(FieldType::OLAP_FIELD_TYPE_INT);
    ASSERT_TRUE(segment_v2::feed_array_index(&writer, FieldType::OLAP_FIELD_TYPE_INT, *items, 2,
                                             *offsets, nullptr, buffer)
                        .ok());
    EXPECT_EQ(writer.last_values, reinterpret_cast<const uint8_t*>(items->get_data().data() + 2));
    EXPECT_TRUE(buffer.bytes.empty());
    EXPECT_EQ(writer.array_sizes, (std::vector<size_t> {2, 1}));
}

// BUILD INDEX reads CHAR back without its padding, so it pads the rows for a CLucene index, and
// the items of an ARRAY<CHAR> for every index, to their length, as a load does. The value under a
// NULL is longer than the CHAR, as load lets it be, and is not read.
TEST_F(IndexBuilderTest, BuildIndexFeedsCharPaddedToItsLength) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    TabletColumn char_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                             FieldType::OLAP_FIELD_TYPE_CHAR, true);
    char_column.set_unique_id(1);
    char_column.set_name("c_char");
    char_column.set_length(4);
    tablet_schema->append_column(char_column);
    TabletColumn array_column;
    array_column.set_unique_id(2);
    array_column.set_name("c_array_char");
    array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    array_column.set_is_nullable(false);
    TabletColumn item_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                             FieldType::OLAP_FIELD_TYPE_CHAR, true);
    item_column.set_length(4);
    array_column.add_sub_column(item_column);
    tablet_schema->append_column(array_column);

    std::vector<TOlapTableIndex> indexes(2);
    for (int32_t i = 0; i < 2; ++i) {
        indexes[i].index_id = i + 1;
        indexes[i].index_name = fmt::format("index_{}", i + 1);
        indexes[i].columns = {tablet_schema->column(i).name()};
        indexes[i].column_unique_ids = {i + 1};
        indexes[i].index_type = TIndexType::type::INVERTED;
    }
    IndexBuilder builder(*_engine_ref, nullptr, {}, indexes, false);
    auto chars = std::make_unique<RecordingIndexColumnWriter>();
    auto items = std::make_unique<RecordingIndexColumnWriter>();
    const auto& char_values = chars->values;
    const auto& item_values = items->values;
    builder._index_column_writers.emplace(std::make_pair(0, 1), std::move(chars));
    builder._index_column_writers.emplace(std::make_pair(0, 2), std::move(items));

    Block block = tablet_schema->create_storage_block();
    auto columns = std::move(block).mutate_columns();
    auto& nullable_chars = assert_cast<ColumnNullable&>(*columns[0]);
    for (const auto& [value, is_null] : std::vector<std::pair<std::string, uint8_t>> {
                 {"ab", 0}, {"longer than four", 1}, {"cd", 0}}) {
        nullable_chars.get_nested_column().insert_data(value.data(), value.size());
        nullable_chars.get_null_map_data().push_back(is_null);
    }
    for (const auto& row : std::vector<std::vector<std::optional<std::string>>> {
                 {"x"}, {"ab", std::nullopt}, {"abcd"}}) {
        Array array;
        for (const auto& item : row) {
            array.push_back(item ? Field::create_field<TYPE_STRING>(*item) : Field());
        }
        columns[1]->insert(Field::create_field<TYPE_ARRAY>(array));
    }
    block.set_columns(std::move(columns));

    const Status st = builder._write_inverted_index_data(ReadSchema(tablet_schema->columns()),
                                                         {{0, 1}, {0, 2}}, &block);
    ASSERT_TRUE(st.ok()) << st;
    using Values = std::vector<std::optional<std::string>>;
    EXPECT_EQ(char_values,
              (Values {std::string("ab\0\0", 4), std::nullopt, std::string("cd\0\0", 4)}));
    EXPECT_EQ(item_values,
              (Values {std::string("x\0\0\0", 4), std::string("ab\0\0", 4), std::nullopt, "abcd"}));
}

TEST_F(IndexBuilderTest, BuildIndexKeepsNullRowsAcrossRuns) {
    constexpr size_t rows = 3077;
    TabletColumn field(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                       FieldType::OLAP_FIELD_TYPE_DATE, true);
    field.set_name("c_date");
    auto dates = ColumnDate::create();
    std::vector<uint8_t> null_map(rows, 0);
    null_map[0] = null_map[2050] = null_map[rows - 1] = 1;
    std::vector<std::optional<std::string>> expected;
    for (size_t i = 0; i < rows; ++i) {
        const VecDateTimeValue value(false, TIME_DATE, 0, 0, 0, 2024, 1,
                                     static_cast<uint8_t>(i % 28 + 1));
        dates->insert_value(value);
        if (null_map[i]) {
            expected.emplace_back(std::nullopt);
        } else {
            const auto stored = StorageLayout<FieldType::OLAP_FIELD_TYPE_DATE>::to_storage(value);
            expected.emplace_back(
                    std::string(reinterpret_cast<const char*>(&stored), sizeof(stored)));
        }
    }
    IndexBuilder builder(*_engine_ref, nullptr, {}, {}, false);
    auto recorder = std::make_unique<RecordingIndexColumnWriter>(field.type());
    const auto* recorded = recorder.get();
    builder._index_column_writers.emplace(std::make_pair(0, 1), std::move(recorder));
    ASSERT_TRUE(builder._add_column({0, 1}, field, *dates, null_map.data(), rows, /*pad_char=*/true)
                        .ok());
    EXPECT_EQ(recorded->values, expected);
    // The longest run of non-NULL rows is converted at once.
    EXPECT_EQ(recorded->max_batch_size, 2049);
    EXPECT_LE(builder._buffers.bytes.size(), 2049 * sizeof(uint24_t));
}

TEST_F(IndexBuilderTest, BuildIndexReusesStringDescriptorsAcrossNullRuns) {
    constexpr size_t rows = 3077;
    TabletColumn field(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                       FieldType::OLAP_FIELD_TYPE_VARCHAR, true);
    field.set_name("c_string");
    auto strings = ColumnString::create();
    std::vector<uint8_t> null_map(rows);
    std::vector<std::optional<std::string>> expected;
    for (size_t row = 0; row < rows; ++row) {
        const auto value = std::to_string(row);
        strings->insert_data(value.data(), value.size());
        null_map[row] = row % 2 == 0;
        expected.emplace_back(null_map[row] ? std::nullopt : std::optional(value));
    }
    IndexBuilder builder(*_engine_ref, nullptr, {}, {}, false);
    auto recorder = std::make_unique<RecordingIndexColumnWriter>(field.type());
    auto* recorded = recorder.get();
    builder._index_column_writers.emplace(std::make_pair(0, 1), std::move(recorder));
    ASSERT_TRUE(
            builder._add_column({0, 1}, field, *strings, null_map.data(), rows, /*pad_char=*/true)
                    .ok());
    EXPECT_EQ(recorded->values, expected);
    const auto* descriptors = builder._buffers.cells.data();
    const auto allocated = builder._buffers.cells.allocated_bytes();
    recorded->values.clear();
    ASSERT_TRUE(
            builder._add_column({0, 1}, field, *strings, null_map.data(), rows, /*pad_char=*/true)
                    .ok());
    EXPECT_EQ(recorded->values, expected);
    EXPECT_EQ(builder._buffers.cells.data(), descriptors);
    EXPECT_EQ(builder._buffers.cells.allocated_bytes(), allocated);
}

TEST_F(IndexBuilderTest, FloatingPointBuildIndexBorrowsCleanRunsAndPreservesSource) {
    auto check = [&]<FieldType FT>() {
        using Value = typename StorageTypeTraits<FT>::StorageType;
        using UInt = std::conditional_t<sizeof(Value) == sizeof(uint32_t), uint32_t, uint64_t>;
        using Column =
                typename PrimitiveTypeTraits<storage_field_type_to_primitive_type(FT)>::ColumnType;
        constexpr size_t rows = 2051;
        const Value nan = std::numeric_limits<Value>::quiet_NaN();
        auto values = Column::create();
        for (size_t i = 0; i < rows; ++i) {
            values->insert_value(i == 0 || i == rows - 1 ? nan
                                                         : static_cast<Value>(i) * Value(0.5));
        }
        std::vector<uint8_t> nulls(rows, 0);
        nulls.front() = nulls.back() = 1;
        TabletColumn field(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, FT, true);
        field.set_name("c_float");
        IndexBuilder builder(*_engine_ref, nullptr, {}, {}, false);
        auto recorder = std::make_unique<RecordingIndexColumnWriter>(FT);
        const auto* recorded = recorder.get();
        builder._index_column_writers.emplace(std::make_pair(0, 1), std::move(recorder));

        ASSERT_TRUE(
                builder._add_column({0, 1}, field, *values, nulls.data(), rows, /*pad_char=*/true)
                        .ok());
        // The run of rows [1, rows - 1) has no NaN and is borrowed from the source.
        EXPECT_EQ(builder._buffers.bytes.allocated_bytes(), 0);
        EXPECT_EQ(recorded->last_values,
                  reinterpret_cast<const uint8_t*>(values->get_data().data() + 1));
        ASSERT_EQ(recorded->values.size(), rows);
        EXPECT_EQ(recorded->values.front(), std::nullopt);
        EXPECT_EQ(recorded->values.back(), std::nullopt);
        for (size_t i = 1; i + 1 < rows; ++i) {
            const Value value = static_cast<Value>(i) * Value(0.5);
            EXPECT_EQ(recorded->values[i],
                      std::string(reinterpret_cast<const char*>(&value), sizeof(value)));
        }

        // A non-NULL NaN requires owned canonical bytes for its whole run; the source
        // keeps its payload.
        const Value payload_nan = -nan;
        values->get_data()[512] = payload_nan;
        ASSERT_TRUE(
                builder._add_column({0, 1}, field, *values, nulls.data(), rows, /*pad_char=*/true)
                        .ok());
        EXPECT_GT(builder._buffers.bytes.allocated_bytes(), 0);
        EXPECT_EQ(recorded->last_values, builder._buffers.bytes.data());
        EXPECT_EQ(recorded->values[rows + 512],
                  std::string(reinterpret_cast<const char*>(&nan), sizeof(nan)));
        EXPECT_EQ(std::bit_cast<UInt>(values->get_data()[512]), std::bit_cast<UInt>(payload_nan));
    };
    check.template operator()<FieldType::OLAP_FIELD_TYPE_FLOAT>();
    check.template operator()<FieldType::OLAP_FIELD_TYPE_DOUBLE>();
}

TEST_F(IndexBuilderTest, UniqueKeysTableIndexTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(14688);
    _tablet->_tablet_path = tablet_path;
    _tablet->_tablet_meta->_schema = _tablet_schema;
    _tablet->_tablet_meta->_schema->_keys_type = KeysType::UNIQUE_KEYS;
    _tablet->_tablet_meta->_enable_unique_key_merge_on_write = true;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int rows_per_segment = 500;

    // 2. Create a rowset writer context with segment size set to trigger multiple segments
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15677;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;
    // Set small segment size to ensure we create multiple segments
    writer_context.max_rows_per_segment = rows_per_segment;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < 1000; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 6. Create test class that overrides methods to simulate unique key table behavior
    class TestIndexBuilder : public IndexBuilder {
    public:
        TestIndexBuilder(StorageEngine& engine, TabletSharedPtr tablet,
                         const std::vector<TColumn>& columns,
                         const std::vector<doris::TOlapTableIndex>& alter_inverted_indexes,
                         bool is_drop_op)
                : IndexBuilder(engine, tablet, columns, alter_inverted_indexes, is_drop_op) {}

        ~TestIndexBuilder() override = default;

        // Override to make sure modify_rowsets with UNIQUE_KEYS path is called
        Status modify_rowsets(const Merger::Statistics* stats = nullptr) override {
            // Call parent method which should use the UNIQUE_KEYS path
            return IndexBuilder::modify_rowsets(stats);
        }
    };

    _alter_indexes.clear();
    TOlapTableIndex tt_index;
    tt_index.index_id = 1;
    tt_index.index_name = "k1_index";
    tt_index.columns.emplace_back("k1");
    tt_index.column_unique_ids.push_back(1);
    tt_index.index_type = TIndexType::type::INVERTED;
    _alter_indexes.push_back(tt_index);
    // 7. Initialize and build inverted index
    TestIndexBuilder builder(*_engine_ref, _tablet, _columns, _alter_indexes, false);
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 8. Execute build index, which should go through UNIQUE_KEYS path in modify_rowsets
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 9. Verify that the index was created successfully
    ASSERT_EQ(builder._output_rowsets.size(), 1);
    std::string segment_path = local_segment_path(
            _tablet->tablet_path(), builder._output_rowsets[0]->rowset_id().to_string(), 0);

    if (_tablet_schema->get_inverted_index_storage_format() == InvertedIndexStorageFormatPB::V1) {
        auto index_path = InvertedIndexDescriptor::get_index_file_path_v1(
                InvertedIndexDescriptor::get_index_file_path_prefix(segment_path), 1, "");
        bool exists = false;
        EXPECT_TRUE(io::global_local_filesystem()->exists(index_path, &exists).ok());
        EXPECT_TRUE(exists) << "Index file not found: " << index_path;
    } else {
        auto index_path = InvertedIndexDescriptor::get_index_file_path_v2(
                InvertedIndexDescriptor::get_index_file_path_prefix(segment_path));
        bool exists = false;
        EXPECT_TRUE(io::global_local_filesystem()->exists(index_path, &exists).ok());
        EXPECT_TRUE(exists) << "Index file not found: " << index_path;
    }
}

TEST_F(IndexBuilderTest, HandleSingleRowsetErrorTest) {
    // 1. Create a test class that overrides handle_single_rowset to simulate error scenarios
    class TestIndexBuilder : public IndexBuilder {
    public:
        TestIndexBuilder(StorageEngine& engine, TabletSharedPtr tablet,
                         const std::vector<TColumn>& columns,
                         const std::vector<doris::TOlapTableIndex>& alter_inverted_indexes,
                         bool is_drop_op, bool simulate_non_local_rowset_error = false)
                : IndexBuilder(engine, tablet, columns, alter_inverted_indexes, is_drop_op),
                  _simulate_non_local_rowset_error(simulate_non_local_rowset_error) {}

        ~TestIndexBuilder() override = default;

        // Override to simulate error conditions
        Status handle_single_rowset(RowsetMetaSharedPtr output_rowset_meta,
                                    std::vector<segment_v2::SegmentSharedPtr>& segments) override {
            if (_simulate_non_local_rowset_error) {
                // Simulate the condition where is_local_rowset is false
                return Status::InternalError("should be local rowset. tablet_id={} rowset_id={}",
                                             123, "test_rowset_id");
            }

            // Call parent method for normal processing
            return IndexBuilder::handle_single_rowset(output_rowset_meta, segments);
        }

    private:
        bool _simulate_non_local_rowset_error;
    };

    // 2. Prepare tablet path
    std::string tablet_path = _absolute_dir + "/" + std::to_string(14687);
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 3. Set up tablet schema and tablet
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, KeysType::DUP_KEYS, 2);

    auto tablet_meta = create_tablet_meta();
    tablet_meta->_schema = tablet_schema;
    auto tablet = std::make_shared<Tablet>(*_engine_ref, tablet_meta, _data_dir.get());
    tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(tablet->init().ok());

    // 4. Create inverted index definition
    _alter_indexes.clear();
    TOlapTableIndex tt_index;
    tt_index.index_id = 1;
    tt_index.index_name = "k1_index";
    tt_index.columns.emplace_back("k1");
    tt_index.column_unique_ids.push_back(1);
    tt_index.index_type = TIndexType::type::INVERTED;
    _alter_indexes.push_back(tt_index);

    // 5. Create a rowset
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 14687;
    writer_context.tablet_path = tablet_path;
    writer_context.tablet_schema_hash = 1111;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.segments_overlap = NONOVERLAPPING;
    writer_context.tablet_schema = tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    auto result = tablet->create_rowset_writer(writer_context, false);
    EXPECT_TRUE(result.has_value()) << result.error();
    auto rowset_writer = std::move(result).value();

    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < 1000; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        RowsetSharedPtr rowset;
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(tablet->add_rowset(rowset).ok());
    }

    // 6. Test error scenario with non-local rowset
    TestIndexBuilder builder(*_engine_ref, tablet, _columns, _alter_indexes, false, true);
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // Execute build_index, which should fail due to simulated error
    status = builder.do_build_inverted_index();
    EXPECT_FALSE(status.ok()) << "Expected failure but got success";
    EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>())
            << "Expected internal error but got: " << status.to_string();
    EXPECT_TRUE(status.to_string().find("should be local rowset") != std::string::npos)
            << "Error message doesn't match expected: " << status.to_string();
}

TEST_F(IndexBuilderTest, UpdateInvertedIndexInfoErrorTest) {
    // 1. Create a test class that overrides update_inverted_index_info to simulate error scenarios
    class TestIndexBuilder : public IndexBuilder {
    public:
        TestIndexBuilder(StorageEngine& engine, TabletSharedPtr tablet,
                         const std::vector<TColumn>& columns,
                         const std::vector<doris::TOlapTableIndex>& alter_inverted_indexes,
                         bool is_drop_op, int error_type = 0)
                : IndexBuilder(engine, tablet, columns, alter_inverted_indexes, is_drop_op),
                  _error_type(error_type) {}

        ~TestIndexBuilder() override = default;

        // Override update_inverted_index_info to inject errors
        Status update_inverted_index_info() override {
            if (_error_type == 1) {
                // Simulate non-local rowset error in update_inverted_index_info
                return Status::InternalError("should be local rowset. tablet_id={} rowset_id={}",
                                             123, "test_rowset_id");
            } else if (_error_type == 2) {
                // Simulate size retrieval error
                return Status::Error<ErrorCode::INIT_FAILED>("debug point: get fs failed");
            }

            // Call parent method for normal processing
            return IndexBuilder::update_inverted_index_info();
        }

    private:
        int _error_type; // 0: no error, 1: non-local rowset error, 2: size retrieval error
    };

    // 2. Prepare tablet path
    std::string tablet_path = _absolute_dir + "/" + std::to_string(14688);
    EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 3. Set up tablet schema and tablet
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, KeysType::DUP_KEYS, 2);

    auto tablet_meta = create_tablet_meta();
    tablet_meta->_schema = tablet_schema;
    auto tablet = std::make_shared<Tablet>(*_engine_ref, tablet_meta, _data_dir.get());
    tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(tablet->init().ok());

    // 4. Create inverted index definition
    _alter_indexes.clear();
    TOlapTableIndex tt_index;
    tt_index.index_id = 1;
    tt_index.index_name = "k1_index";
    tt_index.columns.emplace_back("k1");
    tt_index.column_unique_ids.push_back(1);
    tt_index.index_type = TIndexType::type::INVERTED;
    _alter_indexes.push_back(tt_index);

    // 5. Create a rowset
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 14688;
    writer_context.tablet_path = tablet_path;
    writer_context.tablet_schema_hash = 1111;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.segments_overlap = NONOVERLAPPING;
    writer_context.tablet_schema = tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    auto result = tablet->create_rowset_writer(writer_context, false);
    EXPECT_TRUE(result.has_value()) << result.error();
    auto rowset_writer = std::move(result).value();

    // Write data
    {
        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < 1000; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        RowsetSharedPtr rowset;
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(tablet->add_rowset(rowset).ok());
    }
    // 6. Test error scenarios

    // 6.1 Test non-local rowset error
    {
        TestIndexBuilder builder(*_engine_ref, tablet, _columns, _alter_indexes, false, 1);
        auto status = builder.init();
        EXPECT_TRUE(status.ok()) << status.to_string();

        // Execute build_index, which should fail due to simulated error
        status = builder.do_build_inverted_index();
        EXPECT_FALSE(status.ok()) << "Expected failure but got success";
        EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>())
                << "Expected internal error but got: " << status.to_string();
        EXPECT_TRUE(status.to_string().find("should be local rowset") != std::string::npos)
                << "Error message doesn't match expected: " << status.to_string();
    }

    // 6.2 Test size retrieval error
    {
        TestIndexBuilder builder(*_engine_ref, tablet, _columns, _alter_indexes, false, 2);
        auto status = builder.init();
        EXPECT_TRUE(status.ok()) << status.to_string();

        // Execute build_index, which should fail due to simulated error
        status = builder.do_build_inverted_index();
        EXPECT_FALSE(status.ok()) << "Expected failure but got success";
        EXPECT_TRUE(status.is<ErrorCode::INIT_FAILED>())
                << "Expected INIT_FAILED but got: " << status.to_string();
        EXPECT_TRUE(status.to_string().find("debug point: get fs failed") != std::string::npos)
                << "Error message doesn't match expected: " << status.to_string();
    }
}

// Test case: Drop one index should not affect other indexes on the same column
// This test verifies the bug fix: when dropping one inverted index,
// other indexes on the same column should NOT be deleted
TEST_F(IndexBuilderTest, DropOneIndexNotAffectOtherIndexesOnSameColumnTest) {
    // 0. prepare tablet path
    auto tablet_path = _absolute_dir + "/" + std::to_string(15690);
    _tablet->_tablet_path = tablet_path;
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(tablet_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet_path).ok());

    // 1. Prepare data for writing
    RowsetSharedPtr rowset;
    const int num_rows = 1000;

    // 2. Add two different inverted indexes on the same column (k1)
    // First index with index_id = 1
    TabletIndex index1;
    index1._index_id = 1;
    index1._index_name = "k1_index_1";
    index1._index_type = IndexType::INVERTED;
    index1._col_unique_ids.push_back(1); // unique_id for k1
    _tablet_schema->append_index(TabletIndex(index1));

    // Second index with index_id = 2 (different analyzer/properties)
    TabletIndex index2;
    index2._index_id = 2;
    index2._index_name = "k1_index_2";
    index2._index_type = IndexType::INVERTED;
    index2._col_unique_ids.push_back(1); // same column: k1
    _tablet_schema->append_index(TabletIndex(index2));

    // 3. Create a rowset writer context
    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = 15690;
    writer_context.tablet_schema_hash = 567997577;
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = _tablet_schema;
    writer_context.version.first = 10;
    writer_context.version.second = 10;

    ASSERT_TRUE(io::global_local_filesystem()->create_directory(writer_context.tablet_path).ok());

    // 4. Create a rowset writer
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // 5. Write data to the rowset
    {
        Block block = _tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // Add data for k1 and k2 columns
        for (int i = 0; i < num_rows; ++i) {
            // k1 column (int)
            int32_t k1 = i * 10;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            // k2 column (int)
            int32_t k2 = i % 100;
            columns[1]->insert_data((const char*)&k2, sizeof(k2));
        }

        block.set_columns(std::move(columns));

        // Add the block to the rowset
        Status s = rowset_writer->add_block(&block);
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Flush the writer
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s.to_string();

        // Build the rowset
        ASSERT_TRUE(rowset_writer->build(rowset).ok());

        // Add the rowset to the tablet
        ASSERT_TRUE(_tablet->add_rowset(rowset).ok());
    }

    // 6. Verify both indexes exist before dropping
    EXPECT_TRUE(_tablet_schema->has_inverted_index());
    EXPECT_TRUE(_tablet_schema->has_inverted_index_with_index_id(1));
    EXPECT_TRUE(_tablet_schema->has_inverted_index_with_index_id(2));

    // 7. Prepare to drop ONLY index_id=1 (not index_id=2)
    TOlapTableIndex drop_index;
    drop_index.index_type = TIndexType::INVERTED;
    drop_index.index_id = 1; // Only drop index with id=1
    drop_index.columns.emplace_back("k1");
    _alter_indexes.push_back(drop_index);

    // 8. Create IndexBuilder with drop operation
    IndexBuilder builder(ExecEnv::GetInstance()->storage_engine().to_local(), _tablet, _columns,
                         _alter_indexes, true);

    // 9. Initialize and verify
    auto status = builder.init();
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(builder._alter_index_ids.size(), 1);
    EXPECT_TRUE(builder._alter_index_ids.contains(1) > 0);

    // 10. Execute drop operation
    status = builder.do_build_inverted_index();
    EXPECT_TRUE(status.ok()) << status.to_string();

    // 11. Verify the results:
    // - index_id=1 should be dropped
    // - index_id=2 should still exist (this is the key verification for the bug fix)

    // Get the output rowset's tablet schema to verify
    ASSERT_FALSE(builder._output_rowsets.empty());
    auto output_rowset = builder._output_rowsets[0];
    auto output_schema = output_rowset->tablet_schema();

    // Verify index_id=1 has been removed
    EXPECT_FALSE(output_schema->has_inverted_index_with_index_id(1))
            << "index_id=1 should have been dropped";

    // Verify index_id=2 still exists (this is the bug fix verification)
    EXPECT_TRUE(output_schema->has_inverted_index_with_index_id(2))
            << "index_id=2 should still exist after dropping index_id=1";

    // 12. Additional verification: check the number of inverted indexes
    // There should be exactly 1 inverted index remaining
    const auto& inverted_indexes = output_schema->inverted_indexes();
    int inverted_index_count = 0;
    for (const auto& idx : inverted_indexes) {
        if (idx->index_type() == IndexType::INVERTED) {
            inverted_index_count++;
        }
    }
    EXPECT_EQ(inverted_index_count, 1)
            << "Should have exactly 1 inverted index remaining after drop";
}

// SNII writes a header even when it holds no logical index, so the no-index gate
// has to run before the SNII dispatch or a schema without an index gets a file.
TEST_F(IndexBuilderTest, BuildSniiIndexWithNoSurvivingIndexWritesNoFile) {
    const auto tablet_path = _absolute_dir + "/15697";
    auto tablet_schema = create_snii_schema({});
    TabletSharedPtr tablet;
    ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, &tablet).ok());
    RowsetSharedPtr source_rowset;
    ASSERT_TRUE(create_snii_source_rowset(tablet, tablet_schema, tablet_path, &source_rowset).ok());
    ASSERT_EQ(source_rowset->index_disk_size(), 0);

    // Requested on a column this schema does not have, so nothing survives schema
    // resolution and the output schema still owns no index.
    std::vector<RowsetSharedPtr> output_rowsets;
    ASSERT_TRUE(build_snii_index(tablet,
                                 {create_build_index(9, "idx_missing", "does_not_exist", -1, {})},
                                 &output_rowsets)
                        .ok());
    ASSERT_EQ(output_rowsets.size(), 1);
    assert_last_snii_index_dropped(source_rowset, output_rowsets[0]);
}

TEST_F(IndexBuilderTest, DropOneSniiIndexPreservesSurvivingPhysicalIndex) {
    const auto tablet_path = _absolute_dir + "/15691";
    auto tablet_schema = create_snii_drop_schema();
    TabletSharedPtr tablet;
    ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, &tablet).ok());
    RowsetSharedPtr source_rowset;
    ASSERT_TRUE(create_snii_source_rowset(tablet, tablet_schema, tablet_path, &source_rowset).ok());
    ASSERT_GT(source_rowset->index_disk_size(), 0);

    RowsetSharedPtr output_rowset;
    ASSERT_TRUE(drop_snii_index(tablet, create_drop_index(1, "idx_a", "body_a", 2), &output_rowset)
                        .ok());
    assert_snii_surviving_index(source_rowset, output_rowset);
    assert_snii_term_query(output_rowset, tablet->tablet_id());

    ScopedIndexBuilderDebugPoints debug_points;
    debug_points.enable("IndexBuilder::update_inverted_index_info_index_file_reader_init_not_ok");
    RowsetSharedPtr final_rowset;
    ASSERT_TRUE(drop_snii_index(tablet, create_drop_index(2, "idx_b", "body_b", 3), &final_rowset)
                        .ok());
    assert_last_snii_index_dropped(source_rowset, final_rowset);
}

// Classification only: unchanged-and-present -> inherit; requested-and-absent ->
// build; same key with a changed definition -> rebuild, never inherit; a container
// key the target schema no longer holds is not inherited; two build indexes on one
// column share one column group (the "scan the column once" pin).
TEST_F(IndexBuilderTest, SniiBuildRejectsUnsupportedColumnWithoutCrashing) {
    auto schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "values", .column_unique_id = 2}});
    schema->mutable_column(schema->field_index(2)).set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    IndexBuilder::SniiIndexRewritePlan plan;
    plan.build_columns.emplace_back(2, schema->inverted_indexs(2));
    IndexBuilder builder(*_engine_ref, nullptr, {}, {}, false);
    auto status = builder._build_snii_indexes_for_segment(schema, plan, nullptr, nullptr);
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>()) << status;
    EXPECT_NE(status.to_string().find("Generic index builder does not support column"),
              std::string::npos);
}

TEST_F(IndexBuilderTest, SniiBuildPlanClassifiesInheritBuildReplaceAndDrop) {
    const auto input_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2}});
    auto output_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2},
             SniiIndexSpec {.index_id = 2, .index_name = "idx_b", .column_unique_id = 3},
             SniiIndexSpec {.index_id = 3,
                            .index_name = "idx_c",
                            .column_unique_id = 3,
                            .properties = {{"parser", "none"}}}});
    // The container carries idx_a plus a stale key (9) the target schema dropped.
    const auto container_has = [](const TabletIndex& index, bool* exists) {
        *exists = index.index_id() == 1;
        return Status::OK();
    };

    IndexBuilder::SniiIndexRewritePlan plan;
    ASSERT_TRUE(IndexBuilder::plan_snii_index_rewrite(*input_schema, *output_schema, {2, 3},
                                                      container_has,
                                                      /*source_container_has_blob=*/false, &plan)
                        .ok());
    ASSERT_EQ(plan.inherit_keys.size(), 1U);
    EXPECT_EQ(plan.inherit_keys.front().index_id, 1U);
    // idx_b and idx_c both target column 3: exactly ONE column group with both.
    ASSERT_EQ(plan.build_columns.size(), 1U);
    EXPECT_EQ(plan.build_columns.front().first, 3);
    ASSERT_EQ(plan.build_columns.front().second.size(), 2U);
}

// A malformed index that binds no column must not block the rewrite unless it
// actually has to be REBUILT. One corrupted index elsewhere in the schema --
// neither requested nor present in the container -- would otherwise fail every
// segment of the tablet forever, blocking BUILD INDEX on healthy indexes.
TEST_F(IndexBuilderTest, SniiBuildPlanToleratesUnrequestedIndexWithoutColumnUniqueId) {
    const auto input_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2}});
    auto output_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2},
             SniiIndexSpec {.index_id = 9,
                            .index_name = "idx_broken",
                            .column_unique_id = 3,
                            .bind_column = false}});
    // idx_a is in the container; idx_broken is not, and is not requested.
    const auto container_has = [](const TabletIndex& index, bool* exists) {
        *exists = index.index_id() == 1;
        return Status::OK();
    };

    IndexBuilder::SniiIndexRewritePlan plan;
    ASSERT_TRUE(IndexBuilder::plan_snii_index_rewrite(*input_schema, *output_schema, {1},
                                                      container_has,
                                                      /*source_container_has_blob=*/false, &plan)
                        .ok());
    // The healthy index still inherits; the malformed one just stays absent.
    ASSERT_EQ(plan.inherit_keys.size(), 1U);
    EXPECT_EQ(plan.inherit_keys.front().index_id, 1U);
    EXPECT_TRUE(plan.build_columns.empty());
}

// An index the plan can neither inherit nor rebuild must fail the rewrite, not
// be skipped. Without a column unique id there is no raw column to read, so
// leaving it out would seal a container that does not match the target schema
// while reporting success.
TEST_F(IndexBuilderTest, SniiBuildPlanRejectsIndexWithoutColumnUniqueId) {
    const auto input_schema = create_snii_schema({});
    auto output_schema = create_snii_schema({SniiIndexSpec {
            .index_id = 1, .index_name = "idx_a", .column_unique_id = 2, .bind_column = false}});

    const auto container_has = [](const TabletIndex&, bool* exists) {
        *exists = false;
        return Status::OK();
    };
    IndexBuilder::SniiIndexRewritePlan plan;
    const Status status =
            IndexBuilder::plan_snii_index_rewrite(*input_schema, *output_schema, {1}, container_has,
                                                  /*source_container_has_blob=*/false, &plan);
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>()) << status;
    EXPECT_TRUE(plan.inherit_keys.empty());
    EXPECT_TRUE(plan.build_columns.empty());
}

// A source container holding a blob logical index (a numeric column, served by
// the native BKD) cannot be snapshotted for inheritance AT ALL: the snapshot is
// rejected by the container's directory content, not by the subset being kept.
// So an otherwise-inheritable text index must be reclassified to rebuild too --
// leaving even one key in inherit_keys makes the whole segment rewrite fail.
TEST_F(IndexBuilderTest, SniiBuildPlanRebuildsEverythingWhenSourceContainerHoldsABlob) {
    const auto input_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2}});
    // Same key, same definition, present in the container: inheritable by every
    // rule except the container's blob.
    const auto container_has = [](const TabletIndex& index, bool* exists) {
        *exists = index.index_id() == 1;
        return Status::OK();
    };

    IndexBuilder::SniiIndexRewritePlan plan;
    ASSERT_TRUE(IndexBuilder::plan_snii_index_rewrite(*input_schema, *input_schema, {1},
                                                      container_has,
                                                      /*source_container_has_blob=*/true, &plan)
                        .ok());
    EXPECT_TRUE(plan.inherit_keys.empty());
    ASSERT_EQ(plan.build_columns.size(), 1U);
    EXPECT_EQ(plan.build_columns.front().first, 2);
}

TEST_F(IndexBuilderTest, SniiBuildPlanClassifiesReplaceAndRetry) {
    const auto input_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2}});
    const auto container_has = [](const TabletIndex& index, bool* exists) {
        *exists = index.index_id() == 1;
        return Status::OK();
    };

    // Same key, changed definition: the request replaces idx_a's parser, so the
    // old metadata must NOT be inherited -- the index is rebuilt.
    auto replaced_schema = create_snii_schema({SniiIndexSpec {.index_id = 1,
                                                              .index_name = "idx_a",
                                                              .column_unique_id = 2,
                                                              .properties = {{"parser", "none"}}}});
    IndexBuilder::SniiIndexRewritePlan replace_plan;
    ASSERT_TRUE(IndexBuilder::plan_snii_index_rewrite(
                        *input_schema, *replaced_schema, {1}, container_has,
                        /*source_container_has_blob=*/false, &replace_plan)
                        .ok());
    EXPECT_TRUE(replace_plan.inherit_keys.empty());
    ASSERT_EQ(replace_plan.build_columns.size(), 1U);
    EXPECT_EQ(replace_plan.build_columns.front().first, 2);

    // Retry: the requested index already exists in schema and container with the
    // same definition -> inherit, no build work at all.
    IndexBuilder::SniiIndexRewritePlan retry_plan;
    ASSERT_TRUE(
            IndexBuilder::plan_snii_index_rewrite(*input_schema, *input_schema, {1}, container_has,
                                                  /*source_container_has_blob=*/false, &retry_plan)
                    .ok());
    ASSERT_EQ(retry_plan.inherit_keys.size(), 1U);
    EXPECT_TRUE(retry_plan.build_columns.empty());
}

TEST_F(IndexBuilderTest, SniiBuildAddsSecondIndexAndInheritsFirst) {
    const auto tablet_path = _absolute_dir + "/15691";
    auto tablet_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2}});
    TabletSharedPtr tablet;
    ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, &tablet).ok());
    RowsetSharedPtr source_rowset;
    ASSERT_TRUE(create_snii_source_rowset(tablet, tablet_schema, tablet_path, &source_rowset).ok());

    std::vector<RowsetSharedPtr> output_rowsets;
    ASSERT_TRUE(build_snii_index(tablet,
                                 {create_build_index(2, "idx_b", "body_b", 3,
                                                     {{"parser", "english"},
                                                      {"lower_case", "true"},
                                                      {"support_phrase", "true"}})},
                                 &output_rowsets)
                        .ok());
    ASSERT_EQ(output_rowsets.size(), 1U);
    const RowsetSharedPtr& output_rowset = output_rowsets.front();

    ASSERT_TRUE(output_rowset->tablet_schema()->has_inverted_index_with_index_id(1));
    ASSERT_TRUE(output_rowset->tablet_schema()->has_inverted_index_with_index_id(2));
    // The inherited index answers as before; the built index answers over the
    // historical rows.
    assert_snii_term(output_rowset, tablet->tablet_id(), 2, 1, "drop", {0, 1});
    assert_snii_term(output_rowset, tablet->tablet_id(), 3, 2, "keep", {0, 1});
    assert_snii_inherited_prefix(source_rowset, output_rowset, tablet->tablet_id(),
                                 {{.index_id = 1, .index_suffix = ""}}, /*doc_count=*/2);
}

TEST_F(IndexBuilderTest, SniiBuildAllSharesOneColumnScanAndOnePrefixCopy) {
    const auto tablet_path = _absolute_dir + "/15691";
    auto tablet_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2}});
    TabletSharedPtr tablet;
    ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, &tablet).ok());
    RowsetSharedPtr source_rowset;
    ASSERT_TRUE(create_snii_source_rowset(tablet, tablet_schema, tablet_path, &source_rowset).ok());

    // BUILD ALL: two new indexes on the SAME column plus the untouched idx_a.
    std::vector<RowsetSharedPtr> output_rowsets;
    ASSERT_TRUE(
            build_snii_index(tablet,
                             {create_build_index(2, "idx_b", "body_b", 3,
                                                 {{"parser", "english"},
                                                  {"lower_case", "true"},
                                                  {"support_phrase", "true"}}),
                              create_build_index(3, "idx_c", "body_b", 3, {{"parser", "none"}})},
                             &output_rowsets)
                    .ok());
    ASSERT_EQ(output_rowsets.size(), 1U);
    const RowsetSharedPtr& output_rowset = output_rowsets.front();

    assert_snii_term(output_rowset, tablet->tablet_id(), 2, 1, "drop", {0, 1});
    assert_snii_term(output_rowset, tablet->tablet_id(), 3, 2, "keep", {0, 1});
    // idx_c is untokenized: the whole cell value is one term.
    assert_snii_term(output_rowset, tablet->tablet_id(), 3, 3, "keep alpha", {0});
    assert_snii_inherited_prefix(source_rowset, output_rowset, tablet->tablet_id(),
                                 {{.index_id = 1, .index_suffix = ""}}, /*doc_count=*/2);
}

// A retried build names an index the rowset schema already carries: the rowset
// is skipped upstream (pick_candidate_rowsets_to_build_inverted_index), so no
// analyzer, decode or encode runs and nothing is rewritten. The same-key-with-
// changed-definition case is unreachable here for the same reason; its
// classification is pinned by SniiBuildPlanClassifiesReplaceAndRetry.
TEST_F(IndexBuilderTest, SniiBuildRetrySkipsRowsetsAlreadyCoveringTheIndex) {
    const auto tablet_path = _absolute_dir + "/15691";
    auto tablet_schema = create_snii_drop_schema(); // idx_a and idx_b both present
    TabletSharedPtr tablet;
    ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, &tablet).ok());
    RowsetSharedPtr source_rowset;
    ASSERT_TRUE(create_snii_source_rowset(tablet, tablet_schema, tablet_path, &source_rowset).ok());

    std::vector<RowsetSharedPtr> output_rowsets;
    ASSERT_TRUE(build_snii_index(tablet,
                                 {create_build_index(2, "idx_b", "body_b", 3,
                                                     {{"parser", "english"},
                                                      {"lower_case", "true"},
                                                      {"support_phrase", "true"}})},
                                 &output_rowsets)
                        .ok());
    // Skipped, not rewritten: no output rowset, the tablet still serves the
    // original one, and the container remains fully queryable.
    EXPECT_TRUE(output_rowsets.empty());
    auto rowset = tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(rowset, nullptr);
    EXPECT_EQ(rowset->rowset_id(), source_rowset->rowset_id());
    assert_snii_term(source_rowset, tablet->tablet_id(), 2, 1, "drop", {0, 1});
    assert_snii_term(source_rowset, tablet->tablet_id(), 3, 2, "keep", {0, 1});
}

TEST_F(IndexBuilderTest, SniiBuildFailureCommitsNoRowset) {
    const auto tablet_path = _absolute_dir + "/15691";
    auto tablet_schema = create_snii_schema(
            {SniiIndexSpec {.index_id = 1, .index_name = "idx_a", .column_unique_id = 2}});
    TabletSharedPtr tablet;
    ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, &tablet).ok());
    RowsetSharedPtr source_rowset;
    ASSERT_TRUE(create_snii_source_rowset(tablet, tablet_schema, tablet_path, &source_rowset).ok());

    ScopedIndexBuilderDebugPoints debug_points;
    debug_points.enable("IndexBuilder::handle_single_rowset_snii_index_build_finish_error");
    std::vector<RowsetSharedPtr> output_rowsets;
    const Status status = build_snii_index(
            tablet,
            {create_build_index(
                    2, "idx_b", "body_b", 3,
                    {{"parser", "english"}, {"lower_case", "true"}, {"support_phrase", "true"}})},
            &output_rowsets);
    // Specifically the INJECTED failure: the SNII build path must run far enough
    // to hit the debug point and then fail the whole task.
    ASSERT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>())
            << "expected the injected index build failure, got: " << status;

    // The source rowset is untouched and still fully queryable ...
    assert_snii_term(source_rowset, tablet->tablet_id(), 2, 1, "drop", {0, 1});
    // ... and the tablet still serves the ORIGINAL rowset for that version: the
    // failed build committed nothing.
    auto rowset = tablet->get_rowset_by_version(Version(10, 10));
    ASSERT_NE(rowset, nullptr);
    EXPECT_EQ(rowset->rowset_id(), source_rowset->rowset_id());
}

// A NOT NULL array block whose rows are all [] adds no term but still owns its
// row ids; the rows of the next block must not slide back onto them.
TEST_F(IndexBuilderTest, SniiBuildArrayIndexAfterAllEmptyBlock) {
    TabletSharedPtr tablet;
    ASSERT_NO_FATAL_FAILURE(
            create_rows_after_all_empty_block(InvertedIndexStorageFormatPB::SNII, 15701, &tablet));
    std::vector<RowsetSharedPtr> output_rowsets;
    ASSERT_TRUE(build_snii_index(tablet, {create_build_index(1, "idx_tags", "tags", 2, {})},
                                 &output_rowsets)
                        .ok());
    ASSERT_EQ(output_rowsets.size(), 1U);
    const auto first = static_cast<uint32_t>(empty_rows_before_items());
    assert_snii_term(output_rowsets.front(), tablet->tablet_id(), 2, 1, "a", {first, first + 1});
    assert_snii_term(output_rowsets.front(), tablet->tablet_id(), 2, 1, "b", {first + 1});
}

// The same through a CLucene index, which numbers a document for every row it is given.
TEST_F(IndexBuilderTest, BuildArrayIndexAfterAllEmptyBlock) {
    TabletSharedPtr tablet;
    ASSERT_NO_FATAL_FAILURE(
            create_rows_after_all_empty_block(InvertedIndexStorageFormatPB::V2, 15702, &tablet));
    std::vector<RowsetSharedPtr> output_rowsets;
    ASSERT_TRUE(build_snii_index(tablet, {create_build_index(1, "idx_tags", "tags", 2, {})},
                                 &output_rowsets)
                        .ok());
    ASSERT_EQ(output_rowsets.size(), 1U);
    const int first = empty_rows_before_items();
    EXPECT_EQ(clucene_terms(output_rowsets.front(), 2, 1),
              (std::vector<std::pair<std::string, std::vector<int>>> {{"a", {first, first + 1}},
                                                                      {"b", {first + 1}}}));
}

// With empty-array support disabled, an all-[] read batch must fail the ANN build rather than
// being skipped and sliding the vectors from the next batch onto the empty rows' ids.
TEST_F(IndexBuilderTest, BuildAnnIndexRejectsAllEmptyBlock) {
    // The [] rows must fill exactly the first read batch, which the adaptive predictor could cut
    // short of block_row_max.
    test::set_config(config::enable_adaptive_batch_size, false);
    test::set_config(config::enable_ann_index_empty_array, false);

    const auto tablet_path = _absolute_dir + "/15703";
    auto tablet_schema = create_ann_tablet_schema();
    TabletSharedPtr tablet;
    ASSERT_TRUE(create_snii_drop_tablet(tablet_schema, tablet_path, &tablet).ok());

    RowsetWriterContext writer_context;
    writer_context.rowset_id = _engine_ref->next_rowset_id();
    writer_context.tablet_id = tablet->tablet_id();
    writer_context.tablet_schema_hash = tablet->schema_hash();
    writer_context.partition_id = 10;
    writer_context.rowset_type = BETA_ROWSET;
    writer_context.tablet_path = tablet_path;
    writer_context.rowset_state = VISIBLE;
    writer_context.tablet_schema = tablet_schema;
    writer_context.version = Version(10, 10);
    auto res = RowsetFactory::create_rowset_writer(*_engine_ref, writer_context, false);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    // No vector shares a read batch with a [] row, so only the all-[] batch can fail the build.
    OlapReaderStatistics stats;
    const StorageReadOptions options(stats);
    const auto empty_rows = static_cast<int32_t>(options.block_row_max);
    Block block = tablet_schema->create_storage_block();
    auto columns = std::move(block).mutate_columns();
    for (int32_t i = 0; i < empty_rows; ++i) {
        columns[0]->insert(Field::create_field<TYPE_ARRAY>(Array()));
    }
    for (const auto& row : {std::vector<float> {1.0F, 2.0F, 3.0F, 4.0F},
                            std::vector<float> {5.0F, 6.0F, 7.0F, 8.0F}}) {
        Array arr;
        for (float value : row) {
            arr.push_back(Field::create_field<TYPE_FLOAT>(value));
        }
        columns[0]->insert(Field::create_field<TYPE_ARRAY>(arr));
    }
    block = tablet_schema->create_storage_block();
    block.set_columns(std::move(columns));
    ASSERT_TRUE(rowset_writer->add_block(&block).ok());
    ASSERT_TRUE(rowset_writer->flush().ok());
    RowsetSharedPtr source_rowset;
    ASSERT_TRUE(rowset_writer->build(source_rowset).ok());
    ASSERT_TRUE(tablet->add_rowset(source_rowset).ok());

    TOlapTableIndex ann_index;
    ann_index.__set_index_id(1);
    ann_index.__set_columns({"arr1"});
    ann_index.__set_index_name("arr1_ann_index");
    ann_index.__set_index_type(TIndexType::ANN);
    ann_index.__set_properties({{"index_type", "hnsw"},
                                {"metric_type", "l2_distance"},
                                {"dim", "4"},
                                {"max_degree", "16"}});
    std::vector<RowsetSharedPtr> output_rowsets;
    const Status status = build_snii_index(tablet, {ann_index}, &output_rowsets);
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    EXPECT_EQ(status.msg(),
              "Empty arrays in ANN-indexed columns require enable_ann_index_empty_array=true. "
              "Writing them prevents downgrade to versions without sparse ANN support. "
              "Index: arr1_ann_index, row: 0");
}

} // namespace doris
