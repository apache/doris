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

#include "storage/rowset/segcompaction.h"

#include <fmt/format.h>
#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <numeric>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "common/config.h"
#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_variant_v2.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker.h"
#include "storage/data_dir.h"
#include "storage/delete/calc_delete_bitmap_executor.h"
#include "storage/index/index_compound_reader.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/inverted/clucene/searcher_cache_value.h"
#include "storage/index/inverted/snii/bkd/bkd_reader.h"
#include "storage/index/inverted/snii/snii_query_oracle.h"
#include "storage/iterator/block_reader.h"
#include "storage/key_coder.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/beta_rowset_writer.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/segment/vertical_segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/base_tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/utils.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "testutil/variant_util.h"
#include "util/countdown_latch.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/slice.h"

namespace doris {
using namespace ErrorCode;

// StorageEngine owns data/ and creates shard directories there. Keep rowset file assertions
// in a separate directory instead of including those unrelated shards.
static const std::string lTestDir = "./ut_dir/SegCompactionTest/rowsets";
constexpr static std::string_view tmp_dir = "./ut_dir/SegCompactionTest/tmp";

class SegCompactionTest : public testing::Test {
    // Puts back the TmpFileDirs that SetUp replaces; first member, so destroyed last.
    test::ScopedTmpFileDirs _tmp_file_dirs_scope;

public:
    SegCompactionTest() = default;

    void SetUp() {
        auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;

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
        Status s = engine->open();
        EXPECT_TRUE(s.ok()) << s.to_string();

        l_engine = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        s = ThreadPoolBuilder("SegCompactionTaskThreadPool")
                    .set_min_threads(config::segcompaction_num_threads)
                    .set_max_threads(config::segcompaction_num_threads)
                    .build(&l_engine->_seg_compaction_thread_pool);
        EXPECT_TRUE(s.ok()) << s.to_string();

        _data_dir = std::make_unique<DataDir>(*l_engine, lTestDir);
        static_cast<void>(_data_dir->update_capacity());

        EXPECT_TRUE(io::global_local_filesystem()->create_directory(lTestDir).ok());
    }

    void TearDown() {
        ExecEnv* exec_env = doris::ExecEnv::GetInstance();
        _data_dir.reset();
        l_engine = nullptr;
        exec_env->set_storage_engine(std::move(_previous_storage_engine));
        exec_env->set_inverted_index_searcher_cache(_previous_searcher_cache);
    }

protected:
    StorageEngine* l_engine = nullptr;
    OlapReaderStatistics _stats;

    Status add_block_with_columns(RowsetWriter* rowset_writer, Block* block,
                                  MutableColumns* columns) {
        block->set_columns(std::move(*columns));
        auto st = rowset_writer->add_block(block);
        *columns = std::move(*block).mutate_columns();
        return st;
    }

    bool check_dir(std::vector<std::string>& vec) {
        std::vector<std::string> result;
        for (const auto& entry : std::filesystem::directory_iterator(lTestDir)) {
            result.push_back(std::filesystem::path(entry.path()).filename());
        }

        LOG(INFO) << "expected ls:" << std::endl;
        for (auto& i : vec) {
            LOG(INFO) << i;
        }
        LOG(INFO) << "acutal ls:" << std::endl;
        for (auto& i : result) {
            LOG(INFO) << i;
        }

        if (result.size() != vec.size()) {
            return false;
        } else {
            for (auto& i : vec) {
                if (std::find(result.begin(), result.end(), i) == result.end()) {
                    return false;
                }
            }
        }
        return true;
    }

    // (k1 int, k2 varchar(20), k3 int) keys (k1, k2)
    void create_tablet_schema(TabletSchemaSPtr tablet_schema, KeysType keystype,
                              int num_value_col = 1) {
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(keystype);
        tablet_schema_pb.set_num_short_key_columns(2);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);
        tablet_schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);

        ColumnPB* column_1 = tablet_schema_pb.add_column();
        column_1->set_unique_id(1);
        column_1->set_name("k1");
        column_1->set_type("INT");
        column_1->set_is_key(true);
        column_1->set_length(4);
        column_1->set_index_length(4);
        column_1->set_is_nullable(true);
        column_1->set_is_bf_column(false);
        auto tablet_index_1 = tablet_schema_pb.add_index();
        tablet_index_1->set_index_id(1);
        tablet_index_1->set_index_name("column_1");
        tablet_index_1->set_index_type(IndexType::INVERTED);
        tablet_index_1->add_col_unique_id(1);

        ColumnPB* column_2 = tablet_schema_pb.add_column();
        column_2->set_unique_id(2);
        column_2->set_name("k2");
        column_2->set_type(
                "INT"); // TODO change to varchar(20) when dict encoding for string is supported
        column_2->set_length(4);
        column_2->set_index_length(4);
        column_2->set_is_nullable(true);
        column_2->set_is_key(true);
        column_2->set_is_nullable(true);
        column_2->set_is_bf_column(false);
        auto tablet_index_2 = tablet_schema_pb.add_index();
        tablet_index_2->set_index_id(2);
        tablet_index_2->set_index_name("column_2");
        tablet_index_2->set_index_type(IndexType::INVERTED);
        tablet_index_2->add_col_unique_id(2);

        for (int i = 1; i <= num_value_col; i++) {
            ColumnPB* v_column = tablet_schema_pb.add_column();
            v_column->set_unique_id(2 + i);
            v_column->set_name(fmt::format("v{}", i));
            v_column->set_type("INT");
            v_column->set_length(4);
            v_column->set_is_key(false);
            v_column->set_is_nullable(false);
            v_column->set_is_bf_column(false);
            v_column->set_default_value(std::to_string(i * 10));
            v_column->set_aggregation("SUM");
        }

        tablet_schema->init_from_pb(tablet_schema_pb);
    }

    void construct_column(ColumnPB* column_pb, TabletIndexPB* tablet_index, int64_t index_id,
                          const std::string& index_name, int32_t col_unique_id,
                          const std::string& column_type, const std::string& column_name,
                          bool parser = false) {
        column_pb->set_unique_id(col_unique_id);
        column_pb->set_name(column_name);
        column_pb->set_type(column_type);
        column_pb->set_is_key(false);
        column_pb->set_is_nullable(true);
        tablet_index->set_index_id(index_id);
        tablet_index->set_index_name(index_name);
        tablet_index->set_index_type(IndexType::INVERTED);
        tablet_index->add_col_unique_id(col_unique_id);
        if (parser) {
            auto* properties = tablet_index->mutable_properties();
            (*properties)[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_UNICODE;
        }
    }
    void create_rowset_writer_context(TabletSchemaSPtr tablet_schema,
                                      RowsetWriterContext* rowset_writer_context) {
        rowset_writer_context->rowset_id = l_engine->next_rowset_id();
        rowset_writer_context->tablet_id = 12345;
        rowset_writer_context->tablet_schema_hash = 1111;
        rowset_writer_context->partition_id = 10;
        rowset_writer_context->rowset_type = BETA_ROWSET;
        rowset_writer_context->tablet_path = lTestDir;
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = tablet_schema;
        rowset_writer_context->version.first = 10;
        rowset_writer_context->version.second = 10;

#if 0
        RuntimeProfile profile("CreateTablet");
        TCreateTabletReq req;
        req.table_id =
        req.tablet_id =
        req.tablet_scheme =
        req.partition_id =
        l_engine->create_tablet(req, &profile);
        rowset_writer_context->tablet = l_engine->tablet_manager()->get_tablet(TTabletId tablet_id);
#endif
        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->_tablet_id = 1;
        static_cast<void>(tablet_meta->set_partition_id(10000));
        tablet_meta->_schema = tablet_schema;
        auto tablet = std::make_shared<Tablet>(*l_engine, tablet_meta, _data_dir.get(), "test_str");
        // tablet->key
        rowset_writer_context->tablet = tablet;
        rowset_writer_context->enable_segcompaction = true;
    }

    void create_and_init_rowset_reader(Rowset* rowset, RowsetReaderContext& context,
                                       RowsetReaderSharedPtr* result) {
        auto s = rowset->create_reader(result);
        EXPECT_EQ(Status::OK(), s);
        EXPECT_TRUE(*result != nullptr);

        s = (*result)->init(&context);
        EXPECT_EQ(Status::OK(), s);
    }

    // ---- variant / segment-compaction interaction ----

    static constexpr int kVariantSegments = 12;
    static constexpr int kVariantRowsPerSegment = 200;

    // Each segment carries a key of its own ("s<seg>") on top of the shared ones, so a merge
    // would have to re-split subcolumns and sparse paths rather than copy the input layout.
    static std::string variant_json(int segment, int rid) {
        return fmt::format(R"({{"a":{},"b":"mark_{}_{}","s{}":{}}})", rid, segment, rid, segment,
                           rid * 7);
    }

    // (c1 INT key, v VARIANT or INT), for comparison with ordinary-column compaction.
    TabletSchemaSPtr create_variant_tablet_schema(bool with_variant) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_num_rows_per_row_block(1024);
        schema_pb.set_compress_kind(COMPRESS_NONE);
        schema_pb.set_next_column_unique_id(3);

        ColumnPB* key = schema_pb.add_column();
        key->set_unique_id(1);
        key->set_name("c1");
        key->set_type("INT");
        key->set_is_key(true);
        key->set_length(4);
        key->set_index_length(4);
        key->set_is_nullable(false);

        ColumnPB* value = schema_pb.add_column();
        value->set_unique_id(2);
        value->set_name("v");
        value->set_is_key(false);
        value->set_is_nullable(true);
        if (with_variant) {
            value->set_type("VARIANT");
            // Small enough that only some paths stay extracted; the rest go to the sparse column.
            value->set_variant_max_subcolumns_count(3);
            value->set_variant_max_sparse_column_statistics_size(10000);
            value->set_variant_sparse_hash_shard_count(1);
        } else {
            value->set_type("INT");
            value->set_length(4);
        }

        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);
        return tablet_schema;
    }

    // Column IDs start at 1. Each sequence column follows the value it controls (s1 -> v, s2 -> w).
    TabletSchemaSPtr create_variant_sequence_map_schema() {
        auto schema = create_variant_tablet_schema(true);
        TabletSchemaPB pb;
        schema->to_schema_pb(&pb);
        pb.set_keys_type(UNIQUE_KEYS);
        pb.mutable_column(1)->set_aggregation("REPLACE");
        for (const auto* name : {"s1", "w", "s2"}) {
            auto* column = pb.add_column();
            column->set_unique_id(pb.column_size());
            column->set_name(name);
            column->set_type("INT");
            column->set_length(4);
            column->set_is_key(false);
            column->set_is_nullable(false);
            column->set_aggregation("REPLACE");
        }
        pb.set_next_column_unique_id(pb.column_size() + 1);
        for (int seq_uid : {3, 5}) {
            auto* group = pb.mutable_seq_map()->add_cg();
            group->set_sequence_column(seq_uid);
            group->add_columns_in_group(seq_uid - 1);
        }
        schema->init_from_pb(pb);
        return schema;
    }

    // `wait_for_segcompaction` lets the async worker finish before the next flush:
    // BetaRowsetWriter::_close_file_writers cancels a task that has not started yet, which would
    // leave a rowset uncompacted for timing reasons rather than for the reason under test.
    void write_variant_rowset(const TabletSchemaSPtr& tablet_schema, bool wait_for_segcompaction,
                              RowsetSharedPtr* rowset) {
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);
        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        ASSERT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto& beta_writer = static_cast<BetaRowsetWriter&>(*rowset_writer);

        const bool with_variant =
                tablet_schema->column(1).type() == FieldType::OLAP_FIELD_TYPE_VARIANT;
        for (int seg = 0; seg < kVariantSegments; ++seg) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            auto raw_json = ColumnString::create();
            auto* nullable = assert_cast<ColumnNullable*>(columns[1].get());
            for (int rid = 0; rid < kVariantRowsPerSegment; ++rid) {
                int32_t c1 = seg * kVariantRowsPerSegment + rid;
                columns[0]->insert_data(reinterpret_cast<const char*>(&c1), sizeof(c1));
                if (with_variant) {
                    std::string json = variant_json(seg, rid);
                    raw_json->insert_data(json.data(), json.size());
                } else {
                    nullable->get_nested_column().insert_data(reinterpret_cast<const char*>(&c1),
                                                              sizeof(c1));
                }
                nullable->get_null_map_data().push_back(0);
            }
            if (with_variant) {
                VariantUtil::insert_json_rows(
                        assert_cast<ColumnVariantV2&>(nullable->get_nested_column()), *raw_json);
            }
            ASSERT_TRUE(add_block_with_columns(rowset_writer.get(), &block, &columns).ok());
            ASSERT_TRUE(rowset_writer->flush().ok());
            if (wait_for_segcompaction) {
                ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
            }
        }
        ASSERT_EQ(Status::OK(), rowset_writer->build(*rowset));
    }

    static Status flush_variant_segment(RowsetWriter& writer, Block& block) {
        auto id = DORIS_TRY(writer.allocate_segment_id());
        int64_t bytes = 0;
        RETURN_IF_ERROR(writer.flush_memtable(&block, id, &bytes));
        return static_cast<BetaRowsetWriter&>(writer)._wait_flying_segcompaction();
    }

    static void expect_variant_json(const std::string& value, const std::string& expected) {
        rapidjson::Document actual_doc;
        rapidjson::Document expected_doc;
        actual_doc.Parse(value.c_str());
        expected_doc.Parse(expected.c_str());
        ASSERT_FALSE(actual_doc.HasParseError()) << value;
        ASSERT_FALSE(expected_doc.HasParseError());
        EXPECT_TRUE(actual_doc == expected_doc) << value;
    }

    static void check_sequence_map_winners(const RowsetWriterContext& ctx,
                                           const RowsetSharedPtr& rowset) {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_EQ(Status::OK(), rowset->create_reader(&rs_reader));
        TabletReadSource source;
        source.rs_splits.emplace_back(std::move(rs_reader));
        source.fill_delete_predicates();
        TabletReader::ReaderParams params;
        params.tablet = ctx.tablet;
        params.tablet_schema = ctx.tablet_schema;
        params.version = Version(0, rowset->end_version());
        params.set_read_source(std::move(source));
        params.read_schema = std::make_shared<ReadSchema>(ctx.tablet_schema->columns());
        BlockReader reader;
        ASSERT_EQ(Status::OK(), reader.init(params));
        bool eof = false;
        auto block = params.read_schema->create_read_block();
        ASSERT_EQ(Status::OK(), reader.next_block_with_aggregation(&block, &eof));
        ASSERT_EQ(1, block.rows());
        while (!eof) {
            auto next = params.read_schema->create_read_block();
            ASSERT_EQ(Status::OK(), reader.next_block_with_aggregation(&next, &eof));
            ASSERT_EQ(0, next.rows());
        }
        EXPECT_EQ(1, block.get_by_position(0).column->get_int(0));
        const auto& value = block.get_by_position(1);
        expect_variant_json(value.type->to_string(*value.column, 0), R"({"a":1})");
        EXPECT_EQ(10, block.get_by_position(2).column->get_int(0));
        EXPECT_EQ(200, block.get_by_position(3).column->get_int(0));
        EXPECT_EQ(10, block.get_by_position(4).column->get_int(0));
    }

    // (c1, stringified value) for every row, ordered by c1.
    void read_all_rows(const RowsetSharedPtr& rowset, const TabletSchemaSPtr& tablet_schema,
                       std::vector<std::pair<int32_t, std::string>>* rows) {
        RowsetReaderContext reader_context;
        reader_context.reader_type = ReaderType::READER_QUERY;
        reader_context.need_ordered_result = true;
        std::vector<uint32_t> return_columns = {0, 1};
        auto read_schema = std::make_shared<ReadSchema>(
                project_columns_by_ordinal(tablet_schema->columns(), return_columns));
        reader_context.read_schema = read_schema;
        ASSERT_TRUE(read_schema
                            ->init_from_tablet_schema(*tablet_schema,
                                                      /*merge_by_sequence_mapping=*/false)
                            .ok());
        reader_context.stats = &_stats;

        RowsetReaderSharedPtr rowset_reader;
        create_and_init_rowset_reader(rowset.get(), reader_context, &rowset_reader);

        while (true) {
            auto block = read_schema->create_read_block();
            auto st = rowset_reader->next_batch(&block);
            if (!st.ok()) {
                ASSERT_TRUE(st.is<END_OF_FILE>()) << st;
                break;
            }
            const auto& value_col = block.get_by_position(1);
            const auto& keys = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
            for (size_t i = 0; i < block.rows(); ++i) {
                rows->emplace_back(keys.get_data()[i],
                                   value_col.type->to_string(*value_col.column, i));
            }
        }
        std::sort(rows->begin(), rows->end(),
                  [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
    }

    enum class RewriteLayout { SPARSE, DOC, PROMOTE_V2, PROMOTE_V3 };

    void collect_key_staging_dirs(SegcompactionWorker* worker, std::vector<std::string>* dirs) {
        const auto& indexes = worker->get_inverted_index_file_writer();
        ASSERT_NE(indexes, nullptr);
        for (int index : {1, 2}) {
            auto dir = InvertedIndexDescriptor::get_temporary_index_path(
                    indexes->_tmp_dir, indexes->_rowset_id, indexes->_seg_id, index, "");
            EXPECT_TRUE(std::filesystem::exists(
                    std::filesystem::path(dir) /
                    InvertedIndexDescriptor::get_temporary_bkd_index_data_file_name()));
            dirs->push_back(dir);
        }
    }

    void check_external_footer(const segment_v2::SegmentSharedPtr& segment) {
        std::shared_ptr<segment_v2::SegmentFooterPB> footer;
        ASSERT_EQ(Status::OK(), segment->_get_segment_footer(footer, &_stats));
        ASSERT_EQ(segment_v2::SEGMENT_FOOTER_VERSION_V3_EXT_COL_META, footer->version());
    }

    // Keep the scenario and its assertions together; GTest assertion expansions dominate complexity.
    // NOLINTNEXTLINE(readability-function-cognitive-complexity, readability-function-size)
    void check_variant_sparse_rewrite(KeysType keys_type, int rows, int stats_limit, int shards,
                                      std::string marker_document = {},
                                      RewriteLayout layout = RewriteLayout::SPARSE) {
        test::set_config(config::segcompaction_batch_size, 4);
        test::set_config(config::segcompaction_candidate_max_rows, rows + 1);

        auto schema = std::make_shared<TabletSchema>();
        create_tablet_schema(schema, keys_type);
        TabletSchemaPB pb;
        schema->to_schema_pb(&pb);
        pb.clear_index();
        auto* col = pb.mutable_column(2);
        col->set_type("VARIANT");
        col->set_is_nullable(true);
        col->set_aggregation(keys_type == UNIQUE_KEYS ? "REPLACE" : "NONE");
        col->clear_default_value();
        col->set_variant_max_subcolumns_count(1);
        col->set_variant_serialize_type(VariantSerializeTypePB::VARIANT_SERIALIZE_V2);
        col->set_variant_max_sparse_column_statistics_size(stats_limit);
        col->set_variant_sparse_hash_shard_count(shards);
        if (layout == RewriteLayout::PROMOTE_V3) {
            pb.set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);
        } else if (layout == RewriteLayout::DOC) {
            col->set_variant_enable_doc_mode(true);
            col->set_variant_doc_hash_shard_count(1);
            col->set_variant_doc_materialization_min_rows(1);
        }
        schema->init_from_pb(pb);

        RowsetWriterContext ctx;
        create_rowset_writer_context(schema, &ctx);
        ctx.write_type = DataWriteType::TYPE_DIRECT;
        auto result = RowsetFactory::create_rowset_writer(*l_engine, ctx, false);
        ASSERT_TRUE(result.has_value()) << result.error();
        auto writer = std::move(result).value();
        const bool promote =
                layout == RewriteLayout::PROMOTE_V2 || layout == RewriteLayout::PROMOTE_V3;
        auto document = [&marker_document, promote](int seg, int row) -> std::string {
            if (row == 1 || row == 2) {
                return "{}"; // Row 2 also has its SQL NULL bit set.
            }
            if (promote) {
                // Excluding the two empty rows, hotN wins 100:90 locally, but the
                // shared path wins 270:100 across the three compacted segments.
                auto hot = fmt::format(R"({{"hot{}":0)", seg);
                return row < 92 ? hot + "," + marker_document.substr(1) : hot + "}";
            }
            if (!marker_document.empty()) {
                // This path wins the output's only dense slot but has no dense leaf in
                // input 1, whose single sparse map must be searched for its value.
                if (seg == 1 && row != 0) {
                    return R"({"other":2})";
                }
                return marker_document;
            }
            if (row == 0) {
                // The next segment materializes our sparse path using a different type.
                return fmt::format(R"({{"hot{}":0,"hot{}":"s","cold":{}}})", seg, (seg + 1) % 3,
                                   seg);
            }
            return fmt::format(R"({{"hot{}":{}}})", seg, row);
        };
        for (int seg = 0; seg < 4; ++seg) {
            auto block = schema->create_storage_block();
            {
                auto guard = block.mutate_columns_scoped();
                auto& columns = guard.mutable_columns();
                auto json = ColumnString::create();
                for (int row = 0; row < rows; ++row) {
                    int key = seg * rows + row;
                    columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                    columns[1]->insert_data(reinterpret_cast<const char*>(&seg), sizeof(seg));
                    auto value = document(seg, row);
                    json->insert_data(value.data(), value.size());
                }
                auto& nullable = assert_cast<ColumnNullable&>(*columns[2]);
                VariantUtil::insert_json_rows(
                        assert_cast<ColumnVariantV2&>(nullable.get_nested_column()), *json);
                nullable.get_null_map_data().resize_fill(rows, 0);
                nullable.get_null_map_data()[2] = 1;
            }
            int64_t bytes = 0;
            auto segment_id = writer->allocate_segment_id();
            ASSERT_TRUE(segment_id.has_value()) << segment_id.error();
            auto st = writer->flush_memtable(&block, segment_id.value(), &bytes);
            ASSERT_TRUE(st.ok()) << st;
            st = static_cast<BetaRowsetWriter*>(writer.get())->_wait_flying_segcompaction();
            ASSERT_TRUE(st.ok()) << st;
        }

        RowsetSharedPtr rowset;
        auto st = writer->build(rowset);
        ASSERT_TRUE(st.ok()) << st;
        std::vector<segment_v2::SegmentSharedPtr> segments;
        st = std::static_pointer_cast<BetaRowset>(rowset)->load_segments(&segments);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(segments.size(), 2);
        ASSERT_EQ(segments[0]->num_rows(), 3 * rows);
        ASSERT_EQ(segments[1]->num_rows(), rows);

        StorageReadOptions opts(_stats);
        int key = 0;
        for (const auto& segment : segments) {
            if (layout == RewriteLayout::PROMOTE_V3) {
                ASSERT_NO_FATAL_FAILURE(check_external_footer(segment));
            }
            if (promote) {
                std::shared_ptr<segment_v2::VariantColumnReader> reader;
                ASSERT_EQ(Status::OK(),
                          segment->get_variant_root_reader(schema->column(2), opts, &reader));
                ASSERT_EQ(Status::OK(), reader->load_external_meta_once());
                const auto& dense = reader->get_stats()->subcolumns_non_null_size;
                ASSERT_EQ(dense.size(), 1);
                EXPECT_EQ(dense.begin()->second, segment->id() == 0 ? 270 : 100);
            }
            segment_v2::ColumnIteratorUPtr iter;
            st = segment->new_column_iterator(schema->column(2), &iter, &opts);
            ASSERT_TRUE(st.ok()) << st;
            segment_v2::ColumnIteratorOptions col_opts;
            col_opts.stats = &_stats;
            col_opts.file_reader = segment->file_reader().get();
            st = iter->init(col_opts);
            ASSERT_TRUE(st.ok()) << st;
            st = iter->seek_to_ordinal(0);
            ASSERT_TRUE(st.ok()) << st;
            for (size_t remaining = segment->num_rows(); remaining > 0;) {
                auto values = make_nullable(std::make_shared<DataTypeVariantV2>())->create_column();
                size_t count = std::min<size_t>(remaining, 1024);
                st = iter->next_batch(&count, values);
                ASSERT_TRUE(st.ok()) << st;
                ASSERT_GT(count, 0);
                remaining -= count;
                const auto& nullable = assert_cast<const ColumnNullable&>(*values);
                const auto& variant =
                        assert_cast<const ColumnVariantV2&>(nullable.get_nested_column());
                for (size_t i = 0; i < count; ++i, ++key) {
                    const int row = key % rows;
                    ASSERT_EQ(nullable.is_null_at(i), row == 2) << key;
                    if (row == 2) {
                        continue;
                    }
                    std::string actual = DataTypeVariantV2().to_string(variant, i);
                    rapidjson::Document actual_doc;
                    rapidjson::Document expected_doc;
                    actual_doc.Parse(actual.c_str());
                    expected_doc.Parse(document(key / rows, row).c_str());
                    ASSERT_FALSE(actual_doc.HasParseError()) << actual;
                    ASSERT_FALSE(expected_doc.HasParseError());
                    ASSERT_TRUE(actual_doc == expected_doc) << key << " " << actual;
                }
            }
        }
        EXPECT_EQ(key, 4 * rows);
    }

    enum class BitmapPause {
        BEFORE_BUILD,
        BEFORE_SUBMIT,
        FAIL_BUILD,
        CANCEL_SUBMIT,
        DROP_QUEUED,
        BUSY_SELECTOR,
        HANDOFF
    };

    // Keep the scenario and its assertions together; GTest assertion expansions dominate complexity.
    // NOLINTNEXTLINE(readability-function-cognitive-complexity, readability-function-size)
    void check_variant_mow_bitmap_lifetime(int blocked_segment, BitmapPause pause,
                                           bool early_rename = false) {
        test::set_config(config::segcompaction_batch_size, 4);
        test::set_config(config::segcompaction_candidate_max_rows, 8);
        std::vector<int> segment_rows {4, 4, 4, 4};
        if (early_rename) {
            segment_rows = {4, 4, 4, 12, 12, 4, 12, 4};
        } else if (pause == BitmapPause::HANDOFF) {
            segment_rows.resize(8, 4);
        }
        auto schema = create_variant_tablet_schema(true);
        TabletSchemaPB pb;
        schema->to_schema_pb(&pb);
        pb.set_keys_type(UNIQUE_KEYS);
        pb.mutable_column(1)->set_aggregation("REPLACE");
        pb.set_sequence_col_idx(2);
        auto* seq = pb.add_column();
        seq->set_unique_id(3);
        seq->set_name(SEQUENCE_COL);
        seq->set_type("INT");
        seq->set_length(4);
        seq->set_is_key(false);
        seq->set_is_nullable(false);
        seq->set_aggregation("REPLACE");
        pb.set_next_column_unique_id(4);
        schema->init_from_pb(pb);

        RowsetWriterContext ctx;
        create_rowset_writer_context(schema, &ctx);
        // UNIQUE_KEYS alone does not enable the asynchronous load bitmap path.
        ctx.tablet->tablet_meta()->_enable_unique_key_merge_on_write = true;
        ctx.tablet_id = ctx.tablet->tablet_id();
        ctx.enable_unique_key_merge_on_write = true;
        ctx.write_type = DataWriteType::TYPE_DIRECT;
        ASSERT_TRUE(ctx.tablet->enable_unique_key_merge_on_write());

        auto flush = [&](RowsetWriter* writer, int segment, int rows, int32_t sequence) -> Status {
            auto block = schema->create_storage_block();
            {
                auto guard = block.mutate_columns_scoped();
                auto& columns = guard.mutable_columns();
                auto json = ColumnString::create();
                for (int row = 0; row < rows; ++row) {
                    int32_t key = segment * 1000 + row;
                    columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                    auto value = variant_json(segment, row);
                    json->insert_data(value.data(), value.size());
                    columns[2]->insert_data(reinterpret_cast<const char*>(&sequence),
                                            sizeof(sequence));
                }
                auto& nullable = assert_cast<ColumnNullable&>(*columns[1]);
                VariantUtil::insert_json_rows(
                        assert_cast<ColumnVariantV2&>(nullable.get_nested_column()), *json);
                nullable.get_null_map_data().resize_fill(rows, 0);
            }
            auto id = writer->allocate_segment_id();
            if (!id.has_value()) {
                return id.error();
            }
            int64_t bytes = 0;
            return writer->flush_memtable(&block, id.value(), &bytes);
        };

        // A visible higher sequence really deletes row 0 of each incoming segment.
        // This exercises load bitmap production and its row-ID conversion, not a synthetic bitmap.
        auto history_ctx = ctx;
        history_ctx.rowset_id = l_engine->next_rowset_id();
        history_ctx.enable_segcompaction = false;
        history_ctx.version = {0, 1};
        auto history_result = RowsetFactory::create_rowset_writer(*l_engine, history_ctx, false);
        ASSERT_TRUE(history_result.has_value()) << history_result.error();
        auto history_writer = std::move(history_result).value();
        for (int seg = 0; seg < segment_rows.size(); ++seg) {
            ASSERT_EQ(Status::OK(), flush(history_writer.get(), seg, 1, 100));
        }
        RowsetSharedPtr history;
        ASSERT_EQ(Status::OK(), history_writer->build(history));
        ASSERT_EQ(Status::OK(), std::static_pointer_cast<Tablet>(ctx.tablet)->add_rowset(history));
        auto ids = std::make_shared<RowsetIdUnorderedSet>();
        ids->insert(history->rowset_id());
        auto bitmap = std::make_shared<DeleteBitmap>(ctx.tablet_id);
        ctx.mow_context = std::make_shared<MowContext>(
                1, 1, ids, std::vector<RowsetSharedPtr> {history}, bitmap);
        ctx.load_cancel_status = std::make_shared<AtomicStatus>();
        auto result = RowsetFactory::create_rowset_writer(*l_engine, ctx, false);
        ASSERT_TRUE(result.has_value()) << result.error();
        auto writer = std::move(result).value();
        auto* beta = static_cast<BetaRowsetWriter*>(writer.get());
        ASSERT_NE(beta->_calc_delete_bitmap_token, nullptr);

        CountDownLatch entered(1);
        CountDownLatch release(1);
        CountDownLatch pool_blocked(2);
        CountDownLatch first_compacted(1);
        CountDownLatch second_compacted(1);
        std::atomic<bool> first_handoff {true};
        auto* bitmap_pool = l_engine->calc_delete_bitmap_executor_for_load()->_thread_pool.get();
        std::vector<std::unique_ptr<CountDownLatch>> completed;
        for (size_t seg = 0; seg < segment_rows.size(); ++seg) {
            completed.push_back(std::make_unique<CountDownLatch>(1));
        }
        auto* sync = SyncPoint::get_instance();
        const bool sync_was_enabled = sync->get_enable();
        SyncPoint::CallbackGuard pause_guard;
        SyncPoint::CallbackGuard complete_guard;
        SyncPoint::CallbackGuard handoff_guard;
        std::thread pending_flush;
        Status flush_status;
        const bool before_submit =
                pause == BitmapPause::BEFORE_SUBMIT || pause == BitmapPause::CANCEL_SUBMIT;
        // Installed after the thread object: every fatal assertion releases before joining.
        Defer cleanup {[&] {
            release.count_down();
            if (pending_flush.joinable()) {
                pending_flush.join();
            }
            beta->cancel_calc_delete_bitmap(Status::Cancelled("bitmap test cleanup"));
            bitmap_pool->wait();
            // Join even a completion hook after the writer's in-flight flag was cleared.
            l_engine->_seg_compaction_thread_pool->wait();
            {
                std::lock_guard lock(beta->_is_doing_segcompaction_lock);
                EXPECT_FALSE(beta->_is_doing_segcompaction);
                // If the handoff regression strands the flag, fail the assertion above but
                // do not strand the fixture's destructor after all actual tasks have drained.
                beta->_is_doing_segcompaction = false;
                beta->_segcompacting_cond.notify_all();
            }
            EXPECT_EQ(beta->_segcompaction_status, OK);
            if (!sync_was_enabled) {
                sync->disable_processing();
            }
        }};
        sync->set_call_back(
                before_submit ? "BaseBetaRowsetWriter::_generate_delete_bitmap:before_submit"
                              : "BaseBetaRowsetWriter::_generate_delete_bitmap:before_build_tmp",
                [&](auto&& args) {
                    const auto segment_id = before_submit ? *try_any_cast<int32_t*>(args[1])
                                                          : *try_any_cast<const int32_t*>(args[1]);
                    if (try_any_cast<BaseBetaRowsetWriter*>(args[0]) == beta &&
                        segment_id == blocked_segment) {
                        entered.count_down();
                        EXPECT_TRUE(release.wait_for(std::chrono::seconds(30)));
                    }
                },
                &pause_guard);
        sync->set_call_back(
                "BetaRowsetWriter::_on_segment_ready:finished",
                [&](auto&& args) {
                    if (try_any_cast<BetaRowsetWriter*>(args[0]) == beta) {
                        completed[*try_any_cast<uint32_t*>(args[1])]->count_down();
                    }
                },
                &complete_guard);
        if (pause == BitmapPause::HANDOFF) {
            sync->set_call_back(
                    "SegcompactionWorker::compact_segments:after_completion",
                    [&](auto&& args) {
                        if (try_any_cast<SegcompactionWorker*>(args[0]) !=
                            beta->_segcompaction_worker.get()) {
                            return;
                        }
                        if (first_handoff.exchange(false)) {
                            first_compacted.count_down();
                            EXPECT_TRUE(release.wait_for(std::chrono::seconds(30)));
                        } else {
                            second_compacted.count_down();
                        }
                    },
                    &handoff_guard);
        }
        sync->enable_processing();
        if (pause == BitmapPause::DROP_QUEUED) {
            auto resource_ctx = thread_context()->resource_ctx();
            for (int i = 0; i < 2; ++i) {
                ASSERT_EQ(Status::OK(), bitmap_pool->submit_func([&, resource_ctx] {
                    SCOPED_ATTACH_TASK(resource_ctx);
                    pool_blocked.count_down();
                    EXPECT_TRUE(release.wait_for(std::chrono::seconds(30)));
                }));
            }
            ASSERT_TRUE(pool_blocked.wait_for(std::chrono::seconds(10)));
        }

        for (int seg = 0; seg < segment_rows.size(); ++seg) {
            if (before_submit && seg == blocked_segment) {
                auto resource_ctx = thread_context()->resource_ctx();
                pending_flush = std::thread([&, seg, resource_ctx] {
                    SCOPED_ATTACH_TASK(resource_ctx);
                    flush_status = flush(writer.get(), seg, segment_rows[seg], 1);
                });
                ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
            } else {
                ASSERT_EQ(Status::OK(), flush(writer.get(), seg, segment_rows[seg], 1));
                if (pause == BitmapPause::DROP_QUEUED) {
                    continue; // Every real bitmap callback remains queued behind the two blockers.
                } else if (seg == blocked_segment) {
                    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
                } else {
                    ASSERT_TRUE(completed[seg]->wait_for(std::chrono::seconds(10)));
                }
            }
            if (early_rename && seg == 3) {
                ASSERT_EQ(Status::OK(), beta->_wait_flying_segcompaction());
                ASSERT_EQ(beta->_segcompacted_point, 3);
                ASSERT_EQ(beta->_num_segcompacted, 1);
            }
            if (pause == BitmapPause::HANDOFF && seg == 3) {
                ASSERT_TRUE(first_compacted.wait_for(std::chrono::seconds(10)));
                EXPECT_TRUE(beta->_segcompaction_worker->_is_compacting_state_mutable);
            }
            if (pause == BitmapPause::HANDOFF && seg == 6) {
                // The second worker must finish while the first worker is still at its
                // completion hook. A late acceptance store would make it skip as cancelled.
                ASSERT_TRUE(second_compacted.wait_for(std::chrono::seconds(10)));
            }
        }

        if (pause == BitmapPause::HANDOFF) {
            EXPECT_EQ(beta->_segcompacted_point, 6);
            EXPECT_EQ(beta->_num_segcompacted, 2);
            release.count_down();
            ASSERT_EQ(Status::OK(), beta->_calc_delete_bitmap_token->wait());
            ASSERT_NO_FATAL_FAILURE(
                    verify_variant_mow_rowset(writer.get(), schema, ctx, segment_rows, 2));
            return;
        }

        // Later flushes have finished (their callbacks too, except for DROP_QUEUED).
        // No timeout/sleep proves absence of compaction: check the real source and statistics.
        ASSERT_EQ(Status::OK(), beta->_wait_flying_segcompaction());
        EXPECT_EQ(beta->_num_segment, segment_rows.size());
        EXPECT_EQ(beta->_num_ready_segments, blocked_segment);
        const bool merged_prefix = early_rename || blocked_segment == 3;
        EXPECT_EQ(beta->_segcompacted_point, merged_prefix ? 3 : 0);
        EXPECT_EQ(beta->_num_segcompacted, merged_prefix ? 1 : 0);
        auto source_path =
                local_segment_path(ctx.tablet_path, ctx.rowset_id.to_string(), blocked_segment);
        EXPECT_TRUE(std::filesystem::exists(source_path));
        {
            std::lock_guard lock(beta->_segid_statistics_map_mutex);
            ASSERT_EQ(beta->_segid_statistics_map.at(blocked_segment).row_num,
                      segment_rows[blocked_segment]);
        }
        EXPECT_EQ(bitmap->get({ctx.rowset_id, blocked_segment, DeleteBitmap::TEMP_VERSION_COMMON}),
                  nullptr);

        const auto cancelled = Status::Cancelled("cancelled before bitmap submission");
        if (pause == BitmapPause::CANCEL_SUBMIT) {
            // There is no queued callback for this segment yet. Shutdown must reject its
            // later submit with the original reason, without waiting on any readiness latch.
            ctx.load_cancel_status->update(cancelled);
            beta->cancel_calc_delete_bitmap(cancelled);
        } else if (pause == BitmapPause::DROP_QUEUED) {
            // This is the underlying shutdown, without CalcDeleteBitmapToken::cancel setting
            // a failure. There are no running callbacks on this token, so it returns immediately.
            beta->_calc_delete_bitmap_token->_thread_token->shutdown();
        } else if (pause == BitmapPause::FAIL_BUILD) {
            ASSERT_EQ(Status::OK(), io::global_local_filesystem()->delete_file(source_path));
        }
        if (pause == BitmapPause::BUSY_SELECTOR) {
            // Model a selector that saw the incomplete prefix and still owns the flag
            // when the last callback arrives. No worker can be queued at this point.
            test::set_config(config::max_segment_num_per_rowset, 4);
            ASSERT_FALSE(beta->_is_doing_segcompaction.exchange(true));
        }
        release.count_down();
        if (pending_flush.joinable()) {
            pending_flush.join();
            EXPECT_EQ(flush_status.to_string(),
                      (pause == BitmapPause::CANCEL_SUBMIT ? cancelled : Status::OK()).to_string());
        }
        auto bitmap_status = beta->_calc_delete_bitmap_token->wait();
        if (pause == BitmapPause::DROP_QUEUED) {
            ASSERT_EQ(Status::OK(), bitmap_status);
            RowsetSharedPtr rowset;
            auto st = writer->build(rowset);
            EXPECT_TRUE(st.is<SERVICE_UNAVAILABLE>()) << st;
            EXPECT_NE(st.to_string().find("discarded before completion"), std::string::npos);
            EXPECT_EQ(rowset, nullptr);
            EXPECT_EQ(beta->_num_ready_segments, 0);
            EXPECT_EQ(beta->_num_segcompacted, 0);
            return;
        }
        if (pause == BitmapPause::FAIL_BUILD || pause == BitmapPause::CANCEL_SUBMIT) {
            EXPECT_FALSE(bitmap_status.ok());
            if (pause == BitmapPause::CANCEL_SUBMIT) {
                EXPECT_EQ(bitmap_status.to_string(), cancelled.to_string());
            }
            RowsetSharedPtr rowset;
            EXPECT_EQ(writer->build(rowset).to_string(), bitmap_status.to_string());
            EXPECT_EQ(rowset, nullptr);
            EXPECT_EQ(beta->_num_ready_segments, blocked_segment);
            EXPECT_EQ(beta->_num_segcompacted, 0);
            return;
        }
        if (pause == BitmapPause::BUSY_SELECTOR) {
            beta->_is_doing_segcompaction = false;
            EXPECT_EQ(beta->_num_ready_segments, 4);
            EXPECT_EQ(beta->_num_segcompacted, 0);
        }
        ASSERT_EQ(Status::OK(), bitmap_status);
        ASSERT_EQ(Status::OK(), beta->_wait_flying_segcompaction());
        if (early_rename) {
            // The large segment 4 and isolated segment 5 were renamed before build().
            EXPECT_EQ(beta->_segcompacted_point, 6);
            EXPECT_EQ(beta->_num_segcompacted, 4);
            EXPECT_FALSE(std::filesystem::exists(
                    local_segment_path(ctx.tablet_path, ctx.rowset_id.to_string(), 5)));
            EXPECT_FALSE(std::filesystem::exists(
                    local_segment_path(ctx.tablet_path, ctx.rowset_id.to_string(), 4)));
        }
        ASSERT_NO_FATAL_FAILURE(
                verify_variant_mow_rowset(writer.get(), schema, ctx, segment_rows, 1));
    }

    // Assert physical values and independently expected bitmap relocation for every output row.
    // NOLINTNEXTLINE(readability-function-cognitive-complexity)
    void verify_variant_mow_rowset(RowsetWriter* writer, const TabletSchemaSPtr& schema,
                                   const RowsetWriterContext& ctx,
                                   const std::vector<int>& segment_rows, int compacted_groups) {
        const auto& bitmap = ctx.mow_context->delete_bitmap;
        RowsetSharedPtr rowset;
        ASSERT_EQ(Status::OK(), writer->build(rowset));
        ASSERT_EQ(rowset->num_segments(), segment_rows.size() - 2 * compacted_groups);
        std::vector<segment_v2::SegmentSharedPtr> segments;
        ASSERT_EQ(Status::OK(),
                  std::static_pointer_cast<BetaRowset>(rowset)->load_segments(&segments));
        for (int pos = 0; pos < segments.size(); ++pos) {
            EXPECT_EQ(segments[pos]->id(), pos);
            EXPECT_EQ(segments[pos]->num_rows(),
                      pos < compacted_groups ? 12 : segment_rows[pos + 2 * compacted_groups]);
            const auto* deleted =
                    bitmap->get({ctx.rowset_id, pos, DeleteBitmap::TEMP_VERSION_COMMON});
            ASSERT_NE(deleted, nullptr);
            EXPECT_EQ(deleted->cardinality(), pos < compacted_groups ? 3 : 1);
            EXPECT_TRUE(deleted->contains(0));
            if (pos < compacted_groups) {
                EXPECT_TRUE(deleted->contains(4));
                EXPECT_TRUE(deleted->contains(8));
            }
        }
        for (int old_id = rowset->num_segments(); old_id < segment_rows.size(); ++old_id) {
            EXPECT_EQ(bitmap->get({ctx.rowset_id, old_id, DeleteBitmap::TEMP_VERSION_COMMON}),
                      nullptr);
            EXPECT_FALSE(std::filesystem::exists(
                    local_segment_path(ctx.tablet_path, ctx.rowset_id.to_string(), old_id)));
        }
        std::vector<std::pair<int32_t, std::string>> rows;
        ASSERT_NO_FATAL_FAILURE(read_all_rows(rowset, schema, &rows));
        ASSERT_EQ(rows.size(), std::accumulate(segment_rows.begin(), segment_rows.end(), 0));
        int offset = 0;
        for (int seg = 0; seg < segment_rows.size(); ++seg) {
            for (int row = 0; row < segment_rows[seg]; ++row, ++offset) {
                EXPECT_EQ(rows[offset].first, seg * 1000 + row);
                rapidjson::Document actual;
                rapidjson::Document expected;
                actual.Parse(rows[offset].second.c_str());
                expected.Parse(variant_json(seg, row).c_str());
                ASSERT_FALSE(actual.HasParseError()) << rows[offset].second;
                EXPECT_TRUE(actual == expected) << rows[offset].second;
            }
        }
    }

    struct VariantTestOptions {
        bool global_enabled = true;
        bool writer_enabled = true;
        bool external_meta = false;
        int sparse_shards = 1;
        InvertedIndexStorageFormatPB index_format = InvertedIndexStorageFormatPB::V2;
        bool with_indexes = true;
        bool early_rename = false;
        bool values_index = false;
        std::vector<int> segment_rows = {12, 12, 12, 12, 12, 12};
        std::vector<int> compacted_rows = {36, 12, 12, 12};
    };

    // Keep the scenario and its assertions together; GTest assertion expansions dominate complexity.
    // NOLINTNEXTLINE(readability-function-cognitive-complexity, readability-function-size)
    void compact_variant_and_read(const VariantTestOptions& test) {
        test::set_config(config::enable_segcompaction, test.global_enabled);
        test::set_config(config::segcompaction_batch_size, 4);
        test::set_config(config::segcompaction_candidate_max_rows, 100);
        // Ordinary columns following VARIANT occupy another vertical group.
        test::set_config(config::vertical_compaction_num_columns_per_group, 1);
        test::set_config(config::enable_write_index_searcher_cache, true);
        ExecEnv::GetInstance()->set_inverted_index_searcher_cache(nullptr);
        _inverted_index_searcher_cache.reset(
                InvertedIndexSearcherCache::create_global_instance(32 * 1024 * 1024, 1));
        ExecEnv::GetInstance()->set_inverted_index_searcher_cache(
                _inverted_index_searcher_cache.get());

        auto tablet_schema = std::make_shared<TabletSchema>();
        create_tablet_schema(tablet_schema, DUP_KEYS, 3);
        TabletSchemaPB schema_pb;
        tablet_schema->to_schema_pb(&schema_pb);
        if (test.external_meta) {
            schema_pb.set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);
        }
        schema_pb.set_inverted_index_storage_format(test.index_format);
        for (int cid : {2, 3}) {
            auto* col = schema_pb.mutable_column(cid);
            col->set_type("VARIANT");
            col->set_is_nullable(true);
            col->set_aggregation("NONE");
            col->clear_default_value();
            col->set_variant_max_subcolumns_count(1);
            col->set_variant_serialize_type(VariantSerializeTypePB::VARIANT_SERIALIZE_V2);
            col->set_variant_sparse_hash_shard_count(test.sparse_shards);
        }
        auto* typed = schema_pb.mutable_column(2)->add_children_columns();
        typed->set_unique_id(-1);
        typed->set_name("typed");
        typed->set_type("BIGINT");
        typed->set_is_nullable(true);
        typed->set_pattern_type(PatternTypePB::MATCH_NAME);
        auto* index = schema_pb.add_index();
        index->set_index_id(3);
        index->set_index_name("variant_index");
        index->set_index_type(IndexType::INVERTED);
        index->add_col_unique_id(3);
        if (test.values_index) {
            auto* values = schema_pb.add_index();
            values->set_index_id(4);
            values->set_index_name("variant_values_index");
            values->set_index_type(IndexType::INVERTED);
            values->add_col_unique_id(3);
            (*values->mutable_properties())["variant_index_scope"] = "values";
            (*values->mutable_properties())["parser"] = "english";
        }
        if (!test.with_indexes) {
            schema_pb.clear_index();
        }
        tablet_schema->init_from_pb(schema_pb);
        const auto original_schema = tablet_schema->to_key();
        TabletSchema::SubColumnInfo typed_info;
        ASSERT_TRUE(
                variant_util::generate_sub_column_info(*tablet_schema, 3, "typed", &typed_info));
        ASSERT_EQ(typed_info.indexes.size(), test.with_indexes ? 1 : 0);

        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);
        writer_context.enable_segcompaction = test.writer_enabled;
        writer_context.write_type = DataWriteType::TYPE_DIRECT;
        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        ASSERT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto* beta_writer = static_cast<BetaRowsetWriter*>(rowset_writer.get());

        const int num_segments = test.segment_rows.size();
        const int total_rows =
                std::accumulate(test.segment_rows.begin(), test.segment_rows.end(), 0);
        const bool compact = test.global_enabled && test.writer_enabled;
        std::map<int, std::string> expected;
        std::vector<std::string> source_index_cache_keys;
        std::vector<std::string> old_v1_paths;
        std::vector<std::string> renamed_index_cache_keys;
        // BE_TEST limits the cache to two entries. Pin the seeded entries so
        // absence after rename proves invalidation rather than LRU eviction.
        std::vector<InvertedIndexCacheHandle> pinned_searchers;
        auto segment_path = [&](int seg) {
            return local_segment_path(lTestDir, writer_context.rowset_id.to_string(), seg);
        };
        auto index_path = [&](int seg) {
            return InvertedIndexDescriptor::get_index_file_path_v2(
                    InvertedIndexDescriptor::get_index_file_path_prefix(segment_path(seg)));
        };
        auto index_cache_key = [&](int seg, int64_t id, const std::string& suffix) {
            return InvertedIndexDescriptor::get_index_file_cache_key(
                    InvertedIndexDescriptor::get_index_file_path_prefix(segment_path(seg)), id,
                    suffix);
        };
        auto expect_cache_absent = [&](const std::vector<std::string>& keys) {
            for (const auto& key : keys) {
                InvertedIndexCacheHandle handle;
                EXPECT_FALSE(InvertedIndexSearcherCache::instance()->lookup(
                        InvertedIndexSearcherCache::CacheKey(key), &handle))
                        << key;
            }
        };
        for (int seg = 0; seg < num_segments; ++seg) {
            SCOPED_TRACE(seg);
            const int rows_per_segment = test.segment_rows[seg];
            auto block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            auto json = ColumnString::create();
            auto other_json = ColumnString::create();
            for (int row = 0; row < rows_per_segment; ++row) {
                int key = row * 10 + seg;
                columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                columns[1]->insert_data(reinterpret_cast<const char*>(&seg), sizeof(seg));
                columns[4]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                std::string value;
                if (row < 8) {
                    // "moving" is dense in even segments and sparse in odd ones. Its
                    // type also changes, so neither source's physical schema suffices.
                    value = fmt::format(R"({{"typed":{})", key);
                    if (seg % 2 == 0 || row == 0) {
                        value += seg % 2 == 0 ? fmt::format(R"(,"moving":{})", key)
                                              : fmt::format(R"(,"moving":"s{}")", key);
                    }
                    if (seg % 2 != 0 || row == 0) {
                        value += fmt::format(R"(,"hot":{})", key + 100);
                    }
                    if (test.values_index && key == 1) {
                        value += R"(,"token":"zebra")";
                    }
                    if (row == 1) {
                        value += R"(,"nested":{"leaf":"value"},"array":[1,null,3])";
                    }
                    value += "}";
                } else if (row == 8) {
                    value = "{}"; // All paths missing.
                } else if (row == 9) {
                    value = R"({"moving":null})"; // Flat storage omits null leaves, as on the load path.
                } else if (row == 10) {
                    value = R"({"nested":{"leaf":"only"}})";
                } else {
                    value = "{}"; // SQL NULL is represented by the outer null map below.
                }
                json->insert_data(value.data(), value.size());
                expected[key] = row == 9 ? "{}" : value;
                // A second parent exercises root-only scalar storage in another group.
                auto other = std::to_string(key + 1000);
                other_json->insert_data(other.data(), other.size());
            }
            for (int cid : {2, 3}) {
                auto& nullable = assert_cast<ColumnNullable&>(*columns[cid]);
                auto& variant = assert_cast<ColumnVariantV2&>(nullable.get_nested_column());
                VariantUtil::insert_json_rows(variant, cid == 2 ? *json : *other_json);
                nullable.get_null_map_data().resize_fill(rows_per_segment, 0);
                nullable.get_null_map_data()[rows_per_segment - 1] = 1;
            }
            ASSERT_TRUE(add_block_with_columns(rowset_writer.get(), &block, &columns).ok());
            ASSERT_TRUE(rowset_writer->flush().ok());
            // Join the actual asynchronously submitted job; do not let build() cancel it.
            ASSERT_TRUE(beta_writer->_wait_flying_segcompaction().ok());
            if (seg == 2) {
                // Inspect real source segments before the fourth flush triggers compaction.
                for (int source : {0, 1}) {
                    segment_v2::SegmentSharedPtr segment;
                    ASSERT_TRUE(beta_writer->_load_noncompacted_segment(segment, source).ok());
                    std::shared_ptr<segment_v2::VariantColumnReader> variant_reader;
                    StorageReadOptions opts(_stats);
                    ASSERT_TRUE(segment->get_variant_root_reader(tablet_schema->column(2), opts,
                                                                 &variant_reader)
                                        .ok());
                    ASSERT_TRUE(variant_reader->load_external_meta_once().ok());
                    EXPECT_EQ(variant_reader->get_stats()->subcolumns_non_null_size.contains(
                                      "moving"),
                              source == 0);
                    EXPECT_EQ(variant_reader->exist_in_sparse_column(PathInData("moving")),
                              source == 1);
                    std::unordered_set<std::string> typed_paths;
                    variant_reader->get_typed_paths(&typed_paths);
                    EXPECT_TRUE(typed_paths.contains("typed"));
                    // SNII has no write-time CLucene searcher preload.
                    if (test.with_indexes && !test.early_rename &&
                        test.index_format != InvertedIndexStorageFormatPB::SNII) {
                        // Also cover sources already closed before compaction: their
                        // materialized path names must survive releasing the directories.
                        ASSERT_TRUE(beta_writer->_idx_files.finish_close(source).ok());
                        auto key = index_cache_key(source, 3,
                                                   typed_info.indexes[0]->get_index_suffix());
                        InvertedIndexCacheHandle handle;
                        EXPECT_TRUE(InvertedIndexSearcherCache::instance()->lookup(
                                InvertedIndexSearcherCache::CacheKey(key), &handle));
                        source_index_cache_keys.push_back(key);
                        pinned_searchers.push_back(std::move(handle));
                        // Segment zero is reused for the output, segment one must disappear.
                        if (source == 1 && test.index_format == InvertedIndexStorageFormatPB::V1) {
                            for (const auto& [id, suffix] :
                                 beta_writer->_idx_files.get_index_ids(source)) {
                                auto path = InvertedIndexDescriptor::get_index_file_path_v1(
                                        InvertedIndexDescriptor::get_index_file_path_prefix(
                                                segment_path(source)),
                                        id, suffix);
                                ASSERT_TRUE(std::filesystem::exists(path)) << path;
                                old_v1_paths.push_back(path);
                            }
                            ASSERT_FALSE(old_v1_paths.empty());
                        }
                    }
                }
            }
            if (seg == 3 && compact && test.segment_rows[0] == 12 &&
                test.compacted_rows != test.segment_rows) {
                EXPECT_EQ(beta_writer->_segcompacted_point, 3);
                EXPECT_EQ(beta_writer->_num_segcompacted, 1);
                expect_cache_absent(source_index_cache_keys);
                for (const auto& path : old_v1_paths) {
                    EXPECT_FALSE(std::filesystem::exists(path)) << path;
                }
            }
            if (test.early_rename && seg == 5) {
                ASSERT_EQ(beta_writer->_segcompacted_point, 3);
                ASSERT_EQ(beta_writer->_num_segcompacted, 1);
                // The next flush skips large segment 3 and lone small segment 4.
                // Warm real per-path searchers without finishing these writers.
                for (int source : {3, 4}) {
                    ASSERT_TRUE(std::filesystem::exists(segment_path(source)));
                    if (!test.with_indexes) {
                        continue;
                    }
                    if (test.index_format == InvertedIndexStorageFormatPB::SNII) {
                        ASSERT_TRUE(std::filesystem::exists(index_path(source)));
                        continue;
                    }
                    auto& writer = beta_writer->index_file_writers().at(source);
                    ASSERT_TRUE(writer->add_into_searcher_cache().ok());
                    const auto& suffix = typed_info.indexes[0]->get_index_suffix();
                    ASSERT_FALSE(suffix.empty());
                    auto src_key = index_cache_key(source, 3, suffix);
                    auto dst_key = index_cache_key(source - 2, 3, suffix);
                    InvertedIndexCacheHandle handle;
                    ASSERT_TRUE(InvertedIndexSearcherCache::instance()->lookup(
                            InvertedIndexSearcherCache::CacheKey(src_key), &handle))
                            << src_key;
                    // Simulate a stale entry left by the old destination segment,
                    // using a real VARIANT path absent from the tablet schema.
                    InvertedIndexCacheHandle dst_handle;
                    InvertedIndexSearcherCache::instance()->insert(
                            InvertedIndexSearcherCache::CacheKey(dst_key),
                            new segment_v2::CluceneSearcherCacheValue(
                                    assert_cast<segment_v2::CluceneSearcherCacheValue*>(
                                            handle.get_index_cache_value())
                                            ->searcher,
                                    handle.get_index_cache_value()->size, UnixMillis()),
                            &dst_handle);
                    pinned_searchers.push_back(std::move(handle));
                    pinned_searchers.push_back(std::move(dst_handle));
                    renamed_index_cache_keys.push_back(src_key);
                    renamed_index_cache_keys.push_back(dst_key);
                }
                for (const auto& key : renamed_index_cache_keys) {
                    InvertedIndexCacheHandle handle;
                    ASSERT_TRUE(InvertedIndexSearcherCache::instance()->lookup(
                            InvertedIndexSearcherCache::CacheKey(key), &handle))
                            << key;
                }
            }
            if (test.early_rename && seg == 6) {
                // Assert actual selector renames before build(), not merely a final
                // segment count. Segment 5 remains for build's last-segments path.
                ASSERT_EQ(beta_writer->_segcompacted_point, 5);
                ASSERT_EQ(beta_writer->_num_segcompacted, 3);
                EXPECT_FALSE(std::filesystem::exists(segment_path(3)));
                EXPECT_FALSE(std::filesystem::exists(segment_path(4)));
                for (int target : {1, 2}) {
                    segment_v2::SegmentSharedPtr segment;
                    ASSERT_TRUE(beta_writer->_load_noncompacted_segment(segment, target).ok());
                    EXPECT_EQ(segment->num_rows(), test.segment_rows[target + 2]);
                    if (test.index_format == InvertedIndexStorageFormatPB::SNII) {
                        EXPECT_FALSE(std::filesystem::exists(index_path(target + 2)));
                        ASSERT_TRUE(std::filesystem::exists(index_path(target)));
                        segment_v2::IndexFileReader moved(
                                io::global_local_filesystem(),
                                std::string(InvertedIndexDescriptor::get_index_file_path_prefix(
                                        segment_path(target))),
                                test.index_format);
                        ASSERT_TRUE(moved.init().ok());
                        auto bkd = moved.open_snii_bkd_index(
                                typed_info.indexes[0].get(), nullptr,
                                static_cast<uint32_t>(segment->num_rows()));
                        ASSERT_TRUE(bkd.has_value()) << bkd.error();
                    }
                }
                expect_cache_absent(renamed_index_cache_keys);
            }
        }

        RowsetSharedPtr rowset;
        auto st = rowset_writer->build(rowset);
        ASSERT_TRUE(st.ok()) << st;
        const auto& expected_rows = compact ? test.compacted_rows : test.segment_rows;
        EXPECT_EQ(rowset->num_segments(), expected_rows.size());
        EXPECT_EQ(rowset->num_rows(), total_rows);
        EXPECT_EQ(tablet_schema->to_key(), original_schema);
        // Build closes the same collection again. Successful finish must neither
        // reopen old paths nor republish their searchers.
        ASSERT_TRUE(beta_writer->_idx_files.finish_close().ok());
        if (test.early_rename) {
            // Segment 3's path is now reused by original segment 5, but neither
            // renamed writer may publish a searcher for its old path.
            expect_cache_absent(renamed_index_cache_keys);
        }
        std::vector<segment_v2::SegmentSharedPtr> segments;
        ASSERT_TRUE(std::static_pointer_cast<BetaRowset>(rowset)->load_segments(&segments).ok());
        ASSERT_EQ(segments.size(), rowset->num_segments());
        // Open a generated typed-path index in every output segment, including plain
        // segments renamed after the compacted prefix. V1 uses a file per path.
        for (const auto& segment : segments) {
            if (test.external_meta) {
                ASSERT_NO_FATAL_FAILURE(check_external_footer(segment));
            }
            EXPECT_EQ(segment->num_rows(), expected_rows.at(segment->id()));
            if (!test.with_indexes) {
                continue;
            }
            auto path = local_segment_path(lTestDir, writer_context.rowset_id.to_string(),
                                           segment->id());
            segment_v2::IndexFileReader index_reader(
                    io::global_local_filesystem(),
                    std::string(InvertedIndexDescriptor::get_index_file_path_prefix(path)),
                    test.index_format);
            ASSERT_TRUE(index_reader.init().ok());
            if (test.index_format == InvertedIndexStorageFormatPB::SNII) {
                auto searcher = index_reader.open_snii_bkd_index(
                        typed_info.indexes[0].get(), nullptr,
                        static_cast<uint32_t>(segment->num_rows()));
                ASSERT_TRUE(searcher.has_value()) << searcher.error();
                ASSERT_NE(searcher.value()->reader, nullptr);
                if (test.values_index) {
                    const auto indexes = tablet_schema->inverted_indexes();
                    const auto values = std::ranges::find_if(
                            indexes, [](const auto* idx) { return idx->index_id() == 4; });
                    ASSERT_NE(values, indexes.end());
                    auto values_reader = index_reader.open_snii_index(*values);
                    ASSERT_TRUE(values_reader.has_value()) << values_reader.error();
                    EXPECT_EQ(values_reader.value()->stats().doc_count, segment->num_rows());
                    EXPECT_GT(values_reader.value()->stats().indexed_doc_count, 0);
                    if (segment->id() == 0) {
                        // The first three inputs interleave as 0,1,2,10,11,12,...
                        std::vector<uint32_t> hits;
                        ASSERT_TRUE(snii::query::term_query(**values_reader, "zebra", &hits).ok());
                        EXPECT_EQ(hits, std::vector<uint32_t> {1});
                        int64_t key = 11;
                        std::string encoded;
                        get_key_coder(FieldType::OLAP_FIELD_TYPE_BIGINT)
                                ->full_encode_ascending(&key, &encoded);
                        roaring::Roaring rows;
                        ASSERT_TRUE((*searcher)
                                            ->reader->lookup_many({snii::Slice(encoded)}, &rows)
                                            .ok());
                        EXPECT_EQ(rows.cardinality(), 1);
                        EXPECT_TRUE(rows.contains(4));
                    }
                }
                continue;
            }
            auto directory = index_reader.open(typed_info.indexes[0].get());
            ASSERT_TRUE(directory.has_value()) << directory.error();
            segment_v2::BKDIndexSearcherBuilder builder;
            auto searcher = builder.get_index_searcher(directory->get());
            ASSERT_TRUE(searcher.has_value()) << searcher.error();
            EXPECT_GT(builder.get_reader_size(), 0);
        }

        RowsetReaderContext read_context;
        read_context.reader_type = ReaderType::READER_QUERY;
        read_context.need_ordered_result = true;
        read_context.stats = &_stats;
        std::vector<uint32_t> return_columns = {0, 1, 2, 3, 4};
        auto read_schema = std::make_shared<ReadSchema>(
                project_columns_by_ordinal(tablet_schema->columns(), return_columns));
        ASSERT_TRUE(read_schema->init_from_tablet_schema(*tablet_schema, false).ok());
        read_context.read_schema = read_schema;
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rowset->create_reader(&reader).ok());
        ASSERT_TRUE(reader->init(&read_context).ok());
        int rows_read = 0;
        std::set<int> seen;
        bool eof = false;
        while (!eof) {
            auto block = read_schema->create_read_block();
            st = reader->next_batch(&block);
            ASSERT_TRUE(st.ok() || st.is<END_OF_FILE>()) << st;
            eof = st.is<END_OF_FILE>();
            for (int row = 0; row < block.rows(); ++row) {
                int key = (*block.get_by_position(0).column)[row].get<TYPE_INT>();
                ASSERT_TRUE(seen.insert(key).second);
                EXPECT_EQ((*block.get_by_position(1).column)[row].get<TYPE_INT>(), key % 10);
                EXPECT_EQ(block.get_by_position(4).column->get_int(row), key);
                for (int cid : {2, 3}) {
                    const auto& nullable =
                            assert_cast<const ColumnNullable&>(*block.get_by_position(cid).column);
                    EXPECT_EQ(nullable.is_null_at(row),
                              key / 10 == test.segment_rows.at(key % 10) - 1);
                    if (nullable.is_null_at(row)) {
                        continue;
                    }
                    const auto& variant =
                            assert_cast<const ColumnVariantV2&>(nullable.get_nested_column());
                    std::string actual = DataTypeVariantV2().to_string(variant, row);
                    std::string wanted = cid == 2 ? expected.at(key) : std::to_string(key + 1000);
                    rapidjson::Document actual_doc;
                    rapidjson::Document wanted_doc;
                    actual_doc.Parse(actual.c_str());
                    wanted_doc.Parse(wanted.c_str());
                    ASSERT_FALSE(actual_doc.HasParseError()) << actual;
                    ASSERT_FALSE(wanted_doc.HasParseError()) << wanted;
                    EXPECT_TRUE(actual_doc == wanted_doc)
                            << "key=" << key << " column=" << cid << " actual=" << actual
                            << " expected=" << wanted;
                }
                ++rows_read;
            }
        }
        EXPECT_EQ(rows_read, total_rows);
    }

private:
    std::unique_ptr<BaseStorageEngine> _previous_storage_engine =
            std::move(ExecEnv::GetInstance()->_storage_engine);
    std::unique_ptr<DataDir> _data_dir;
    InvertedIndexSearcherCache* const _previous_searcher_cache =
            ExecEnv::GetInstance()->get_inverted_index_searcher_cache();
    std::unique_ptr<InvertedIndexSearcherCache> _inverted_index_searcher_cache;
};

// Keep every file under this suite's own working directory.
DORIS_TEST_SUITE_CONFIG(SegCompactionTest) {
    config::enable_segcompaction = true;
    // One bitmap can be held while the other callbacks finish, even on a single-core host.
    config::calc_delete_bitmap_for_load_max_thread = 2;
    config::segcompaction_num_threads = 2;
    config::tablet_map_shard_size = 1;
    config::txn_map_shard_size = 1;
    config::txn_shard_size = 1;
    config::inverted_index_fd_number_limit_percent = 0;
    config::storage_root_path =
            std::filesystem::current_path().string() + "/ut_dir/SegCompactionTest";
}

TEST_F(SegCompactionTest, VariantThenRead) {
    compact_variant_and_read({});
}

TEST_F(SegCompactionTest, VariantReplaceIfNotNull) {
    test::set_config(config::segcompaction_batch_size, 3);
    auto schema = create_variant_tablet_schema(true);
    TabletSchemaPB pb;
    schema->to_schema_pb(&pb);
    pb.set_keys_type(AGG_KEYS);
    pb.mutable_column(1)->set_aggregation("REPLACE_IF_NOT_NULL");
    schema->init_from_pb(pb);

    RowsetWriterContext ctx;
    create_rowset_writer_context(schema, &ctx);
    ctx.write_type = DataWriteType::TYPE_DIRECT;
    auto result = RowsetFactory::create_rowset_writer(*l_engine, ctx, false);
    ASSERT_TRUE(result.has_value()) << result.error();
    auto writer = std::move(result).value();
    auto flush = [&](int32_t first_key, const std::vector<std::string>& documents,
                     bool last_is_null) {
        auto block = schema->create_storage_block();
        {
            auto guard = block.mutate_columns_scoped();
            auto& columns = guard.mutable_columns();
            auto& keys = assert_cast<ColumnInt32&>(*columns[0]);
            auto& values = assert_cast<ColumnNullable&>(*columns[1]);
            for (size_t i = 0; i < documents.size(); ++i) {
                keys.insert_value(first_key++);
            }
            VariantUtil::insert_json_rows(assert_cast<ColumnVariantV2&>(values.get_nested_column()),
                                          documents);
            values.get_null_map_data().resize_fill(documents.size(), 0);
            values.get_null_map_data().back() = last_is_null;
        }
        return flush_variant_segment(*writer, block);
    };

    // Key 1 replaces the entire document. Key 2 keeps the old value across a SQL NULL.
    ASSERT_EQ(Status::OK(), flush(1, {R"({"a":1})", R"({"a":3})"}, false));
    ASSERT_EQ(Status::OK(), flush(1, {R"({"b":2})", "{}"}, true));
    // The selector leaves the newest segment out of the compaction batch.
    ASSERT_EQ(Status::OK(), flush(3, {R"({"a":4})"}, false));

    RowsetSharedPtr rowset;
    ASSERT_EQ(Status::OK(), writer->build(rowset));
    ASSERT_EQ(2, rowset->num_segments());
    std::vector<std::pair<int32_t, std::string>> rows;
    ASSERT_NO_FATAL_FAILURE(read_all_rows(rowset, schema, &rows));
    const std::vector<std::string> expected = {R"({"b":2})", R"({"a":3})", R"({"a":4})"};
    ASSERT_EQ(expected.size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(static_cast<int32_t>(i + 1), rows[i].first);
        expect_variant_json(rows[i].second, expected[i]);
    }
}

TEST_F(SegCompactionTest, VariantSequenceMapKeepsIndependentWinners) {
    test::set_config(config::segcompaction_batch_size, 3);
    auto schema = create_variant_sequence_map_schema();
    ASSERT_TRUE(schema->has_seq_map());
    RowsetWriterContext ctx;
    create_rowset_writer_context(schema, &ctx);
    ctx.write_type = DataWriteType::TYPE_DIRECT;
    ctx.segments_overlap = OVERLAPPING;
    auto result = RowsetFactory::create_rowset_writer(*l_engine, ctx, false);
    ASSERT_TRUE(result.has_value()) << result.error();
    auto writer = std::move(result).value();
    auto flush = [&](const std::string& v, int s1, int w, int s2) {
        auto block = schema->create_storage_block();
        {
            auto guard = block.mutate_columns_scoped();
            auto& columns = guard.mutable_columns();
            assert_cast<ColumnInt32&>(*columns[0]).insert_value(1);
            auto& values = assert_cast<ColumnNullable&>(*columns[1]);
            VariantUtil::insert_json_rows(assert_cast<ColumnVariantV2&>(values.get_nested_column()),
                                          {v});
            values.get_null_map_data().push_back(0);
            assert_cast<ColumnInt32&>(*columns[2]).insert_value(s1);
            assert_cast<ColumnInt32&>(*columns[3]).insert_value(w);
            assert_cast<ColumnInt32&>(*columns[4]).insert_value(s2);
        }
        return flush_variant_segment(*writer, block);
    };
    // The first two segments would be compacted together. Neither row wins both groups.
    ASSERT_EQ(Status::OK(), flush(R"({"a":1})", 10, 100, 1));
    ASSERT_EQ(Status::OK(), flush(R"({"a":2})", 1, 200, 10));
    ASSERT_EQ(Status::OK(), flush(R"({"a":3})", 0, 300, 0));
    RowsetSharedPtr rowset;
    ASSERT_EQ(Status::OK(), writer->build(rowset));
    ASSERT_EQ(3, rowset->num_segments());

    check_sequence_map_winners(ctx, rowset);
}

TEST_F(SegCompactionTest, VariantMowBitmapBeforeMerge) {
    check_variant_mow_bitmap_lifetime(1, BitmapPause::BEFORE_BUILD);
}

TEST_F(SegCompactionTest, VariantMowPendingTailDoesNotBlockReadyPrefix) {
    check_variant_mow_bitmap_lifetime(3, BitmapPause::BEFORE_BUILD);
}

TEST_F(SegCompactionTest, VariantMowBitmapBeforeLargeRename) {
    check_variant_mow_bitmap_lifetime(4, BitmapPause::BEFORE_BUILD, true);
}

TEST_F(SegCompactionTest, VariantMowBitmapBeforeIsolatedRename) {
    check_variant_mow_bitmap_lifetime(5, BitmapPause::BEFORE_BUILD, true);
}

TEST_F(SegCompactionTest, VariantMowBitmapBeforeSubmit) {
    check_variant_mow_bitmap_lifetime(1, BitmapPause::BEFORE_SUBMIT);
}

TEST_F(SegCompactionTest, VariantMowBitmapFailure) {
    check_variant_mow_bitmap_lifetime(1, BitmapPause::FAIL_BUILD);
}

TEST_F(SegCompactionTest, VariantMowBitmapCancelBeforeSubmit) {
    check_variant_mow_bitmap_lifetime(1, BitmapPause::CANCEL_SUBMIT);
}

TEST_F(SegCompactionTest, VariantMowBitmapQueuedShutdown) {
    check_variant_mow_bitmap_lifetime(0, BitmapPause::DROP_QUEUED);
}

TEST_F(SegCompactionTest, VariantMowBitmapCompletionHandoff) {
    check_variant_mow_bitmap_lifetime(-1, BitmapPause::HANDOFF);
}

TEST_F(SegCompactionTest, LastBitmapRetriesBusySelectorAtSegmentLimit) {
    check_variant_mow_bitmap_lifetime(2, BitmapPause::BUSY_SELECTOR);
}

TEST_F(SegCompactionTest, VariantValueReaderFailureDiscardsPartialOutput) {
    test::set_config(config::inverted_index_ram_dir_enable, false);
    std::vector<std::string> staging_dirs;
    auto* sync = SyncPoint::get_instance();
    const bool was_enabled = sync->get_enable();
    std::string partial_path;
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "SegcompactionWorker::reader_initialized",
            [&](auto&& args) {
                auto* status = try_any_cast<Status*>(args[2]);
                if (!*try_any_cast<bool*>(args[1]) && status->ok()) {
                    auto* worker = try_any_cast<SegcompactionWorker*>(args[0]);
                    partial_path = worker->get_file_writer()->path().string();
                    EXPECT_TRUE(std::filesystem::exists(partial_path));
                    collect_key_staging_dirs(worker, &staging_dirs);
                    *status =
                            Status::InternalError("injected value reader failure after key group");
                }
            },
            &guard);
    sync->enable_processing();
    Defer cleanup {[&] {
        if (!was_enabled) {
            sync->disable_processing();
        }
    }};
    // The first group wrote pages, but all original rows and indexes must remain readable.
    compact_variant_and_read(
            {.segment_rows = {12, 12, 12, 12}, .compacted_rows = {12, 12, 12, 12}});
    ASSERT_EQ(staging_dirs.size(), 2);
    for (const auto& dir : staging_dirs) {
        EXPECT_FALSE(std::filesystem::exists(dir)) << dir;
    }
    ASSERT_FALSE(partial_path.empty());
    EXPECT_FALSE(std::filesystem::exists(partial_path));
    EXPECT_FALSE(std::filesystem::exists(InvertedIndexDescriptor::get_index_file_path_v2(
            InvertedIndexDescriptor::get_index_file_path_prefix(partial_path))));
}

TEST_F(SegCompactionTest, VariantMarkerLikeKeysRemainLogical) {
    check_variant_sparse_rewrite(DUP_KEYS, 12, 10000, 1,
                                 R"({"__DORIS_VARIANT_SPARSE__":{"b0":1}})");
}

TEST_F(SegCompactionTest, VariantMarkerSubstringDoesNotSelectMapStatistics) {
    check_variant_sparse_rewrite(DUP_KEYS, 12, 10000, 1,
                                 R"({"metric__DORIS_VARIANT_SPARSE__backup":3})");
}

TEST_F(SegCompactionTest, VariantV3PromotesMarkerSubstring) {
    check_variant_sparse_rewrite(DUP_KEYS, 102, 10000, 1,
                                 R"({"metric__DORIS_VARIANT_SPARSE__backup":3})",
                                 RewriteLayout::PROMOTE_V3);
}

TEST_F(SegCompactionTest, VariantV2PromotesLogicalDocMarker) {
    check_variant_sparse_rewrite(DUP_KEYS, 102, 10000, 1,
                                 R"({"fake":{"__DORIS_VARIANT_DOC_VALUE__":{"b0":5}}})",
                                 RewriteLayout::PROMOTE_V2);
}

TEST_F(SegCompactionTest, VariantSparseBucketWinsOverSameNamedDenseLeaf) {
    check_variant_sparse_rewrite(DUP_KEYS, 12, 10000, 4,
                                 R"({"__DORIS_VARIANT_SPARSE__":{"b0":1}})");
}

TEST_F(SegCompactionTest, VariantDocBucketWinsOverSameNamedDenseLeaf) {
    check_variant_sparse_rewrite(DUP_KEYS, 12, 10000, 1,
                                 R"({"__DORIS_VARIANT_DOC_VALUE__":{"b0":1}})", RewriteLayout::DOC);
}

TEST_F(SegCompactionTest, VariantMultipleReadBlocks) {
    check_variant_sparse_rewrite(DUP_KEYS, 8192, 10000, 1);
}

TEST_F(SegCompactionTest, VariantWithoutSparsePathStatistics) {
    check_variant_sparse_rewrite(DUP_KEYS, 12, 0, 4);
}

TEST_F(SegCompactionTest, VariantUniqueKeyNullableValues) {
    check_variant_sparse_rewrite(UNIQUE_KEYS, 12, 10000, 1);
}

TEST_F(SegCompactionTest, VariantExternalMetaAndSparseBuckets) {
    compact_variant_and_read({.external_meta = true, .sparse_shards = 4});
}

TEST_F(SegCompactionTest, VariantV1Indexes) {
    compact_variant_and_read({.index_format = InvertedIndexStorageFormatPB::V1});
}

TEST_F(SegCompactionTest, VariantGlobalDisabled) {
    compact_variant_and_read({.global_enabled = false});
}

TEST_F(SegCompactionTest, VariantWriterDisabled) {
    compact_variant_and_read({.writer_enabled = false});
}

TEST_F(SegCompactionTest, VariantEarlyRenameV1) {
    compact_variant_and_read({.index_format = InvertedIndexStorageFormatPB::V1,
                              .early_rename = true,
                              .segment_rows = {12, 12, 12, 112, 12, 112, 12},
                              .compacted_rows = {36, 112, 12, 112, 12}});
}

TEST_F(SegCompactionTest, VariantEarlyRenameV2) {
    compact_variant_and_read({.early_rename = true,
                              .segment_rows = {12, 12, 12, 112, 12, 112, 12},
                              .compacted_rows = {36, 112, 12, 112, 12}});
}

TEST_F(SegCompactionTest, VariantEarlyRenameWithoutIndexes) {
    compact_variant_and_read({.with_indexes = false,
                              .early_rename = true,
                              .segment_rows = {12, 12, 12, 112, 12, 112, 12},
                              .compacted_rows = {36, 112, 12, 112, 12}});
}

TEST_F(SegCompactionTest, VariantSkippedSegmentsKeepNames) {
    compact_variant_and_read(
            {.segment_rows = {112, 12, 112, 12, 112}, .compacted_rows = {112, 12, 112, 12, 112}});
}

TEST_F(SegCompactionTest, VariantV3Indexes) {
    compact_variant_and_read({.index_format = InvertedIndexStorageFormatPB::V3});
}

TEST_F(SegCompactionTest, VariantSniiValuesIndex) {
    compact_variant_and_read(
            {.index_format = InvertedIndexStorageFormatPB::SNII, .values_index = true});
}

TEST_F(SegCompactionTest, VariantEarlyRenameSnii) {
    compact_variant_and_read({.index_format = InvertedIndexStorageFormatPB::SNII,
                              .early_rename = true,
                              .segment_rows = {12, 12, 12, 112, 12, 112, 12},
                              .compacted_rows = {36, 112, 12, 112, 12}});
}

TEST_F(SegCompactionTest, VariantEarlyRenameV3) {
    compact_variant_and_read({.index_format = InvertedIndexStorageFormatPB::V3,
                              .early_rename = true,
                              .segment_rows = {12, 12, 12, 112, 12, 112, 12},
                              .compacted_rows = {36, 112, 12, 112, 12}});
}

// A segcompaction failure that is not one of the retryable ones (out of memory, reader or
// writer init) terminates the write job, and build() must surface that instead of returning
// a rowset built on top of a failed compaction. The row-count check is the cheapest fatal
// failure to provoke: SegcompactionWorker::_check_correctness reports CHECK_LINES_ERROR,
// which falls through to the fatal branch of SegcompactionWorker::compact_segments.
//
// build() reports SEGCOMPACTION_FAILED rather than CHECK_LINES_ERROR because the worker
// hands the writer a bare error code, losing the original status. That is existing
// behavior; this test pins the failure reaching build(), not the code it arrives as.
DORIS_TEST_CONFIG(SegCompactionTest, FatalSegcompactionFailsBuild) {
    config::segcompaction_candidate_max_rows = 10;
    config::segcompaction_batch_size = 2;
    config::enable_debug_points = true;
}

TEST_F(SegCompactionTest, FatalSegcompactionFailsBuild) {
    DebugPoints::instance()->add("SegcompactionWorker._check_correctness_wrong_sum_src_row");
    Defer defer([]() {
        DebugPoints::instance()->remove("SegcompactionWorker._check_correctness_wrong_sum_src_row");
    });

    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, DUP_KEYS);

    RowsetWriterContext writer_context;
    create_rowset_writer_context(tablet_schema, &writer_context);
    auto writer_result = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
    ASSERT_TRUE(writer_result.has_value()) << writer_result.error();
    auto rowset_writer = std::move(writer_result).value();

    for (int segment_id = 0; segment_id < 3; ++segment_id) {
        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        for (uint32_t column_id = 0; column_id < columns.size(); ++column_id) {
            const uint32_t value = segment_id + column_id;
            columns[column_id]->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
        }
        ASSERT_TRUE(add_block_with_columns(rowset_writer.get(), &block, &columns).ok());
        ASSERT_TRUE(rowset_writer->flush().ok());
    }

    // build() cancels a segcompaction that has not started yet, and a cancelled one never hits
    // the injected failure, so wait until the job has run and recorded it.
    auto* beta_rowset_writer = dynamic_cast<BetaRowsetWriter*>(rowset_writer.get());
    ASSERT_NE(beta_rowset_writer, nullptr);
    for (int i = 0; i < 10000 && beta_rowset_writer->_segcompaction_status.load() == OK; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_NE(beta_rowset_writer->_segcompaction_status.load(), OK) << "segcompaction never ran";

    RowsetSharedPtr rowset;
    const auto status = rowset_writer->build(rowset);
    EXPECT_FALSE(status.ok()) << "expected the fatal segcompaction to fail the build";
    EXPECT_EQ(status.code(), SEGCOMPACTION_FAILED) << status;
}

DORIS_TEST_CONFIG(SegCompactionTest, SegCompactionThenRead) {
    config::segcompaction_candidate_max_rows = 6000; // set threshold above rows_per_segment
    config::segcompaction_batch_size = 10;
}

TEST_F(SegCompactionTest, SegCompactionThenRead) {
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, DUP_KEYS);

    RowsetSharedPtr rowset;
    const int num_segments = 15;
    const uint32_t rows_per_segment = 4096;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);

        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto& beta_writer = static_cast<BetaRowsetWriter&>(*rowset_writer);
        EXPECT_EQ(Status::OK(), s);

        // for segment "i", row "rid"
        // k1 := rid*10 + i
        // k2 := k1 * 10
        // k3 := rid
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        }

        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        const auto rowset_name = writer_context.rowset_id.to_string();
        std::vector<std::string> ls;
        ls.push_back(rowset_name + "_0.dat");
        ls.push_back(rowset_name + "_1.dat");
        ls.push_back(rowset_name + "_2.dat");
        ls.push_back(rowset_name + "_3.dat");
        ls.push_back(rowset_name + "_4.dat");
        ls.push_back(rowset_name + "_5.dat");
        ls.push_back(rowset_name + "_6.dat");
        ls.push_back(rowset_name + "_0.idx");
        ls.push_back(rowset_name + "_1.idx");
        ls.push_back(rowset_name + "_2.idx");
        ls.push_back(rowset_name + "_3.idx");
        ls.push_back(rowset_name + "_4.idx");
        ls.push_back(rowset_name + "_5.idx");
        ls.push_back(rowset_name + "_6.idx");
        EXPECT_TRUE(check_dir(ls));
    }

    { // read
        RowsetReaderContext reader_context;
        // use this type to avoid cache from other ut
        reader_context.reader_type = ReaderType::READER_CUMULATIVE_COMPACTION;
        reader_context.need_ordered_result = true;
        std::vector<uint32_t> return_columns = {0, 1, 2};
        auto read_schema = std::make_shared<ReadSchema>(
                project_columns_by_ordinal(tablet_schema->columns(), return_columns));
        reader_context.read_schema = read_schema;
        EXPECT_TRUE(read_schema
                            ->init_from_tablet_schema(*tablet_schema,
                                                      /*merge_by_sequence_mapping=*/false)
                            .ok());
        reader_context.stats = &_stats;

        // without predicates
        {
            RowsetReaderSharedPtr rowset_reader;
            create_and_init_rowset_reader(rowset.get(), reader_context, &rowset_reader);

            uint32_t num_rows_read = 0;
            bool eof = false;
            while (!eof) {
                auto output_block = std::make_shared<Block>(read_schema->create_read_block());
                std::vector<bool> row_is_same;
                BlockWithSameBit block_with_same_bit {.block = output_block.get(),
                                                      .same_bit = row_is_same};
                s = rowset_reader->next_batch(&block_with_same_bit);
                if (s != Status::OK()) {
                    eof = true;
                }
                EXPECT_GT(output_block->rows(), 0);
                EXPECT_EQ(return_columns.size(), output_block->columns());
                for (int i = 0; i < output_block->rows(); ++i) {
                    ColumnPtr col0 = output_block->get_by_position(0).column;
                    ColumnPtr col1 = output_block->get_by_position(1).column;
                    ColumnPtr col2 = output_block->get_by_position(2).column;
                    auto field1 = (*col0)[i];
                    auto field2 = (*col1)[i];
                    auto field3 = (*col2)[i];
                    uint32_t k1 = *reinterpret_cast<uint32_t*>((char*)(&field1));
                    uint32_t k2 = *reinterpret_cast<uint32_t*>((char*)(&field2));
                    uint32_t v3 = *reinterpret_cast<uint32_t*>((char*)(&field3));
                    EXPECT_EQ(100 * v3 + k2, k1);
                    num_rows_read++;
                }
                output_block->clear();
            }
            EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
            EXPECT_EQ(rowset->rowset_meta()->num_rows(), num_rows_read);
            EXPECT_EQ(num_rows_read, num_segments * rows_per_segment);
            auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowset);
            std::vector<uint32_t> segment_num_rows;
            OlapReaderStatistics stats;
            EXPECT_TRUE(beta_rowset->get_segment_num_rows(&segment_num_rows, false, &stats).ok());
            size_t total_num_rows = 0;
            for (const auto& i : segment_num_rows) {
                total_num_rows += i;
            }
            EXPECT_EQ(total_num_rows, num_rows_read);
        }
    }
}

DORIS_TEST_CONFIG(SegCompactionTest, SegCompactionInterleaveWithBig_ooooOOoOooooooooO) {
    config::segcompaction_candidate_max_rows = 6000; // set threshold above rows_per_segment
    // Use the batch size assumed by this case's expected segment layout.
    config::segcompaction_batch_size = 10;
}

TEST_F(SegCompactionTest, SegCompactionInterleaveWithBig_ooooOOoOooooooooO) {
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, DUP_KEYS);

    RowsetSharedPtr rowset;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);

        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto& beta_writer = static_cast<BetaRowsetWriter&>(*rowset_writer);
        EXPECT_EQ(Status::OK(), s);

        // for segment "i", row "rid"
        // k1 := rid*10 + i
        // k2 := k1 * 10
        // k3 := 4096 * i + rid
        int num_segments = 4;
        uint32_t rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 2;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 1;
        rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 8;
        rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        }
        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        }

        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        const auto rowset_name = writer_context.rowset_id.to_string();
        std::vector<std::string> ls;
        // ooooOOoOooooooooO
        ls.push_back(rowset_name + "_0.dat"); // oooo
        ls.push_back(rowset_name + "_1.dat"); // O
        ls.push_back(rowset_name + "_2.dat"); // O
        ls.push_back(rowset_name + "_3.dat"); // o
        ls.push_back(rowset_name + "_4.dat"); // O
        ls.push_back(rowset_name + "_5.dat"); // oooooooo
        ls.push_back(rowset_name + "_6.dat"); // O
        ls.push_back(rowset_name + "_0.idx"); // oooo
        ls.push_back(rowset_name + "_1.idx"); // O
        ls.push_back(rowset_name + "_2.idx"); // O
        ls.push_back(rowset_name + "_3.idx"); // o
        ls.push_back(rowset_name + "_4.idx"); // O
        ls.push_back(rowset_name + "_5.idx"); // oooooooo
        ls.push_back(rowset_name + "_6.idx"); // O
        EXPECT_TRUE(check_dir(ls));
    }
}

DORIS_TEST_CONFIG(SegCompactionTest, SegCompactionInterleaveWithBig_OoOoO) {
    config::segcompaction_candidate_max_rows = 6000; // set threshold above
    config::segcompaction_batch_size = 5;
}

TEST_F(SegCompactionTest, SegCompactionInterleaveWithBig_OoOoO) {
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, DUP_KEYS);

    RowsetSharedPtr rowset;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);

        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto& beta_writer = static_cast<BetaRowsetWriter&>(*rowset_writer);
        EXPECT_EQ(Status::OK(), s);

        // for segment "i", row "rid"
        // k1 := rid*10 + i
        // k2 := k1 * 10
        // k3 := 4096 * i + rid
        int num_segments = 1;
        uint32_t rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 1;
        rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 1;
        rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
        }
        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + i;
                uint32_t k2 = i;
                uint32_t k3 = rid;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        }

        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        const auto rowset_name = writer_context.rowset_id.to_string();
        std::vector<std::string> ls;
        ls.push_back(rowset_name + "_0.dat"); // O
        ls.push_back(rowset_name + "_1.dat"); // o
        ls.push_back(rowset_name + "_2.dat"); // O
        ls.push_back(rowset_name + "_3.dat"); // o
        ls.push_back(rowset_name + "_4.dat"); // O
        ls.push_back(rowset_name + "_0.idx"); // O
        ls.push_back(rowset_name + "_1.idx"); // o
        ls.push_back(rowset_name + "_2.idx"); // O
        ls.push_back(rowset_name + "_3.idx"); // o
        ls.push_back(rowset_name + "_4.idx"); // O
        EXPECT_TRUE(check_dir(ls));
    }
}

DORIS_TEST_CONFIG(SegCompactionTest, SegCompactionThenReadUniqueTableSmall) {
    config::segcompaction_candidate_max_rows = 6000; // set threshold above rows_per_segment
    config::segcompaction_batch_size = 3;
}

TEST_F(SegCompactionTest, SegCompactionThenReadUniqueTableSmall) {
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, UNIQUE_KEYS);

    RowsetSharedPtr rowset;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);

        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto& beta_writer = static_cast<BetaRowsetWriter&>(*rowset_writer);
        EXPECT_EQ(Status::OK(), s);

        uint32_t k1 = 0;
        uint32_t k2 = 0;
        uint32_t k3 = 0;

        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        // segment#0
        k1 = k2 = 1;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 4;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 6;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        // segment#1
        k1 = k2 = 2;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 4;
        k3 = 2;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 6;
        k3 = 2;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#2
        k1 = k2 = 3;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 6;
        k3 = 3;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 9;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#3
        k1 = k2 = 4;
        k3 = 3;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 9;
        k3 = 2;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 12;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#4
        k1 = k2 = 25;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#5
        k1 = k2 = 26;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        const auto rowset_name = writer_context.rowset_id.to_string();
        std::vector<std::string> ls;
        ls.push_back(rowset_name + "_0.dat");
        ls.push_back(rowset_name + "_1.dat");
        ls.push_back(rowset_name + "_2.dat");
        ls.push_back(rowset_name + "_3.dat");
        ls.push_back(rowset_name + "_0.idx");
        ls.push_back(rowset_name + "_1.idx");
        ls.push_back(rowset_name + "_2.idx");
        ls.push_back(rowset_name + "_3.idx");
        EXPECT_TRUE(check_dir(ls));
    }

    { // read
        RowsetReaderContext reader_context;
        // use this type to avoid cache from other ut
        reader_context.reader_type = ReaderType::READER_CUMULATIVE_COMPACTION;
        reader_context.need_ordered_result = true;
        std::vector<uint32_t> return_columns = {0, 1, 2};
        auto read_schema = std::make_shared<ReadSchema>(
                project_columns_by_ordinal(tablet_schema->columns(), return_columns));
        reader_context.read_schema = read_schema;
        EXPECT_TRUE(read_schema
                            ->init_from_tablet_schema(*tablet_schema,
                                                      /*merge_by_sequence_mapping=*/false)
                            .ok());
        reader_context.stats = &_stats;
        reader_context.is_unique = true;

        // without predicates
        {
            RowsetReaderSharedPtr rowset_reader;
            create_and_init_rowset_reader(rowset.get(), reader_context, &rowset_reader);

            uint32_t num_rows_read = 0;
            bool eof = false;
            while (!eof) {
                auto output_block = std::make_shared<Block>(read_schema->create_read_block());
                std::vector<bool> row_is_same;
                BlockWithSameBit block_with_same_bit {.block = output_block.get(),
                                                      .same_bit = row_is_same};
                s = rowset_reader->next_batch(&block_with_same_bit);
                if (s != Status::OK()) {
                    eof = true;
                }
                EXPECT_GT(output_block->rows(), 0);
                EXPECT_EQ(return_columns.size(), output_block->columns());
                for (int i = 0; i < output_block->rows(); ++i) {
                    ColumnPtr col0 = output_block->get_by_position(0).column;
                    ColumnPtr col1 = output_block->get_by_position(1).column;
                    ColumnPtr col2 = output_block->get_by_position(2).column;
                    auto field1 = (*col0)[i];
                    auto field2 = (*col1)[i];
                    auto field3 = (*col2)[i];
                    uint32_t k1 = *reinterpret_cast<uint32_t*>((char*)(&field1));
                    uint32_t k2 = *reinterpret_cast<uint32_t*>((char*)(&field2));
                    uint32_t v3 = *reinterpret_cast<uint32_t*>((char*)(&field3));
                    std::cout << "k1 k2 k3: " << k1 << " " << k2 << " " << v3 << std::endl;
                    num_rows_read++;
                }
                output_block->clear();
            }
            EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
            // duplicated keys between segments are counted duplicately
            // so actual read by rowset reader is less or equal to it
            EXPECT_GE(rowset->rowset_meta()->num_rows(), num_rows_read);
            auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowset);
            std::vector<uint32_t> segment_num_rows;
            OlapReaderStatistics stats;
            EXPECT_TRUE(beta_rowset->get_segment_num_rows(&segment_num_rows, false, &stats).ok());
            size_t total_num_rows = 0;
            for (const auto& i : segment_num_rows) {
                total_num_rows += i;
            }
            EXPECT_GE(total_num_rows, num_rows_read);
        }
    }
}

DORIS_TEST_CONFIG(SegCompactionTest, CreateSegCompactionWriter) {
    config::segcompaction_candidate_max_rows = 6000; // set threshold above rows_per_segment
    config::segcompaction_batch_size = 3;
}

TEST_F(SegCompactionTest, CreateSegCompactionWriter) {
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);

    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0, "INT",
                     "key");
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1, "STRING",
                     "v1");
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10002, "v2_index", 2, "STRING",
                     "v2", true);
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10003, "v3_index", 3, "INT",
                     "v3");

    tablet_schema.reset(new TabletSchema);
    tablet_schema->init_from_pb(schema_pb);
    RowsetSharedPtr rowset;
    {
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);
        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto beta_rowset_writer = dynamic_cast<BetaRowsetWriter*>(rowset_writer.get());
        EXPECT_TRUE(beta_rowset_writer != nullptr);
        std::unique_ptr<segment_v2::VerticalSegmentWriter> writer = nullptr;
        auto status = beta_rowset_writer->create_segment_writer_for_segcompaction(&writer, 0, 1,
                                                                                  writer_context);
        EXPECT_TRUE(beta_rowset_writer != nullptr);
        EXPECT_TRUE(status == Status::OK());
        int64_t inverted_index_file_size = 0;
        status = writer->close_inverted_index(&inverted_index_file_size);
        EXPECT_TRUE(status == Status::OK());
        EXPECT_TRUE(inverted_index_file_size == 0);
    }
}

TEST_F(SegCompactionTest, DirectLoadCompactionPreservesIndexDeferral) {
    for (bool defer : {true, false}) {
        TabletSchemaPB pb;
        pb.set_keys_type(KeysType::DUP_KEYS);
        pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
        pb.set_skip_write_index_on_load(defer);
        construct_column(pb.add_column(), pb.add_index(), 10000, "scalar_idx", 0, "INT", "value");
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        RowsetWriterContext load;
        create_rowset_writer_context(schema, &load);
        load.write_type = DataWriteType::TYPE_DIRECT;
        auto res = RowsetFactory::create_rowset_writer(*l_engine, load, false);
        ASSERT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto* beta = static_cast<BetaRowsetWriter*>(rowset_writer.get());
        auto rewrite = load;
        rewrite.write_type = DataWriteType::TYPE_COMPACTION;
        std::unique_ptr<segment_v2::VerticalSegmentWriter> writer;
        ASSERT_TRUE(beta->create_segment_writer_for_segcompaction(&writer, 0, 1, rewrite).ok());
        segment_v2::ColumnWriterOptions opts;
        writer->_init_inverted_indexes(schema->column(0), schema, opts);
        EXPECT_FALSE(opts.is_direct_load);
        EXPECT_EQ(opts.need_inverted_index, !defer);
        EXPECT_EQ(opts.inverted_indexes.empty(), defer);
    }
}

DORIS_TEST_CONFIG(SegCompactionTest, SegCompactionThenReadAggTableSmall) {
    config::segcompaction_candidate_max_rows = 6000; // set threshold above rows_per_segment
    config::segcompaction_batch_size = 3;
}

TEST_F(SegCompactionTest, SegCompactionThenReadAggTableSmall) {
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema, AGG_KEYS);

    RowsetSharedPtr rowset;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);

        auto res = RowsetFactory::create_rowset_writer(*l_engine, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();
        auto& beta_writer = static_cast<BetaRowsetWriter&>(*rowset_writer);
        EXPECT_EQ(Status::OK(), s);

        uint32_t k1 = 0;
        uint32_t k2 = 0;
        uint32_t k3 = 0;

        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        // segment#0
        k1 = k2 = 1;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 4;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 6;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        // segment#1
        k1 = k2 = 2;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 4;
        k3 = 2;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 6;
        k3 = 2;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#2
        k1 = k2 = 3;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 6;
        k3 = 3;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 9;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#3
        k1 = k2 = 4;
        k3 = 3;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 9;
        k3 = 2;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        k1 = k2 = 12;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#4
        k1 = k2 = 25;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        // segment#5
        k1 = k2 = 26;
        k3 = 1;
        columns[0]->insert_data((const char*)&k1, sizeof(k1));
        columns[1]->insert_data((const char*)&k2, sizeof(k2));
        columns[2]->insert_data((const char*)&k3, sizeof(k3));

        s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        EXPECT_TRUE(s.ok());
        s = rowset_writer->flush();
        EXPECT_EQ(Status::OK(), s);
        ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());

        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        const auto rowset_name = writer_context.rowset_id.to_string();
        std::vector<std::string> ls;
        ls.push_back(rowset_name + "_0.dat");
        ls.push_back(rowset_name + "_1.dat");
        ls.push_back(rowset_name + "_2.dat");
        ls.push_back(rowset_name + "_3.dat");
        ls.push_back(rowset_name + "_0.idx");
        ls.push_back(rowset_name + "_1.idx");
        ls.push_back(rowset_name + "_2.idx");
        ls.push_back(rowset_name + "_3.idx");
        EXPECT_TRUE(check_dir(ls));
    }

    { // read
        RowsetReaderContext reader_context;
        // use this type to avoid cache from other ut
        reader_context.reader_type = ReaderType::READER_CUMULATIVE_COMPACTION;
        reader_context.need_ordered_result = true;
        std::vector<uint32_t> return_columns = {0, 1, 2};
        auto read_schema = std::make_shared<ReadSchema>(
                project_columns_by_ordinal(tablet_schema->columns(), return_columns));
        reader_context.read_schema = read_schema;
        EXPECT_TRUE(read_schema
                            ->init_from_tablet_schema(*tablet_schema,
                                                      /*merge_by_sequence_mapping=*/false)
                            .ok());
        reader_context.stats = &_stats;
        // reader_context.is_unique = true;

        // without predicates
        {
            RowsetReaderSharedPtr rowset_reader;
            create_and_init_rowset_reader(rowset.get(), reader_context, &rowset_reader);

            uint32_t num_rows_read = 0;
            bool eof = false;
            while (!eof) {
                auto output_block = std::make_shared<Block>(read_schema->create_read_block());
                std::vector<bool> row_is_same;
                BlockWithSameBit block_with_same_bit {.block = output_block.get(),
                                                      .same_bit = row_is_same};
                s = rowset_reader->next_batch(&block_with_same_bit);
                if (s != Status::OK()) {
                    eof = true;
                }
                EXPECT_GT(output_block->rows(), 0);
                EXPECT_EQ(return_columns.size(), output_block->columns());
                for (int i = 0; i < output_block->rows(); ++i) {
                    ColumnPtr col0 = output_block->get_by_position(0).column;
                    ColumnPtr col1 = output_block->get_by_position(1).column;
                    ColumnPtr col2 = output_block->get_by_position(2).column;
                    auto field1 = (*col0)[i];
                    auto field2 = (*col1)[i];
                    auto field3 = (*col2)[i];
                    uint32_t k1 = *reinterpret_cast<uint32_t*>((char*)(&field1));
                    uint32_t k2 = *reinterpret_cast<uint32_t*>((char*)(&field2));
                    uint32_t v3 = *reinterpret_cast<uint32_t*>((char*)(&field3));
                    // dup keys may exist between segments, but not in single segment
                    std::cout << "k1 k2 k3: " << k1 << " " << k2 << " " << v3 << std::endl;
                    num_rows_read++;
                }
                output_block->clear();
            }
            EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
            // duplicated keys between segments are counted duplicately
            // so actual read by rowset reader is less or equal to it
            EXPECT_GE(rowset->rowset_meta()->num_rows(), num_rows_read);
            auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowset);
            std::vector<uint32_t> segment_num_rows;
            OlapReaderStatistics stats;
            EXPECT_TRUE(beta_rowset->get_segment_num_rows(&segment_num_rows, false, &stats).ok());
            size_t total_num_rows = 0;
            for (const auto& i : segment_num_rows) {
                total_num_rows += i;
            }
            EXPECT_GE(total_num_rows, num_rows_read);
        }
    }
}

// Both the ordinary-column control and VARIANT rowsets compact under the same thresholds.
TEST_F(SegCompactionTest, VariantRowsetIsSegmentCompacted) {
    // Match the control's compaction threshold to the fixture's segment size.
    test::set_config(config::segcompaction_candidate_max_rows, kVariantRowsPerSegment * 2);
    test::set_config(config::segcompaction_batch_size, 5);
    RowsetSharedPtr plain_rowset;
    ASSERT_NO_FATAL_FAILURE(write_variant_rowset(create_variant_tablet_schema(false),
                                                 /*wait_for_segcompaction=*/true, &plain_rowset));
    ASSERT_NE(plain_rowset, nullptr);
    EXPECT_LT(plain_rowset->rowset_meta()->num_segments(), kVariantSegments);
    EXPECT_EQ(kVariantSegments * kVariantRowsPerSegment, plain_rowset->rowset_meta()->num_rows());

    auto variant_schema = create_variant_tablet_schema(true);
    RowsetSharedPtr variant_rowset;
    ASSERT_NO_FATAL_FAILURE(write_variant_rowset(variant_schema,
                                                 /*wait_for_segcompaction=*/true, &variant_rowset));
    ASSERT_NE(variant_rowset, nullptr);
    EXPECT_LT(variant_rowset->rowset_meta()->num_segments(), kVariantSegments);
    EXPECT_EQ(kVariantSegments * kVariantRowsPerSegment, variant_rowset->rowset_meta()->num_rows());

    std::vector<std::pair<int32_t, std::string>> rows;
    ASSERT_NO_FATAL_FAILURE(read_all_rows(variant_rowset, variant_schema, &rows));
    ASSERT_EQ(kVariantSegments * kVariantRowsPerSegment, rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
        ASSERT_EQ(static_cast<int32_t>(i), rows[i].first) << "row " << i;
        EXPECT_NE(rows[i].second.find(fmt::format("mark_{}_{}", i / kVariantRowsPerSegment,
                                                  i % kVariantRowsPerSegment)),
                  std::string::npos)
                << "row " << i << ": " << rows[i].second;
    }
}

} // namespace doris

// @brief Test Stub
