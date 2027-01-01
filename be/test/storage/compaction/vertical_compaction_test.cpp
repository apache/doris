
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

#include <bvar/variable.h>
#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/olap_common.pb.h>
#include <gen_cpp/olap_file.pb.h>
#include <glog/logging.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <stdint.h>
#include <unistd.h>

#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type.h"
#include "core/field.h"
#include "gtest/gtest_pred_impl.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/fs/local_file_system.h"
#include "io/io_common.h"
#include "json2pb/json_to_pb.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/compaction/merge_way_block_recorder.h"
#include "storage/delete/delete_handler.h"
#include "storage/iterator/vertical_merge_iterator.h"
#include "storage/merger.h"
#include "storage/olap_common.h"
#include "storage/olap_tuple.h"
#include "storage/options.h"
#include "storage/rowid_conversion.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/segment/segment.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/utils.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/uid_util.h"

namespace doris {
using namespace ErrorCode;

static const uint32_t MAX_PATH_LEN = 1024;
static StorageEngine* engine_ref = nullptr;

class VerticalCompactionTest : public ::testing::Test {
protected:
    void SetUp() override {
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
        auto engine = std::make_unique<StorageEngine>(options);
        engine_ref = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        _data_dir = new DataDir(*engine_ref, absolute_dir, 100000000);
        static_cast<void>(_data_dir->init());
    }
    void TearDown() override {
        SAFE_DELETE(_data_dir);
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(absolute_dir).ok());
        engine_ref = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
    }

    Status add_block_with_columns(RowsetWriter* rowset_writer, Block* block,
                                  MutableColumns* columns) {
        block->set_columns(std::move(*columns));
        auto st = rowset_writer->add_block(block);
        *columns = std::move(*block).mutate_columns();
        return st;
    }

    TabletSchemaSPtr create_schema(KeysType keys_type = DUP_KEYS, bool without_key = false) {
        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(keys_type);
        tablet_schema_pb.set_num_short_key_columns(without_key ? 0 : 1);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);

        ColumnPB* column_1 = tablet_schema_pb.add_column();
        column_1->set_unique_id(1);
        column_1->set_name("c1");
        column_1->set_type("INT");
        column_1->set_is_key(!without_key);
        column_1->set_length(4);
        column_1->set_index_length(4);
        column_1->set_is_nullable(false);
        column_1->set_is_bf_column(false);

        ColumnPB* column_2 = tablet_schema_pb.add_column();
        column_2->set_unique_id(2);
        column_2->set_name("c2");
        column_2->set_type("INT");
        column_2->set_length(4);
        column_2->set_index_length(4);
        column_2->set_is_nullable(true);
        column_2->set_is_key(false);
        column_2->set_is_nullable(false);
        column_2->set_is_bf_column(false);

        // unique table must contains the DELETE_SIGN column
        if (keys_type == UNIQUE_KEYS) {
            ColumnPB* column_3 = tablet_schema_pb.add_column();
            column_3->set_unique_id(3);
            column_3->set_name(DELETE_SIGN);
            column_3->set_type("TINYINT");
            column_3->set_length(1);
            column_3->set_index_length(1);
            column_3->set_is_nullable(false);
            column_3->set_is_key(false);
            column_3->set_is_nullable(false);
            column_3->set_is_bf_column(false);
        }

        tablet_schema->init_from_pb(tablet_schema_pb);
        return tablet_schema;
    }

    TabletSchemaSPtr create_agg_schema() {
        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(KeysType::AGG_KEYS);
        tablet_schema_pb.set_num_short_key_columns(1);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);

        ColumnPB* column_1 = tablet_schema_pb.add_column();
        column_1->set_unique_id(1);
        column_1->set_name("c1");
        column_1->set_type("INT");
        column_1->set_is_key(true);
        column_1->set_length(4);
        column_1->set_index_length(4);
        column_1->set_is_nullable(false);
        column_1->set_is_bf_column(false);

        ColumnPB* column_2 = tablet_schema_pb.add_column();
        column_2->set_unique_id(2);
        column_2->set_name("c2");
        column_2->set_type("INT");
        column_2->set_length(4);
        column_2->set_index_length(4);
        column_2->set_is_nullable(true);
        column_2->set_is_key(false);
        column_2->set_is_nullable(false);
        column_2->set_is_bf_column(false);
        column_2->set_aggregation("SUM");

        tablet_schema->init_from_pb(tablet_schema_pb);
        return tablet_schema;
    }

    RowsetWriterContext create_rowset_writer_context(TabletSchemaSPtr tablet_schema,
                                                     const SegmentsOverlapPB& overlap,
                                                     uint32_t max_rows_per_segment,
                                                     Version version) {
        RowsetWriterContext rowset_writer_context;
        rowset_writer_context.rowset_id = engine_ref->next_rowset_id();
        rowset_writer_context.rowset_type = BETA_ROWSET;
        rowset_writer_context.rowset_state = VISIBLE;
        rowset_writer_context.tablet_schema = tablet_schema;
        rowset_writer_context.tablet_path = absolute_dir + "/tablet_path";
        rowset_writer_context.version = version;
        rowset_writer_context.segments_overlap = overlap;
        rowset_writer_context.max_rows_per_segment = max_rows_per_segment;
        return rowset_writer_context;
    }

    Block create_column_block(const TabletSchemaSPtr& tablet_schema,
                              const std::vector<uint32_t>& column_ids, int32_t row_count,
                              int32_t start_value) {
        auto block = tablet_schema->create_storage_block(column_ids);
        auto columns = std::move(block).mutate_columns();
        for (int32_t i = 0; i < row_count; ++i) {
            int32_t value = start_value + i;
            columns[0]->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
        }
        block.set_columns(std::move(columns));
        return block;
    }

    void create_and_init_rowset_reader(Rowset* rowset, RowsetReaderContext& context,
                                       RowsetReaderSharedPtr* result) {
        auto s = rowset->create_reader(result);
        EXPECT_TRUE(s.ok());
        EXPECT_TRUE(*result != nullptr);

        s = (*result)->init(&context);
        EXPECT_TRUE(s.ok());
    }

    RowsetSharedPtr create_rowset(
            TabletSchemaSPtr tablet_schema, const SegmentsOverlapPB& overlap,
            std::vector<std::vector<std::tuple<int64_t, int64_t>>> rowset_data, int64_t version) {
        if (overlap == NONOVERLAPPING) {
            for (auto i = 1; i < rowset_data.size(); i++) {
                auto& last_seg_data = rowset_data[i - 1];
                auto& cur_seg_data = rowset_data[i];
                int64_t last_seg_max = std::get<0>(last_seg_data[last_seg_data.size() - 1]);
                int64_t cur_seg_min = std::get<0>(cur_seg_data[0]);
                EXPECT_LT(last_seg_max, cur_seg_min);
            }
        }
        auto writer_context = create_rowset_writer_context(tablet_schema, overlap, UINT32_MAX,
                                                           {version, version});

        auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();

        uint32_t num_rows = 0;
        for (int i = 0; i < rowset_data.size(); ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rowset_data[i].size(); ++rid) {
                int32_t c1 = std::get<0>(rowset_data[i][rid]);
                int32_t c2 = std::get<1>(rowset_data[i][rid]);
                columns[0]->insert_data((const char*)&c1, sizeof(c1));
                columns[1]->insert_data((const char*)&c2, sizeof(c2));

                if (tablet_schema->keys_type() == UNIQUE_KEYS) {
                    uint8_t num = 0;
                    columns[2]->insert_data((const char*)&num, sizeof(num));
                }
                num_rows++;
            }
            auto s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_TRUE(s.ok());
        }

        RowsetSharedPtr rowset;
        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        EXPECT_EQ(rowset_data.size(), rowset->rowset_meta()->num_segments());
        EXPECT_EQ(num_rows, rowset->rowset_meta()->num_rows());
        return rowset;
    }

    void init_rs_meta(RowsetMetaSharedPtr& rs_meta, int64_t start, int64_t end) {
        std::string json_rowset_meta = R"({
            "rowset_id": 540081,
            "tablet_id": 15673,
            "partition_id": 10000,
            "tablet_schema_hash": 567997577,
            "rowset_type": "BETA_ROWSET",
            "rowset_state": "VISIBLE",
            "empty": false
        })";
        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);
        rs_meta->init_from_pb(rowset_meta_pb);
    }

    RowsetSharedPtr create_delete_predicate(const TabletSchemaSPtr& schema,
                                            DeletePredicatePB del_pred, int64_t version) {
        RowsetMetaSharedPtr rsm(new RowsetMeta());
        init_rs_meta(rsm, version, version);
        RowsetId id;
        id.init(version * 1000);
        rsm->set_rowset_id(id);
        rsm->set_delete_predicate(std::move(del_pred));
        rsm->set_tablet_schema(schema);
        return std::make_shared<BetaRowset>(schema, rsm, "");
    }

    TabletSharedPtr create_tablet(const TabletSchema& tablet_schema,
                                  bool enable_unique_key_merge_on_write) {
        std::vector<TColumn> cols;
        std::unordered_map<uint32_t, uint32_t> col_ordinal_to_unique_id;
        for (auto i = 0; i < tablet_schema.num_columns(); i++) {
            const TabletColumn& column = tablet_schema.column(i);
            TColumn col;
            col.column_type.type = TPrimitiveType::INT;
            col.__set_column_name(column.name());
            col.__set_is_key(column.is_key());
            cols.push_back(col);
            col_ordinal_to_unique_id[i] = column.unique_id();
        }

        TTabletSchema t_tablet_schema;
        t_tablet_schema.__set_short_key_column_count(tablet_schema.num_short_key_columns());
        t_tablet_schema.__set_schema_hash(3333);
        if (tablet_schema.keys_type() == UNIQUE_KEYS) {
            t_tablet_schema.__set_keys_type(TKeysType::UNIQUE_KEYS);
        } else if (tablet_schema.keys_type() == DUP_KEYS) {
            t_tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
        } else if (tablet_schema.keys_type() == AGG_KEYS) {
            t_tablet_schema.__set_keys_type(TKeysType::AGG_KEYS);
        }
        t_tablet_schema.__set_storage_type(TStorageType::COLUMN);
        t_tablet_schema.__set_columns(cols);
        TabletMetaSharedPtr tablet_meta(
                new TabletMeta(2, 2, 2, 2, 2, 2, t_tablet_schema, 2, col_ordinal_to_unique_id,
                               UniqueId(1, 2), TTabletType::TABLET_TYPE_DISK,
                               TCompressionType::LZ4F, 0, enable_unique_key_merge_on_write));

        TabletSharedPtr tablet(new Tablet(*engine_ref, tablet_meta, _data_dir));
        static_cast<void>(tablet->init());
        bool exists = false;
        auto res = io::global_local_filesystem()->exists(tablet->tablet_path(), &exists);
        EXPECT_TRUE(res.ok() && !exists);
        res = io::global_local_filesystem()->create_directory(tablet->tablet_path());
        EXPECT_TRUE(res.ok());
        return tablet;
    }

    // all rowset's data are same
    void generate_input_data(
            uint32_t num_input_rowset, uint32_t num_segments, uint32_t rows_per_segment,
            const SegmentsOverlapPB& overlap,
            std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>>& input_data) {
        for (auto i = 0; i < num_input_rowset; i++) {
            std::vector<std::vector<std::tuple<int64_t, int64_t>>> rowset_data;
            for (auto j = 0; j < num_segments; j++) {
                std::vector<std::tuple<int64_t, int64_t>> segment_data;
                for (auto n = 0; n < rows_per_segment; n++) {
                    int64_t c1 = j * rows_per_segment + n;
                    int64_t c2 = c1 + 1;
                    segment_data.emplace_back(c1, c2);
                }
                rowset_data.emplace_back(segment_data);
            }
            input_data.emplace_back(rowset_data);
        }
    }

    // A DUP table with the INT keys k1 and k2 and `num_values` nullable value columns v0, v1, ...
    // Rowsets written without the value columns read `default_value`, or NULL if it is empty.
    TabletSchemaSPtr create_wide_schema(const std::string& value_type, int32_t value_length,
                                        int num_values, const std::string& default_value = "") {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_num_rows_per_row_block(1024);
        schema_pb.set_compress_kind(COMPRESS_NONE);
        auto add_column = [&](const std::string& name, const std::string& type, int32_t length,
                              bool is_key) {
            ColumnPB* column = schema_pb.add_column();
            column->set_unique_id(schema_pb.column_size());
            column->set_name(name);
            column->set_type(type);
            column->set_is_key(is_key);
            column->set_length(length);
            column->set_index_length(std::min(length, 20));
            column->set_is_nullable(!is_key);
            column->set_is_bf_column(false);
            if (!is_key && !default_value.empty()) {
                column->set_default_value(default_value);
            }
        };
        add_column("k1", "INT", 4, true);
        add_column("k2", "INT", 4, true);
        for (int i = 0; i < num_values; ++i) {
            add_column("v" + std::to_string(i), value_type, value_length, false);
        }
        schema_pb.set_next_column_unique_id(schema_pb.column_size() + 1);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(schema_pb);
        return schema;
    }

    // Writes rowset `way` of `ways`. k1 and k2 are both `row * ways + way`, and `append_value` adds
    // the value of every value column of a row.
    void write_way(const TabletSchemaSPtr& schema, int way, int ways, int rows,
                   const std::function<void(int, IColumn&)>& append_value,
                   RowsetReaderSharedPtr* reader) {
        auto context = create_rowset_writer_context(schema, NONOVERLAPPING, UINT32_MAX, {way, way});
        auto writer = RowsetFactory::create_rowset_writer(*engine_ref, context, true);
        ASSERT_TRUE(writer.has_value()) << writer.error();
        Block block = schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        for (int row = 0; row < rows; ++row) {
            const int32_t key = row * ways + way;
            columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
            columns[1]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
            for (size_t i = 2; i < columns.size(); ++i) {
                append_value(row, *columns[i]);
            }
        }
        ASSERT_TRUE(add_block_with_columns(writer.value().get(), &block, &columns).ok());
        ASSERT_TRUE(writer.value()->flush().ok());
        RowsetSharedPtr rowset;
        ASSERT_EQ(Status::OK(), writer.value()->build(rowset));
        ASSERT_TRUE(rowset->create_reader(reader).ok());
    }

    // Merges `ways` rowsets of `rows_per_way` rows in a base compaction. The rowsets are written with
    // `written_schema` if it is set, for example without columns that were added later. A merge that
    // may fail stores its result in `status`.
    void merge_ways(const TabletSharedPtr& tablet, const TabletSchemaSPtr& schema, int ways,
                    int rows_per_way, const std::function<void(int, IColumn&)>& append_value,
                    const std::vector<TCondition>& delete_conditions, Merger::Statistics* stats,
                    const TabletSchemaSPtr& written_schema = nullptr, Status* status = nullptr) {
        std::vector<RowsetReaderSharedPtr> readers;
        for (int way = 0; way < ways; ++way) {
            ASSERT_NO_FATAL_FAILURE(write_way(written_schema ? written_schema : schema, way, ways,
                                              rows_per_way, append_value, &readers.emplace_back()));
        }
        if (!delete_conditions.empty()) {
            DeletePredicatePB predicate;
            auto st = DeleteHandler::generate_delete_predicate(*schema, delete_conditions,
                                                               &predicate);
            ASSERT_TRUE(st.ok()) << st;
            auto rowset = create_delete_predicate(schema, std::move(predicate), ways);
            ASSERT_TRUE(rowset->create_reader(&readers.emplace_back()).ok());
        }
        auto context = create_rowset_writer_context(schema, NONOVERLAPPING, UINT32_MAX, {0, ways});
        auto writer = RowsetFactory::create_rowset_writer(*engine_ref, context, true);
        ASSERT_TRUE(writer.has_value()) << writer.error();
        auto st = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                                 *schema, readers, writer.value().get(), UINT32_MAX,
                                                 ways, stats);
        if (status != nullptr) {
            *status = st;
        } else {
            ASSERT_TRUE(st.ok()) << st;
        }
    }

    // Merges with a read error after the first block of every way, and then without it. The limits
    // are the values of compaction_memory_bytes_limit for the two merges. `max_rows` is the largest
    // block that the second merge reads for the last column group.
    void fail_and_retry(const TabletSharedPtr& tablet, const TabletSchemaSPtr& schema,
                        const TabletSchemaSPtr& written_schema, int64_t failed_limit,
                        int64_t retry_limit, size_t* max_rows) {
        constexpr int kWays = 4;
        constexpr int kRowsPerWay = 5000;
        const std::string last_group = "v5";
        auto append_value = [](int row, IColumn& column) {
            const int64_t value = row;
            column.insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
        };
        Merger::Statistics stats;
        {
            MergeWayBlockRecorder blocks;
            blocks.fail_load(last_group, kWays + 1);
            test::set_config(config::compaction_memory_bytes_limit, failed_limit);
            Status status;
            ASSERT_NO_FATAL_FAILURE(merge_ways(tablet, schema, kWays, kRowsPerWay, append_value, {},
                                               &stats, written_schema, &status));
            ASSERT_TRUE(status.is<ErrorCode::IO_ERROR>()) << status;
        }
        test::set_config(config::compaction_memory_bytes_limit, retry_limit);
        MergeWayBlockRecorder blocks;
        ASSERT_NO_FATAL_FAILURE(merge_ways(tablet, schema, kWays, kRowsPerWay, append_value, {},
                                           &stats, written_schema));
        ASSERT_EQ(blocks.group(), last_group);
        *max_rows = blocks.max_rows();
        // A merge that succeeds lifts the limit of the failed one.
        EXPECT_EQ(
                tablet->get_sample_infos(ReaderType::READER_BASE_COMPACTION).back().max_batch_size,
                0);
    }

private:
    const std::string kTestDir = "/ut_dir/vertical_compaction_test";
    std::string absolute_dir;
    DataDir* _data_dir = nullptr;
};

DORIS_TEST_SUITE_CONFIG(VerticalCompactionTest) {
    config::vertical_compaction_max_row_source_memory_mb = 1;
    config::vertical_compaction_num_columns_per_group = 5;
    config::enable_adaptive_batch_size = true;
}

TEST_F(VerticalCompactionTest, TestNonZeroSegmentIdAllocation) {
    auto tablet_schema = create_schema();
    auto writer_context =
            create_rowset_writer_context(tablet_schema, NONOVERLAPPING, UINT32_MAX, {0, 0});
    auto writer_result = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(writer_result.has_value()) << writer_result.error();
    auto rowset_writer = std::move(writer_result).value();

    EXPECT_EQ(rowset_writer->get_allocated_segment_id(), 0);
    rowset_writer->set_segment_start_id(10);
    EXPECT_EQ(rowset_writer->get_allocated_segment_id(), 10);

    std::vector<uint32_t> key_column_ids = {0};
    auto first_key_block = create_column_block(tablet_schema, key_column_ids, 8, 1);
    ASSERT_TRUE(rowset_writer->add_columns(&first_key_block, key_column_ids, true, 4, false).ok());
    EXPECT_EQ(rowset_writer->get_allocated_segment_id(), 11);

    auto second_key_block = create_column_block(tablet_schema, key_column_ids, 8, 100);
    ASSERT_TRUE(rowset_writer->add_columns(&second_key_block, key_column_ids, true, 4, false).ok());
    EXPECT_EQ(rowset_writer->get_allocated_segment_id(), 12);
    ASSERT_TRUE(rowset_writer->flush_columns(true).ok());

    std::vector<uint32_t> value_column_ids = {1};
    auto value_block = create_column_block(tablet_schema, value_column_ids, 16, 1);
    ASSERT_TRUE(rowset_writer->add_columns(&value_block, value_column_ids, false, UINT32_MAX, false)
                        .ok());
    ASSERT_TRUE(rowset_writer->flush_columns(false).ok());
    ASSERT_TRUE(rowset_writer->final_flush().ok());

    RowsetSharedPtr rowset;
    ASSERT_TRUE(rowset_writer->build(rowset).ok());
    ASSERT_NE(rowset, nullptr);
    const auto& segment_ids = rowset->rowset_meta()->segment_ids();
    ASSERT_EQ(segment_ids.size(), 2);
    EXPECT_EQ(segment_ids[0], 10);
    EXPECT_EQ(segment_ids[1], 11);
}

TEST_F(VerticalCompactionTest, TestRowSourcesBuffer) {
    RowSourcesBuffer buffer(100, absolute_dir, ReaderType::READER_CUMULATIVE_COMPACTION);
    RowSource s1(0, 0);
    RowSource s2(0, 0);
    RowSource s3(1, 1);
    RowSource s4(1, 0);
    RowSource s5(2, 0);
    RowSource s6(2, 0);
    std::vector<RowSource> tmp_row_source;
    tmp_row_source.emplace_back(s1);
    tmp_row_source.emplace_back(s2);
    tmp_row_source.emplace_back(s3);
    tmp_row_source.emplace_back(s4);
    tmp_row_source.emplace_back(s5);
    tmp_row_source.emplace_back(s6);

    EXPECT_TRUE(buffer.append(tmp_row_source).ok());
    EXPECT_EQ(buffer.total_size(), 6);
    size_t limit = 10;
    static_cast<void>(buffer.flush());
    static_cast<void>(buffer.seek_to_begin());
    EXPECT_FALSE(buffer.is_source_exhausted(0));
    EXPECT_FALSE(buffer.is_source_exhausted(1));
    EXPECT_FALSE(buffer.is_source_exhausted(2));

    int idx = -1;
    while (buffer.has_remaining().ok()) {
        if (++idx == 1) {
            EXPECT_TRUE(buffer.current().agg_flag());
        }
        auto cur = buffer.current().get_source_num();
        auto same = buffer.same_source_count(cur, limit);
        EXPECT_EQ(same, 2);
        buffer.advance(same);
        EXPECT_TRUE(buffer.is_source_exhausted(cur));
    }
    static_cast<void>(buffer.seek_to_begin());
    EXPECT_FALSE(buffer.is_source_exhausted(0));
    EXPECT_FALSE(buffer.is_source_exhausted(1));
    EXPECT_FALSE(buffer.is_source_exhausted(2));

    RowSourcesBuffer buffer1(101, absolute_dir, ReaderType::READER_CUMULATIVE_COMPACTION);
    EXPECT_TRUE(buffer1.append(tmp_row_source).ok());
    EXPECT_TRUE(buffer1.append(tmp_row_source).ok());
    buffer1.set_agg_flag(2, false);
    buffer1.set_agg_flag(4, true);
    static_cast<void>(buffer1.flush());
    static_cast<void>(buffer1.seek_to_begin());
    EXPECT_EQ(buffer1.total_size(), 12);
    idx = -1;
    while (buffer1.has_remaining().ok()) {
        if (++idx == 1) {
            EXPECT_FALSE(buffer1.current().agg_flag());
        }
        if (++idx == 0) {
            EXPECT_TRUE(buffer1.current().agg_flag());
        }
        std::cout << buffer1.buf_idx() << std::endl;
        auto cur = buffer1.current().get_source_num();
        auto same = buffer1.same_source_count(cur, limit);
        EXPECT_EQ(same, 2);
        buffer1.advance(same);
    }
}

// Regression test for RowSourcesBuffer::append spill threshold.
//
// Background:
// PaddedPODArray::allocated_bytes() returns the total allocated memory which
// INCLUDES pad_left and pad_right. These padding bytes are NOT usable for
// storing elements. Earlier, append() used `allocated_bytes() - size*sizeof`
// as "available room" to decide whether to skip spilling. This over-estimates
// the truly usable space (by pad_left + pad_right bytes), so when the buffer
// has already crossed the configured memory limit, append() may incorrectly
// decide that the upcoming push_back will fit without reallocation, skip the
// spill, and then push_back triggers a reallocation that doubles the buffer,
// exceeding the configured `vertical_compaction_max_row_source_memory_mb`.
//
// This test simulates the case by setting a very small memory limit (1 MB) and
// repeatedly appending row sources. After the first time the buffer crosses
// the limit, the next append must trigger a spill (file write + reset) instead
// of silently growing the in-memory buffer beyond the limit.
TEST_F(VerticalCompactionTest, TestRowSourcesBufferSpillThreshold) {
    // 1 MB limit (set in SetUp as well, but make it explicit here).
    test::set_config(config::vertical_compaction_max_row_source_memory_mb, 1);
    const size_t mem_limit_bytes =
            static_cast<size_t>(config::vertical_compaction_max_row_source_memory_mb) * 1024 * 1024;

    RowSourcesBuffer buffer(200, absolute_dir, ReaderType::READER_CUMULATIVE_COMPACTION);

    // Build a batch of row sources. Use a moderate batch size so that the
    // buffer's allocated_bytes() can become very close to the limit before
    // a single append crosses it.
    constexpr size_t kBatchSize = 4096;
    std::vector<RowSource> batch;
    batch.reserve(kBatchSize);
    for (size_t i = 0; i < kBatchSize; ++i) {
        batch.emplace_back(static_cast<uint16_t>(i % 8), false);
    }

    // Total elements that fit in the memory limit (a safe upper bound).
    // Each element is 2 bytes (UInt16), so ~512K elements per MB.
    const size_t total_appends = (mem_limit_bytes / sizeof(uint16_t)) * 4 / kBatchSize + 8;

    size_t expected_total = 0;
    for (size_t i = 0; i < total_appends; ++i) {
        ASSERT_TRUE(buffer.append(batch).ok());
        expected_total += kBatchSize;

        // Invariant: in-memory buffered_size() must never exceed what the
        // memory limit allows (in elements). Otherwise the spill logic is
        // broken (the bug described above).
        // Allow a small slack equal to one batch because the spill check is
        // performed BEFORE the push_back that crosses the threshold.
        size_t buffered_elems = buffer.buffered_size();
        size_t buffered_bytes = buffered_elems * sizeof(uint16_t);
        // After each append, buffered_bytes should be <= mem_limit + one batch size.
        // It must NOT grow unboundedly (e.g., 2x of the limit due to PODArray
        // reallocation that the buggy version would allow).
        EXPECT_LE(buffered_bytes, mem_limit_bytes + kBatchSize * sizeof(uint16_t))
                << "RowSourcesBuffer in-memory size exceeded the configured limit, "
                << "spill threshold logic is broken. iter=" << i
                << ", buffered_elems=" << buffered_elems;
    }

    EXPECT_EQ(buffer.total_size(), expected_total);

    // Make sure data is persisted and can be read back correctly.
    ASSERT_TRUE(buffer.flush().ok());
    ASSERT_TRUE(buffer.seek_to_begin().ok());

    size_t read_back = 0;
    while (buffer.has_remaining().ok()) {
        // Verify that the source num matches the pattern we wrote.
        auto cur = buffer.current().get_source_num();
        EXPECT_EQ(cur, (read_back % kBatchSize) % 8);
        buffer.advance(1);
        ++read_back;
    }
    EXPECT_EQ(read_back, expected_total);
    for (uint16_t source = 0; source < 8; ++source) {
        EXPECT_TRUE(buffer.is_source_exhausted(source));
    }
}

// Regression test for RowSourcesBuffer::_serialize / _deserialize looped I/O.
// Uses non-aligned odd single-syscall byte limits to verify multi-iteration
// write/read loops handle short I/O and split UInt16 boundaries cleanly.
TEST_F(VerticalCompactionTest, TestRowSourcesBufferLoopIO) {
    test::set_config(config::enable_debug_points, true);
    test::set_config(config::vertical_compaction_max_row_source_memory_mb, 1);
    Defer defer([&]() {
        DebugPoints::instance()->remove("RowSourcesBuffer._serialize.max_io_bytes");
        DebugPoints::instance()->remove("RowSourcesBuffer._deserialize.max_io_bytes");
    });
    // Intentionally use odd, distinct chunk sizes (not multiples of sizeof(UInt16))
    // to exercise partial UInt16 writes/reads across syscall boundaries.
    // Set execute_limit > 0 so DebugPoint tracks execute_num.
    auto ser_dp = std::make_shared<DebugPoint>();
    ser_dp->execute_limit = 1000;
    ser_dp->params["value"] = "4099";
    auto deser_dp = std::make_shared<DebugPoint>();
    deser_dp->execute_limit = 1000;
    deser_dp->params["value"] = "3001";
    DebugPoints::instance()->add("RowSourcesBuffer._serialize.max_io_bytes", ser_dp);
    DebugPoints::instance()->add("RowSourcesBuffer._deserialize.max_io_bytes", deser_dp);

    RowSourcesBuffer buffer(201, absolute_dir, ReaderType::READER_CUMULATIVE_COMPACTION);

    constexpr size_t kBatchSize = 4096;
    constexpr size_t kTotalBatches = 200; // 819,200 rows (~1.6 MB) -> multiple spills & flush
    size_t expected_total = 0;
    for (size_t b = 0; b < kTotalBatches; ++b) {
        std::vector<RowSource> batch;
        batch.reserve(kBatchSize);
        for (size_t i = 0; i < kBatchSize; ++i) {
            size_t idx = b * kBatchSize + i;
            auto src = static_cast<uint16_t>((idx * 7 + 3) % 1024);
            bool agg = (idx % 3) == 0;
            batch.emplace_back(src, agg);
        }
        ASSERT_TRUE(buffer.append(batch).ok());
        expected_total += kBatchSize;
    }

    ASSERT_EQ(buffer.total_size(), expected_total);
    ASSERT_TRUE(buffer.flush().ok());
    ASSERT_TRUE(buffer.seek_to_begin().ok());

    size_t read_back = 0;
    while (buffer.has_remaining().ok()) {
        RowSource cur = buffer.current();
        auto expected_src = static_cast<uint16_t>((read_back * 7 + 3) % 1024);
        bool expected_agg = (read_back % 3) == 0;
        ASSERT_EQ(cur.get_source_num(), expected_src) << "mismatch at row " << read_back;
        ASSERT_EQ(cur.agg_flag(), expected_agg) << "agg mismatch at row " << read_back;
        buffer.advance(1);
        ++read_back;
    }
    EXPECT_EQ(read_back, expected_total);

    EXPECT_GE(ser_dp->execute_num.load(), 2);
    EXPECT_GE(deser_dp->execute_num.load(), 2);
}

TEST_F(VerticalCompactionTest, TestDupKeyVerticalMerge) {
    auto num_input_rowset = 2;
    auto num_segments = 2;
    auto rows_per_segment = 2 * 100 * 1024;
    SegmentsOverlapPB overlap = NONOVERLAPPING;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, overlap, input_data);
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
            }
        }
    }

    TabletSchemaSPtr tablet_schema = create_schema();
    // create input rowset
    std::vector<RowsetSharedPtr> input_rowsets;
    SegmentsOverlapPB new_overlap = overlap;
    for (auto i = 0; i < num_input_rowset; i++) {
        if (overlap == OVERLAP_UNKNOWN) {
            if (i == 0) {
                new_overlap = NONOVERLAPPING;
            } else {
                new_overlap = OVERLAPPING;
            }
        }
        RowsetSharedPtr rowset = create_rowset(tablet_schema, new_overlap, input_data[i], i);
        input_rowsets.push_back(rowset);
    }
    // create input rowset reader
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();

    // merge input rowset
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    Merger::Statistics stats;
    RowIdConversion rowid_conversion;
    stats.rowid_conversion = &rowid_conversion;
    auto s = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_rs_readers,
                                            output_rs_writer.get(), 100, num_segments, &stats);
    ASSERT_TRUE(s.ok()) << s;
    RowsetSharedPtr out_rowset;
    EXPECT_EQ(Status::OK(), output_rs_writer->build(out_rowset));
    ASSERT_TRUE(out_rowset);

    // create output rowset reader
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    auto read_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1}));
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());
    RowsetReaderSharedPtr output_rs_reader;
    LOG(INFO) << "create rowset reader in test";
    create_and_init_rowset_reader(out_rowset.get(), reader_context, &output_rs_reader);

    // read output rowset data
    Block output_block;
    std::vector<std::tuple<int64_t, int64_t>> output_data;
    do {
        output_block = read_schema->create_read_block();
        s = output_rs_reader->next_batch(&output_block);
        auto columns = output_block.get_columns_with_type_and_name();
        EXPECT_EQ(columns.size(), 2);
        for (auto i = 0; i < output_block.rows(); i++) {
            output_data.emplace_back(columns[0].column->get_int(i), columns[1].column->get_int(i));
        }
    } while (s == Status::OK());
    EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(), output_data.size());
    EXPECT_EQ(output_data.size(), num_input_rowset * num_segments * rows_per_segment);
    // check vertical compaction result
    for (auto id = 0; id < output_data.size(); id++) {
        LOG(INFO) << "output data: " << std::get<0>(output_data[id]) << " "
                  << std::get<1>(output_data[id]);
    }
    int dst_id = 0;
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        dst_id = 0;
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
                EXPECT_EQ(std::get<0>(input_data[rs_id][s_id][row_id]),
                          std::get<0>(output_data[dst_id]));
                EXPECT_EQ(std::get<1>(input_data[rs_id][s_id][row_id]),
                          std::get<1>(output_data[dst_id]));
                dst_id += 2;
            }
        }
    }
}

TEST_F(VerticalCompactionTest, MergeHonorsRuntimeStateCancellation) {
    constexpr int num_segments = 1;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(1, num_segments, 10, NONOVERLAPPING, input_data);
    auto tablet_schema = create_schema();
    auto input_rowset = create_rowset(tablet_schema, NONOVERLAPPING, input_data.front(), 0);
    auto tablet = create_tablet(*tablet_schema, false);

    for (const bool is_vertical : {false, true}) {
        RowsetReaderSharedPtr input_reader;
        ASSERT_TRUE(input_rowset->create_reader(&input_reader).ok());
        std::vector<RowsetReaderSharedPtr> input_readers = {std::move(input_reader)};
        auto writer_context =
                create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456, {0, 0});
        auto writer_result =
                RowsetFactory::create_rowset_writer(*engine_ref, writer_context, is_vertical);
        ASSERT_TRUE(writer_result.has_value()) << writer_result.error();
        auto output_writer = std::move(writer_result).value();

        RuntimeState runtime_state;
        runtime_state.cancel(Status::Cancelled("injected compaction cancellation"));
        Merger::Statistics stats;
        Status status;
        if (is_vertical) {
            status = Merger::vertical_merge_rowsets(
                    tablet, ReaderType::READER_BASE_COMPACTION, *tablet_schema, input_readers,
                    output_writer.get(), 100, num_segments, &stats, nullptr, std::nullopt,
                    std::nullopt, &runtime_state);
        } else {
            status = Merger::vmerge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_readers, output_writer.get(),
                                            &stats, std::nullopt, std::nullopt, &runtime_state);
        }
        EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status;
    }
}

TEST_F(VerticalCompactionTest, MergeHonorsKeyRanges) {
    constexpr int num_rows = 10;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(1, 1, num_rows, NONOVERLAPPING, input_data);
    auto tablet_schema = create_schema();
    auto input_rowset = create_rowset(tablet_schema, NONOVERLAPPING, input_data.front(), 0);
    auto tablet = create_tablet(*tablet_schema, false);

    auto make_key = [](int32_t value) {
        OlapTuple key;
        key.add_field(Field::create_field<TYPE_INT>(value));
        return key;
    };
    auto run_case = [&](bool is_vertical, Merger::KeyRange key_range, int32_t expected_begin,
                        int32_t expected_end) {
        RowsetReaderSharedPtr input_reader;
        ASSERT_TRUE(input_rowset->create_reader(&input_reader).ok());
        std::vector<RowsetReaderSharedPtr> input_readers = {std::move(input_reader)};
        auto writer_context =
                create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 100, {0, 0});
        auto writer_result =
                RowsetFactory::create_rowset_writer(*engine_ref, writer_context, is_vertical);
        ASSERT_TRUE(writer_result.has_value()) << writer_result.error();
        auto output_writer = std::move(writer_result).value();

        Merger::Statistics stats;
        RuntimeState runtime_state;
        TQueryOptions query_options;
        query_options.__set_enable_file_cache(false);
        query_options.__set_disable_file_cache(false);
        runtime_state.set_query_options(query_options);
        Status status;
        if (is_vertical) {
            status = Merger::vertical_merge_rowsets(
                    tablet, ReaderType::READER_BASE_COMPACTION, *tablet_schema, input_readers,
                    output_writer.get(), 100, 1, &stats, nullptr, std::nullopt,
                    std::move(key_range), &runtime_state);
        } else {
            status = Merger::vmerge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_readers, output_writer.get(),
                                            &stats, std::nullopt, std::move(key_range),
                                            &runtime_state);
        }
        ASSERT_TRUE(status.ok()) << status;
        const auto& read_options =
                assert_cast<const BetaRowsetReader&>(*input_readers.front())._read_options;
        EXPECT_TRUE(read_options.io_ctx.read_file_cache);
        EXPECT_TRUE(read_options.io_ctx.is_disposable);

        RowsetSharedPtr output_rowset;
        ASSERT_EQ(Status::OK(), output_writer->build(output_rowset));
        ASSERT_TRUE(output_rowset);
        ASSERT_EQ(expected_end - expected_begin, output_rowset->num_rows());

        RowsetReaderContext reader_context;
        reader_context.need_ordered_result = false;
        auto read_schema = std::make_shared<ReadSchema>(
                project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1}));
        reader_context.read_schema = read_schema;
        EXPECT_TRUE(read_schema
                            ->init_from_tablet_schema(*tablet_schema,
                                                      /*merge_by_sequence_mapping=*/false)
                            .ok());
        RowsetReaderSharedPtr output_reader;
        create_and_init_rowset_reader(output_rowset.get(), reader_context, &output_reader);

        int32_t expected_key = expected_begin;
        do {
            auto block = read_schema->create_read_block();
            status = output_reader->next_batch(&block);
            const auto& columns = block.get_columns_with_type_and_name();
            ASSERT_EQ(2, columns.size());
            for (size_t row = 0; row < block.rows(); ++row) {
                EXPECT_EQ(expected_key, columns[0].column->get_int(row));
                EXPECT_EQ(expected_key + 1, columns[1].column->get_int(row));
                ++expected_key;
            }
        } while (status.ok());
        EXPECT_TRUE(status.is<END_OF_FILE>()) << status;
        EXPECT_EQ(expected_end, expected_key);
    };

    for (bool is_vertical : {false, true}) {
        run_case(is_vertical, {make_key(2), make_key(7), true, false}, 2, 7);
        run_case(is_vertical, {std::nullopt, make_key(3), false, true}, 0, 4);
        run_case(is_vertical, {make_key(6), std::nullopt, false, false}, 7, num_rows);
    }

    RowsetReaderSharedPtr input_reader;
    ASSERT_TRUE(input_rowset->create_reader(&input_reader).ok());
    std::vector<RowsetReaderSharedPtr> input_readers = {std::move(input_reader)};
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 100, {0, 0});
    auto writer_result = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, false);
    ASSERT_TRUE(writer_result.has_value()) << writer_result.error();
    auto output_writer = std::move(writer_result).value();
    Merger::Statistics stats;
    auto expect_invalid = [&](const TabletSchema& schema, Merger::KeyRange key_range) {
        auto status = Merger::vmerge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION, schema,
                                             input_readers, output_writer.get(), &stats,
                                             std::nullopt, std::move(key_range));
        EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    };

    auto wide_key = make_key(2);
    wide_key.add_field(Field::create_field<TYPE_INT>(3));
    expect_invalid(*tablet_schema, {std::move(wide_key), std::nullopt, true, false});

    TabletSchemaPB zorder_schema_pb;
    tablet_schema->to_schema_pb(&zorder_schema_pb);
    zorder_schema_pb.set_sort_type(SortType::ZORDER);
    TabletSchema zorder_schema;
    zorder_schema.init_from_pb(zorder_schema_pb);
    expect_invalid(zorder_schema, {make_key(2), std::nullopt, true, false});
}

TEST_F(VerticalCompactionTest, TestDupWithoutKeyVerticalMerge) {
    auto num_input_rowset = 2;
    auto num_segments = 2;
    auto rows_per_segment = 2 * 100 * 1024;
    SegmentsOverlapPB overlap = NONOVERLAPPING;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, overlap, input_data);
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
            }
        }
    }

    TabletSchemaSPtr tablet_schema = create_schema(DUP_KEYS, true);
    // create input rowset
    std::vector<RowsetSharedPtr> input_rowsets;
    SegmentsOverlapPB new_overlap = overlap;
    for (auto i = 0; i < num_input_rowset; i++) {
        if (overlap == OVERLAP_UNKNOWN) {
            if (i == 0) {
                new_overlap = NONOVERLAPPING;
            } else {
                new_overlap = OVERLAPPING;
            }
        }
        RowsetSharedPtr rowset = create_rowset(tablet_schema, new_overlap, input_data[i], i);
        input_rowsets.push_back(rowset);
    }
    // create input rowset reader
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        EXPECT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();

    // merge input rowset
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    Merger::Statistics stats;
    RowIdConversion rowid_conversion;
    stats.rowid_conversion = &rowid_conversion;
    auto s = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_rs_readers,
                                            output_rs_writer.get(), 100, num_segments, &stats);
    ASSERT_TRUE(s.ok()) << s;
    RowsetSharedPtr out_rowset;
    EXPECT_EQ(Status::OK(), output_rs_writer->build(out_rowset));

    // create output rowset reader
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    auto read_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1}));
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());
    RowsetReaderSharedPtr output_rs_reader;
    LOG(INFO) << "create rowset reader in test";
    create_and_init_rowset_reader(out_rowset.get(), reader_context, &output_rs_reader);

    // read output rowset data
    Block output_block;
    std::vector<std::tuple<int64_t, int64_t>> output_data;
    do {
        output_block = read_schema->create_read_block();
        s = output_rs_reader->next_batch(&output_block);
        auto columns = output_block.get_columns_with_type_and_name();
        EXPECT_EQ(columns.size(), 2);
        for (auto i = 0; i < output_block.rows(); i++) {
            output_data.emplace_back(columns[0].column->get_int(i), columns[1].column->get_int(i));
        }
    } while (s == Status::OK());
    EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(), output_data.size());
    EXPECT_EQ(output_data.size(), num_input_rowset * num_segments * rows_per_segment);
    // check vertical compaction result
    for (auto id = 0; id < output_data.size(); id++) {
        LOG(INFO) << "output data: " << std::get<0>(output_data[id]) << " "
                  << std::get<1>(output_data[id]);
    }
    int dst_id = 0;

    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        dst_id = 0;
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
                EXPECT_EQ(std::get<0>(input_data[rs_id][s_id][row_id]),
                          std::get<0>(output_data[dst_id]));
                EXPECT_EQ(std::get<1>(input_data[rs_id][s_id][row_id]),
                          std::get<1>(output_data[dst_id]));
                dst_id += 1;
            }
        }
    }
}

TEST_F(VerticalCompactionTest, TestUniqueKeyVerticalMerge) {
    auto num_input_rowset = 2;
    auto num_segments = 2;
    auto rows_per_segment = 2 * 100 * 1024;
    SegmentsOverlapPB overlap = NONOVERLAPPING;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, overlap, input_data);
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
            }
        }
    }

    TabletSchemaSPtr tablet_schema = create_schema(UNIQUE_KEYS);
    // create input rowset
    std::vector<RowsetSharedPtr> input_rowsets;
    SegmentsOverlapPB new_overlap = overlap;
    for (auto i = 0; i < num_input_rowset; i++) {
        if (overlap == OVERLAP_UNKNOWN) {
            if (i == 0) {
                new_overlap = NONOVERLAPPING;
            } else {
                new_overlap = OVERLAPPING;
            }
        }
        RowsetSharedPtr rowset = create_rowset(tablet_schema, new_overlap, input_data[i], i);
        input_rowsets.push_back(rowset);
    }
    // create input rowset reader
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        EXPECT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();

    // merge input rowset
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    Merger::Statistics stats;
    RowIdConversion rowid_conversion;
    stats.rowid_conversion = &rowid_conversion;
    auto s = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_rs_readers,
                                            output_rs_writer.get(), 10000, num_segments, &stats);
    EXPECT_TRUE(s.ok());
    RowsetSharedPtr out_rowset;
    EXPECT_EQ(Status::OK(), output_rs_writer->build(out_rowset));

    // create output rowset reader
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    auto read_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1}));
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());
    RowsetReaderSharedPtr output_rs_reader;
    LOG(INFO) << "create rowset reader in test";
    create_and_init_rowset_reader(out_rowset.get(), reader_context, &output_rs_reader);

    // read output rowset data
    Block output_block;
    std::vector<std::tuple<int64_t, int64_t>> output_data;
    do {
        output_block = read_schema->create_read_block();
        s = output_rs_reader->next_batch(&output_block);
        auto columns = output_block.get_columns_with_type_and_name();
        EXPECT_EQ(columns.size(), 2);
        for (auto i = 0; i < output_block.rows(); i++) {
            output_data.emplace_back(columns[0].column->get_int(i), columns[1].column->get_int(i));
        }
    } while (s == Status::OK());
    EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(), output_data.size());
    EXPECT_EQ(output_data.size(), num_segments * rows_per_segment);
    // check vertical compaction result
    for (auto id = 0; id < output_data.size(); id++) {
        LOG(INFO) << "output data: " << std::get<0>(output_data[id]) << " "
                  << std::get<1>(output_data[id]);
    }
    int dst_id = 0;
    for (auto s_id = 0; s_id < input_data[0].size(); s_id++) {
        for (auto row_id = 0; row_id < input_data[0][s_id].size(); row_id++) {
            EXPECT_EQ(std::get<0>(input_data[0][s_id][row_id]), std::get<0>(output_data[dst_id]));
            EXPECT_EQ(std::get<1>(input_data[0][s_id][row_id]), std::get<1>(output_data[dst_id]));
            dst_id++;
        }
    }
}

TEST_F(VerticalCompactionTest, TestUniqueKeyNonOverlappingSegmentContextRetention) {
    constexpr uint32_t num_input_rowsets = 3;
    constexpr uint32_t num_segments_per_rowset = 4;
    constexpr uint32_t rows_per_segment = 64;
    constexpr int64_t total_segments = num_input_rowsets * num_segments_per_rowset;
    constexpr int64_t total_rows = total_segments * rows_per_segment;

    test::set_config(config::compaction_batch_size, 32);
    test::set_config(config::sparse_column_compaction_threshold_percent, 0);

    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    for (uint32_t rowset_id = 0; rowset_id < num_input_rowsets; ++rowset_id) {
        std::vector<std::vector<std::tuple<int64_t, int64_t>>> rowset_data;
        for (uint32_t segment_id = 0; segment_id < num_segments_per_rowset; ++segment_id) {
            std::vector<std::tuple<int64_t, int64_t>> segment_data;
            for (uint32_t row_id = 0; row_id < rows_per_segment; ++row_id) {
                int64_t logical_row = segment_id * rows_per_segment + row_id;
                int64_t key = logical_row * num_input_rowsets + rowset_id;
                segment_data.emplace_back(key, key + 1);
            }
            rowset_data.emplace_back(std::move(segment_data));
        }
        input_data.emplace_back(std::move(rowset_data));
    }

    TabletSchemaSPtr tablet_schema = create_schema(UNIQUE_KEYS);
    std::vector<RowsetSharedPtr> input_rowsets;
    for (uint32_t rowset_id = 0; rowset_id < num_input_rowsets; ++rowset_id) {
        auto rowset =
                create_rowset(tablet_schema, NONOVERLAPPING, input_data[rowset_id], rowset_id);
        ASSERT_FALSE(rowset->rowset_meta()->is_segments_overlapping());
        ASSERT_EQ(num_segments_per_rowset, rowset->num_segments());
        input_rowsets.push_back(rowset);
    }

    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    auto run_case = [&](double sparse_threshold) {
        test::set_config(config::sparse_column_compaction_threshold_percent, sparse_threshold);
        tablet->compaction_density.store(1.0);

        std::vector<RowsetReaderSharedPtr> input_rs_readers;
        for (const auto& rowset : input_rowsets) {
            RowsetReaderSharedPtr rs_reader;
            ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
            input_rs_readers.push_back(std::move(rs_reader));
        }

        auto writer_context =
                create_rowset_writer_context(tablet_schema, NONOVERLAPPING, UINT32_MAX,
                                             {0, input_rowsets.back()->end_version()});
        auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
        ASSERT_TRUE(res.has_value()) << res.error();
        auto output_rs_writer = std::move(res).value();

        ASSERT_EQ("0",
                  bvar::Variable::describe_exposed("vertical_compaction_active_segment_contexts"));

        Merger::Statistics stats;
        auto st = Merger::vertical_merge_rowsets(
                tablet, ReaderType::READER_BASE_COMPACTION, *tablet_schema, input_rs_readers,
                output_rs_writer.get(), UINT32_MAX, total_segments, &stats);
        ASSERT_TRUE(st.ok()) << st;

        EXPECT_EQ("0",
                  bvar::Variable::describe_exposed("vertical_compaction_active_segment_contexts"));
        EXPECT_EQ(total_rows, stats.output_rows);
        EXPECT_EQ(0, stats.merged_rows);
        EXPECT_EQ(0, stats.filtered_rows);

        RowsetSharedPtr output_rowset;
        ASSERT_EQ(Status::OK(), output_rs_writer->build(output_rowset));
        ASSERT_TRUE(output_rowset);
        EXPECT_EQ(total_rows, output_rowset->num_rows());
    };

    run_case(0);
    run_case(1.0);
}

TEST_F(VerticalCompactionTest, TestUniqueKeySegmentContextMemoryAmplification) {
    constexpr uint32_t num_input_rowsets = 10;
    constexpr uint32_t batch_size = 32;
    constexpr uint32_t payload_size = 8 * 1024;

    test::set_config(config::compaction_batch_size, batch_size);
    test::set_config(config::sparse_column_compaction_threshold_percent, 0);

    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    TabletSchemaPB tablet_schema_pb;
    tablet_schema_pb.set_keys_type(UNIQUE_KEYS);
    tablet_schema_pb.set_num_short_key_columns(1);
    tablet_schema_pb.set_num_rows_per_row_block(1024);
    tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
    tablet_schema_pb.set_next_column_unique_id(4);

    ColumnPB* key_column = tablet_schema_pb.add_column();
    key_column->set_unique_id(1);
    key_column->set_name("key");
    key_column->set_type("INT");
    key_column->set_is_key(true);
    key_column->set_length(4);
    key_column->set_index_length(4);
    key_column->set_is_nullable(false);
    key_column->set_is_bf_column(false);

    ColumnPB* value_column = tablet_schema_pb.add_column();
    value_column->set_unique_id(2);
    value_column->set_name("value");
    value_column->set_type("VARCHAR");
    value_column->set_is_key(false);
    value_column->set_length(payload_size);
    value_column->set_index_length(20);
    value_column->set_is_nullable(false);
    value_column->set_is_bf_column(false);

    ColumnPB* delete_sign_column = tablet_schema_pb.add_column();
    delete_sign_column->set_unique_id(3);
    delete_sign_column->set_name(DELETE_SIGN);
    delete_sign_column->set_type("TINYINT");
    delete_sign_column->set_is_key(false);
    delete_sign_column->set_length(1);
    delete_sign_column->set_index_length(1);
    delete_sign_column->set_is_nullable(false);
    delete_sign_column->set_is_bf_column(false);

    tablet_schema->init_from_pb(tablet_schema_pb);
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);

    struct Observation {
        int64_t memory_peak;
    };
    std::vector<Observation> observations;

    auto run_case = [&](uint32_t num_segments_per_rowset, uint32_t rows_per_segment,
                        int64_t base_version) {
        int64_t total_segments = num_input_rowsets * num_segments_per_rowset;
        int64_t total_rows = total_segments * rows_per_segment;
        std::string payload(payload_size, 'x');
        std::vector<RowsetSharedPtr> input_rowsets;
        std::vector<RowsetReaderSharedPtr> input_rs_readers;

        for (uint32_t rowset_id = 0; rowset_id < num_input_rowsets; ++rowset_id) {
            auto writer_context = create_rowset_writer_context(
                    tablet_schema, NONOVERLAPPING, UINT32_MAX,
                    {base_version + rowset_id, base_version + rowset_id});
            auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
            ASSERT_TRUE(res.has_value()) << res.error();
            auto rowset_writer = std::move(res).value();

            for (uint32_t segment_id = 0; segment_id < num_segments_per_rowset; ++segment_id) {
                Block block = tablet_schema->create_storage_block();
                auto columns = std::move(block).mutate_columns();
                for (uint32_t row_id = 0; row_id < rows_per_segment; ++row_id) {
                    int32_t logical_row = segment_id * rows_per_segment + row_id;
                    int32_t key = logical_row * num_input_rowsets + rowset_id;
                    uint8_t delete_sign = 0;
                    columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                    columns[1]->insert_data(payload.data(), payload.size());
                    columns[2]->insert_data(reinterpret_cast<const char*>(&delete_sign),
                                            sizeof(delete_sign));
                }
                ASSERT_TRUE(add_block_with_columns(rowset_writer.get(), &block, &columns).ok());
                ASSERT_TRUE(rowset_writer->flush().ok());
            }

            RowsetSharedPtr rowset;
            ASSERT_EQ(Status::OK(), rowset_writer->build(rowset));
            ASSERT_FALSE(rowset->rowset_meta()->is_segments_overlapping());
            ASSERT_EQ(num_segments_per_rowset, rowset->num_segments());
            ASSERT_EQ(num_segments_per_rowset * rows_per_segment, rowset->num_rows());
            input_rowsets.push_back(rowset);

            RowsetReaderSharedPtr rs_reader;
            ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
            input_rs_readers.push_back(std::move(rs_reader));
        }

        auto output_writer_context =
                create_rowset_writer_context(tablet_schema, NONOVERLAPPING, UINT32_MAX,
                                             {base_version, base_version + num_input_rowsets - 1});
        auto output_res =
                RowsetFactory::create_rowset_writer(*engine_ref, output_writer_context, true);
        ASSERT_TRUE(output_res.has_value()) << output_res.error();
        auto output_rs_writer = std::move(output_res).value();

        ASSERT_EQ("0",
                  bvar::Variable::describe_exposed("vertical_compaction_active_segment_contexts"));

        Merger::Statistics stats;
        int64_t memory_peak = 0;
        {
            SCOPED_PEAK_MEM(&memory_peak);
            auto st = Merger::vertical_merge_rowsets(
                    tablet, ReaderType::READER_BASE_COMPACTION, *tablet_schema, input_rs_readers,
                    output_rs_writer.get(), UINT32_MAX, total_segments, &stats);
            ASSERT_TRUE(st.ok()) << st;
        }

        ASSERT_EQ("0",
                  bvar::Variable::describe_exposed("vertical_compaction_active_segment_contexts"));
        ASSERT_EQ(total_rows, stats.output_rows);
        ASSERT_EQ(0, stats.merged_rows);
        ASSERT_EQ(0, stats.filtered_rows);

        RowsetSharedPtr output_rowset;
        ASSERT_EQ(Status::OK(), output_rs_writer->build(output_rowset));
        ASSERT_TRUE(output_rowset);
        ASSERT_EQ(total_rows, output_rowset->num_rows());

        RowsetReaderContext reader_context;
        reader_context.need_ordered_result = false;
        auto read_schema = std::make_shared<ReadSchema>(project_columns_by_ordinal(
                tablet_schema->columns(), std::vector<ColumnId> {0, 1, 2}));
        reader_context.read_schema = read_schema;
        EXPECT_TRUE(read_schema
                            ->init_from_tablet_schema(*tablet_schema,
                                                      /*merge_by_sequence_mapping=*/false)
                            .ok());
        RowsetReaderSharedPtr output_rs_reader;
        create_and_init_rowset_reader(output_rowset.get(), reader_context, &output_rs_reader);

        int64_t expected_key = 0;
        Status read_status;
        do {
            Block output_block = tablet_schema->create_storage_block();
            read_status = output_rs_reader->next_batch(&output_block);
            const auto& output_columns = output_block.get_columns_with_type_and_name();
            ASSERT_EQ(3, output_columns.size());
            for (size_t row = 0; row < output_block.rows(); ++row) {
                ASSERT_EQ(expected_key, output_columns[0].column->get_int(row));
                ASSERT_EQ(payload, output_columns[1].column->get_data_at(row).to_string());
                ASSERT_EQ(0, output_columns[2].column->get_int(row));
                ++expected_key;
            }
        } while (read_status.ok());
        ASSERT_TRUE(read_status.is<END_OF_FILE>()) << read_status;
        ASSERT_EQ(total_rows, expected_key);

        observations.push_back({memory_peak});
    };

    // Both cases contain exactly 32000 rows and the same 8 KiB value payload per row.
    // Only the segment distribution differs.
    run_case(10, 320, 1000);
    ASSERT_EQ(1, observations.size());
    run_case(50, 64, 2000);
    ASSERT_EQ(2, observations.size());

    const auto& low_segment_case = observations[0];
    const auto& high_segment_case = observations[1];
    LOG(INFO) << "equal-data vertical compaction observation: low_segments_memory_peak="
              << low_segment_case.memory_peak
              << ", high_segments_memory_peak=" << high_segment_case.memory_peak;
    EXPECT_GT(low_segment_case.memory_peak, 0);
    EXPECT_GT(high_segment_case.memory_peak, 0);
    auto memory_peak_delta = low_segment_case.memory_peak > high_segment_case.memory_peak
                                     ? low_segment_case.memory_peak - high_segment_case.memory_peak
                                     : high_segment_case.memory_peak - low_segment_case.memory_peak;
    EXPECT_LT(memory_peak_delta, 2 * 1024 * 1024);
}

TEST_F(VerticalCompactionTest, TestDupKeyVerticalMergeWithDelete) {
    auto num_input_rowset = 2;
    auto num_segments = 2;
    auto rows_per_segment = 2 * 100 * 1024;
    SegmentsOverlapPB overlap = NONOVERLAPPING;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, overlap, input_data);
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
            }
        }
    }

    TabletSchemaSPtr tablet_schema = create_schema(DUP_KEYS);
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    // create input rowset
    SegmentsOverlapPB new_overlap = overlap;
    std::vector<RowsetSharedPtr> input_rowsets;
    for (auto i = 0; i < num_input_rowset; i++) {
        if (overlap == OVERLAP_UNKNOWN) {
            new_overlap = (i == 0) ? NONOVERLAPPING : OVERLAPPING;
        }
        input_rowsets.push_back(create_rowset(tablet_schema, new_overlap, input_data[i], i));
    }

    // delete data with key < 100
    std::vector<TCondition> conditions;
    TCondition condition;
    condition.column_name = tablet->tablet_schema()->column(0).name();
    condition.condition_op = "<";
    condition.condition_values.clear();
    condition.condition_values.push_back("100");
    conditions.push_back(condition);
    DeletePredicatePB del_pred;
    auto st = DeleteHandler::generate_delete_predicate(*tablet->tablet_schema(), conditions,
                                                       &del_pred);
    ASSERT_TRUE(st.ok()) << st;
    input_rowsets.push_back(create_delete_predicate(tablet->tablet_schema(), std::move(del_pred),
                                                    num_input_rowset));

    // create input rowset reader
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();
    // merge input rowset
    Merger::Statistics stats;
    RowIdConversion rowid_conversion;
    stats.rowid_conversion = &rowid_conversion;
    st = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION, *tablet_schema,
                                        input_rs_readers, output_rs_writer.get(), 100, num_segments,
                                        &stats);
    ASSERT_TRUE(st.ok()) << st;
    RowsetSharedPtr out_rowset;
    EXPECT_EQ(Status::OK(), output_rs_writer->build(out_rowset));
    ASSERT_TRUE(out_rowset);

    // create output rowset reader
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    auto read_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1}));
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());
    RowsetReaderSharedPtr output_rs_reader;
    LOG(INFO) << "create rowset reader in test";
    create_and_init_rowset_reader(out_rowset.get(), reader_context, &output_rs_reader);

    // read output rowset data
    Block output_block;
    std::vector<std::tuple<int64_t, int64_t>> output_data;
    do {
        output_block = read_schema->create_read_block();
        st = output_rs_reader->next_batch(&output_block);
        auto columns = output_block.get_columns_with_type_and_name();
        EXPECT_EQ(columns.size(), 2);
        for (auto i = 0; i < output_block.rows(); i++) {
            output_data.emplace_back(columns[0].column->get_int(i), columns[1].column->get_int(i));
        }
    } while (st.ok());
    EXPECT_TRUE(st.is<END_OF_FILE>()) << st;
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(), output_data.size());
    EXPECT_EQ(output_data.size(),
              num_input_rowset * num_segments * rows_per_segment - num_input_rowset * 100);
    // All keys less than 1000 are deleted by delete handler
    for (auto& item : output_data) {
        ASSERT_GE(std::get<0>(item), 100);
    }
}

TEST_F(VerticalCompactionTest, TestDupWithoutKeyVerticalMergeWithDelete) {
    auto num_input_rowset = 2;
    auto num_segments = 2;
    auto rows_per_segment = 2 * 100 * 1024;
    SegmentsOverlapPB overlap = NONOVERLAPPING;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, overlap, input_data);
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
            }
        }
    }

    TabletSchemaSPtr tablet_schema = create_schema(DUP_KEYS, true);
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    // create input rowset
    SegmentsOverlapPB new_overlap = overlap;
    std::vector<RowsetSharedPtr> input_rowsets;
    for (auto i = 0; i < num_input_rowset; i++) {
        if (overlap == OVERLAP_UNKNOWN) {
            new_overlap = (i == 0) ? NONOVERLAPPING : OVERLAPPING;
        }
        input_rowsets.push_back(create_rowset(tablet_schema, new_overlap, input_data[i], i));
    }

    // delete data with key < 100
    std::vector<TCondition> conditions;
    TCondition condition;
    condition.column_name = tablet->tablet_schema()->column(0).name();
    condition.condition_op = "<";
    condition.condition_values.clear();
    condition.condition_values.push_back("100");
    conditions.push_back(condition);
    DeletePredicatePB del_pred;
    auto st = DeleteHandler::generate_delete_predicate(*tablet->tablet_schema(), conditions,
                                                       &del_pred);
    ASSERT_TRUE(st.ok()) << st;
    input_rowsets.push_back(create_delete_predicate(tablet->tablet_schema(), std::move(del_pred),
                                                    num_input_rowset));

    // create input rowset reader
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();
    // merge input rowset
    Merger::Statistics stats;
    RowIdConversion rowid_conversion;
    stats.rowid_conversion = &rowid_conversion;
    st = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION, *tablet_schema,
                                        input_rs_readers, output_rs_writer.get(), 100, num_segments,
                                        &stats);
    ASSERT_TRUE(st.ok()) << st;
    RowsetSharedPtr out_rowset;
    EXPECT_EQ(Status::OK(), output_rs_writer->build(out_rowset));
    ASSERT_TRUE(out_rowset);

    // create output rowset reader
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    auto read_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1}));
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());
    RowsetReaderSharedPtr output_rs_reader;
    LOG(INFO) << "create rowset reader in test";
    create_and_init_rowset_reader(out_rowset.get(), reader_context, &output_rs_reader);

    // read output rowset data
    Block output_block;
    std::vector<std::tuple<int64_t, int64_t>> output_data;
    do {
        output_block = read_schema->create_read_block();
        st = output_rs_reader->next_batch(&output_block);
        auto columns = output_block.get_columns_with_type_and_name();
        EXPECT_EQ(columns.size(), 2);
        for (auto i = 0; i < output_block.rows(); i++) {
            output_data.emplace_back(columns[0].column->get_int(i), columns[1].column->get_int(i));
        }
    } while (st.ok());
    EXPECT_TRUE(st.is<END_OF_FILE>()) << st;
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(), output_data.size());
    EXPECT_EQ(output_data.size(),
              num_input_rowset * num_segments * rows_per_segment - num_input_rowset * 100);
    // All keys less than 1000 are deleted by delete handler
    for (auto& item : output_data) {
        ASSERT_GE(std::get<0>(item), 100);
    }
}

TEST_F(VerticalCompactionTest, TestAggKeyVerticalMerge) {
    auto num_input_rowset = 2;
    auto num_segments = 2;
    auto rows_per_segment = 2 * 100 * 1024;
    SegmentsOverlapPB overlap = NONOVERLAPPING;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, overlap, input_data);
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
            }
        }
    }

    TabletSchemaSPtr tablet_schema = create_agg_schema();
    // create input rowset
    std::vector<RowsetSharedPtr> input_rowsets;
    SegmentsOverlapPB new_overlap = overlap;
    for (auto i = 0; i < num_input_rowset; i++) {
        if (overlap == OVERLAP_UNKNOWN) {
            if (i == 0) {
                new_overlap = NONOVERLAPPING;
            } else {
                new_overlap = OVERLAPPING;
            }
        }
        RowsetSharedPtr rowset = create_rowset(tablet_schema, new_overlap, input_data[i], i);
        input_rowsets.push_back(rowset);
    }
    // create input rowset reader
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        EXPECT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();

    // merge input rowset
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    Merger::Statistics stats;
    ASSERT_EQ("0", bvar::Variable::describe_exposed("vertical_compaction_active_segment_contexts"));
    auto s = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_rs_readers,
                                            output_rs_writer.get(), 100, num_segments, &stats);
    EXPECT_TRUE(s.ok());
    EXPECT_EQ("0", bvar::Variable::describe_exposed("vertical_compaction_active_segment_contexts"));
    RowsetSharedPtr out_rowset;
    EXPECT_EQ(Status::OK(), output_rs_writer->build(out_rowset));

    // create output rowset reader
    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    auto read_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1}));
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());
    RowsetReaderSharedPtr output_rs_reader;
    LOG(INFO) << "create rowset reader in test";
    create_and_init_rowset_reader(out_rowset.get(), reader_context, &output_rs_reader);

    // read output rowset data
    Block output_block;
    std::vector<std::tuple<int64_t, int64_t>> output_data;
    do {
        output_block = read_schema->create_read_block();
        s = output_rs_reader->next_batch(&output_block);
        auto columns = output_block.get_columns_with_type_and_name();
        EXPECT_EQ(columns.size(), 2);
        for (auto i = 0; i < output_block.rows(); i++) {
            output_data.emplace_back(columns[0].column->get_int(i), columns[1].column->get_int(i));
        }
    } while (s == Status::OK());
    EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(), output_data.size());
    EXPECT_EQ(output_data.size(), num_segments * rows_per_segment);
    // check vertical compaction result
    for (auto id = 0; id < output_data.size(); id++) {
        LOG(INFO) << "output data: " << std::get<0>(output_data[id]) << " "
                  << std::get<1>(output_data[id]);
    }
    int dst_id = 0;
    for (auto s_id = 0; s_id < input_data[0].size(); s_id++) {
        for (auto row_id = 0; row_id < input_data[0][s_id].size(); row_id++) {
            LOG(INFO) << "input data: " << std::get<0>(input_data[0][s_id][row_id]) << " "
                      << std::get<1>(input_data[0][s_id][row_id]);
            EXPECT_EQ(std::get<0>(input_data[0][s_id][row_id]), std::get<0>(output_data[dst_id]));
            EXPECT_EQ(std::get<1>(input_data[0][s_id][row_id]) * 2,
                      std::get<1>(output_data[dst_id]));
            dst_id++;
        }
    }
}

// Test sparse compaction when a value group starts with a reserve-only column.
TEST_F(VerticalCompactionTest, TestUniqueKeyVerticalMergeWithNullableSparseColumn) {
    test::set_config(config::sparse_column_compaction_threshold_percent, 1.0);
    test::set_config(config::vertical_compaction_num_columns_per_group, 2);

    auto num_input_rowset = 2;
    auto num_segments = 1;
    auto rows_per_segment = 100;

    // The first value column only reserves capacity, while the nullable BIGINT column
    // pre-fills actual_rows slots for in-place replacement.
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    TabletSchemaPB tablet_schema_pb;
    tablet_schema_pb.set_keys_type(UNIQUE_KEYS);
    tablet_schema_pb.set_num_short_key_columns(1);
    tablet_schema_pb.set_num_rows_per_row_block(1024);
    tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
    tablet_schema_pb.set_next_column_unique_id(5);

    ColumnPB* column_1 = tablet_schema_pb.add_column();
    column_1->set_unique_id(1);
    column_1->set_name("k1");
    column_1->set_type("INT");
    column_1->set_is_key(true);
    column_1->set_length(4);
    column_1->set_index_length(4);
    column_1->set_is_nullable(false);
    column_1->set_is_bf_column(false);

    ColumnPB* column_2 = tablet_schema_pb.add_column();
    column_2->set_unique_id(2);
    column_2->set_name("v0");
    column_2->set_type("BOOLEAN");
    column_2->set_length(1);
    column_2->set_index_length(1);
    column_2->set_is_key(false);
    column_2->set_is_nullable(false);
    column_2->set_is_bf_column(false);

    ColumnPB* column_3 = tablet_schema_pb.add_column();
    column_3->set_unique_id(3);
    column_3->set_name("v1");
    column_3->set_type("BIGINT");
    column_3->set_length(8);
    column_3->set_index_length(8);
    column_3->set_is_key(false);
    column_3->set_is_nullable(true);
    column_3->set_is_bf_column(false);

    // DELETE_SIGN column required for unique keys
    ColumnPB* column_4 = tablet_schema_pb.add_column();
    column_4->set_unique_id(4);
    column_4->set_name(DELETE_SIGN);
    column_4->set_type("TINYINT");
    column_4->set_length(1);
    column_4->set_index_length(1);
    column_4->set_is_nullable(false);
    column_4->set_is_key(false);
    column_4->set_is_bf_column(false);

    tablet_schema->init_from_pb(tablet_schema_pb);

    // Create input rowsets with mixed NULL values in v1.
    std::vector<RowsetSharedPtr> input_rowsets;
    for (auto i = 0; i < num_input_rowset; i++) {
        RowsetWriterContext rowset_writer_context;
        rowset_writer_context.rowset_id = engine_ref->next_rowset_id();
        rowset_writer_context.tablet_id = 12345;
        rowset_writer_context.tablet_schema_hash = 1111;
        rowset_writer_context.partition_id = 10;
        rowset_writer_context.rowset_type = BETA_ROWSET;
        rowset_writer_context.tablet_path = absolute_dir + "/tablet_path";
        rowset_writer_context.rowset_state = VISIBLE;
        rowset_writer_context.tablet_schema = tablet_schema;
        rowset_writer_context.version = Version(i * 10, i * 10);
        rowset_writer_context.segments_overlap = NONOVERLAPPING;

        auto res = RowsetFactory::create_rowset_writer(*engine_ref, rowset_writer_context, true);
        ASSERT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();

        // Create block with nullable v1 column.
        Block block = tablet_schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();

        for (int rid = 0; rid < rows_per_segment; ++rid) {
            int32_t k1 = i * rows_per_segment + rid;
            columns[0]->insert_data((const char*)&k1, sizeof(k1));

            uint8_t v0 = rid % 2;
            columns[1]->insert_data((const char*)&v0, sizeof(v0));

            // The first row is non-NULL, so the first sparse batch must execute replace.
            if (rid % 10 == 0) {
                int64_t v1 = static_cast<int64_t>(k1) * 10;
                columns[2]->insert_data((const char*)&v1, sizeof(v1));
            } else {
                columns[2]->insert_default();
            }

            uint8_t delete_sign = 0;
            columns[3]->insert_data((const char*)&delete_sign, sizeof(delete_sign));
        }

        auto s = add_block_with_columns(rowset_writer.get(), &block, &columns);
        ASSERT_TRUE(s.ok()) << s;
        s = rowset_writer->flush();
        ASSERT_TRUE(s.ok()) << s;

        RowsetSharedPtr rowset;
        ASSERT_EQ(Status::OK(), rowset_writer->build(rowset));
        input_rowsets.push_back(rowset);
    }

    // Create input rowset readers
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // Create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();

    // Create tablet and run vertical merge
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    Merger::Statistics stats;
    RowIdConversion rowid_conversion;
    stats.rowid_conversion = &rowid_conversion;

    auto s = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_rs_readers,
                                            output_rs_writer.get(), 10000, num_segments, &stats);
    ASSERT_TRUE(s.ok()) << s;

    RowsetSharedPtr out_rowset;
    ASSERT_EQ(Status::OK(), output_rs_writer->build(out_rowset));

    RowsetReaderContext reader_context;
    reader_context.need_ordered_result = false;
    auto read_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(tablet_schema->columns(), std::vector<ColumnId> {0, 1, 2}));
    reader_context.read_schema = read_schema;
    EXPECT_TRUE(read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_sequence_mapping=*/false)
                        .ok());
    RowsetReaderSharedPtr output_rs_reader;
    create_and_init_rowset_reader(out_rowset.get(), reader_context, &output_rs_reader);

    Block output_block;
    size_t output_rows = 0;
    do {
        output_block = read_schema->create_read_block();
        s = output_rs_reader->next_batch(&output_block);
        auto columns = output_block.get_columns_with_type_and_name();
        ASSERT_EQ(columns.size(), 3);
        const auto& nullable_v1 = assert_cast<const ColumnNullable&>(*columns[2].column);
        for (size_t row = 0; row < output_block.rows(); ++row) {
            int64_t k1 = columns[0].column->get_int(row);
            EXPECT_EQ(k1, output_rows);
            EXPECT_EQ(columns[1].column->get_bool(row), k1 % 2 != 0);
            if (k1 % 10 == 0) {
                EXPECT_FALSE(nullable_v1.is_null_at(row));
                EXPECT_EQ(nullable_v1.get_nested_column().get_int(row), k1 * 10);
            } else {
                EXPECT_TRUE(nullable_v1.is_null_at(row));
            }
            ++output_rows;
        }
    } while (s.ok());
    EXPECT_TRUE(s.is<END_OF_FILE>()) << s;
    EXPECT_EQ(output_rows, num_input_rowset * rows_per_segment);
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(), output_rows);
}

// Test that first-time compaction (no historical sampling) uses footer raw_data_bytes
// to estimate batch_size instead of hardcoded 992.
// This test verifies the footer-based estimation path is triggered and compaction succeeds.
TEST_F(VerticalCompactionTest, TestFirstCompactionUsesFooterEstimation) {
    // Use small data to ensure compaction completes quickly
    auto num_input_rowset = 2;
    auto num_segments = 1;
    auto rows_per_segment = 1024;
    SegmentsOverlapPB overlap = NONOVERLAPPING;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, overlap, input_data);

    TabletSchemaSPtr tablet_schema = create_schema();

    // Create input rowsets
    std::vector<RowsetSharedPtr> input_rowsets;
    for (auto i = 0; i < num_input_rowset; i++) {
        RowsetSharedPtr rowset = create_rowset(tablet_schema, overlap, input_data[i], i);
        input_rowsets.push_back(rowset);
    }

    // Create input rowset readers
    std::vector<RowsetReaderSharedPtr> input_rs_readers;
    for (auto& rowset : input_rowsets) {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
        input_rs_readers.push_back(std::move(rs_reader));
    }

    // Create output rowset writer
    auto writer_context = create_rowset_writer_context(tablet_schema, NONOVERLAPPING, 3456,
                                                       {0, input_rowsets.back()->end_version()});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto output_rs_writer = std::move(res).value();

    // Create tablet - fresh tablet has no historical sampling data,
    // so estimate_batch_size will hit the else branch and use footer raw_data_bytes.
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false);
    Merger::Statistics stats;
    RowIdConversion rowid_conversion;
    stats.rowid_conversion = &rowid_conversion;

    // Verify sample_infos are empty (no historical data)
    auto& sample_infos = tablet->get_sample_infos(ReaderType::READER_BASE_COMPACTION);
    EXPECT_TRUE(sample_infos.empty());

    // Run vertical merge - this should use footer raw_data_bytes for batch size estimation
    // since there is no historical sampling data.
    // The log should contain "estimate batch size from footer" instead of the old hardcoded path.
    auto s = Merger::vertical_merge_rowsets(tablet, ReaderType::READER_BASE_COMPACTION,
                                            *tablet_schema, input_rs_readers,
                                            output_rs_writer.get(), 100000, num_segments, &stats);
    ASSERT_TRUE(s.ok()) << s;

    RowsetSharedPtr out_rowset;
    ASSERT_EQ(Status::OK(), output_rs_writer->build(out_rowset));
    EXPECT_EQ(out_rowset->rowset_meta()->num_rows(),
              num_input_rowset * num_segments * rows_per_segment);

    // After first compaction, sample_infos should be populated with historical data
    // for subsequent compactions to use.
    auto& updated_infos = tablet->get_sample_infos(ReaderType::READER_BASE_COMPACTION);
    EXPECT_FALSE(updated_infos.empty());
}

// The footer knows the average width of a plain column. A few narrow rows at the start must not make
// the next block read the wide rows behind them all at once.
TEST_F(VerticalCompactionTest, NarrowFirstRowsOfSizedColumnKeepBlockSize) {
    constexpr int kWays = 2;
    constexpr int kRowsPerWay = 1200;
    constexpr int kNarrowRows = 80;
    // The size that a block of the segment reader aims at.
    constexpr size_t kBlockBytes = 8UL * 1024 * 1024;
    // Low enough that a block budget of limit / ways would hold only narrow rows at first.
    test::set_config(config::compaction_memory_bytes_limit, 4L * 1024 * 1024);
    // The row limit that an earlier compaction of narrow rows leaves behind.
    test::set_config(config::compaction_batch_size, 4064);
    const std::string payload(32UL * 1024, 'x');
    auto schema = create_wide_schema("VARCHAR", 65533, 1);
    auto tablet = create_tablet(*schema, false);

    MergeWayBlockRecorder blocks;
    Merger::Statistics stats;
    ASSERT_NO_FATAL_FAILURE(merge_ways(
            tablet, schema, kWays, kRowsPerWay,
            [&](int row, IColumn& column) {
                column.insert_data(payload.data(), row < kNarrowRows ? 1 : payload.size());
            },
            {}, &stats));
    EXPECT_EQ(stats.output_rows, kWays * kRowsPerWay);
    ASSERT_EQ(blocks.group(), "v0");
    EXPECT_LE(blocks.max_bytes(), 2 * kBlockBytes);
}

// A compaction that fails may have sampled only a few rows. The retry may read smaller batches if
// they were wide, but not larger ones than the failed compaction or one without a sample.
TEST_F(VerticalCompactionTest, RetryDoesNotReadLargerBatches) {
    test::set_config(config::compaction_batch_size, -1);
    // The value columns were added later, so the segments do not record their size. A row of the
    // last column group has 27 bytes.
    auto schema = create_wide_schema("BIGINT", 8, 8);
    auto written_schema = create_wide_schema("BIGINT", 8, 0);
    auto tablet = create_tablet(*schema, false);
    constexpr int64_t kHighLimit = 1L << 30;
    size_t max_rows = 0;

    // Without a sample, a batch has 992 rows. The sample of the failed merge would allow 4064.
    ASSERT_NO_FATAL_FAILURE(
            fail_and_retry(tablet, schema, written_schema, kHighLimit, kHighLimit, &max_rows));
    EXPECT_LE(max_rows, 992);

    // The sample of the retry above allowed the failed merge 4064 rows.
    ASSERT_NO_FATAL_FAILURE(
            fail_and_retry(tablet, schema, written_schema, kHighLimit, kHighLimit, &max_rows));
    EXPECT_LE(max_rows, 992);

    // The failed merge read only 32 rows at once, because its memory limit was low.
    ASSERT_NO_FATAL_FAILURE(
            fail_and_retry(tablet, schema, written_schema, 1024, kHighLimit, &max_rows));
    EXPECT_LE(max_rows, 32);

    // Without a sample again. The sample of the failed merge allows 303 rows.
    tablet->get_sample_infos(ReaderType::READER_BASE_COMPACTION).clear();
    ASSERT_NO_FATAL_FAILURE(
            fail_and_retry(tablet, schema, written_schema, 32L * 1024, 32L * 1024, &max_rows));
    EXPECT_LE(max_rows, 303);
}

// Columns with a recorded size do not start with a small block, so the sample of a failed
// compaction is as good as any other.
TEST_F(VerticalCompactionTest, RetryOfSizedColumnKeepsBatchSize) {
    test::set_config(config::compaction_batch_size, -1);
    auto schema = create_wide_schema("BIGINT", 8, 8);
    auto tablet = create_tablet(*schema, false);
    size_t max_rows = 0;
    constexpr int64_t kLimit = 1L << 30;
    ASSERT_NO_FATAL_FAILURE(fail_and_retry(tablet, schema, schema, kLimit, kLimit, &max_rows));
    EXPECT_EQ(max_rows, 4064);
}

// Rows of the same width must not shrink the batches of the next compaction, although the first
// block of a group without a size in the footer has only a few rows.
TEST_F(VerticalCompactionTest, ShortFirstBlockDoesNotLowerNextBatchSize) {
    constexpr int kWays = 4;
    constexpr int kRowsPerWay = 8192;
    test::set_config(config::compaction_batch_size, -1);
    // Each way may use 30 KB, which is 1,137 rows of 27 bytes. The first compaction reads 992 rows,
    // because it does not know the width.
    test::set_config(config::compaction_memory_bytes_limit, 120L * 1024);
    // The value columns were added later, so the segments do not record their size.
    auto schema = create_wide_schema("BIGINT", 8, 8);
    auto written_schema = create_wide_schema("BIGINT", 8, 0);
    auto tablet = create_tablet(*schema, false);

    size_t first_max_rows = 0;
    for (int round = 0; round < 2; ++round) {
        SCOPED_TRACE(round);
        MergeWayBlockRecorder blocks;
        Merger::Statistics stats;
        ASSERT_NO_FATAL_FAILURE(merge_ways(tablet, schema, kWays, kRowsPerWay, nullptr, {}, &stats,
                                           written_schema));
        EXPECT_EQ(stats.output_rows, kWays * kRowsPerWay);
        ASSERT_EQ(blocks.group(), "v5");
        if (round == 0) {
            first_max_rows = blocks.max_rows();
        } else {
            EXPECT_GE(blocks.max_rows(), first_max_rows);
        }
    }
}

// Columns with a size in the footer do not start with a small block, so only their first block is
// sampled, with all the memory it reserved. The recorded size of a column with only NULLs is 0.
TEST_F(VerticalCompactionTest, OnlyFirstBlockOfSizedColumnIsSampled) {
    constexpr int kRows = 3000;
    constexpr int kBatchRows = 500;
    test::set_config(config::compaction_batch_size, kBatchRows);
    auto schema = create_wide_schema("BIGINT", 8, 1);
    auto tablet = create_tablet(*schema, false);

    for (bool only_nulls : {false, true}) {
        SCOPED_TRACE(only_nulls);
        Merger::Statistics stats;
        ASSERT_NO_FATAL_FAILURE(merge_ways(
                tablet, schema, 1, kRows,
                [&](int row, IColumn& column) {
                    const int64_t value = row;
                    column.insert_data(only_nulls ? nullptr : reinterpret_cast<const char*>(&value),
                                       sizeof(value));
                },
                {}, &stats));
        EXPECT_EQ(stats.output_rows, kRows);
        const auto& sample = tablet->get_sample_infos(ReaderType::READER_BASE_COMPACTION).back();
        EXPECT_EQ(sample.rows, kBatchRows);
        // 8 bytes of data and 1 byte of null map per row.
        EXPECT_GT(sample.bytes, sample.rows * 9);
    }
}

// The sample must cover a full batch, because wide rows may follow the narrow ones in it.
TEST_F(VerticalCompactionTest, SampleCoversFullBatchOfUnsizedColumn) {
    constexpr int kBatchRows = 3000;
    test::set_config(config::compaction_batch_size, kBatchRows);
    // The value column was added later, so the segments do not record its size. 8 MB are 2048 rows,
    // so the batch is read in several blocks.
    const std::string payload(4UL * 1024, 'x');
    auto schema = create_wide_schema("STRING", 2147483643, 1, payload);
    auto written_schema = create_wide_schema("STRING", 2147483643, 0);
    auto tablet = create_tablet(*schema, false);

    Merger::Statistics stats;
    ASSERT_NO_FATAL_FAILURE(
            merge_ways(tablet, schema, 1, 2 * kBatchRows, nullptr, {}, &stats, written_schema));
    EXPECT_EQ(tablet->get_sample_infos(ReaderType::READER_BASE_COMPACTION).back().rows, kBatchRows);
}

// Deletes the first `rows` rows of every merge way. Two columns, so that zone maps cannot skip the
// deleted rows.
static std::vector<TCondition> delete_first_rows(int rows, int ways) {
    std::vector<TCondition> conditions(2);
    conditions[0].column_name = "k1";
    conditions[0].condition_op = "<";
    conditions[0].condition_values.push_back(std::to_string(rows * ways));
    conditions[1].column_name = "k2";
    conditions[1].condition_op = ">=";
    conditions[1].condition_values.emplace_back("0");
    return conditions;
}

// A long run of deleted rows must not be read in the small batches meant for the first rows of
// unknown width.
TEST_F(VerticalCompactionTest, DeletedFirstRowsAreReadInLargerBatches) {
    constexpr int kWays = 2;
    constexpr int kRowsPerWay = 20000;
    constexpr int kDeletedRows = 19990;
    test::set_config(config::compaction_batch_size, -1);
    // The value column was added later, so the segments do not record its size.
    auto schema = create_wide_schema("BIGINT", 8, 1);
    auto written_schema = create_wide_schema("BIGINT", 8, 0);
    auto tablet = create_tablet(*schema, false);

    MergeWayBlockRecorder blocks;
    Merger::Statistics stats;
    ASSERT_NO_FATAL_FAILURE(merge_ways(tablet, schema, kWays, kRowsPerWay, nullptr,
                                       delete_first_rows(kDeletedRows, kWays), &stats,
                                       written_schema));
    EXPECT_EQ(stats.output_rows, kWays * (kRowsPerWay - kDeletedRows));
    ASSERT_EQ(blocks.group(), "v0");
    EXPECT_LE(blocks.loads(), kWays * 100);
}

// Wide rows behind a deleted range are split where a compaction without the small first block would
// split them, so that they do not end up in one larger block.
TEST_F(VerticalCompactionTest, WideRowsBehindDeletedRowsKeepBlockSize) {
    constexpr int kWays = 2;
    // Without a known row width, a batch has 992 rows. The second one ends 32 rows behind the
    // deleted range.
    constexpr int kDeletedRows = 2 * 992 - 32;
    constexpr int kRowsPerWay = kDeletedRows + 64;
    test::set_config(config::compaction_batch_size, -1);
    const std::string payload(480UL * 1024, 'x');
    auto schema = create_wide_schema("STRING", 2147483643, 1, payload);
    auto written_schema = create_wide_schema("STRING", 2147483643, 0);
    auto tablet = create_tablet(*schema, false);

    MergeWayBlockRecorder blocks;
    Merger::Statistics stats;
    ASSERT_NO_FATAL_FAILURE(merge_ways(tablet, schema, kWays, kRowsPerWay, nullptr,
                                       delete_first_rows(kDeletedRows, kWays), &stats,
                                       written_schema));
    EXPECT_EQ(stats.output_rows, kWays * (kRowsPerWay - kDeletedRows));
    ASSERT_EQ(blocks.group(), "v0");
    EXPECT_LE(blocks.max_rows(), 32);
}

// Test that raw_data_bytes in segment footer accurately reflects the original data size
// for different column types, which is the foundation of footer-based batch size estimation.
TEST_F(VerticalCompactionTest, TestFooterRawDataBytesAccuracy) {
    // Create a schema with INT key + VARCHAR value to test both fixed and variable-length types
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    TabletSchemaPB tablet_schema_pb;
    tablet_schema_pb.set_keys_type(DUP_KEYS);
    tablet_schema_pb.set_num_short_key_columns(1);
    tablet_schema_pb.set_num_rows_per_row_block(1024);
    tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
    tablet_schema_pb.set_next_column_unique_id(3);

    ColumnPB* col_int = tablet_schema_pb.add_column();
    col_int->set_unique_id(1);
    col_int->set_name("c_int");
    col_int->set_type("INT");
    col_int->set_is_key(true);
    col_int->set_length(4);
    col_int->set_index_length(4);
    col_int->set_is_nullable(false);
    col_int->set_is_bf_column(false);

    ColumnPB* col_varchar = tablet_schema_pb.add_column();
    col_varchar->set_unique_id(2);
    col_varchar->set_name("c_varchar");
    col_varchar->set_type("VARCHAR");
    col_varchar->set_is_key(false);
    col_varchar->set_length(128);
    col_varchar->set_index_length(20);
    col_varchar->set_is_nullable(false);
    col_varchar->set_is_bf_column(false);

    tablet_schema->init_from_pb(tablet_schema_pb);

    // Write 1000 rows: INT values + VARCHAR strings of exactly 20 bytes each
    constexpr int kNumRows = 1000;
    constexpr int kStringLen = 20;
    std::string fixed_string(kStringLen, 'x');

    auto writer_context =
            create_rowset_writer_context(tablet_schema, NONOVERLAPPING, UINT32_MAX, {0, 0});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    Block block = tablet_schema->create_storage_block();
    auto columns = std::move(block).mutate_columns();
    for (int i = 0; i < kNumRows; i++) {
        int32_t int_val = i;
        columns[0]->insert_data(reinterpret_cast<const char*>(&int_val), sizeof(int_val));
        columns[1]->insert_data(fixed_string.data(), fixed_string.size());
    }
    ASSERT_TRUE(add_block_with_columns(rowset_writer.get(), &block, &columns).ok());
    ASSERT_TRUE(rowset_writer->flush().ok());

    RowsetSharedPtr rowset;
    ASSERT_EQ(Status::OK(), rowset_writer->build(rowset));
    ASSERT_EQ(1, rowset->rowset_meta()->num_segments());
    ASSERT_EQ(kNumRows, rowset->rowset_meta()->num_rows());

    // Load segments and read footer's raw_data_bytes
    auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowset);
    ASSERT_NE(beta_rowset, nullptr);
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(beta_rowset->load_segments(&segments).ok());
    ASSERT_EQ(1, segments.size());
    ASSERT_EQ(kNumRows, segments[0]->num_rows());

    // Collect raw_data_bytes per column from footer
    std::unordered_map<int32_t, uint64_t> raw_bytes_by_uid;
    auto st = segments[0]->traverse_column_meta_pbs([&](const segment_v2::ColumnMetaPB& meta) {
        if (meta.unique_id() >= 0 && meta.has_raw_data_bytes()) {
            raw_bytes_by_uid[meta.unique_id()] = meta.raw_data_bytes();
        }
    });
    ASSERT_TRUE(st.ok()) << st;

    // Verify INT column (uid=1): raw_data_bytes should be exactly kNumRows * sizeof(int32_t).
    // PageBuilder::get_raw_data_size() accumulates raw data bytes added via add(),
    // for fixed-width types this is exactly N * sizeof(T).
    ASSERT_TRUE(raw_bytes_by_uid.count(1) > 0) << "INT column raw_data_bytes not found in footer";
    EXPECT_EQ(raw_bytes_by_uid[1], kNumRows * sizeof(int32_t))
            << "INT column: expected " << kNumRows * sizeof(int32_t)
            << " total raw_data_bytes, got " << raw_bytes_by_uid[1];

    // Verify VARCHAR column (uid=2): raw_data_bytes should be exactly kNumRows * kStringLen.
    // BinaryPlainPageBuilder/BinaryDictPageBuilder only accumulate src->size (the raw string
    // payload), not offsets, varint length prefixes, or dictionary overhead.
    ASSERT_TRUE(raw_bytes_by_uid.count(2) > 0)
            << "VARCHAR column raw_data_bytes not found in footer";
    EXPECT_EQ(raw_bytes_by_uid[2], kNumRows * kStringLen)
            << "VARCHAR column: expected " << kNumRows * kStringLen << " total raw_data_bytes, got "
            << raw_bytes_by_uid[2];
}

// Verify that raw_data_bytes only counts non-null payload for nullable
// fixed-width columns. This is the premise that motivates the type_size
// lower bound in merger.cpp's footer-based per-row estimation: without it,
// a sparse nullable column would produce a per-row estimate far below the
// reader's actual memory footprint (which still allocates the full nested
// slot for null rows via ColumnNullable::insert_many_defaults).
TEST_F(VerticalCompactionTest, TestFooterRawDataBytesNullableSparse) {
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    TabletSchemaPB tablet_schema_pb;
    tablet_schema_pb.set_keys_type(DUP_KEYS);
    tablet_schema_pb.set_num_short_key_columns(1);
    tablet_schema_pb.set_num_rows_per_row_block(1024);
    tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
    tablet_schema_pb.set_next_column_unique_id(3);

    ColumnPB* col_key = tablet_schema_pb.add_column();
    col_key->set_unique_id(1);
    col_key->set_name("c_key");
    col_key->set_type("INT");
    col_key->set_is_key(true);
    col_key->set_length(4);
    col_key->set_index_length(4);
    col_key->set_is_nullable(false);
    col_key->set_is_bf_column(false);

    ColumnPB* col_val = tablet_schema_pb.add_column();
    col_val->set_unique_id(2);
    col_val->set_name("c_val");
    col_val->set_type("INT");
    col_val->set_is_key(false);
    col_val->set_length(4);
    col_val->set_index_length(4);
    col_val->set_is_nullable(true);
    col_val->set_is_bf_column(false);

    tablet_schema->init_from_pb(tablet_schema_pb);

    constexpr int kNumRows = 1000;
    constexpr int kNonNullCount = 100; // 10% non-null, 90% null

    auto writer_context =
            create_rowset_writer_context(tablet_schema, NONOVERLAPPING, UINT32_MAX, {0, 0});
    auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, true);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto rowset_writer = std::move(res).value();

    Block block = tablet_schema->create_storage_block();
    auto columns = std::move(block).mutate_columns();
    for (int i = 0; i < kNumRows; i++) {
        int32_t key_val = i;
        columns[0]->insert_data(reinterpret_cast<const char*>(&key_val), sizeof(key_val));
        if (i < kNonNullCount) {
            int32_t val = i;
            columns[1]->insert_data(reinterpret_cast<const char*>(&val), sizeof(val));
        } else {
            columns[1]->insert_default(); // ColumnNullable default is null
        }
    }
    ASSERT_TRUE(add_block_with_columns(rowset_writer.get(), &block, &columns).ok());
    ASSERT_TRUE(rowset_writer->flush().ok());

    RowsetSharedPtr rowset;
    ASSERT_EQ(Status::OK(), rowset_writer->build(rowset));
    ASSERT_EQ(1, rowset->rowset_meta()->num_segments());

    auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowset);
    ASSERT_NE(beta_rowset, nullptr);
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(beta_rowset->load_segments(&segments).ok());
    ASSERT_EQ(1, segments.size());

    std::unordered_map<int32_t, uint64_t> raw_bytes_by_uid;
    auto st = segments[0]->traverse_column_meta_pbs([&](const segment_v2::ColumnMetaPB& meta) {
        if (meta.unique_id() >= 0 && meta.has_raw_data_bytes()) {
            raw_bytes_by_uid[meta.unique_id()] = meta.raw_data_bytes();
        }
    });
    ASSERT_TRUE(st.ok()) << st;

    // Key column (non-null INT): full coverage, raw == kNumRows * 4.
    ASSERT_TRUE(raw_bytes_by_uid.count(1) > 0);
    EXPECT_EQ(raw_bytes_by_uid[1], kNumRows * sizeof(int32_t));

    // Value column (nullable INT, 90% null): raw_data_bytes only reflects
    // the non-null payload because ScalarColumnWriter::append_nulls() does
    // not advance the page builder. So raw == kNonNullCount * 4.
    //
    // If merger.cpp used `raw / total_rows` directly the per-row estimate
    // would be ~0.4 bytes (+1 for null map = 1.4), but the reader actually
    // allocates 4 bytes for every nested slot (regardless of null-ness)
    // plus 1 byte of null map = 5 bytes/row. The fixed-width type_size
    // lower bound is what closes that ~3.5x gap.
    ASSERT_TRUE(raw_bytes_by_uid.count(2) > 0);
    EXPECT_EQ(raw_bytes_by_uid[2], kNonNullCount * sizeof(int32_t));
    EXPECT_LT(raw_bytes_by_uid[2], kNumRows * sizeof(int32_t));
}

} // namespace doris
