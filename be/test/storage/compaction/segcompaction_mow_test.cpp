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
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <chrono>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker.h"
#include "storage/data_dir.h"
#include "storage/delete/calc_delete_bitmap_executor.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/beta_rowset_writer.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/segment/segment_loader.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/utils.h"
#include "testutil/test_config.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"
#include "util/slice.h"

namespace doris {
using namespace ErrorCode;

static const uint32_t MAX_PATH_LEN = 1024;
static const uint32_t TABLET_ID = 12345;
static StorageEngine* s_engine = nullptr;
static const std::string lTestDir = "./data_test/data/segcompaction_mow_test";

class SegCompactionMoWTest : public ::testing::TestWithParam<std::string> {
public:
    SegCompactionMoWTest() = default;

    void SetUp() {
        char buffer[MAX_PATH_LEN];
        EXPECT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        test::set_config(config::storage_root_path, std::string(buffer) + "/data_test");

        auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;

        std::vector<StorePath> paths;
        paths.emplace_back(config::storage_root_path, -1);

        doris::EngineOptions options;
        options.store_paths = paths;

        auto engine = std::make_unique<StorageEngine>(options);
        Status s = engine->open();
        EXPECT_TRUE(s.ok()) << s.to_string();
        s_engine = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        s = ThreadPoolBuilder("SegCompactionTaskThreadPool")
                    .set_min_threads(config::segcompaction_num_threads)
                    .set_max_threads(config::segcompaction_num_threads)
                    .build(&s_engine->_seg_compaction_thread_pool);
        EXPECT_TRUE(s.ok()) << s.to_string();

        _data_dir = std::make_unique<DataDir>(*s_engine, lTestDir);
        static_cast<void>(_data_dir->update_capacity());

        EXPECT_TRUE(io::global_local_filesystem()->create_directory(lTestDir).ok());
    }

    void TearDown() {
        ExecEnv* exec_env = doris::ExecEnv::GetInstance();
        s_engine = nullptr;
        exec_env->set_storage_engine(nullptr);
    }

protected:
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
    void create_tablet_schema(TabletSchemaSPtr tablet_schema) {
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(UNIQUE_KEYS);
        tablet_schema_pb.set_num_short_key_columns(2);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(5);
        // add seq column so that segcompaction will process delete bitmap
        tablet_schema_pb.set_sequence_col_idx(3);

        ColumnPB* column_1 = tablet_schema_pb.add_column();
        column_1->set_unique_id(1);
        column_1->set_name("k1");
        column_1->set_type("INT");
        column_1->set_is_key(true);
        column_1->set_length(4);
        column_1->set_index_length(4);
        column_1->set_is_nullable(true);
        column_1->set_is_bf_column(false);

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

        ColumnPB* v_column = tablet_schema_pb.add_column();
        v_column->set_unique_id(3);
        v_column->set_name(fmt::format("v1"));
        v_column->set_type("INT");
        v_column->set_length(4);
        v_column->set_is_key(false);
        v_column->set_is_nullable(false);
        v_column->set_is_bf_column(false);
        v_column->set_default_value(std::to_string(10));
        v_column->set_aggregation("NONE");

        ColumnPB* seq_column = tablet_schema_pb.add_column();
        seq_column->set_unique_id(4);
        seq_column->set_name(SEQUENCE_COL);
        seq_column->set_type("INT");
        seq_column->set_length(4);
        seq_column->set_is_key(false);
        seq_column->set_is_nullable(false);
        seq_column->set_is_bf_column(false);
        seq_column->set_default_value(std::to_string(10));
        seq_column->set_aggregation("NONE");

        tablet_schema->init_from_pb(tablet_schema_pb);
    }

    void create_rowset_writer_context(TabletSchemaSPtr tablet_schema,
                                      RowsetWriterContext* rowset_writer_context) {
        rowset_writer_context->rowset_id = s_engine->next_rowset_id();
        rowset_writer_context->tablet_id = TABLET_ID;
        rowset_writer_context->tablet_schema_hash = 1111;
        rowset_writer_context->partition_id = 10;
        rowset_writer_context->rowset_type = BETA_ROWSET;
        rowset_writer_context->tablet_path = lTestDir;
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = tablet_schema;
        rowset_writer_context->version.first = 10;
        rowset_writer_context->version.second = 10;
        rowset_writer_context->enable_segcompaction = true;

        TabletMetaSharedPtr tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->_tablet_id = TABLET_ID;
        static_cast<void>(tablet_meta->set_partition_id(10000));
        tablet_meta->_schema = tablet_schema;
        tablet_meta->_enable_unique_key_merge_on_write = true;
        auto tablet = std::make_shared<Tablet>(*s_engine, tablet_meta, _data_dir.get(), "test_str");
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

    bool check_data_read_with_delete_bitmap(TabletSchemaSPtr tablet_schema,
                                            DeleteBitmapPtr delete_bitmap, RowsetSharedPtr rowset,
                                            int expect_total_rows, int rows_mark_deleted,
                                            bool skip_value_check = false) {
        RowsetReaderContext reader_context;
        // use this type to avoid cache from other ut
        reader_context.reader_type = ReaderType::READER_QUERY;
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
        reader_context.delete_bitmap = delete_bitmap;

        Status s;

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
                // Only the merge iterator produces same-key bits.
                s = rowset_reader->is_merge_iterator()
                            ? rowset_reader->next_batch(&block_with_same_bit)
                            : rowset_reader->next_batch(output_block.get());
                if (s != Status::OK()) {
                    eof = true;
                }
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
                    if (!skip_value_check) {
                        // all v3%3==0 is deleted in all segments with an even number of ids.
                        EXPECT_TRUE(k2 % 2 != 0 || v3 % 3 != 0);
                    }
                    num_rows_read++;
                }
                output_block->clear();
            }
            EXPECT_EQ(Status::Error<END_OF_FILE>(""), s);
            EXPECT_EQ(rowset->rowset_meta()->num_rows(), expect_total_rows);
            EXPECT_EQ(num_rows_read, expect_total_rows - rows_mark_deleted);
            auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowset);
            std::vector<uint32_t> segment_num_rows;
            OlapReaderStatistics stats;
            EXPECT_TRUE(beta_rowset->get_segment_num_rows(&segment_num_rows, false, &stats).ok());
            size_t total_num_rows = 0;
            for (const auto& i : segment_num_rows) {
                total_num_rows += i;
            }
            EXPECT_EQ(total_num_rows, expect_total_rows);
        }
        return true;
    }

private:
    std::unique_ptr<DataDir> _data_dir;
};

DORIS_TEST_SUITE_CONFIG(SegCompactionMoWTest) {
    config::enable_segcompaction = true;
    config::tablet_map_shard_size = 1;
    config::txn_map_shard_size = 1;
    config::txn_shard_size = 1;
}

TEST_P(SegCompactionMoWTest, SegCompactionThenRead) {
    std::string delete_ratio = GetParam();
    test::set_config(config::enable_segcompaction, true);
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    RowsetSharedPtr rowset;
    const int num_segments = 15;
    const uint32_t rows_per_segment = 4096;
    test::set_config(config::segcompaction_candidate_max_rows, 6000); // set threshold above
                                                                      // rows_per_segment
    test::set_config(config::segcompaction_batch_size, 10);
    DeleteBitmapPtr delete_bitmap = std::make_shared<DeleteBitmap>(TABLET_ID);
    uint32_t rows_mark_deleted = 0;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);
        const auto rowset_name = writer_context.rowset_id.to_string();
        std::shared_ptr<RowsetIdUnorderedSet> rsids {std::make_shared<RowsetIdUnorderedSet>()};
        std::vector<RowsetSharedPtr> rowset_ptrs;
        writer_context.mow_context =
                std::make_shared<MowContext>(1, 1, rsids, rowset_ptrs, delete_bitmap);
        auto rowset_id = writer_context.rowset_id;

        auto res = RowsetFactory::create_rowset_writer(*s_engine, writer_context, false);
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
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                if (delete_ratio == "full") { // delete all data
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, i, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                } else {
                    // mark delete every 3 rows, for segments that seg_id is even number
                    if (i % 2 == 0 && rid % 3 == 0) {
                        writer_context.mow_context->delete_bitmap->add(
                                {rowset_id, i, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                        rows_mark_deleted++;
                    }
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        }

        size_t total_cardinality1 = 0;
        for (auto entry : delete_bitmap->delete_bitmap) {
            total_cardinality1 += entry.second.cardinality();
        }
        if (delete_ratio == "full") {
            EXPECT_EQ(num_segments, delete_bitmap->delete_bitmap.size());
        } else {
            EXPECT_EQ(num_segments / 2 + num_segments % 2, delete_bitmap->delete_bitmap.size());
        }
        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        std::vector<std::string> ls;
        ls.push_back(fmt::format("{}_0.dat", rowset_name));
        ls.push_back(fmt::format("{}_1.dat", rowset_name));
        ls.push_back(fmt::format("{}_2.dat", rowset_name));
        ls.push_back(fmt::format("{}_3.dat", rowset_name));
        ls.push_back(fmt::format("{}_4.dat", rowset_name));
        ls.push_back(fmt::format("{}_5.dat", rowset_name));
        ls.push_back(fmt::format("{}_6.dat", rowset_name));
        EXPECT_TRUE(check_dir(ls));
        // 7 segments plus 1 sentinel mark
        size_t total_cardinality2 = 0;
        for (auto entry : delete_bitmap->delete_bitmap) {
            if (std::get<1>(entry.first) == DeleteBitmap::INVALID_SEGMENT_ID) {
                continue;
            }
            total_cardinality2 += entry.second.cardinality();
        }
        if (delete_ratio == "full") {
            // 7 segments + 1 sentinel mark
            EXPECT_EQ(8, delete_bitmap->delete_bitmap.size());
        } else {
            EXPECT_EQ(5, delete_bitmap->delete_bitmap.size());
        }
        EXPECT_EQ(total_cardinality1, total_cardinality2);
    }

    EXPECT_TRUE(check_data_read_with_delete_bitmap(tablet_schema, delete_bitmap, rowset,
                                                   num_segments * rows_per_segment,
                                                   rows_mark_deleted));
}

TEST_F(SegCompactionMoWTest, SegCompactionInterleaveWithBig_ooooOOoOooooooooO) {
    test::set_config(config::enable_segcompaction, true);
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    RowsetSharedPtr rowset;
    test::set_config(config::segcompaction_candidate_max_rows, 6000); // set threshold above
                                                                      // rows_per_segment
    DeleteBitmapPtr delete_bitmap = std::make_shared<DeleteBitmap>(TABLET_ID);
    uint32_t rows_mark_deleted = 0;
    uint32_t total_written_rows = 0;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);
        std::shared_ptr<RowsetIdUnorderedSet> rsids {std::make_shared<RowsetIdUnorderedSet>()};
        std::vector<RowsetSharedPtr> rowset_ptrs;
        writer_context.mow_context =
                std::make_shared<MowContext>(1, 1, rsids, rowset_ptrs, delete_bitmap);
        auto rowset_id = writer_context.rowset_id;

        auto res = RowsetFactory::create_rowset_writer(*s_engine, writer_context, false);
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
        int segid = 0;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 2;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 1;
        rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 8;
        rows_per_segment = 4096;
        std::map<uint32_t, uint32_t> unique_keys;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                // generate some duplicate rows, segment compaction will merge them
                int rand_i = rand() % (num_segments - 3);
                uint32_t k1 = rid * 100 + rand_i;
                uint32_t k2 = rand_i;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows
                if (rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                }
                unique_keys.emplace(k1, rid);
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
            segid++;
        }
        // these 8 segments should be compacted to 1 segment finally
        // so the finally written rows should be the unique rows after compaction
        total_written_rows += unique_keys.size();
        for (auto entry : unique_keys) {
            if (entry.second % 3 == 0) {
                rows_mark_deleted++;
            }
        }

        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
            segid++;
            total_written_rows += rows_per_segment;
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
        EXPECT_TRUE(check_dir(ls));
        EXPECT_EQ(6, delete_bitmap->delete_bitmap.size());
    }
    EXPECT_TRUE(check_data_read_with_delete_bitmap(tablet_schema, delete_bitmap, rowset,
                                                   total_written_rows, rows_mark_deleted, true));
}

TEST_F(SegCompactionMoWTest, SegCompactionInterleaveWithBig_OoOoO) {
    test::set_config(config::enable_segcompaction, true);
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    RowsetSharedPtr rowset;
    test::set_config(config::segcompaction_candidate_max_rows, 6000); // set threshold above
    test::set_config(config::segcompaction_batch_size, 5);
    DeleteBitmapPtr delete_bitmap = std::make_shared<DeleteBitmap>(TABLET_ID);
    uint32_t rows_mark_deleted = 0;
    uint32_t total_written_rows = 0;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);
        std::shared_ptr<RowsetIdUnorderedSet> rsids {std::make_shared<RowsetIdUnorderedSet>()};
        std::vector<RowsetSharedPtr> rowset_ptrs;
        writer_context.mow_context =
                std::make_shared<MowContext>(1, 1, rsids, rowset_ptrs, delete_bitmap);
        auto rowset_id = writer_context.rowset_id;

        auto res = RowsetFactory::create_rowset_writer(*s_engine, writer_context, false);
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
        int segid = 0;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 1;
        rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 1;
        rows_per_segment = 4096;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            segid++;
            total_written_rows += rows_per_segment;
        }
        num_segments = 1;
        rows_per_segment = 6400;
        for (int i = 0; i < num_segments; ++i) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < rows_per_segment; ++rid) {
                uint32_t k1 = rid * 100 + segid;
                uint32_t k2 = segid;
                uint32_t k3 = rid;
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (segid % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, segid, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
            segid++;
            total_written_rows += rows_per_segment;
        }

        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        const auto rowset_name = writer_context.rowset_id.to_string();
        std::vector<std::string> ls;
        ls.push_back(rowset_name + "_0.dat"); // O
        ls.push_back(rowset_name + "_1.dat"); // o
        ls.push_back(rowset_name + "_2.dat"); // O
        ls.push_back(rowset_name + "_3.dat"); // o
        ls.push_back(rowset_name + "_4.dat"); // O
        EXPECT_TRUE(check_dir(ls));
    }

    EXPECT_TRUE(check_data_read_with_delete_bitmap(tablet_schema, delete_bitmap, rowset,
                                                   total_written_rows, rows_mark_deleted));
}

TEST_F(SegCompactionMoWTest, SegCompactionNotTrigger) {
    test::set_config(config::enable_segcompaction, true);
    Status s;
    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    RowsetSharedPtr rowset;
    const int num_segments = 8;
    const uint32_t rows_per_segment = 4096;
    test::set_config(config::segcompaction_candidate_max_rows, 6000); // set threshold above
                                                                      // rows_per_segment
    test::set_config(config::segcompaction_batch_size, 10);
    DeleteBitmapPtr delete_bitmap = std::make_shared<DeleteBitmap>(TABLET_ID);
    uint32_t rows_mark_deleted = 0;
    { // write `num_segments * rows_per_segment` rows to rowset
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, &writer_context);
        std::shared_ptr<RowsetIdUnorderedSet> rsids {std::make_shared<RowsetIdUnorderedSet>()};
        std::vector<RowsetSharedPtr> rowset_ptrs;
        writer_context.mow_context =
                std::make_shared<MowContext>(1, 1, rsids, rowset_ptrs, delete_bitmap);
        auto rowset_id = writer_context.rowset_id;

        auto res = RowsetFactory::create_rowset_writer(*s_engine, writer_context, false);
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
                uint32_t seq = 0;
                columns[0]->insert_data((const char*)&k1, sizeof(k1));
                columns[1]->insert_data((const char*)&k2, sizeof(k2));
                columns[2]->insert_data((const char*)&k3, sizeof(k3));
                columns[3]->insert_data((const char*)&seq, sizeof(seq));
                // mark delete every 3 rows, for segments that seg_id is even number
                if (i % 2 == 0 && rid % 3 == 0) {
                    writer_context.mow_context->delete_bitmap->add(
                            {rowset_id, i, DeleteBitmap::TEMP_VERSION_COMMON}, rid);
                    rows_mark_deleted++;
                }
            }
            s = add_block_with_columns(rowset_writer.get(), &block, &columns);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_EQ(Status::OK(), s);
            ASSERT_EQ(Status::OK(), beta_writer._wait_flying_segcompaction());
        }

        EXPECT_EQ(num_segments / 2 + num_segments % 2, delete_bitmap->delete_bitmap.size());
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
        ls.push_back(rowset_name + "_7.dat");
        EXPECT_TRUE(check_dir(ls));
        EXPECT_EQ(num_segments / 2 + num_segments % 2, delete_bitmap->delete_bitmap.size());

        EXPECT_FALSE(static_cast<BetaRowsetWriter*>(rowset_writer.get())->is_segcompacted());
    }

    EXPECT_TRUE(check_data_read_with_delete_bitmap(tablet_schema, delete_bitmap, rowset,
                                                   num_segments * rows_per_segment,
                                                   rows_mark_deleted));
}

TEST_F(SegCompactionMoWTest, WaitForSequenceDeleteBeforeSegmentCompaction) {
    test::set_config(config::segcompaction_batch_size, 3);
    auto schema = std::make_shared<TabletSchema>();
    create_tablet_schema(schema);
    auto append = [&](RowsetWriter* writer, int32_t key, int32_t sequence) {
        auto block = schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        const int32_t value = 0;
        columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
        columns[1]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
        columns[2]->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
        columns[3]->insert_data(reinterpret_cast<const char*>(&sequence), sizeof(sequence));
        RETURN_IF_ERROR(add_block_with_columns(writer, &block, &columns));
        return writer->flush();
    };

    RowsetWriterContext history;
    create_rowset_writer_context(schema, &history);
    history.enable_unique_key_merge_on_write = true;
    history.enable_segcompaction = false;
    history.version = {2, 2};
    auto previous = RowsetFactory::create_rowset_writer(*s_engine, history, false);
    ASSERT_TRUE(previous.has_value()) << previous.error();
    ASSERT_EQ(Status::OK(), append(previous.value().get(), 1, 2));
    RowsetSharedPtr old;
    ASSERT_EQ(Status::OK(), previous.value()->build(old));
    ASSERT_EQ(Status::OK(), std::static_pointer_cast<Tablet>(history.tablet)->add_rowset(old));

    RowsetWriterContext ctx;
    create_rowset_writer_context(schema, &ctx);
    ctx.tablet = history.tablet;
    ctx.enable_unique_key_merge_on_write = true;
    auto ids = std::make_shared<RowsetIdUnorderedSet>();
    ids->insert(old->rowset_id());
    auto bitmap = std::make_shared<DeleteBitmap>(TABLET_ID);
    ctx.mow_context =
            std::make_shared<MowContext>(2, 1, ids, std::vector<RowsetSharedPtr> {old}, bitmap);
    auto result = RowsetFactory::create_rowset_writer(*s_engine, ctx, false);
    ASSERT_TRUE(result.has_value()) << result.error();
    auto* writer = static_cast<BetaRowsetWriter*>(result.value().get());

    // Hold the lower-sequence row just before it is marked deleted. If the first wait
    // is in build(), segments 0 and 1 have already merged without the mark.
    CountDownLatch found(1);
    CountDownLatch release(1);
    auto* sp = SyncPoint::get_instance();
    const bool was_enabled = sp->get_enable();
    SyncPoint::CallbackGuard lookup_guard, wait_guard, submit_guard;
    Defer cleanup {[&] {
        release.count_down();
        EXPECT_EQ(Status::OK(), writer->_calc_delete_bitmap_token->wait());
        if (!was_enabled) {
            sp->disable_processing();
        }
    }};
    sp->set_call_back(
            "BaseTablet::lookup_row_key:found",
            [&](auto&& args) {
                if (try_any_cast<Rowset*>(args[1]) == old.get()) {
                    found.count_down();
                    EXPECT_TRUE(release.wait_for(std::chrono::seconds(10)));
                }
            },
            &lookup_guard);
    sp->set_call_back(
            "CalcDeleteBitmapToken::wait",
            [&](auto&& args) {
                if (try_any_cast<CalcDeleteBitmapToken*>(args[0]) ==
                    writer->_calc_delete_bitmap_token.get()) {
                    release.count_down();
                }
            },
            &wait_guard);
    int submitted = 0;
    sp->set_call_back(
            "CalcDeleteBitmapToken::submit_func:before_submit",
            [&](auto&& args) {
                if (try_any_cast<CalcDeleteBitmapToken*>(args[0]) ==
                    writer->_calc_delete_bitmap_token.get()) {
                    EXPECT_EQ(submitted, writer->_num_segment.load());
                    ++submitted;
                }
            },
            &submit_guard);
    sp->enable_processing();

    ASSERT_EQ(Status::OK(), append(writer, 2, 1));
    ASSERT_EQ(Status::OK(), append(writer, 1, 1));
    ASSERT_TRUE(found.wait_for(std::chrono::seconds(10)));
    ASSERT_EQ(Status::OK(), append(writer, 3, 1));
    ASSERT_EQ(Status::OK(), writer->_wait_flying_segcompaction());
    RowsetSharedPtr rowset;
    ASSERT_EQ(Status::OK(), writer->build(rowset));
    ASSERT_EQ(3, submitted);
    ASSERT_EQ(2, rowset->num_segments());
    // Key 1 moved from segment 1 to the first row of the merged segment.
    EXPECT_TRUE(bitmap->contains({ctx.rowset_id, 0, DeleteBitmap::TEMP_VERSION_COMMON}, 0));
    EXPECT_TRUE(check_data_read_with_delete_bitmap(schema, bitmap, old, 1, 0, true));
    EXPECT_TRUE(check_data_read_with_delete_bitmap(schema, bitmap, rowset, 3, 1, true));
}

// Control the race by completing T1's segment compaction, then publishing T2's live key,
// then calculating T1's publish bitmap. No sleeps or scheduler timing determine the order.
TEST_F(SegCompactionMoWTest, ExpiredKeysSurviveUntilPublishConflictResolution) {
    test::set_config(config::segcompaction_batch_size, 3);
    auto schema = std::make_shared<TabletSchema>();
    create_tablet_schema(schema);
    TabletSchemaPB pb;
    schema->to_schema_pb(&pb);
    auto* ttl = pb.add_column();
    ttl->set_unique_id(5);
    ttl->set_name(TTL_COL);
    ttl->set_type("BIGINT");
    ttl->set_length(8);
    ttl->set_is_key(false);
    ttl->set_is_nullable(true);
    ttl->set_aggregation("NONE");
    ttl->set_default_value("NULL");
    pb.set_ttl_col_idx(4);
    pb.set_next_column_unique_id(6);
    schema->init_from_pb(pb);

    RowsetWriterContext first_context;
    create_rowset_writer_context(schema, &first_context);
    first_context.enable_unique_key_merge_on_write = true;
    auto bitmap = std::make_shared<DeleteBitmap>(TABLET_ID);
    // T1's captured snapshot contains no T2 rowset.
    first_context.mow_context =
            std::make_shared<MowContext>(1, 1, std::make_shared<RowsetIdUnorderedSet>(),
                                         std::vector<RowsetSharedPtr> {}, bitmap);
    auto first_result = RowsetFactory::create_rowset_writer(*s_engine, first_context, false);
    ASSERT_TRUE(first_result.has_value()) << first_result.error();
    auto first_writer = std::move(first_result).value();
    auto* beta_writer = static_cast<BetaRowsetWriter*>(first_writer.get());
    auto append = [&](RowsetWriter* writer, int32_t key, int64_t expiration) {
        auto block = schema->create_storage_block();
        auto columns = std::move(block).mutate_columns();
        const int32_t value = 10;
        const int32_t sequence = 1;
        columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
        columns[1]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
        columns[2]->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
        columns[3]->insert_data(reinterpret_cast<const char*>(&sequence), sizeof(sequence));
        columns[4]->insert_data(reinterpret_cast<const char*>(&expiration), sizeof(expiration));
        RETURN_IF_ERROR(add_block_with_columns(writer, &block, &columns));
        return writer->flush();
    };
    for (int32_t key = 0; key < 4; ++key) {
        ASSERT_EQ(Status::OK(), append(first_writer.get(), key, 0));
        ASSERT_EQ(Status::OK(), beta_writer->_wait_flying_segcompaction());
    }
    RowsetSharedPtr first;
    ASSERT_EQ(Status::OK(), first_writer->build(first));
    ASSERT_TRUE(beta_writer->is_segcompacted());
    ASSERT_EQ(4, first->num_rows());

    // T2 becomes visible first, with the same key and sequence but a live TTL.
    RowsetWriterContext second_context;
    create_rowset_writer_context(schema, &second_context);
    second_context.tablet = first_context.tablet;
    second_context.enable_unique_key_merge_on_write = true;
    second_context.enable_segcompaction = false;
    second_context.version = {2, 2};
    auto second_result = RowsetFactory::create_rowset_writer(*s_engine, second_context, false);
    ASSERT_TRUE(second_result.has_value()) << second_result.error();
    auto second_writer = std::move(second_result).value();
    ASSERT_EQ(Status::OK(), append(second_writer.get(), 0, std::numeric_limits<int64_t>::max()));
    RowsetSharedPtr second;
    ASSERT_EQ(Status::OK(), second_writer->build(second));
    ASSERT_EQ(Status::OK(),
              std::static_pointer_cast<Tablet>(first_context.tablet)->add_rowset(second));

    // Publishing T1 must delete T2 even though T1's final value is already expired.
    SegmentCacheHandle segments;
    ASSERT_EQ(Status::OK(), SegmentLoader::instance()->load_segments(
                                    std::static_pointer_cast<BetaRowset>(first), &segments, false));
    ASSERT_EQ(Status::OK(),
              BaseTablet::calc_delete_bitmap(first_context.tablet, first, segments.get_segments(),
                                             {second}, bitmap, 2, nullptr, nullptr));
    EXPECT_TRUE(bitmap->contains({second->rowset_id(), 0, DeleteBitmap::TEMP_VERSION_COMMON}, 0));
}

INSTANTIATE_TEST_SUITE_P(Params, SegCompactionMoWTest,
                         ::testing::ValuesIn(std::vector<std::string> {"partial", "full"}));

} // namespace doris

// @brief Test Stub
