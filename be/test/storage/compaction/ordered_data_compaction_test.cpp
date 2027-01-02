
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
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/olap_common.pb.h>
#include <gen_cpp/olap_file.pb.h>
#include <glog/logging.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <stdint.h>
#include <unistd.h>

#include <memory>
#include <ostream>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "json2pb/json_to_pb.h"
#include "runtime/exec_env.h"
#include "storage/compaction/cumulative_compaction.h"
#include "storage/compaction/full_compaction.h"
#include "storage/data_dir.h"
#include "storage/delete/delete_handler.h"
#include "storage/index/index_writer.h"
#include "storage/olap_common.h"
#include "storage/options.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/utils.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/uid_util.h"

namespace doris {
using namespace ErrorCode;

static const uint32_t MAX_PATH_LEN = 1024;
static StorageEngine* engine_ref = nullptr;

class OrderedDataCompactionTest : public ::testing::Test {
    // Puts back the TmpFileDirs that SetUp replaces; first member, so destroyed last.
    test::ScopedTmpFileDirs _tmp_file_dirs_scope;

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
        // tmp dir
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(tmp_dir).ok());
        EXPECT_TRUE(io::global_local_filesystem()->create_directory(tmp_dir).ok());
        std::vector<StorePath> paths;
        paths.emplace_back(std::string(tmp_dir), 1024000000);
        auto tmp_file_dirs = std::make_unique<segment_v2::TmpFileDirs>(paths);
        st = tmp_file_dirs->init();
        EXPECT_TRUE(st.ok()) << st.to_json();
        _tmp_file_dirs_scope.install(std::move(tmp_file_dirs));

        doris::EngineOptions options;
        auto engine = std::make_unique<StorageEngine>(options);
        engine_ref = engine.get();
        _data_dir = std::make_unique<DataDir>(*engine_ref, absolute_dir);
        static_cast<void>(_data_dir->update_capacity());
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
    }
    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(absolute_dir).ok());
        engine_ref = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        // Otherwise the relaxed minimum segment size leaks into every later suite and sends its
        // compactions down the ordered link-file path instead of a real merge.
    }

    TabletSchemaSPtr create_schema(KeysType keys_type = DUP_KEYS, bool with_version_column = false,
                                   bool with_commit_tso_column = false,
                                   bool unset_version_col_idx = false) {
        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(keys_type);
        tablet_schema_pb.set_num_short_key_columns(1);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4 + with_version_column +
                                                   with_commit_tso_column);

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

        if (with_version_column) {
            ColumnPB* version_column = tablet_schema_pb.add_column();
            version_column->set_unique_id(4);
            version_column->set_name(VERSION_COL);
            version_column->set_type("BIGINT");
            version_column->set_is_key(false);
            version_column->set_is_nullable(false);
            version_column->set_visible(false);
            version_column->set_default_value("0");
            version_column->set_length(8);
            version_column->set_index_length(8);
            version_column->set_aggregation("REPLACE");
            if (!unset_version_col_idx) {
                tablet_schema_pb.set_version_col_idx(3);
            }
        }

        if (with_commit_tso_column) {
            tablet_schema_pb.set_commit_tso_col_idx(tablet_schema_pb.column_size());
            ColumnPB* tso_column = tablet_schema_pb.add_column();
            tso_column->set_unique_id(tablet_schema_pb.column_size());
            tso_column->set_name(COMMIT_TSO_COL);
            tso_column->set_type("BIGINT");
            tso_column->set_is_key(false);
            tso_column->set_is_nullable(false);
            tso_column->set_visible(false);
            tso_column->set_default_value("0");
            tso_column->set_length(8);
            tso_column->set_index_length(8);
            tso_column->set_aggregation("NONE");
        }

        tablet_schema->init_from_pb(tablet_schema_pb);
        return tablet_schema;
    }

    TabletSchemaSPtr create_inverted_index_v1_schema(KeysType keys_type = DUP_KEYS) {
        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(keys_type);
        tablet_schema_pb.set_num_short_key_columns(1);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);
        tablet_schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V1);

        auto* index_pb = tablet_schema_pb.add_index();
        index_pb->set_index_id(1);
        index_pb->set_index_name("c1_index");
        index_pb->set_index_type(IndexType::INVERTED);
        index_pb->add_col_unique_id(2);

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

    void create_rowset_writer_context(TabletSchemaSPtr tablet_schema, const std::string& rowset_dir,
                                      const SegmentsOverlapPB& overlap,
                                      uint32_t max_rows_per_segment,
                                      RowsetWriterContext* rowset_writer_context) {
        static int64_t inc_id = 1000;
        rowset_writer_context->rowset_id = engine_ref->next_rowset_id();
        rowset_writer_context->rowset_type = BETA_ROWSET;
        rowset_writer_context->data_dir = _data_dir.get();
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = tablet_schema;
        rowset_writer_context->tablet_path = rowset_dir;
        rowset_writer_context->version = Version(inc_id, inc_id);
        rowset_writer_context->segments_overlap = overlap;
        rowset_writer_context->max_rows_per_segment = max_rows_per_segment;
        inc_id++;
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
            TabletSchemaSPtr tablet_schema, TabletSharedPtr tablet,
            const SegmentsOverlapPB& overlap,
            std::vector<std::vector<std::tuple<int64_t, int64_t>>> rowset_data,
            Version version = Version(-1, -1), int64_t stored_version = 0) {
        RowsetWriterContext writer_context;
        if (overlap == NONOVERLAPPING) {
            for (auto i = 1; i < rowset_data.size(); i++) {
                auto& last_seg_data = rowset_data[i - 1];
                auto& cur_seg_data = rowset_data[i];
                int64_t last_seg_max = std::get<0>(last_seg_data[last_seg_data.size() - 1]);
                int64_t cur_seg_min = std::get<0>(cur_seg_data[0]);
                EXPECT_LT(last_seg_max, cur_seg_min);
            }
        }
        create_rowset_writer_context(tablet_schema, tablet->tablet_path(), overlap, UINT32_MAX,
                                     &writer_context);
        if (version.first >= 0) {
            writer_context.version = version;
        }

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
                if (auto version_idx = tablet_schema->field_index(VERSION_COL); version_idx >= 0) {
                    columns[version_idx]->insert_data((const char*)&stored_version,
                                                      sizeof(stored_version));
                }
                if (tablet_schema->commit_tso_col_idx() >= 0) {
                    int64_t tso_placeholder = 0;
                    columns[tablet_schema->commit_tso_col_idx()]->insert_data(
                            (const char*)&tso_placeholder, sizeof(tso_placeholder));
                }
                num_rows++;
            }
            block.set_columns(std::move(columns));
            auto s = rowset_writer->add_block(&block);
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

    std::vector<int64_t> read_hidden_values(Rowset* rowset, const TabletSchemaSPtr& tablet_schema,
                                            ColumnId hidden_column_id) {
        auto read_schema = std::make_shared<ReadSchema>(project_columns_by_ordinal(
                tablet_schema->columns(), std::vector<ColumnId> {0, hidden_column_id}));
        EXPECT_TRUE(read_schema->init_from_tablet_schema(*tablet_schema, false).ok());
        RowsetReaderContext reader_context;
        reader_context.read_schema = read_schema;
        RowsetReaderSharedPtr reader;
        create_and_init_rowset_reader(rowset, reader_context, &reader);
        std::vector<int64_t> values;
        Status status = Status::OK();
        do {
            Block block = read_schema->create_read_block();
            status = reader->next_batch(&block);
            for (size_t i = 0; i < block.rows(); ++i) {
                values.push_back(block.get_by_position(1).column->get_int(i));
            }
        } while (status.ok());
        EXPECT_EQ(status, Status::Error<END_OF_FILE>(""));
        return values;
    }

    std::vector<int64_t> read_versions(Rowset* rowset, const TabletSchemaSPtr& tablet_schema) {
        return read_hidden_values(rowset, tablet_schema, tablet_schema->field_index(VERSION_COL));
    }

    void init_rs_meta(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end) {
        std::string json_rowset_meta = R"({
            "rowset_id": 540085,
            "tablet_id": 15674,
            "partition_id": 10000,
            "txn_id": 4045,
            "tablet_schema_hash": 567997588,
            "rowset_type": "BETA_ROWSET",
            "rowset_state": "VISIBLE",
            "start_version": 2,
            "end_version": 2,
            "num_rows": 3929,
            "total_disk_size": 84699,
            "data_disk_size": 84464,
            "index_disk_size": 235,
            "empty": false,
            "load_id": {
                "hi": -5350970832824939812,
                "lo": -6717994719194512122
            },
            "creation_time": 1553765670
        })";

        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);

        pb1->init_from_pb(rowset_meta_pb);
    }

    void add_delete_predicate(TabletSharedPtr tablet, DeletePredicatePB& del_pred,
                              int64_t version) {
        RowsetMetaSharedPtr rsm(new RowsetMeta());
        init_rs_meta(rsm, version, version);
        RowsetId id;
        id.init(version * 1000);
        rsm->set_rowset_id(id);
        rsm->set_delete_predicate(del_pred);
        rsm->set_tablet_schema(tablet->tablet_schema());
        RowsetSharedPtr rowset = std::make_shared<BetaRowset>(tablet->tablet_schema(), rsm, "");
        static_cast<void>(tablet->add_rowset(rowset));
    }

    TabletSharedPtr create_tablet(const TabletSchema& tablet_schema,
                                  bool enable_unique_key_merge_on_write, int64_t version,
                                  bool has_delete_handler) {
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

        TabletSharedPtr tablet(new Tablet(*engine_ref, tablet_meta, _data_dir.get()));
        static_cast<void>(tablet->init());
        if (has_delete_handler) {
            // delete data with key < 1000
            std::vector<TCondition> conditions;
            TCondition condition;
            condition.column_name = tablet_schema.column(0).name();
            condition.condition_op = "<";
            condition.condition_values.clear();
            condition.condition_values.push_back("100");
            conditions.push_back(condition);

            DeletePredicatePB del_pred;
            Status st =
                    DeleteHandler::generate_delete_predicate(tablet_schema, conditions, &del_pred);
            EXPECT_EQ(Status::OK(), st);
            add_delete_predicate(tablet, del_pred, version);
        }
        return tablet;
    }

    // all rowset's data are non overlappint
    void generate_input_data(
            uint32_t num_input_rowset, uint32_t num_segments, uint32_t rows_per_segment,
            std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>>& input_data) {
        static int data = 0;
        for (auto i = 0; i < num_input_rowset; i++) {
            std::vector<std::vector<std::tuple<int64_t, int64_t>>> rowset_data;
            for (auto j = 0; j < num_segments; j++) {
                std::vector<std::tuple<int64_t, int64_t>> segment_data;
                for (auto n = 0; n < rows_per_segment; n++) {
                    int64_t c1 = data;
                    int64_t c2 = data + 1;
                    ++data;
                    segment_data.emplace_back(c1, c2);
                }
                rowset_data.emplace_back(segment_data);
            }
            input_data.emplace_back(rowset_data);
        }
    }

private:
    const std::string kTestDir = "/ut_dir/ordered_compaction_test";
    const std::string tmp_dir = "./ut_dir/ordered_compaction_test/tmp";
    std::string absolute_dir;
    std::unique_ptr<DataDir> _data_dir;
};

DORIS_TEST_SUITE_CONFIG(OrderedDataCompactionTest) {
    config::enable_ordered_data_compaction = true;
    config::ordered_data_compaction_min_segment_size = 10;
    config::segments_key_bounds_truncation_threshold = -1;
}

TEST_F(OrderedDataCompactionTest, RowTtlRequiresRowMergeForOrderedInputs) {
    TabletSchemaPB schema_pb;
    create_schema()->to_schema_pb(&schema_pb);
    auto* ttl = schema_pb.add_column();
    ttl->set_unique_id(3);
    ttl->set_name(TTL_COL);
    ttl->set_type("BIGINT");
    ttl->set_length(8);
    ttl->set_is_key(false);
    ttl->set_is_nullable(true);
    ttl->set_aggregation("NONE");
    schema_pb.set_ttl_col_idx(2);
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);

    TabletMetaPB meta_pb;
    meta_pb.set_tablet_id(2);
    meta_pb.set_schema_hash(3333);
    meta_pb.set_tablet_state(PB_RUNNING);
    meta_pb.mutable_schema()->CopyFrom(schema_pb);
    auto meta = std::make_shared<TabletMeta>();
    meta->init_from_pb(meta_pb);
    auto tablet = std::make_shared<Tablet>(*engine_ref, meta, _data_dir.get());
    ASSERT_TRUE(tablet->init().ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    CumulativeCompaction compaction(*engine_ref, tablet);
    for (int32_t batch = 0; batch < 2; ++batch) {
        RowsetWriterContext context;
        create_rowset_writer_context(schema, tablet->tablet_path(), NONOVERLAPPING, UINT32_MAX,
                                     &context);
        auto result = RowsetFactory::create_rowset_writer(*engine_ref, context, false);
        ASSERT_TRUE(result.has_value()) << result.error();
        auto writer = std::move(result).value();
        Block block = schema->create_storage_block();
        {
            auto guard = block.mutate_columns_scoped();
            auto& columns = guard.mutable_columns();
            for (int32_t row = 0; row < 100; ++row) {
                const int32_t key = batch * 100 + row;
                const int64_t expiration = 0;
                columns[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                columns[1]->insert_data(reinterpret_cast<const char*>(&row), sizeof(row));
                columns[2]->insert_data(reinterpret_cast<const char*>(&expiration),
                                        sizeof(expiration));
            }
        }
        ASSERT_TRUE(writer->add_block(&block).ok());
        ASSERT_TRUE(writer->flush().ok());
        RowsetSharedPtr rowset;
        ASSERT_TRUE(writer->build(rowset).ok());
        compaction._input_rowsets.push_back(std::move(rowset));
    }

    // These sorted, disjoint rowsets satisfy the ordinary link-file optimization, but all
    // 200 expired rows need the reader's visibility filter before publishing a new rowset.
    std::string first_max_key;
    std::string second_min_key;
    ASSERT_TRUE(compaction._input_rowsets[0]->last_key(&first_max_key));
    ASSERT_TRUE(compaction._input_rowsets[1]->first_key(&second_min_key));
    ASSERT_LT(first_max_key, second_min_key);
    EXPECT_FALSE(compaction.handle_ordered_data_compaction());
    EXPECT_EQ(nullptr, compaction._output_rowset);
}

TEST_F(OrderedDataCompactionTest, RowTtlCompactionSnapshotsMutablePolicy) {
    TabletSchemaPB schema_pb;
    create_schema()->to_schema_pb(&schema_pb);
    auto* ttl = schema_pb.add_column();
    ttl->set_unique_id(3);
    ttl->set_name(TTL_COL);
    ttl->set_type("DATETIMEV2");
    ttl->set_frac(6);
    ttl->set_is_nullable(true);
    ttl->set_aggregation("NONE");
    schema_pb.set_ttl_col_idx(2);
    schema_pb.set_row_ttl_duration_us(100);
    TabletMetaPB pb;
    pb.set_tablet_id(2);
    pb.set_schema_hash(3333);
    pb.set_tablet_state(PB_RUNNING);
    *pb.mutable_schema() = schema_pb;
    auto meta = std::make_shared<TabletMeta>();
    meta->init_from_pb(pb);
    auto tablet = std::make_shared<Tablet>(*engine_ref, meta, _data_dir.get());
    ASSERT_TRUE(tablet->init().ok());
    FullCompaction compaction(*engine_ref, tablet);
    compaction._cur_tablet_schema = tablet->tablet_schema();
    compaction.snapshot_row_ttl();
    EXPECT_EQ(100, compaction._cur_tablet_schema->row_ttl_duration_us());
    RowTtlConfigPB policy;
    policy.set_duration_us(7);
    policy.set_config_version(1);
    {
        std::unique_lock lock(tablet->get_header_lock());
        ASSERT_TRUE(meta->update_row_ttl_config(policy).ok());
    }
    EXPECT_EQ(100, compaction._cur_tablet_schema->row_ttl_duration_us());
    compaction.snapshot_row_ttl();
    EXPECT_EQ(7, compaction._cur_tablet_schema->row_ttl_duration_us());
    EXPECT_EQ(100, tablet->tablet_schema()->row_ttl_duration_us());
}

TEST_F(OrderedDataCompactionTest, test_01) {
    auto num_input_rowset = 5;
    auto num_segments = 2;
    auto rows_per_segment = 100;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, input_data);
    for (auto rs_id = 0; rs_id < input_data.size(); rs_id++) {
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
            }
        }
    }

    TabletSchemaSPtr tablet_schema = create_schema();
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false, 10000, false);
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());
    // create input rowset
    std::vector<RowsetSharedPtr> input_rowsets;
    SegmentsOverlapPB new_overlap = NONOVERLAPPING;
    for (auto i = 0; i < num_input_rowset; i++) {
        RowsetSharedPtr rowset = create_rowset(tablet_schema, tablet, new_overlap, input_data[i]);
        input_rowsets.push_back(rowset);
    }
    //auto end_version = input_rowsets.back()->end_version();
    CumulativeCompaction cu_compaction(*engine_ref, tablet);
    cu_compaction._input_rowsets = std::move(input_rowsets);
    EXPECT_EQ(cu_compaction.handle_ordered_data_compaction(), true);

    auto& out_rowset = cu_compaction._output_rowset;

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
    Status s = Status::OK();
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
        for (auto s_id = 0; s_id < input_data[rs_id].size(); s_id++) {
            for (auto row_id = 0; row_id < input_data[rs_id][s_id].size(); row_id++) {
                LOG(INFO) << "input data: " << std::get<0>(input_data[rs_id][s_id][row_id]) << " "
                          << std::get<1>(input_data[rs_id][s_id][row_id]);
                EXPECT_EQ(std::get<0>(input_data[rs_id][s_id][row_id]),
                          std::get<0>(output_data[dst_id]));
                EXPECT_EQ(std::get<1>(input_data[rs_id][s_id][row_id]),
                          std::get<1>(output_data[dst_id]));
                dst_id++;
            }
        }
    }
}

TEST_F(OrderedDataCompactionTest, test_version_col_singleton_rowset_not_linked) {
    auto tablet_schema = create_schema(UNIQUE_KEYS, true);
    auto tablet = create_tablet(*tablet_schema, false, 10000, false);
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(2, 1, 2, input_data);
    std::vector<RowsetSharedPtr> input_rowsets;
    for (const auto& rowset_data : input_data) {
        auto rowset = create_rowset(tablet_schema, tablet, NONOVERLAPPING, rowset_data);
        ASSERT_EQ(rowset->start_version(), rowset->end_version());
        ASSERT_EQ(rowset->num_rows(), 2);
        EXPECT_EQ(read_versions(rowset.get(), tablet_schema),
                  (std::vector<int64_t> {rowset->end_version(), rowset->end_version()}));
        input_rowsets.push_back(std::move(rowset));
    }

    CumulativeCompaction compaction(*engine_ref, tablet);
    compaction._input_rowsets = std::move(input_rowsets);
    ASSERT_FALSE(compaction.handle_ordered_data_compaction());
}

TEST_F(OrderedDataCompactionTest, test_version_col_with_unset_index_singleton_not_linked) {
    // A schema created without light schema change has the VERSION column but no index in PB.
    auto tablet_schema = create_schema(UNIQUE_KEYS, true, false, true);
    ASSERT_EQ(tablet_schema->version_col_idx(), -1);
    ASSERT_EQ(tablet_schema->field_index(VERSION_COL), 3);
    auto tablet = create_tablet(*tablet_schema, false, 10000, false);
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(2, 1, 2, input_data);
    std::vector<RowsetSharedPtr> input_rowsets;
    for (const auto& rowset_data : input_data) {
        auto rowset = create_rowset(tablet_schema, tablet, NONOVERLAPPING, rowset_data);
        ASSERT_EQ(rowset->start_version(), rowset->end_version());
        ASSERT_EQ(rowset->num_rows(), 2);
        EXPECT_EQ(read_versions(rowset.get(), tablet_schema),
                  (std::vector<int64_t> {rowset->end_version(), rowset->end_version()}));
        input_rowsets.push_back(std::move(rowset));
    }

    CumulativeCompaction compaction(*engine_ref, tablet);
    compaction._input_rowsets = std::move(input_rowsets);
    ASSERT_FALSE(compaction.handle_ordered_data_compaction());
}

TEST_F(OrderedDataCompactionTest, test_version_col_materialized_range_rowsets_can_link) {
    auto tablet_schema = create_schema(UNIQUE_KEYS, true);
    auto tablet = create_tablet(*tablet_schema, false, 10000, false);
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(2, 1, 2, input_data);
    auto first = create_rowset(tablet_schema, tablet, NONOVERLAPPING, input_data[0],
                               Version(1000, 1001), 1001);
    auto second = create_rowset(tablet_schema, tablet, NONOVERLAPPING, input_data[1],
                                Version(1002, 1003), 1003);
    EXPECT_EQ(read_versions(first.get(), tablet_schema), (std::vector<int64_t> {1001, 1001}));
    EXPECT_EQ(read_versions(second.get(), tablet_schema), (std::vector<int64_t> {1003, 1003}));

    CumulativeCompaction compaction(*engine_ref, tablet);
    compaction._input_rowsets = {first, second};
    ASSERT_TRUE(compaction.handle_ordered_data_compaction());
    EXPECT_EQ(compaction._output_rowset->start_version(), 1000);
    EXPECT_EQ(compaction._output_rowset->end_version(), 1003);
    EXPECT_EQ(read_versions(compaction._output_rowset.get(), tablet_schema),
              (std::vector<int64_t> {1001, 1001, 1003, 1003}));
}

TEST_F(OrderedDataCompactionTest, test_commit_tso_singleton_rowsets_not_linked) {
    auto tablet_schema = create_schema(DUP_KEYS, false, true);
    auto tablet = create_tablet(*tablet_schema, false, 10000, false);
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(2, 1, 2, input_data);
    std::vector<RowsetSharedPtr> input_rowsets;
    for (size_t i = 0; i < input_data.size(); ++i) {
        auto rowset = create_rowset(tablet_schema, tablet, NONOVERLAPPING, input_data[i]);
        rowset->rowset_meta()->set_commit_tso(100 + i);
        EXPECT_EQ(read_hidden_values(rowset.get(), tablet_schema,
                                     tablet_schema->commit_tso_col_idx()),
                  (std::vector<int64_t> {100 + static_cast<int64_t>(i),
                                         100 + static_cast<int64_t>(i)}));
        input_rowsets.push_back(std::move(rowset));
    }

    CumulativeCompaction compaction(*engine_ref, tablet);
    compaction._input_rowsets = std::move(input_rowsets);
    ASSERT_FALSE(compaction.handle_ordered_data_compaction());
}

TEST_F(OrderedDataCompactionTest, test_unsafe_tail_does_not_block_safe_prefix) {
    auto tablet_schema = create_schema(UNIQUE_KEYS, true);
    auto tablet = create_tablet(*tablet_schema, false, 10000, false);
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(5, 1, 2, input_data);
    std::vector<RowsetSharedPtr> input_rowsets;
    for (size_t i = 0; i < input_data.size() - 1; ++i) {
        input_rowsets.push_back(create_rowset(tablet_schema, tablet, NONOVERLAPPING, input_data[i],
                                              Version(1000 + 2 * i, 1001 + 2 * i), 1001 + 2 * i));
    }
    // Mark a two-segment singleton tail untidy; it must not veto the tidy range prefix.
    auto tail_data = std::vector<std::vector<std::tuple<int64_t, int64_t>>> {
            {input_data.back()[0][0]}, {input_data.back()[0][0]}};
    auto tail = create_rowset(tablet_schema, tablet, OVERLAPPING, tail_data, Version(1008, 1008));
    ASSERT_EQ(tail->num_segments(), 2);
    ASSERT_TRUE(tail->is_segments_overlapping());
    input_rowsets.push_back(tail);

    CumulativeCompaction compaction(*engine_ref, tablet);
    compaction._input_rowsets = std::move(input_rowsets);
    ASSERT_TRUE(compaction.handle_ordered_data_compaction());
    EXPECT_EQ(compaction._input_rowsets.size(), 4);
    EXPECT_EQ(compaction._output_rowset->start_version(), 1000);
    EXPECT_EQ(compaction._output_rowset->end_version(), 1007);
    EXPECT_EQ(read_versions(compaction._output_rowset.get(), tablet_schema),
              (std::vector<int64_t> {1001, 1001, 1003, 1003, 1005, 1005, 1007, 1007}));
}

TEST_F(OrderedDataCompactionTest, test_index_disk_size) {
    auto num_input_rowset = 3;
    auto num_segments = 2;
    auto rows_per_segment = 50;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, input_data);

    TabletSchemaSPtr tablet_schema = create_inverted_index_v1_schema();
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false, 10000, false);
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    std::vector<RowsetSharedPtr> input_rowsets;
    SegmentsOverlapPB new_overlap = NONOVERLAPPING;
    for (auto i = 0; i < num_input_rowset; i++) {
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, tablet->tablet_path(), new_overlap, UINT32_MAX,
                                     &writer_context);

        auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();

        uint32_t num_rows = 0;
        for (int j = 0; j < input_data[i].size(); ++j) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (int rid = 0; rid < input_data[i][j].size(); ++rid) {
                int32_t c1 = std::get<0>(input_data[i][j][rid]);
                int32_t c2 = std::get<1>(input_data[i][j][rid]);
                columns[0]->insert_data((const char*)&c1, sizeof(c1));
                columns[1]->insert_data((const char*)&c2, sizeof(c2));

                if (tablet_schema->keys_type() == UNIQUE_KEYS) {
                    uint8_t num = 0;
                    columns[2]->insert_data((const char*)&num, sizeof(num));
                }
                num_rows++;
            }
            block.set_columns(std::move(columns));
            auto s = rowset_writer->add_block(&block);
            EXPECT_TRUE(s.ok());
            s = rowset_writer->flush();
            EXPECT_TRUE(s.ok());
        }

        RowsetSharedPtr rowset;
        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        EXPECT_EQ(input_data[i].size(), rowset->rowset_meta()->num_segments());
        EXPECT_EQ(num_rows, rowset->rowset_meta()->num_rows());

        // Set random index_disk_size
        rowset->rowset_meta()->set_index_disk_size(1024000000000000LL);
        input_rowsets.push_back(rowset);
    }

    CumulativeCompaction cu_compaction(*engine_ref, tablet);
    cu_compaction._input_rowsets = std::move(input_rowsets);
    EXPECT_EQ(cu_compaction.handle_ordered_data_compaction(), true);

    auto& out_rowset = cu_compaction._output_rowset;

    // Verify the index_disk_size of the output rowset
    int64_t expected_total_size = 0;
    for (const auto& rowset : cu_compaction._input_rowsets) {
        expected_total_size += rowset->rowset_meta()->total_disk_size();
    }
    std::cout << "expected_total_size: " << expected_total_size << std::endl;
    std::cout << "actual_total_disk_size: " << out_rowset->rowset_meta()->total_disk_size()
              << std::endl;
    EXPECT_EQ(out_rowset->rowset_meta()->total_disk_size(), expected_total_size);
}

TEST_F(OrderedDataCompactionTest, test_negative_data_disk_size) {
    auto num_input_rowset = 3;
    auto num_segments = 2;
    auto rows_per_segment = 50;
    std::vector<std::vector<std::vector<std::tuple<int64_t, int64_t>>>> input_data;
    generate_input_data(num_input_rowset, num_segments, rows_per_segment, input_data);

    TabletSchemaSPtr tablet_schema = create_inverted_index_v1_schema();
    TabletSharedPtr tablet = create_tablet(*tablet_schema, false, 10001, false);
    EXPECT_TRUE(io::global_local_filesystem()->create_directory(tablet->tablet_path()).ok());

    std::vector<RowsetSharedPtr> input_rowsets;
    SegmentsOverlapPB new_overlap = NONOVERLAPPING;
    int64_t expected_data_size = 0;
    int64_t expected_total_size = 0;
    for (auto rowset_idx = 0; rowset_idx < num_input_rowset; rowset_idx++) {
        RowsetWriterContext writer_context;
        create_rowset_writer_context(tablet_schema, tablet->tablet_path(), new_overlap, UINT32_MAX,
                                     &writer_context);

        auto res = RowsetFactory::create_rowset_writer(*engine_ref, writer_context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto rowset_writer = std::move(res).value();

        uint32_t num_rows = 0;
        for (size_t seg_idx = 0; seg_idx < input_data[rowset_idx].size(); ++seg_idx) {
            Block block = tablet_schema->create_storage_block();
            auto columns = std::move(block).mutate_columns();
            for (size_t rid = 0; rid < input_data[rowset_idx][seg_idx].size(); ++rid) {
                int32_t c1 = std::get<0>(input_data[rowset_idx][seg_idx][rid]);
                int32_t c2 = std::get<1>(input_data[rowset_idx][seg_idx][rid]);
                columns[0]->insert_data((const char*)&c1, sizeof(c1));
                columns[1]->insert_data((const char*)&c2, sizeof(c2));

                if (tablet_schema->keys_type() == UNIQUE_KEYS) {
                    uint8_t num = 0;
                    columns[2]->insert_data((const char*)&num, sizeof(num));
                }
                num_rows++;
            }
            block.set_columns(std::move(columns));
            auto status = rowset_writer->add_block(&block);
            EXPECT_TRUE(status.ok());
            status = rowset_writer->flush();
            EXPECT_TRUE(status.ok());
        }

        RowsetSharedPtr rowset;
        EXPECT_EQ(Status::OK(), rowset_writer->build(rowset));
        EXPECT_EQ(input_data[rowset_idx].size(), rowset->rowset_meta()->num_segments());
        EXPECT_EQ(num_rows, rowset->rowset_meta()->num_rows());

        expected_data_size += rowset->rowset_meta()->data_disk_size();
        expected_total_size += rowset->rowset_meta()->total_disk_size();

        // Simulate corrupted negative data_disk_size and total_disk_size from legacy metadata.
        rowset->rowset_meta()->set_data_disk_size(-1024000LL);
        rowset->rowset_meta()->set_total_disk_size(-1024000LL);
        input_rowsets.push_back(rowset);
    }

    CumulativeCompaction cu_compaction(*engine_ref, tablet);
    cu_compaction._input_rowsets = std::move(input_rowsets);
    EXPECT_EQ(cu_compaction.handle_ordered_data_compaction(), true);

    auto& out_rowset = cu_compaction._output_rowset;
    EXPECT_GT(expected_data_size, 0);
    EXPECT_EQ(out_rowset->rowset_meta()->data_disk_size(), expected_data_size);
    EXPECT_EQ(out_rowset->rowset_meta()->total_disk_size(), expected_total_size);
    EXPECT_EQ(cu_compaction._input_rowsets_total_size, expected_total_size);
}
} // namespace doris
