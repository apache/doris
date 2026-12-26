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

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_dummy.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nothing.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "storage/changelog.h"
#include "storage/changelog_types.h"
#include "storage/iterator/block_reader.h"
#include "storage/iterator/changelog_block_reader_utils.h"
#include "storage/iterator/changelog_detail_block_iterator.h"
#include "storage/iterator/changelog_iterator_utils.h"
#include "storage/iterator/changelog_min_delta_block_iterator.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/base_tablet.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/test_config.h"

namespace doris::changelog_block_iterator_test {

namespace {

constexpr int64_t kNull = std::numeric_limits<int64_t>::min();
constexpr uint32_t kMaxPathLen = 1024;

// Columns: 0=k(BIGINT key), 1=v(BIGINT NULL), 2=__DORIS_CHANGELOG_BEFORE_v__(BIGINT NULL),
//          3=__DORIS_CHANGELOG_TSO__(BIGINT), 4=__DORIS_CHANGELOG_LSN__(BIGINT),
//          5=__DORIS_CHANGELOG_OP__(BIGINT)
using Row = std::vector<int64_t>;

void insert_cell(IColumn& column, int64_t value) {
    if (auto* nullable = typeid_cast<ColumnNullable*>(&column)) {
        if (value == kNull) {
            nullable->insert_default();
            return;
        }
        nullable->get_null_map_data().push_back(0);
        insert_cell(nullable->get_nested_column(), value);
        return;
    }
    column.insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
}

int64_t read_cell(const IColumn& column, size_t row) {
    const IColumn* col = &column;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(*col)) {
        if (nullable->is_null_at(row)) {
            return kNull;
        }
        col = &nullable->get_nested_column();
    }
    return col->get_int(row);
}

std::vector<Row> rows_of(const Block& block) {
    std::vector<Row> rows;
    for (size_t r = 0; r < block.rows(); ++r) {
        Row row;
        for (size_t c = 0; c < block.columns(); ++c) {
            row.push_back(read_cell(*block.get_by_position(c).column, r));
        }
        rows.push_back(std::move(row));
    }
    return rows;
}

TabletSchemaSPtr make_changelog_schema() {
    TabletSchemaPB pb;
    pb.set_keys_type(KeysType::DUP_KEYS);
    pb.set_num_short_key_columns(1);
    pb.set_num_rows_per_row_block(1024);
    pb.set_compress_kind(COMPRESS_NONE);
    pb.set_next_column_unique_id(6);

    auto add_col = [&](int32_t uid, const std::string& name, bool is_key, bool nullable) {
        ColumnPB* c = pb.add_column();
        c->set_unique_id(uid);
        c->set_name(name);
        c->set_type("BIGINT");
        c->set_is_key(is_key);
        c->set_length(8);
        c->set_index_length(8);
        c->set_is_nullable(nullable);
        if (!is_key) {
            c->set_aggregation("NONE");
        }
    };

    add_col(0, "k", true, false);
    add_col(1, "v", false, true);
    add_col(2, changelog::build_before_column_name("v"), false, true);
    add_col(3, CHANGELOG_TSO_COL, false, false);
    add_col(4, CHANGELOG_LSN_COL, false, false);
    add_col(5, CHANGELOG_OP_COL, false, false);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(pb);
    return schema;
}

ReadSchemaSPtr make_changelog_read_schema(const TabletSchema& schema,
                                          const ReadSchema::ChangelogValueColumnPairs& pairs = {
                                                  {1, 2}}) {
    auto read_schema = std::make_shared<ReadSchema>(schema.columns());
    DORIS_CHECK(read_schema->init_from_tablet_schema(schema, /*merge_by_seq_map=*/false).ok());
    DORIS_CHECK(read_schema->init_changelog_column_mappings(schema, pairs).ok());
    return read_schema;
}

class FakeBlockInput final : public BlockIterator {
public:
    FakeBlockInput(ReadSchemaSPtr schema, std::vector<std::vector<Row>> batches)
            : _schema(std::move(schema)), _batches(std::move(batches)) {}

    Status next_block(Block* block, bool* eof) override {
        if (_pos >= _batches.size()) {
            *eof = true;
            return Status::OK();
        }
        *eof = false;
        auto guard = block->mutate_columns_scoped();
        auto& cols = guard.mutable_columns();
        for (const auto& row : _batches[_pos++]) {
            for (size_t c = 0; c < row.size(); ++c) {
                insert_cell(*cols[c], row[c]);
            }
        }
        return Status::OK();
    }

private:
    ReadSchemaSPtr _schema;
    std::vector<std::vector<Row>> _batches;
    size_t _pos = 0;
};

} // namespace

// Exercises MIN_DELTA across input Block boundaries and soft batch_size=1 UPDATE pair emission:
// - k=1: APPEND(v=10, tso=1) | UPDATE(10->20, tso=2) -> INSERT(v=20, tso=2)
// - k=2: APPEND(v=30, tso=3) + DELETE(before=30, tso=4) -> SKIP
// - k=3: UPDATE(40->50, tso=5) + UPDATE(50->40, tso=6) -> SKIP (no-op update)
// - k=4: UPDATE(60->70, tso=7) -> UPDATE_BEFORE(v=60) + UPDATE_AFTER(v=70) in one 2-row Block
// - k=5: UPDATE(80->90, tso=8) + DELETE(before=90, tso=9) -> DELETE(v=80, tso=9)
TEST(ChangelogBlockIteratorUnitTest, MinDeltaFoldsGroupsAndKeepsUpdatePairTogetherAtRowLimit) {
    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);
    const auto D = static_cast<int64_t>(ChangelogOp::DELETE);

    auto input = std::make_unique<FakeBlockInput>(
            read_schema, std::vector<std::vector<Row>> {
                                 {{1, 10, kNull, 1, 1, A}},
                                 {{1, 20, 10, 2, 2, U}, {2, 30, kNull, 3, 3, A}},
                                 {{2, kNull, 30, 4, 4, D},
                                  {3, 50, 40, 5, 5, U},
                                  {3, 40, 50, 6, 6, U},
                                  {4, 70, 60, 7, 7, U},
                                  {5, 90, 80, 8, 8, U},
                                  {5, kNull, 90, 9, 9, D}},
                         });
    ChangelogMinDeltaBlockIterator iter(std::move(input), BlockBatchLimit(1), read_schema);

    std::vector<Row> out;
    std::vector<size_t> batch_sizes;
    bool eof = false;
    while (!eof) {
        Block block = read_schema->create_read_block();
        ASSERT_TRUE(iter.next_block(&block, &eof).ok());
        EXPECT_EQ(block.rows() == 0, eof);
        if (!eof) {
            batch_sizes.push_back(block.rows());
        }
        auto r = rows_of(block);
        out.insert(out.end(), r.begin(), r.end());
    }
    EXPECT_EQ(batch_sizes, (std::vector<size_t> {1, 2, 1}));

    const auto INS = static_cast<int64_t>(changelog::StreamChangeOp::INSERT);
    const auto DEL = static_cast<int64_t>(changelog::StreamChangeOp::DELETE);
    const auto UB = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_BEFORE);
    const auto UA = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_AFTER);
    ASSERT_EQ(out.size(), 4U);
    EXPECT_EQ((Row {out[0][0], out[0][1], out[0][3], out[0][5]}), (Row {1, 20, 2, INS}));
    EXPECT_EQ((Row {out[1][0], out[1][1], out[1][3], out[1][5]}), (Row {4, 60, 7, UB}));
    EXPECT_EQ((Row {out[2][0], out[2][1], out[2][3], out[2][5]}), (Row {4, 70, 7, UA}));
    EXPECT_EQ((Row {out[3][0], out[3][1], out[3][3], out[3][5]}), (Row {5, 80, 9, DEL}));
}

// When every key group folds to SKIP, next_block returns an empty Block with *eof = true.
TEST(ChangelogBlockIteratorUnitTest, MinDeltaAllSkippedReturnsEmptyEof) {
    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto D = static_cast<int64_t>(ChangelogOp::DELETE);
    auto input = std::make_unique<FakeBlockInput>(
            read_schema,
            std::vector<std::vector<Row>> {{{1, 10, kNull, 1, 1, A}, {1, kNull, 10, 2, 2, D}}});
    ChangelogMinDeltaBlockIterator iter(std::move(input), BlockBatchLimit(16), read_schema);

    Block block = read_schema->create_read_block();
    bool eof = false;
    ASSERT_TRUE(iter.next_block(&block, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(block.rows(), 0U);
}

// Projected MIN_DELTA on the default ChangelogMinDeltaBlockIterator skips key-only UPDATEs
// (empty value pairs) while conservatively retaining DELETE -> APPEND.
TEST(ChangelogBlockIteratorUnitTest, MinDeltaProjectedKeyOnlySkipsUpdateAndKeepsDeleteInsert) {
    auto tablet_schema = make_changelog_schema();
    auto full_read_schema = make_changelog_read_schema(*tablet_schema);

    // Build a genuinely key-only read schema containing only (k, TSO, LSN, OP), with no value
    // or BEFORE columns projected.
    std::vector<TabletColumnPtr> key_only_cols = {
            tablet_schema->columns()[0],
            tablet_schema->columns()[3],
            tablet_schema->columns()[4],
            tablet_schema->columns()[5],
    };
    auto key_only_read_schema = std::make_shared<ReadSchema>(key_only_cols);
    ASSERT_TRUE(key_only_read_schema
                        ->init_from_tablet_schema(*tablet_schema,
                                                  /*merge_by_seq_map=*/false)
                        .ok());
    ASSERT_TRUE(key_only_read_schema->init_changelog_column_mappings(*tablet_schema, {}).ok());
    ASSERT_TRUE(key_only_read_schema->changelog_value_pairs_complete());
    ASSERT_TRUE(key_only_read_schema->changelog_value_column_pairs().empty());

    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);
    const auto D = static_cast<int64_t>(ChangelogOp::DELETE);

    // Full MIN_DELTA (projected_min_delta=false) with non-key value changes (10 -> 11 for key=1,
    // 20 -> 21 for key=2): emits both key=1 UPDATE and key=2 DELETE+APPEND (4 rows total).
    {
        const std::vector<std::vector<Row>> full_batches = {
                {{1, 11, 10, 1, 1, U}, {2, kNull, 20, 2, 2, D}, {2, 21, kNull, 3, 3, A}},
        };
        auto input = std::make_unique<FakeBlockInput>(full_read_schema, full_batches);
        ChangelogMinDeltaBlockIterator iter(std::move(input), BlockBatchLimit(16), full_read_schema,
                                            /*projected_min_delta=*/false);
        Block block = full_read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&block, &eof).ok());
        EXPECT_FALSE(eof);
        EXPECT_EQ(block.rows(), 4U);
    }

    // Projected MIN_DELTA (projected_min_delta=true) on the key-only schema: skips key=1 UPDATE,
    // keeps key=2 DELETE+APPEND (2 rows total).
    {
        const std::vector<std::vector<Row>> key_only_batches = {
                {{1, 1, 1, U}, {2, 2, 2, D}, {2, 3, 3, A}},
        };
        auto input = std::make_unique<FakeBlockInput>(key_only_read_schema, key_only_batches);
        ChangelogMinDeltaBlockIterator iter(std::move(input), BlockBatchLimit(16),
                                            key_only_read_schema, /*projected_min_delta=*/true);
        Block block = key_only_read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&block, &eof).ok());
        EXPECT_FALSE(eof);
        auto out = rows_of(block);
        ASSERT_EQ(out.size(), 2U);
        EXPECT_EQ(out[0][0], 2);
        EXPECT_EQ(out[0][3], static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_BEFORE));
        EXPECT_EQ(out[1][0], 2);
        EXPECT_EQ(out[1][3], static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_AFTER));
    }
}

class BlockReaderChangelogIterTest : public testing::Test {
protected:
    void SetUp() override {
        char buffer[kMaxPathLen];
        EXPECT_NE(getcwd(buffer, kMaxPathLen), nullptr);
        _absolute_dir = std::string(buffer) + "/ut_dir/block_reader_changelog_iter_test";
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        ASSERT_TRUE(io::global_local_filesystem()
                            ->create_directory(_absolute_dir + "/tablet_path")
                            .ok());
        doris::EngineOptions options;
        auto engine = std::make_unique<StorageEngine>(options);
        _engine = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        _engine = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
    }

    RowsetSharedPtr write_rowset(const TabletSchemaSPtr& schema,
                                 const std::vector<std::vector<Row>>& segments, int64_t version,
                                 int64_t commit_tso) {
        RowsetWriterContext context;
        context.rowset_id = _engine->next_rowset_id();
        context.rowset_type = BETA_ROWSET;
        context.rowset_state = VISIBLE;
        context.tablet_schema = schema;
        context.tablet_path = _absolute_dir + "/tablet_path";
        context.version = Version(version, version);
        context.segments_overlap = segments.size() > 1 ? OVERLAPPING : NONOVERLAPPING;
        context.max_rows_per_segment = UINT32_MAX;
        auto res = RowsetFactory::create_rowset_writer(*_engine, context, false);
        EXPECT_TRUE(res.has_value()) << res.error();
        auto writer = std::move(res).value();

        for (const auto& segment : segments) {
            Block block = schema->create_storage_block();
            {
                auto guard = block.mutate_columns_scoped();
                auto& cols = guard.mutable_columns();
                for (const auto& row : segment) {
                    for (size_t c = 0; c < row.size(); ++c) {
                        insert_cell(*cols[c], row[c]);
                    }
                }
            }
            EXPECT_TRUE(writer->add_block(&block).ok());
            EXPECT_TRUE(writer->flush().ok());
        }
        RowsetSharedPtr rowset;
        EXPECT_TRUE(writer->build(rowset).ok());
        rowset->make_visible(Version(version, version), commit_tso);
        return rowset;
    }

    TabletSharedPtr create_tablet(const TabletSchema& schema) {
        std::vector<TColumn> columns;
        std::unordered_map<uint32_t, uint32_t> col_ordinal_to_unique_id;
        for (size_t i = 0; i < schema.num_columns(); ++i) {
            const TabletColumn& column = schema.column(i);
            TColumn t_column;
            t_column.column_type.type = TPrimitiveType::BIGINT;
            t_column.__set_column_name(column.name());
            t_column.__set_is_key(column.is_key());
            t_column.__set_is_allow_null(column.is_nullable());
            columns.push_back(t_column);
            col_ordinal_to_unique_id[static_cast<uint32_t>(i)] = column.unique_id();
        }
        TTabletSchema t_schema;
        t_schema.__set_short_key_column_count(schema.num_short_key_columns());
        t_schema.__set_schema_hash(6666);
        t_schema.__set_keys_type(TKeysType::DUP_KEYS);
        t_schema.__set_storage_type(TStorageType::COLUMN);
        t_schema.__set_columns(columns);
        TabletMetaSharedPtr tablet_meta(new TabletMeta(
                4, 4, 4, 4, 4, 4, t_schema, 1, col_ordinal_to_unique_id, UniqueId(7, 8),
                TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));
        TabletSharedPtr tablet(new Tablet(*_engine, tablet_meta, nullptr));
        static_cast<void>(tablet->init());
        return tablet;
    }

    static std::vector<Row> read_changelog(const TabletSharedPtr& tablet,
                                           const TabletSchemaSPtr& schema,
                                           const std::vector<RowsetSharedPtr>& rowsets,
                                           TChangelogScanType::type scan_type, int batch_size) {
        TabletReader::ReaderParams params;
        params.tablet = tablet;
        params.tablet_schema = schema;
        params.reader_type = ReaderType::READER_QUERY;
        params.read_changelog = true;
        params.read_orderby_key = true;
        params.force_key_ordered_read = true;
        params.changelog_scan_type = scan_type;
        params.version = Version(0, rowsets.back()->end_version());
        TabletReadSource read_source;
        for (const auto& rs : rowsets) {
            RowsetReaderSharedPtr rs_reader;
            EXPECT_TRUE(rs->create_reader(&rs_reader).ok());
            read_source.rs_splits.emplace_back(std::move(rs_reader));
        }
        read_source.fill_delete_predicates();
        params.set_read_source(std::move(read_source));
        params.read_schema = make_changelog_read_schema(*schema);

        BlockReader reader;
        reader.set_batch_size(batch_size);
        Status init_st = reader.init(params);
        EXPECT_TRUE(init_st.ok()) << init_st;
        if (!init_st.ok()) {
            return {};
        }
        std::vector<Row> out;
        bool eof = false;
        while (!eof) {
            Block block = params.read_schema->create_read_block();
            EXPECT_TRUE(reader.next_block_with_aggregation(&block, &eof).ok());
            auto r = rows_of(block);
            out.insert(out.end(), r.begin(), r.end());
        }
        return out;
    }

    StorageEngine* _engine = nullptr;
    std::string _absolute_dir;
};

DORIS_TEST_SUITE_CONFIG(BlockReaderChangelogIterTest) {
    config::enable_adaptive_batch_size = false;
    config::enable_new_block_iterator = true;
}

// Overlapping segments in one rowset hold the same (key, TSO) (seg0 APPEND 10, seg1 UPDATE 10->20),
// followed by a newer rowset with UPDATE 20->30 at higher TSO: older segment comes first on ties,
// and both MIN_DELTA and DETAIL produce the expected net and detailed changes across batch sizes.
TEST_F(BlockReaderChangelogIterTest, MergesByKeyAndTsoOldestFirstForMinDeltaAndDetail) {
    auto schema = make_changelog_schema();
    auto tablet = create_tablet(*schema);
    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);

    std::vector<RowsetSharedPtr> rowsets = {
            write_rowset(schema,
                         {
                                 {{1, 10, kNull, 5, 1, A}},
                                 {{1, 20, 10, 5, 2, U}},
                         },
                         /*version=*/2, /*commit_tso=*/5),
            write_rowset(schema, {{{1, 30, 20, 8, 3, U}}}, /*version=*/3, /*commit_tso=*/8),
    };

    const auto INS = static_cast<int64_t>(changelog::StreamChangeOp::INSERT);
    const auto UB = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_BEFORE);
    const auto UA = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_AFTER);

    for (int batch_size : {1, 2, 3, 100}) {
        SCOPED_TRACE("batch_size=" + std::to_string(batch_size));
        auto min_delta =
                read_changelog(tablet, schema, rowsets, TChangelogScanType::MIN_DELTA, batch_size);
        ASSERT_EQ(min_delta.size(), 1U);
        EXPECT_EQ((Row {min_delta[0][0], min_delta[0][1], min_delta[0][3], min_delta[0][5]}),
                  (Row {1, 30, 8, INS}));

        auto detail =
                read_changelog(tablet, schema, rowsets, TChangelogScanType::DETAIL, batch_size);
        ASSERT_EQ(detail.size(), 5U);
        EXPECT_EQ((Row {detail[0][1], detail[0][5]}), (Row {10, INS}));
        EXPECT_EQ((Row {detail[1][1], detail[1][5]}), (Row {10, UB}));
        EXPECT_EQ((Row {detail[2][1], detail[2][5]}), (Row {20, UA}));
        EXPECT_EQ((Row {detail[3][1], detail[3][5]}), (Row {20, UB}));
        EXPECT_EQ((Row {detail[4][1], detail[4][5]}), (Row {30, UA}));
    }
}

// Multiple consecutive intermediate UPDATEs for one key (both inside a single Block and spanning
// across Block boundaries) skip copying middle rows while preserving first-before and last-after.
TEST(ChangelogBlockIteratorUnitTest, MinDeltaSkipsIntermediateUpdatesWithinAndAcrossBlocks) {
    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);
    auto input = std::make_unique<FakeBlockInput>(
            read_schema, std::vector<std::vector<Row>> {
                                 {{1, 20, 10, 1, 1, U}, {1, 30, 20, 2, 2, U}, {1, 40, 30, 3, 3, U}},
                                 {{1, 50, 40, 4, 4, U}},
                                 {{1, 60, 50, 5, 5, U}, {2, 200, 100, 6, 6, U}},
                         });
    ChangelogMinDeltaBlockIterator iter(std::move(input), BlockBatchLimit(16), read_schema);

    Block block = read_schema->create_read_block();
    bool eof = false;
    ASSERT_TRUE(iter.next_block(&block, &eof).ok());
    EXPECT_FALSE(eof);
    const auto UB = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_BEFORE);
    const auto UA = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_AFTER);
    auto out = rows_of(block);
    ASSERT_EQ(out.size(), 4U);
    EXPECT_EQ((Row {out[0][0], out[0][1], out[0][5]}), (Row {1, 10, UB}));
    EXPECT_EQ((Row {out[1][0], out[1][1], out[1][5]}), (Row {1, 60, UA}));
    EXPECT_EQ((Row {out[2][0], out[2][1], out[2][5]}), (Row {2, 100, UB}));
    EXPECT_EQ((Row {out[3][0], out[3][1], out[3][5]}), (Row {2, 200, UA}));
}

namespace {

std::vector<Row> collect_projected_detail(BlockIterator& iter, const ReadSchema& read_schema) {
    std::vector<Row> out;
    bool eof = false;
    while (!eof) {
        Block block = read_schema.create_read_block();
        DORIS_CHECK(iter.next_block(&block, &eof).ok());
        for (const auto& r : rows_of(block)) {
            out.push_back({r[0], r[1], r[3], r[5]});
        }
    }
    return out;
}

} // namespace

TEST(ChangelogBlockIteratorUnitTest, DetailExpandsChangesAndKeepsUpdatePairTogetherAtRowLimit) {
    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);
    const auto D = static_cast<int64_t>(ChangelogOp::DELETE);

    auto input = std::make_unique<FakeBlockInput>(
            read_schema,
            std::vector<std::vector<Row>> {
                    {{1, 10, kNull, 1, 1, A}, {1, 20, 10, 2, 2, U}, {1, kNull, 20, 3, 3, D}}});
    ChangelogDetailBlockIterator iter(std::move(input), BlockBatchLimit(1), read_schema);

    const auto INS = static_cast<int64_t>(changelog::StreamChangeOp::INSERT);
    const auto UB = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_BEFORE);
    const auto UA = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_AFTER);
    const auto DEL = static_cast<int64_t>(changelog::StreamChangeOp::DELETE);

    EXPECT_EQ(collect_projected_detail(iter, *read_schema), (std::vector<Row> {
                                                                    {1, 10, 1, INS},
                                                                    {1, 10, 2, UB},
                                                                    {1, 20, 2, UA},
                                                                    {1, 20, 3, DEL},
                                                            }));
}

namespace {

std::vector<size_t> collect_batch_sizes(BlockIterator& iter, const ReadSchema& read_schema) {
    std::vector<size_t> sizes;
    bool eof = false;
    while (!eof) {
        Block block = read_schema.create_read_block();
        DORIS_CHECK(iter.next_block(&block, &eof).ok());
        if (!eof) {
            sizes.push_back(block.rows());
        }
    }
    return sizes;
}

} // namespace

TEST(ChangelogBlockIteratorUnitTest, RespectsPreferredByteBudgetKeepingUpdatePairTogether) {
    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);
    const std::vector<std::vector<Row>> rows = {
            {{1, 20, 10, 1, 1, U}, {2, 30, kNull, 2, 2, A}},
    };

    // Tiny preferred_bytes clamps row_limit to 1 even with max_rows=100; the UPDATE pair stays
    // together as a 2-row Block (row_limit + 1), followed by the APPEND row in a separate Block.
    RuntimeProfile profile("ChangelogBlockIteratorUnitTest");
    ChangelogMinDeltaBlockIterator min_delta_iter(
            std::make_unique<FakeBlockInput>(read_schema, rows),
            BlockBatchLimit(/*max_rows=*/100, /*preferred_bytes=*/1), read_schema);
    min_delta_iter.update_profile(&profile);
    EXPECT_EQ(collect_batch_sizes(min_delta_iter, *read_schema), (std::vector<size_t> {2, 1}));

    ChangelogDetailBlockIterator detail_iter(
            std::make_unique<FakeBlockInput>(read_schema, rows),
            BlockBatchLimit(/*max_rows=*/100, /*preferred_bytes=*/1), read_schema);
    detail_iter.update_profile(&profile);
    EXPECT_EQ(collect_batch_sizes(detail_iter, *read_schema), (std::vector<size_t> {2, 1}));
}

namespace {

class CustomBlockInput final : public BlockIterator {
public:
    explicit CustomBlockInput(std::vector<Block> blocks, Status end_status = Status::OK())
            : _blocks(std::move(blocks)), _end_status(std::move(end_status)) {}

    Status next_block(Block* block, bool* eof) override {
        if (_pos >= _blocks.size()) {
            if (!_end_status.ok()) {
                *eof = false;
                return _end_status;
            }
            *eof = true;
            return Status::OK();
        }
        *eof = false;
        *block = std::move(_blocks[_pos++]);
        return Status::OK();
    }

private:
    std::vector<Block> _blocks;
    Status _end_status;
    size_t _pos = 0;
};

class ThrowOnCompareDummyColumn final : public COWHelper<IColumnDummy, ThrowOnCompareDummyColumn> {
private:
    friend class COWHelper<IColumnDummy, ThrowOnCompareDummyColumn>;

    ThrowOnCompareDummyColumn(size_t size, int error_code, std::shared_ptr<size_t> compare_calls)
            : _error_code(error_code), _compare_calls(std::move(compare_calls)) {
        s = size;
    }
    ThrowOnCompareDummyColumn(const ThrowOnCompareDummyColumn&) = default;

public:
    std::string get_name() const override { return "ThrowOnCompareDummy"; }

    MutableColumnPtr clone_dummy(size_t size) const override {
        return ThrowOnCompareDummyColumn::create(size, _error_code, _compare_calls);
    }

    bool structure_equals(const IColumn& rhs) const override {
        return typeid(rhs) == typeid(ThrowOnCompareDummyColumn);
    }

    int compare_at(size_t, size_t, const IColumn&, int) const override {
        ++(*_compare_calls);
        throw Exception(_error_code, "injected compare_at failure");
    }

private:
    int _error_code;
    std::shared_ptr<size_t> _compare_calls;
};

} // namespace

// Covers nullable/non-Int64 op columns in read_changelog_op & write_changelog_op, and empty-batch
// skip / idempotent ensure_started / post-EOF advance_to in ChangelogInputCursor.
TEST(ChangelogBlockIteratorUnitTest, ChangelogIteratorUtilsCoversNullableInvalidAndInputCursor) {
    auto nullable_op = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    nullable_op->insert_default();
    EXPECT_EQ(changelog::read_changelog_op(*nullable_op, 0), ChangelogOp::UNKNOWN);
    ASSERT_TRUE(changelog::write_changelog_op(nullable_op.get(), changelog::StreamChangeOp::DELETE)
                        .ok());
    EXPECT_FALSE(nullable_op->is_null_at(1));
    EXPECT_EQ(changelog::read_changelog_op(*nullable_op, 1), ChangelogOp::UPDATE);

    auto bad_col = ColumnInt32::create();
    bad_col->insert_value(0);
    EXPECT_EQ(changelog::read_changelog_op(*bad_col, 0), ChangelogOp::UNKNOWN);
    EXPECT_TRUE(changelog::write_changelog_op(bad_col.get(), changelog::StreamChangeOp::INSERT)
                        .is<ErrorCode::INTERNAL_ERROR>());

    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    // ChangelogInputCursor skips 0-row non-EOF blocks and makes post-EOF advance_to a safe no-op.
    Block empty_block = read_schema->create_read_block();
    Block one_row = read_schema->create_read_block();
    {
        auto guard = one_row.mutate_columns_scoped();
        auto& cols = guard.mutable_columns();
        const Row r {1, 10, kNull, 1, 1, static_cast<int64_t>(ChangelogOp::APPEND)};
        for (size_t c = 0; c < r.size(); ++c) {
            insert_cell(*cols[c], r[c]);
        }
    }
    std::vector<Block> blocks;
    blocks.push_back(std::move(empty_block));
    blocks.push_back(std::move(one_row));
    changelog::ChangelogInputCursor cursor(std::make_unique<CustomBlockInput>(std::move(blocks)),
                                           *read_schema, BlockBatchLimit(16));
    ASSERT_TRUE(cursor.ensure_started().ok());
    ASSERT_TRUE(cursor.ensure_started().ok());
    EXPECT_FALSE(cursor.eof());
    EXPECT_EQ(cursor.block().rows(), 1U);
    ASSERT_TRUE(cursor.advance_to(1).ok());
    EXPECT_TRUE(cursor.eof());
    EXPECT_TRUE(cursor.advance_to(1).ok());

    changelog::ChangelogInputCursor empty_cursor(
            std::make_unique<CustomBlockInput>(std::vector<Block> {}), *read_schema,
            BlockBatchLimit(16));
    ASSERT_TRUE(empty_cursor.ensure_started().ok());
    EXPECT_TRUE(empty_cursor.eof());
    ASSERT_TRUE(empty_cursor.ensure_started().ok());
}

// Covers _collect_group cross-block distinct key stop, key-only projection, all-NULL before image
// retention, non-nullable STRING columns, and unsupported / throwing compare_at handling.
TEST(ChangelogBlockIteratorUnitTest, MinDeltaAndDetailCoverEdgeBranchesAndStrings) {
    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);
    const auto UNK = static_cast<int64_t>(ChangelogOp::UNKNOWN);
    const auto INS = static_cast<int64_t>(changelog::StreamChangeOp::INSERT);
    const auto UB = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_BEFORE);
    const auto UA = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_AFTER);

    // 1. Block 0 ends on key 1 and Block 1 starts with distinct key 2 + all-NULL before image UPDATE:
    //    hits !row_matches_first_key return, and retains all-NULL UPDATE rather than skipping it.
    {
        ChangelogMinDeltaBlockIterator iter(
                std::make_unique<FakeBlockInput>(read_schema,
                                                 std::vector<std::vector<Row>> {
                                                         {{1, 10, kNull, 1, 1, A}},
                                                         {{2, kNull, kNull, 2, 2, U}},
                                                 }),
                BlockBatchLimit(16), read_schema);
        Block out_block = read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&out_block, &eof).ok());
        auto out = rows_of(out_block);
        ASSERT_EQ(out.size(), 3U);
        EXPECT_EQ(out[0][5], INS);
        EXPECT_EQ(out[1][5], UB);
        EXPECT_EQ(out[2][5], UA);
    }

    // 2. Key-only changelog projection (value_column_pairs.empty()): retains UPDATE safely.
    {
        std::vector<TabletColumnPtr> key_only_cols = {
                std::make_shared<TabletColumn>(tablet_schema->column(0)),
                std::make_shared<TabletColumn>(tablet_schema->column(3)),
                std::make_shared<TabletColumn>(tablet_schema->column(4)),
                std::make_shared<TabletColumn>(tablet_schema->column(5)),
        };
        auto key_only_rs = std::make_shared<ReadSchema>(std::move(key_only_cols));
        ASSERT_TRUE(key_only_rs->init_from_tablet_schema(*tablet_schema, false).ok());
        ChangelogMinDeltaBlockIterator iter(
                std::make_unique<FakeBlockInput>(key_only_rs,
                                                 std::vector<std::vector<Row>> {{{1, 1, 1, U}}}),
                BlockBatchLimit(16), key_only_rs);
        Block out_block = key_only_rs->create_read_block();
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&out_block, &eof).ok());
        EXPECT_EQ(out_block.rows(), 2U);
    }

    // 3. Non-nullable STRING value + before-value columns: exercises non-nullable before_image_available
    //    branch and variable-length ColumnString across MinDelta and Detail (plus UNKNOWN op skip).
    {
        TabletSchemaPB pb;
        pb.set_keys_type(KeysType::DUP_KEYS);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(1024);
        pb.set_compress_kind(COMPRESS_NONE);
        pb.set_next_column_unique_id(6);
        auto add_col = [&](int32_t uid, const std::string& name, const std::string& type, int len,
                           bool is_key) {
            ColumnPB* c = pb.add_column();
            c->set_unique_id(uid);
            c->set_name(name);
            c->set_type(type);
            c->set_is_key(is_key);
            c->set_length(len);
            c->set_index_length(is_key ? len : 0);
            c->set_is_nullable(false);
            if (!is_key) {
                c->set_aggregation("NONE");
            }
        };
        add_col(0, "k", "BIGINT", 8, true);
        add_col(1, "v", "STRING", 64, false);
        add_col(2, changelog::build_before_column_name("v"), "STRING", 64, false);
        add_col(3, CHANGELOG_TSO_COL, "BIGINT", 8, false);
        add_col(4, CHANGELOG_LSN_COL, "BIGINT", 8, false);
        add_col(5, CHANGELOG_OP_COL, "BIGINT", 8, false);
        auto str_ts = std::make_shared<TabletSchema>();
        str_ts->init_from_pb(pb);
        auto str_rs = make_changelog_read_schema(*str_ts);

        auto make_str_block = [&]() {
            Block b = str_rs->create_read_block();
            auto guard = b.mutate_columns_scoped();
            auto& cols = guard.mutable_columns();
            auto push = [&](int64_t k, std::string_view v, std::string_view bv, int64_t tso,
                            int64_t op) {
                static_cast<ColumnInt64&>(*cols[0]).insert_value(k);
                static_cast<ColumnString&>(*cols[1]).insert_data(v.data(), v.size());
                static_cast<ColumnString&>(*cols[2]).insert_data(bv.data(), bv.size());
                static_cast<ColumnInt64&>(*cols[3]).insert_value(tso);
                static_cast<ColumnInt64&>(*cols[4]).insert_value(tso);
                static_cast<ColumnInt64&>(*cols[5]).insert_value(op);
            };
            push(1, "same_payload", "same_payload", 1, U);
            push(2, "after_long_string", "before_long_string", 2, U);
            push(3, "ignored", "ignored", 3, UNK);
            return b;
        };

        std::vector<Block> md_blocks;
        md_blocks.push_back(make_str_block());
        ChangelogMinDeltaBlockIterator md_iter(
                std::make_unique<CustomBlockInput>(std::move(md_blocks)), BlockBatchLimit(1),
                str_rs);
        std::vector<std::string> md_vals;
        bool eof = false;
        while (!eof) {
            Block b = str_rs->create_read_block();
            ASSERT_TRUE(md_iter.next_block(&b, &eof).ok());
            const auto& vcol = static_cast<const ColumnString&>(*b.get_by_position(1).column);
            for (size_t r = 0; r < b.rows(); ++r) {
                md_vals.push_back(vcol.get_data_at(r).to_string());
            }
        }
        EXPECT_EQ(md_vals, (std::vector<std::string> {
                                   "before_long_string",
                                   "after_long_string",
                                   "ignored",
                                   "ignored",
                           }));

        std::vector<Block> dt_blocks;
        dt_blocks.push_back(make_str_block());
        ChangelogDetailBlockIterator dt_iter(
                std::make_unique<CustomBlockInput>(std::move(dt_blocks)), BlockBatchLimit(10),
                str_rs);
        Block dt_out = str_rs->create_read_block();
        eof = false;
        ASSERT_TRUE(dt_iter.next_block(&dt_out, &eof).ok());
        EXPECT_EQ(dt_out.rows(), 4U);
    }

    // 4. Unsupported compare_at (NOT_IMPLEMENTED_ERROR) caches _value_compare_unsupported across
    //    keys; unexpected compare_at error (INTERNAL_ERROR) propagates out of next_block.
    auto make_throw_block = [&](int err_code, const std::shared_ptr<size_t>& calls) {
        Block b = read_schema->create_read_block();
        {
            auto guard = b.mutate_columns_scoped();
            auto& cols = guard.mutable_columns();
            for (const auto& r : std::vector<Row> {{1, 10, 10, 1, 1, U}, {2, 20, 20, 2, 2, U}}) {
                for (size_t c = 0; c < r.size(); ++c) {
                    insert_cell(*cols[c], r[c]);
                }
            }
        }
        auto dummy_type = std::make_shared<DataTypeNothing>();
        b.get_by_position(1).column = ThrowOnCompareDummyColumn::create(2, err_code, calls);
        b.get_by_position(1).type = dummy_type;
        b.get_by_position(2).column = ThrowOnCompareDummyColumn::create(2, err_code, calls);
        b.get_by_position(2).type = dummy_type;
        return b;
    };

    {
        auto calls = std::make_shared<size_t>(0);
        std::vector<Block> blocks;
        blocks.push_back(make_throw_block(ErrorCode::NOT_IMPLEMENTED_ERROR, calls));
        ChangelogMinDeltaBlockIterator iter(std::make_unique<CustomBlockInput>(std::move(blocks)),
                                            BlockBatchLimit(16), read_schema);
        Block out = read_schema->create_read_block();
        out.get_by_position(1).column = ThrowOnCompareDummyColumn::create(0, 0, calls);
        out.get_by_position(2).column = ThrowOnCompareDummyColumn::create(0, 0, calls);
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&out, &eof).ok());
        EXPECT_EQ(out.rows(), 4U);
        EXPECT_EQ(*calls, 1U);
    }
    {
        auto calls = std::make_shared<size_t>(0);
        std::vector<Block> blocks;
        blocks.push_back(make_throw_block(ErrorCode::INTERNAL_ERROR, calls));
        ChangelogMinDeltaBlockIterator iter(std::make_unique<CustomBlockInput>(std::move(blocks)),
                                            BlockBatchLimit(16), read_schema);
        Block out = read_schema->create_read_block();
        out.get_by_position(1).column = ThrowOnCompareDummyColumn::create(0, 0, calls);
        out.get_by_position(2).column = ThrowOnCompareDummyColumn::create(0, 0, calls);
        bool eof = false;
        EXPECT_TRUE(iter.next_block(&out, &eof).is<ErrorCode::INTERNAL_ERROR>());
    }
}

// Covers vectorized ChangelogDetailBlockIterator copy paths (contiguous APPEND/DELETE ranges,
// non-contiguous index gather across skipped UNKNOWN rows, mixed multi-column gather with
// Nullable(String) and soft row_limit UPDATE pair emission, all-UNKNOWN EOF, and op column error),
// plus MinDelta group ending with UNKNOWN op.
TEST(ChangelogBlockIteratorUnitTest, DetailVectorizedFastPathsAndEdgeCases) {
    auto tablet_schema = make_changelog_schema();
    auto read_schema = make_changelog_read_schema(*tablet_schema);

    const auto A = static_cast<int64_t>(ChangelogOp::APPEND);
    const auto U = static_cast<int64_t>(ChangelogOp::UPDATE);
    const auto D = static_cast<int64_t>(ChangelogOp::DELETE);
    const auto UNK = static_cast<int64_t>(ChangelogOp::UNKNOWN);
    const auto INS = static_cast<int64_t>(changelog::StreamChangeOp::INSERT);
    const auto DEL = static_cast<int64_t>(changelog::StreamChangeOp::DELETE);
    const auto UB = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_BEFORE);
    const auto UA = static_cast<int64_t>(changelog::StreamChangeOp::UPDATE_AFTER);

    auto drain_detail = [&](std::vector<std::vector<Row>> batches, size_t max_rows) {
        ChangelogDetailBlockIterator iter(
                std::make_unique<FakeBlockInput>(read_schema, std::move(batches)),
                BlockBatchLimit(max_rows), read_schema);
        std::vector<Row> out;
        bool eof = false;
        while (!eof) {
            Block b = read_schema->create_read_block();
            EXPECT_TRUE(iter.next_block(&b, &eof).ok());
            auto rows = rows_of(b);
            out.insert(out.end(), rows.begin(), rows.end());
        }
        return out;
    };

    // Contiguous pure APPEND (insert_range_from), contiguous pure DELETE (insert_range_from before),
    // non-contiguous APPEND skipping UNKNOWN (insert_indices_from), and all-UNKNOWN block -> EOF.
    EXPECT_EQ(drain_detail({{{1, 10, kNull, 1, 1, A}, {2, 20, kNull, 2, 2, A}}}, 16),
              (std::vector<Row> {{1, 10, kNull, 1, 1, INS}, {2, 20, kNull, 2, 2, INS}}));
    EXPECT_EQ(drain_detail({{{1, 10, 100, 1, 1, D}, {2, 20, 200, 2, 2, D}}}, 16),
              (std::vector<Row> {{1, 100, 100, 1, 1, DEL}, {2, 200, 200, 2, 2, DEL}}));
    EXPECT_EQ(
            drain_detail(
                    {{{1, 10, kNull, 1, 1, A}, {2, 20, kNull, 2, 2, UNK}, {3, 30, kNull, 3, 3, A}},
                     {{4, 40, kNull, 4, 4, UNK}}},
                    16),
            (std::vector<Row> {{1, 10, kNull, 1, 1, INS}, {3, 30, kNull, 3, 3, INS}}));

    // All-UNKNOWN single block emits 0 rows and sets eof = true directly.
    {
        ChangelogDetailBlockIterator iter(
                std::make_unique<FakeBlockInput>(
                        read_schema, std::vector<std::vector<Row>> {{{1, 10, kNull, 1, 1, UNK}}}),
                BlockBatchLimit(16), read_schema);
        Block out = read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&out, &eof).ok());
        EXPECT_EQ(out.rows(), 0U);
        EXPECT_TRUE(eof);
    }

    // Mixed APPEND + DELETE + UPDATE keeping the boundary UPDATE pair together at batch_limit = 3.
    EXPECT_EQ(drain_detail({{{1, 10, kNull, 1, 1, A},
                             {2, 20, 200, 2, 2, D},
                             {3, 30, 300, 3, 3, U},
                             {4, 40, 400, 4, 4, U}}},
                           /*max_rows=*/3),
              (std::vector<Row> {
                      {1, 10, kNull, 1, 1, INS},
                      {2, 200, 200, 2, 2, DEL},
                      {3, 300, 300, 3, 3, UB},
                      {3, 30, 300, 3, 3, UA},
                      {4, 400, 400, 4, 4, UB},
                      {4, 40, 400, 4, 4, UA},
              }));

    // Invalid output op column type fails cleanly in ChangelogDetailBlockIterator.
    {
        ChangelogDetailBlockIterator iter(
                std::make_unique<FakeBlockInput>(
                        read_schema, std::vector<std::vector<Row>> {{{1, 10, kNull, 1, 1, A}}}),
                BlockBatchLimit(16), read_schema);
        Block bad_out = read_schema->create_read_block();
        bad_out.get_by_position(5).column = ColumnInt32::create();
        bool eof = false;
        EXPECT_TRUE(iter.next_block(&bad_out, &eof).is<ErrorCode::INTERNAL_ERROR>());
    }

    // MinDelta group with valid first_op (UPDATE) and invalid last_op (UNKNOWN) retains UPDATE pair.
    {
        ChangelogMinDeltaBlockIterator iter(
                std::make_unique<FakeBlockInput>(
                        read_schema, std::vector<std::vector<Row>> {{{1, 10, 10, 1, 1, U},
                                                                     {1, 10, 10, 2, 2, UNK}}}),
                BlockBatchLimit(16), read_schema);
        Block out = read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&out, &eof).ok());
        auto rows = rows_of(out);
        ASSERT_EQ(rows.size(), 2U);
        EXPECT_EQ(rows[0][5], UB);
        EXPECT_EQ(rows[1][5], UA);
    }
}

} // namespace doris::changelog_block_iterator_test
