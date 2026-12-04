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

#include "storage/iterator/direct_iterator.h"

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/iterator/block_reader.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_reader.h"
#include "storage/tablet/tablet_schema.h"

namespace doris {

namespace {

constexpr uint32_t kMaxPathLen = 1024;
constexpr std::array kBatchSizes = {1, 2, 3, 100};

using Row = std::vector<int64_t>;

int64_t read_cell(const IColumn& column, size_t row) {
    const IColumn* col = &column;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(*col)) {
        DORIS_CHECK(!nullable->is_null_at(row));
        col = &nullable->get_nested_column();
    }
    return col->get_int(row);
}

void append_row(MutableColumns& columns, const Row& row) {
    auto k = static_cast<int32_t>(row[0]);
    columns[0]->insert_data(reinterpret_cast<const char*>(&k), sizeof(k));
    for (size_t c = 1; c < row.size(); ++c) {
        columns[c]->insert_data(reinterpret_cast<const char*>(&row[c]), sizeof(row[c]));
    }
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

class StubSegmentIterator final : public RowwiseIterator {
public:
    StubSegmentIterator(const ReadSchema& schema, Status error,
                        std::vector<std::vector<Row>> batches = {})
            : _schema(schema), _error(std::move(error)), _batches(std::move(batches)) {}

    Status next_batch(Block* block) override {
        if (_pos < _batches.size()) {
            auto guard = block->mutate_columns_scoped();
            auto& cols = guard.mutable_columns();
            for (const auto& r : _batches[_pos++]) {
                append_row(cols, r);
            }
            return Status::OK();
        }
        return _error;
    }

    const ReadSchema& schema() const override { return _schema; }

private:
    const ReadSchema& _schema;
    Status _error;
    std::vector<std::vector<Row>> _batches;
    size_t _pos = 0;
};

class StubRowsetReader final : public RowsetReader {
public:
    StubRowsetReader(ReadSchemaSPtr schema, Status open_status, Status batch_status,
                     std::vector<std::vector<Row>> batches = {})
            : _schema(std::move(schema)),
              _open_status(std::move(open_status)),
              _batch_status(std::move(batch_status)),
              _batches(std::move(batches)) {}

    Status init(RowsetReaderContext* /*read_context*/, const RowSetSplits& /*rs_splits*/) override {
        return Status::OK();
    }
    Status get_segment_iterators(RowsetReaderContext* /*read_context*/,
                                 std::vector<RowwiseIteratorUPtr>* out_iters,
                                 bool /*use_cache*/) override {
        RETURN_IF_ERROR(_open_status);
        out_iters->push_back(
                std::make_unique<StubSegmentIterator>(*_schema, _batch_status, _batches));
        return Status::OK();
    }
    Status get_key_ordered_iterators(RowsetReaderContext* /*read_context*/,
                                     std::vector<RowwiseIteratorUPtr>* iterators) override {
        RETURN_IF_ERROR(_open_status);
        iterators->push_back(
                std::make_unique<StubSegmentIterator>(*_schema, _batch_status, _batches));
        return Status::OK();
    }
    void reset_read_options() override {}
    Status next_batch(Block* /*block*/) override { return Status::NotSupported("stub"); }
    Status next_batch(BlockView* /*block_view*/) override { return Status::NotSupported("stub"); }
    Status next_batch(BlockWithSameBit* /*block_view*/) override {
        return Status::NotSupported("stub");
    }
    bool delete_flag() override { return false; }
    Version version() override { return {0, 0}; }
    RowsetSharedPtr rowset() override { return nullptr; }
    const ReadSchema& read_schema() const override { return *_schema; }
    int64_t filtered_rows() override { return 0; }
    uint64_t merged_rows() override { return 0; }
    RowsetTypePB type() const override { return BETA_ROWSET; }
    int64_t newest_write_timestamp() override { return 0; }
    void update_profile(RuntimeProfile* /*profile*/) override {}
    RowsetReaderSharedPtr clone() override { return nullptr; }
    void set_topn_limit(size_t /*topn_limit*/) override {}

private:
    ReadSchemaSPtr _schema;
    Status _open_status;
    Status _batch_status;
    std::vector<std::vector<Row>> _batches;
};

} // namespace

class DirectIteratorTest : public testing::Test {
protected:
    void SetUp() override {
        char buffer[kMaxPathLen];
        EXPECT_NE(getcwd(buffer, kMaxPathLen), nullptr);
        _absolute_dir = std::string(buffer) + "/ut_dir/direct_iterator_test";
        auto st = io::global_local_filesystem()->delete_directory(_absolute_dir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(_absolute_dir + "/tablet_path");
        ASSERT_TRUE(st.ok()) << st;
        doris::EngineOptions options;
        auto engine = std::make_unique<StorageEngine>(options);
        _engine = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
        _saved_adaptive_batch_size = config::enable_adaptive_batch_size;
        config::enable_adaptive_batch_size = false;
        _saved_new_block_iterator = config::enable_new_block_iterator;
    }

    void TearDown() override {
        config::enable_adaptive_batch_size = _saved_adaptive_batch_size;
        config::enable_new_block_iterator = _saved_new_block_iterator;
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_absolute_dir).ok());
        _engine = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
    }

    static TabletSchemaSPtr make_dup_schema() {
        TabletSchemaPB pb;
        pb.set_keys_type(KeysType::DUP_KEYS);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(1024);
        pb.set_compress_kind(COMPRESS_NONE);
        pb.set_next_column_unique_id(2);
        ColumnPB* k = pb.add_column();
        k->set_unique_id(0);
        k->set_name("k");
        k->set_type("INT");
        k->set_is_key(true);
        k->set_length(4);
        k->set_index_length(4);
        k->set_is_nullable(false);
        ColumnPB* v = pb.add_column();
        v->set_unique_id(1);
        v->set_name("v");
        v->set_type("BIGINT");
        v->set_is_key(false);
        v->set_length(8);
        v->set_index_length(8);
        v->set_is_nullable(false);
        v->set_aggregation("NONE");
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        return schema;
    }

    RowsetSharedPtr write_rowset(const TabletSchemaSPtr& schema,
                                 const std::vector<std::vector<Row>>& segments, int64_t version) {
        static int64_t next_rowset_id = 10000;
        RowsetWriterContext context;
        RowsetId rowset_id;
        rowset_id.init(next_rowset_id++);
        context.rowset_id = rowset_id;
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
                auto columns_guard = block.mutate_columns_scoped();
                auto& columns = columns_guard.mutable_columns();
                for (const auto& row : segment) {
                    append_row(columns, row);
                }
            }
            EXPECT_TRUE(writer->add_block(&block).ok());
            EXPECT_TRUE(writer->flush().ok());
        }

        RowsetSharedPtr rowset;
        EXPECT_TRUE(writer->build(rowset).ok());
        EXPECT_EQ(segments.size(), rowset->num_segments());
        return rowset;
    }

    TabletSharedPtr create_tablet(const TabletSchema& schema) {
        std::vector<TColumn> columns;
        std::unordered_map<uint32_t, uint32_t> col_ordinal_to_unique_id;
        const std::array types = {TPrimitiveType::INT, TPrimitiveType::BIGINT};
        for (size_t i = 0; i < schema.num_columns(); ++i) {
            const TabletColumn& column = schema.column(i);
            TColumn t_column;
            t_column.column_type.type = types[i];
            t_column.__set_column_name(column.name());
            t_column.__set_is_key(column.is_key());
            columns.push_back(t_column);
            col_ordinal_to_unique_id[static_cast<uint32_t>(i)] = column.unique_id();
        }
        TTabletSchema t_schema;
        t_schema.__set_short_key_column_count(schema.num_short_key_columns());
        t_schema.__set_schema_hash(3333);
        t_schema.__set_keys_type(TKeysType::DUP_KEYS);
        t_schema.__set_storage_type(TStorageType::COLUMN);
        t_schema.__set_columns(columns);
        TabletMetaSharedPtr tablet_meta(new TabletMeta(
                1, 1, 1, 1, 1, 1, t_schema, 1, col_ordinal_to_unique_id, UniqueId(1, 2),
                TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F, 0,
                /*enable_unique_key_merge_on_write=*/false));
        TabletSharedPtr tablet(new Tablet(*_engine, tablet_meta, nullptr));
        static_cast<void>(tablet->init());
        return tablet;
    }

    static TabletReader::ReaderParams make_params(const TabletSharedPtr& tablet,
                                                  const TabletSchemaSPtr& schema,
                                                  const std::vector<RowsetSharedPtr>& rowsets,
                                                  ReaderType reader_type) {
        TabletReader::ReaderParams params;
        params.tablet = tablet;
        params.tablet_schema = schema;
        params.reader_type = reader_type;
        params.version = Version(0, rowsets.back()->end_version());
        TabletReadSource read_source;
        for (const auto& rowset : rowsets) {
            RowsetReaderSharedPtr rs_reader;
            EXPECT_TRUE(rowset->create_reader(&rs_reader).ok());
            read_source.rs_splits.emplace_back(std::move(rs_reader));
        }
        read_source.fill_delete_predicates();
        params.set_read_source(std::move(read_source));
        params.read_schema = std::make_shared<ReadSchema>(schema->columns());
        return params;
    }

    static std::vector<Row> read(const TabletReader::ReaderParams& params, int batch_size,
                                 bool expect_new_iter) {
        BlockReader reader;
        reader.set_batch_size(batch_size);
        Status st = reader.init(params);
        EXPECT_TRUE(st.ok()) << st;
        EXPECT_EQ(reader._block_iter != nullptr, expect_new_iter);
        std::vector<Row> rows;
        bool eof = !st.ok();
        while (!eof) {
            Block block = params.read_schema->create_read_block();
            st = reader.next_block_with_aggregation(&block, &eof);
            EXPECT_TRUE(st.ok()) << st;
            if (!st.ok()) {
                break;
            }
            if (expect_new_iter) {
                EXPECT_EQ(block.rows() == 0, eof);
                EXPECT_LE(block.rows(), static_cast<size_t>(batch_size));
            }
            auto block_rows = rows_of(block);
            rows.insert(rows.end(), block_rows.begin(), block_rows.end());
        }
        return rows;
    }

    StorageEngine* _engine = nullptr;
    std::string _absolute_dir;
    bool _saved_adaptive_batch_size = false;
    bool _saved_new_block_iterator = true;
};

// DirectIterator reads rowsets in version order and segments in segment order without merging,
// skipping empty rowsets.
TEST_F(DirectIteratorTest, ReadsRowsetsAndSegmentsInOrderWithoutMerging) {
    auto schema = make_dup_schema();
    auto tablet = create_tablet(*schema);
    std::vector<RowsetSharedPtr> rowsets = {
            write_rowset(schema, {{{1, 10}, {3, 30}}, {{2, 20}, {3, 31}}}, /*version=*/2),
            write_rowset(schema, {}, /*version=*/3),
            write_rowset(schema, {{{0, 40}, {3, 32}, {5, 50}}}, /*version=*/4),
    };
    const std::vector<Row> expected = {{1, 10}, {3, 30}, {2, 20}, {3, 31},
                                       {0, 40}, {3, 32}, {5, 50}};

    for (bool new_block_iterator : {true, false}) {
        config::enable_new_block_iterator = new_block_iterator;
        for (int batch_size : kBatchSizes) {
            SCOPED_TRACE("new_block_iterator=" + std::to_string(new_block_iterator) +
                         " batch_size=" + std::to_string(batch_size));
            EXPECT_EQ(read(make_params(tablet, schema, rowsets, ReaderType::READER_QUERY),
                           batch_size, /*expect_new_iter=*/new_block_iterator),
                      expected);
        }
    }
}

TEST_F(DirectIteratorTest, PushesTheLimitDownToEverySegment) {
    auto schema = make_dup_schema();
    auto tablet = create_tablet(*schema);
    std::vector<RowsetSharedPtr> rowsets = {
            write_rowset(schema, {{{1, 10}, {2, 20}, {3, 30}}, {{1, 11}, {2, 21}, {3, 31}}},
                         /*version=*/2),
            write_rowset(schema, {{{4, 40}, {5, 50}, {6, 60}}}, /*version=*/3),
    };

    for (bool new_block_iterator : {true, false}) {
        SCOPED_TRACE("new_block_iterator=" + std::to_string(new_block_iterator));
        config::enable_new_block_iterator = new_block_iterator;
        auto params = make_params(tablet, schema, rowsets, ReaderType::READER_QUERY);
        params.general_read_limit = 2;
        std::vector<RowsetReaderSharedPtr> rs_readers;
        for (const auto& rs_split : params.rs_splits) {
            rs_readers.push_back(rs_split.rs_reader);
        }

        BlockReader reader;
        reader.set_batch_size(100);
        ASSERT_TRUE(reader.init(params).ok());
        EXPECT_EQ(reader._block_iter != nullptr, new_block_iterator);
        for (const auto& rs_reader : rs_readers) {
            EXPECT_EQ(static_cast<BetaRowsetReader*>(rs_reader.get())->_topn_limit, 2U);
        }
        Block block = params.read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(reader.next_block_with_aggregation(&block, &eof).ok());
        EXPECT_FALSE(eof);
        EXPECT_EQ(rows_of(block), (std::vector<Row> {{1, 10}, {2, 20}}));
    }
}

TEST_F(DirectIteratorTest, ReleasesARowsetOnceItIsRead) {
    config::enable_new_block_iterator = true;
    auto schema = make_dup_schema();
    auto tablet = create_tablet(*schema);
    std::vector<RowsetSharedPtr> rowsets = {
            write_rowset(schema, {{{1, 10}, {2, 20}}}, /*version=*/2),
            write_rowset(schema, {{{3, 30}, {4, 40}}}, /*version=*/3),
    };
    auto params = make_params(tablet, schema, rowsets, ReaderType::READER_QUERY);
    std::vector<std::weak_ptr<RowsetReader>> rs_readers;
    for (const auto& rs_split : params.rs_splits) {
        rs_readers.push_back(rs_split.rs_reader);
    }

    BlockReader reader;
    reader.set_batch_size(100);
    ASSERT_TRUE(reader.init(params).ok());
    params.rs_splits.clear();
    RuntimeProfile profile("DirectIteratorTest");
    bool eof = false;
    auto next_rows = [&]() {
        Block block = params.read_schema->create_read_block();
        EXPECT_TRUE(reader.next_block_with_aggregation(&block, &eof).ok());
        return rows_of(block);
    };

    EXPECT_EQ(next_rows(), (std::vector<Row> {{1, 10}, {2, 20}}));
    EXPECT_FALSE(rs_readers[0].expired());
    EXPECT_FALSE(rs_readers[1].expired());
    reader.update_profile(&profile);

    EXPECT_EQ(next_rows(), (std::vector<Row> {{3, 30}, {4, 40}}));
    EXPECT_TRUE(rs_readers[0].expired());
    EXPECT_FALSE(rs_readers[1].expired());

    EXPECT_TRUE(next_rows().empty());
    EXPECT_TRUE(eof);
    EXPECT_TRUE(rs_readers[1].expired());
    reader.update_profile(&profile);
}

// DirectIterator propagates errors from opening a rowset's segment iterators, errors from a
// segment's next_batch(), skips 0-row intermediate batches, and honors query cancellation.
TEST_F(DirectIteratorTest, PropagatesErrorsSkipsEmptyBatchesAndHonorsCancellation) {
    config::enable_new_block_iterator = true;
    auto schema = make_dup_schema();
    auto read_schema = std::make_shared<ReadSchema>(schema->columns());

    RowsetReaderContext ctx;
    OlapReaderStatistics stats;
    {
        std::vector<RowsetReaderSharedPtr> readers = {std::make_shared<StubRowsetReader>(
                read_schema, Status::IOError("open failed"), Status::OK())};
        DirectIterator iter(std::move(readers), &ctx, &stats);
        Block block = read_schema->create_read_block();
        bool eof = false;
        Status st = iter.next_block(&block, &eof);
        EXPECT_TRUE(st.is<ErrorCode::IO_ERROR>()) << st;
    }
    {
        std::vector<RowsetReaderSharedPtr> readers = {std::make_shared<StubRowsetReader>(
                read_schema, Status::OK(), Status::Corruption("bad segment"))};
        DirectIterator iter(std::move(readers), &ctx, &stats);
        Block block = read_schema->create_read_block();
        bool eof = false;
        Status st = iter.next_block(&block, &eof);
        EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
    }
    {
        RuntimeState active_state;
        ctx.runtime_state = &active_state;
        std::vector<RowsetReaderSharedPtr> readers = {std::make_shared<StubRowsetReader>(
                read_schema, Status::OK(), Status::EndOfFile("done"),
                std::vector<std::vector<Row>> {{}, {{7, 70}}, {{8, 80}}})};
        DirectIterator iter(std::move(readers), &ctx, &stats);
        Block block = read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(iter.next_block(&block, &eof).ok());
        EXPECT_EQ(rows_of(block), (std::vector<Row> {{7, 70}}));

        active_state.cancel(Status::Cancelled("mid-scan cancelled"));
        Block next = read_schema->create_read_block();
        EXPECT_TRUE(iter.next_block(&next, &eof).is<ErrorCode::CANCELLED>());

        RuntimeState cancelled_state;
        cancelled_state.cancel(Status::Cancelled("after batch"));
        ctx.runtime_state = &cancelled_state;
        std::vector<RowsetReaderSharedPtr> cancel_readers = {std::make_shared<StubRowsetReader>(
                read_schema, Status::OK(), Status::EndOfFile("done"),
                std::vector<std::vector<Row>> {{{8, 80}}})};
        DirectIterator cancel_iter(std::move(cancel_readers), &ctx, &stats);
        Block cblock = read_schema->create_read_block();
        EXPECT_TRUE(cancel_iter.next_block(&cblock, &eof).is<ErrorCode::CANCELLED>());
        ctx.runtime_state = nullptr;
    }
}

} // namespace doris
