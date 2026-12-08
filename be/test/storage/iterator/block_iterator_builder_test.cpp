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

#include "storage/iterator/block_iterator_builder.h"

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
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
#include "core/data_type/data_type_number.h"
#include "core/field.h"
#include "exec/pipeline/thrift_builder.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_predicate.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/iterator/agg_key_block_iterator.h"
#include "storage/iterator/block_reader.h"
#include "storage/iterator/direct_iterator.h"
#include "storage/iterator/heap_merge_iterator.h"
#include "storage/iterator/merge_block_iterator.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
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
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"

namespace doris::block_iterator_builder_test {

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

class BlockIteratorBuilderTest : public testing::Test {
protected:
    void SetUp() override {
        char buffer[kMaxPathLen];
        EXPECT_NE(getcwd(buffer, kMaxPathLen), nullptr);
        _absolute_dir = std::string(buffer) + "/ut_dir/block_iterator_builder_test";
        auto st = io::global_local_filesystem()->delete_directory(_absolute_dir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(_absolute_dir + "/tablet_path");
        ASSERT_TRUE(st.ok()) << st;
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

    static const char* value_aggregation(KeysType keys_type) {
        switch (keys_type) {
        case KeysType::DUP_KEYS:
            return "NONE";
        case KeysType::AGG_KEYS:
            return "SUM";
        default:
            return "REPLACE";
        }
    }

    static TabletSchemaSPtr make_schema(KeysType keys_type, bool has_key = true) {
        TabletSchemaPB pb;
        pb.set_keys_type(keys_type);
        pb.set_num_short_key_columns(has_key ? 1 : 0);
        pb.set_num_rows_per_row_block(1024);
        pb.set_compress_kind(COMPRESS_NONE);
        pb.set_next_column_unique_id(2);
        ColumnPB* k = pb.add_column();
        k->set_unique_id(0);
        k->set_name("k");
        k->set_type("INT");
        k->set_is_key(has_key);
        k->set_length(4);
        k->set_index_length(4);
        k->set_is_nullable(false);
        if (!has_key) {
            k->set_aggregation("NONE");
        }
        ColumnPB* v = pb.add_column();
        v->set_unique_id(1);
        v->set_name("v");
        v->set_type("BIGINT");
        v->set_is_key(false);
        v->set_length(8);
        v->set_index_length(8);
        v->set_is_nullable(false);
        v->set_aggregation(value_aggregation(keys_type));
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        return schema;
    }

    RowsetSharedPtr write_rowset(const TabletSchemaSPtr& schema,
                                 const std::vector<std::vector<Row>>& segments, int64_t version) {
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

    TabletSharedPtr create_tablet(const TabletSchema& schema, bool merge_on_write = false) {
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
        TKeysType::type keys_type = TKeysType::DUP_KEYS;
        if (schema.keys_type() == KeysType::UNIQUE_KEYS) {
            keys_type = TKeysType::UNIQUE_KEYS;
        } else if (schema.keys_type() == KeysType::AGG_KEYS) {
            keys_type = TKeysType::AGG_KEYS;
        }
        t_schema.__set_keys_type(keys_type);
        t_schema.__set_storage_type(TStorageType::COLUMN);
        t_schema.__set_columns(columns);
        TabletMetaSharedPtr tablet_meta(new TabletMeta(
                1, 1, 1, 1, 1, 1, t_schema, 1, col_ordinal_to_unique_id, UniqueId(1, 2),
                TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F, 0, merge_on_write));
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
};

DORIS_TEST_SUITE_CONFIG(BlockIteratorBuilderTest) {
    config::enable_adaptive_batch_size = false;
    config::enable_new_block_iterator = true;
}

// Horizontal compaction of overlapping DUP_KEYS rowsets merges them by key with newer segment
// first on equal keys via MergeBlockIterator + VHeapMergeIterator.
TEST_F(BlockIteratorBuilderTest, DispatchesDupCompactionToKeyOrderedMerge) {
    auto schema = make_schema(KeysType::DUP_KEYS);
    auto tablet = create_tablet(*schema);
    std::vector<RowsetSharedPtr> rowsets = {
            write_rowset(schema, {{{1, 10}, {3, 30}}, {{2, 20}, {3, 31}}}, /*version=*/2),
            write_rowset(schema, {}, /*version=*/3),
            write_rowset(schema, {{{0, 40}, {3, 32}, {5, 50}}}, /*version=*/4),
    };
    const std::vector<Row> expected_merged_new = {{0, 40}, {1, 10}, {2, 20}, {3, 32},
                                                  {3, 31}, {3, 30}, {5, 50}};

    for (bool new_block_iterator : {true, false}) {
        test::set_config(config::enable_new_block_iterator, new_block_iterator);
        for (int batch_size : kBatchSizes) {
            SCOPED_TRACE("new_block_iterator=" + std::to_string(new_block_iterator) +
                         " batch_size=" + std::to_string(batch_size));
            auto merged = read(
                    make_params(tablet, schema, rowsets, ReaderType::READER_CUMULATIVE_COMPACTION),
                    batch_size, /*expect_new_iter=*/new_block_iterator);
            EXPECT_TRUE(std::ranges::is_sorted(merged, {}, [](const Row& row) { return row[0]; }));
            if (new_block_iterator) {
                EXPECT_EQ(merged, expected_merged_new);
            }
        }
    }
}

// Non-overlapping DUP_KEYS compaction uses DirectIterator instead of building a merge heap,
// keyless DUP_KEYS query reads in ascending version order, and init() checks cancellation.
TEST_F(BlockIteratorBuilderTest, NonOverlappingKeylessAndCancelledInit) {
    auto schema = make_schema(KeysType::DUP_KEYS);
    auto tablet = create_tablet(*schema);
    std::vector<RowsetSharedPtr> disjoint_rowsets = {
            write_rowset(schema, {{{1, 10}, {2, 20}}}, /*version=*/2),
            write_rowset(schema, {{{3, 30}, {4, 40}}}, /*version=*/3),
    };
    auto params =
            make_params(tablet, schema, disjoint_rowsets, ReaderType::READER_CUMULATIVE_COMPACTION);
    RuntimeState active_state;
    params.runtime_state = &active_state;
    BlockReader reader;
    reader.set_batch_size(100);
    ASSERT_TRUE(reader.init(params).ok());
    EXPECT_NE(dynamic_cast<DirectIterator*>(reader._block_iter.get()), nullptr);

    auto keyless_schema = make_schema(KeysType::DUP_KEYS, /*has_key=*/false);
    auto keyless_tablet = create_tablet(*keyless_schema);
    std::vector<RowsetSharedPtr> keyless_rowsets = {
            write_rowset(keyless_schema, {{{5, 50}}}, /*version=*/2),
            write_rowset(keyless_schema, {{{1, 10}}}, /*version=*/3),
    };
    EXPECT_EQ(read(make_params(keyless_tablet, keyless_schema, keyless_rowsets,
                               ReaderType::READER_QUERY),
                   /*batch_size=*/1, /*expect_new_iter=*/true),
              (std::vector<Row> {{5, 50}, {1, 10}}));

    RuntimeState cancelled_state;
    cancelled_state.cancel(Status::Cancelled("query cancelled"));
    auto direct_cancel_params =
            make_params(tablet, schema, disjoint_rowsets, ReaderType::READER_QUERY);
    direct_cancel_params.runtime_state = &cancelled_state;
    BlockReader cancelled_direct_reader;
    EXPECT_TRUE(cancelled_direct_reader.init(direct_cancel_params).is<ErrorCode::CANCELLED>());

    std::vector<RowsetSharedPtr> overlapping = {
            write_rowset(schema, {{{1, 10}}, {{1, 11}}}, /*version=*/4),
    };
    auto merge_cancel_params =
            make_params(tablet, schema, overlapping, ReaderType::READER_CUMULATIVE_COMPACTION);
    merge_cancel_params.runtime_state = &cancelled_state;
    BlockReader cancelled_merge_reader;
    EXPECT_TRUE(cancelled_merge_reader.init(merge_cancel_params).is<ErrorCode::CANCELLED>());
}

// Keyless horizontal compaction and READER_CHECKSUM both keep newest-rowset-first order across
// iterator modes so pre- and post-compaction replica SipHash checksums match during rolling
// upgrades.
TEST_F(BlockIteratorBuilderTest, KeylessCompactionAndChecksumMatchLegacyOrder) {
    auto keyless_schema = make_schema(KeysType::DUP_KEYS, /*has_key=*/false);
    auto keyless_tablet = create_tablet(*keyless_schema);
    std::vector<RowsetSharedPtr> keyless_rowsets = {
            write_rowset(keyless_schema, {{{5, 50}}}, /*version=*/2),
            write_rowset(keyless_schema, {{{1, 10}}}, /*version=*/3),
    };
    for (bool new_block_iterator : {true, false}) {
        test::set_config(config::enable_new_block_iterator, new_block_iterator);
        for (ReaderType reader_type :
             {ReaderType::READER_BASE_COMPACTION, ReaderType::READER_CHECKSUM}) {
            EXPECT_EQ(
                    read(make_params(keyless_tablet, keyless_schema, keyless_rowsets, reader_type),
                         /*batch_size=*/1, /*expect_new_iter=*/new_block_iterator),
                    (std::vector<Row> {{1, 10}, {5, 50}}));
        }
    }
}

// Disjoint ascending AGG_KEYS rowsets feed AggKeyBlockIterator lazily via DirectIterator instead of
// eagerly opening every rowset in VHeapMergeIterator::init().
TEST_F(BlockIteratorBuilderTest, LazyDisjointAggReleasesRowsetsIncrementally) {
    auto agg_schema = make_schema(KeysType::AGG_KEYS);
    auto agg_tablet = create_tablet(*agg_schema);
    std::vector<RowsetSharedPtr> agg_disjoint = {
            write_rowset(agg_schema, {{{1, 10}}}, /*version=*/2),
            write_rowset(agg_schema, {{{2, 20}}}, /*version=*/3),
            write_rowset(agg_schema, {{{3, 30}}}, /*version=*/4),
    };
    auto agg_params = make_params(agg_tablet, agg_schema, agg_disjoint, ReaderType::READER_QUERY);
    std::vector<std::weak_ptr<RowsetReader>> agg_weak_readers;
    for (const auto& split : agg_params.rs_splits) {
        agg_weak_readers.push_back(split.rs_reader);
    }
    BlockReader agg_reader;
    agg_reader.set_batch_size(1);
    ASSERT_TRUE(agg_reader.init(agg_params).ok());
    agg_params.rs_splits.clear();
    ASSERT_NE(dynamic_cast<AggKeyBlockIterator*>(agg_reader._block_iter.get()), nullptr);
    EXPECT_EQ(agg_reader._stats.block_fetch_ns, 0);
    EXPECT_FALSE(agg_weak_readers[0].expired());
    EXPECT_FALSE(agg_weak_readers[2].expired());
    Block agg_b1 = agg_params.read_schema->create_read_block();
    bool agg_eof = false;
    ASSERT_TRUE(agg_reader.next_block_with_aggregation(&agg_b1, &agg_eof).ok());
    EXPECT_FALSE(agg_eof);
    EXPECT_EQ(rows_of(agg_b1), (std::vector<Row> {{1, 10}}));
    EXPECT_TRUE(agg_weak_readers[0].expired());
    EXPECT_FALSE(agg_weak_readers[2].expired());
}

// BlockIteratorBuilder::_validate_merge_schema rejects schemas whose key prefix exceeds the
// block columns, contains a non-key column, or references an out-of-range secondary sort column.
TEST_F(BlockIteratorBuilderTest, ValidateMergeSchemaRejectsInvalidContracts) {
    auto schema = make_schema(KeysType::DUP_KEYS);
    auto tablet = create_tablet(*schema);
    TabletReader::ReaderParams params;
    RowsetReaderContext ctx;
    OlapReaderStatistics stats;
    uint64_t merged_rows = 0;

    auto validate = [&](const ReadSchemaSPtr& rs, HeapMergeOrder order) {
        BlockIteratorBuilder builder(params, *tablet, rs, &ctx, &stats, &merged_rows,
                                     BlockBatchLimit(100));
        return builder._validate_merge_schema(order);
    };

    auto valid_rs = std::make_shared<ReadSchema>(schema->columns());
    EXPECT_TRUE(validate(valid_rs, HeapMergeOrder::by_all_keys()).ok());

    Status st = validate(valid_rs,
                         HeapMergeOrder::by_all_keys_and_same_key_col(99, SortDirection::ASC));
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
    EXPECT_NE(st.to_string().find("compare column index out of range"), std::string::npos) << st;

    std::vector<TabletColumnPtr> reversed_cols = {
            std::make_shared<TabletColumn>(schema->column(1)),
            std::make_shared<TabletColumn>(schema->column(0)),
    };
    auto bad_prefix_rs = std::make_shared<ReadSchema>(std::move(reversed_cols));
    st = validate(bad_prefix_rs, HeapMergeOrder::by_all_keys());
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
    EXPECT_NE(st.to_string().find("non-key column"), std::string::npos) << st;

    auto short_rs = std::make_shared<ReadSchema>(schema->columns());
    short_rs->_num_key_columns = short_rs->num_block_columns() + 1;
    st = validate(short_rs, HeapMergeOrder::by_all_keys());
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
    EXPECT_NE(st.to_string().find("fewer columns than the key prefix"), std::string::npos) << st;
}

// Covers MergeBlockIterator::update_profile, RowsetBoundIterator::schema/update_profile, and
// rowsets_not_mono_asc_disjoint empty-rowset skip and missing-first-key fallback.
TEST_F(BlockIteratorBuilderTest, CoversRowsetBoundsAndMergeProfile) {
    RuntimeProfile profile("BuilderCoverage");

    auto schema = make_schema(KeysType::DUP_KEYS);
    auto tablet = create_tablet(*schema);
    auto empty_rs = write_rowset(schema, {}, /*version=*/2);
    auto disjoint_rs = write_rowset(schema, {{{1, 10}}}, /*version=*/3);
    auto disjoint_params = make_params(tablet, schema, {empty_rs, disjoint_rs},
                                       ReaderType::READER_CUMULATIVE_COMPACTION);
    EXPECT_FALSE(BlockIteratorBuilder::rowsets_not_mono_asc_disjoint(disjoint_params));

    auto nobounds_rs = write_rowset(schema, {{{2, 20}}}, /*version=*/4);
    nobounds_rs->rowset_meta()->_rowset_meta_pb.clear_segments_key_bounds();
    auto nobounds_params =
            make_params(tablet, schema, {nobounds_rs}, ReaderType::READER_CUMULATIVE_COMPACTION);
    EXPECT_TRUE(BlockIteratorBuilder::rowsets_not_mono_asc_disjoint(nobounds_params));

    auto ov_rs = write_rowset(schema, {{{1, 10}}, {{1, 11}}}, /*version=*/5);
    auto merge_params =
            make_params(tablet, schema, {ov_rs}, ReaderType::READER_CUMULATIVE_COMPACTION);
    RuntimeState active_state;
    merge_params.runtime_state = &active_state;
    BlockReader merge_reader;
    merge_reader.set_batch_size(100);
    ASSERT_TRUE(merge_reader.init(merge_params).ok());
    merge_reader.update_profile(&profile);
    auto* merge_block_iter = dynamic_cast<MergeBlockIterator*>(merge_reader._block_iter.get());
    ASSERT_NE(merge_block_iter, nullptr);
    auto* heap_merge = dynamic_cast<VHeapMergeIterator*>(merge_block_iter->_input.get());
    ASSERT_NE(heap_merge, nullptr);
    ASSERT_FALSE(heap_merge->_children.empty());
    EXPECT_EQ(&heap_merge->_children[0].iter->schema(), merge_params.read_schema.get());

    EXPECT_EQ(BlockIteratorBuilder::select_mode(merge_params, *tablet, *schema,
                                                /*direct_mode=*/true,
                                                /*merge_by_sequence_mapping=*/false),
              BlockIteratorBuilder::Mode::DIRECT);
    merge_params.read_changelog = true;
    EXPECT_EQ(BlockIteratorBuilder::select_mode(merge_params, *tablet, *schema,
                                                /*direct_mode=*/false,
                                                /*merge_by_sequence_mapping=*/false),
              BlockIteratorBuilder::Mode::DIRECT);
}

// Covers BlockIteratorBuilder KEY_ORDERED variants (TSO column, sequence column, and changelog
// input without TSO).
TEST_F(BlockIteratorBuilderTest, CoversTsoAndSequenceKeyOrderedVariants) {
    {
        TabletSchemaPB pb;
        pb.set_keys_type(KeysType::DUP_KEYS);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(1024);
        pb.set_compress_kind(COMPRESS_NONE);
        pb.set_next_column_unique_id(3);
        auto add_col = [&](int32_t uid, const std::string& name, bool is_key) {
            ColumnPB* c = pb.add_column();
            c->set_unique_id(uid);
            c->set_name(name);
            c->set_type(is_key ? "INT" : "BIGINT");
            c->set_is_key(is_key);
            c->set_length(is_key ? 4 : 8);
            c->set_index_length(is_key ? 4 : 8);
            c->set_is_nullable(false);
            if (!is_key) {
                c->set_aggregation("NONE");
            }
        };
        add_col(0, "k", true);
        add_col(1, CHANGELOG_TSO_COL, false);
        add_col(2, CHANGELOG_OP_COL, false);
        auto tso_schema = std::make_shared<TabletSchema>();
        tso_schema->init_from_pb(pb);

        std::vector<TColumn> tcols(3);
        tcols[0].column_type.type = TPrimitiveType::INT;
        tcols[0].__set_column_name("k");
        tcols[0].__set_is_key(true);
        tcols[1].column_type.type = TPrimitiveType::BIGINT;
        tcols[1].__set_column_name(CHANGELOG_TSO_COL);
        tcols[1].__set_is_key(false);
        tcols[2].column_type.type = TPrimitiveType::BIGINT;
        tcols[2].__set_column_name(CHANGELOG_OP_COL);
        tcols[2].__set_is_key(false);
        TTabletSchema ts;
        ts.__set_short_key_column_count(1);
        ts.__set_schema_hash(8888);
        ts.__set_keys_type(TKeysType::DUP_KEYS);
        ts.__set_storage_type(TStorageType::COLUMN);
        ts.__set_columns(tcols);
        TabletMetaSharedPtr meta(new TabletMeta(8, 8, 8, 8, 8, 8, ts, 1, {{0, 0}, {1, 1}, {2, 2}},
                                                UniqueId(8, 8), TTabletType::TABLET_TYPE_DISK,
                                                TCompressionType::LZ4F));
        TabletSharedPtr tso_tablet(new Tablet(*_engine, meta, nullptr));
        static_cast<void>(tso_tablet->init());

        auto rs1 = write_rowset(tso_schema, {{{1, 0, 0}}}, /*version=*/2);
        rs1->rowset_meta()->set_commit_tso(20);
        auto rs2 = write_rowset(tso_schema, {{{1, 0, 0}}}, /*version=*/3);
        rs2->rowset_meta()->set_commit_tso(10);
        auto params = make_params(tso_tablet, tso_schema, {rs1, rs2},
                                  ReaderType::READER_CUMULATIVE_COMPACTION);
        params.use_insert_order_when_same = true;
        EXPECT_EQ(read(params, /*batch_size=*/10, /*expect_new_iter=*/true),
                  (std::vector<Row> {{1, 10, 0}, {1, 20, 0}}));

        auto cl_rs1 = write_rowset(tso_schema, {{{1, 0, 0}}}, /*version=*/4);
        cl_rs1->rowset_meta()->set_commit_tso(30);
        auto cl_rs2 = write_rowset(tso_schema, {{{2, 0, 0}}}, /*version=*/5);
        cl_rs2->rowset_meta()->set_commit_tso(40);
        auto cl_params =
                make_params(tso_tablet, tso_schema, {cl_rs1, cl_rs2}, ReaderType::READER_QUERY);
        std::vector<TabletColumnPtr> no_tso_cols = {
                std::make_shared<TabletColumn>(tso_schema->column(0)),
                std::make_shared<TabletColumn>(tso_schema->column(2)),
        };
        cl_params.read_schema = std::make_shared<ReadSchema>(std::move(no_tso_cols));
        ASSERT_TRUE(cl_params.read_schema->init_from_tablet_schema(*tso_schema, false).ok());
        cl_params.read_changelog = true;
        cl_params.changelog_scan_type = TChangelogScanType::MIN_DELTA;
        const auto INS = static_cast<int64_t>(changelog::StreamChangeOp::INSERT);
        EXPECT_EQ(read(cl_params, /*batch_size=*/10, /*expect_new_iter=*/true),
                  (std::vector<Row> {{1, INS}, {2, INS}}));
    }

    {
        TabletSchemaPB pb;
        pb.set_keys_type(KeysType::UNIQUE_KEYS);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(1024);
        pb.set_compress_kind(COMPRESS_NONE);
        pb.set_sequence_col_idx(1);
        pb.set_next_column_unique_id(2);
        ColumnPB* ck = pb.add_column();
        ck->set_unique_id(0);
        ck->set_name("k");
        ck->set_type("INT");
        ck->set_is_key(true);
        ck->set_length(4);
        ck->set_index_length(4);
        ck->set_is_nullable(false);
        ColumnPB* cs = pb.add_column();
        cs->set_unique_id(1);
        cs->set_name(SEQUENCE_COL);
        cs->set_type("BIGINT");
        cs->set_is_key(false);
        cs->set_length(8);
        cs->set_index_length(8);
        cs->set_is_nullable(false);
        cs->set_aggregation("REPLACE");
        auto seq_schema = std::make_shared<TabletSchema>();
        seq_schema->init_from_pb(pb);
        auto mow_tablet = create_tablet(*seq_schema, /*merge_on_write=*/true);
        auto rs = write_rowset(seq_schema, {{{1, 5}}, {{1, 9}}}, /*version=*/2);
        auto params = make_params(mow_tablet, seq_schema, {rs}, ReaderType::READER_QUERY);
        params.read_orderby_key = true;
        EXPECT_EQ(read(params, /*batch_size=*/10, /*expect_new_iter=*/true),
                  (std::vector<Row> {{1, 9}, {1, 5}}));
    }
}

// Covers BlockIteratorBuilder AGG_KEYS error context propagation and TopN virtual_column_exprs +
// runtime predicate filter updater wiring.
TEST_F(BlockIteratorBuilderTest, CoversAggErrorAndTopNFilter) {
    {
        TabletSchemaPB pb;
        pb.set_keys_type(KeysType::AGG_KEYS);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(1024);
        pb.set_compress_kind(COMPRESS_NONE);
        pb.set_next_column_unique_id(2);
        ColumnPB* ck = pb.add_column();
        ck->set_unique_id(0);
        ck->set_name("k");
        ck->set_type("INT");
        ck->set_is_key(true);
        ck->set_length(4);
        ck->set_index_length(4);
        ck->set_is_nullable(false);
        ColumnPB* cv = pb.add_column();
        cv->set_unique_id(1);
        cv->set_name("v");
        cv->set_type("BIGINT");
        cv->set_is_key(false);
        cv->set_length(8);
        cv->set_index_length(8);
        cv->set_is_nullable(false);
        cv->set_aggregation("NONE");
        auto bad_agg_schema = std::make_shared<TabletSchema>();
        bad_agg_schema->init_from_pb(pb);

        std::vector<TColumn> tcols(2);
        tcols[0].column_type.type = TPrimitiveType::INT;
        tcols[0].__set_column_name("k");
        tcols[0].__set_is_key(true);
        tcols[1].column_type.type = TPrimitiveType::BIGINT;
        tcols[1].__set_column_name("v");
        tcols[1].__set_is_key(false);
        TTabletSchema ts;
        ts.__set_short_key_column_count(1);
        ts.__set_schema_hash(7777);
        ts.__set_keys_type(TKeysType::AGG_KEYS);
        ts.__set_storage_type(TStorageType::COLUMN);
        ts.__set_columns(tcols);
        TabletMetaSharedPtr meta(new TabletMeta(9, 9, 9, 9, 9, 9, ts, 1, {{0, 0}, {1, 1}},
                                                UniqueId(9, 9), TTabletType::TABLET_TYPE_DISK,
                                                TCompressionType::LZ4F));
        TabletSharedPtr agg_tablet(new Tablet(*_engine, meta, nullptr));
        static_cast<void>(agg_tablet->init());

        auto rs = write_rowset(bad_agg_schema, {{{1, 10}}}, /*version=*/2);
        auto params = make_params(agg_tablet, bad_agg_schema, {rs}, ReaderType::READER_QUERY);
        BlockReader reader;
        reader.set_batch_size(10);
        Status st = reader.init(params);
        EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
        EXPECT_NE(st.to_string().find("Failed to init reader when init agg state"),
                  std::string::npos)
                << st;
    }

    {
        auto schema = make_schema(KeysType::DUP_KEYS);
        auto tablet = create_tablet(*schema);
        auto read_schema = std::make_shared<ReadSchema>(schema->columns());

        MockRuntimeState mock_state;
        auto target_expr = TRuntimeFilterDescBuilder::get_default_expr();
        target_expr.nodes[0].__set_type(create_type_desc(PrimitiveType::TYPE_INT));
        TTopnFilterDesc desc;
        desc.__set_source_node_id(10);
        desc.__set_is_asc(true);
        desc.__set_null_first(false);
        desc.__set_target_node_id_to_target_expr({{20, target_expr}});
        mock_state.get_query_ctx()->init_runtime_predicates({desc});
        auto& rt_pred = mock_state.get_query_ctx()->get_runtime_predicate(10);
        rt_pred.set_detected_source();
        ASSERT_TRUE(rt_pred.init_target(20, {}, -1).ok());

        TabletReader::ReaderParams params;
        params.tablet = tablet;
        params.tablet_schema = schema;
        params.read_schema = read_schema;
        params.runtime_state = &mock_state;
        TabletReadSource src;
        src.rs_splits.emplace_back(std::make_shared<StubRowsetReader>(
                read_schema, Status::OK(), Status::EndOfFile("done"),
                std::vector<std::vector<Row>> {{{42, 420}}}));
        params.set_read_source(std::move(src));

        RowsetReaderContext ctx;
        ctx.runtime_state = &mock_state;
        ctx.read_orderby_key_limit = 1;
        std::vector<uint32_t> order_cols {0};
        ctx.read_orderby_key_columns = &order_cols;
        ctx.topn_filter_source_node_ids = {10};
        auto vlit = std::make_shared<VLiteral>(std::make_shared<DataTypeInt64>(),
                                               Field::create_field<TYPE_BIGINT>(0));
        ctx.virtual_column_exprs.emplace(1, std::make_shared<VExprContext>(std::move(vlit)));

        OlapReaderStatistics stats;
        uint64_t merged_rows = 0;
        BlockIteratorBuilder builder(params, *tablet, read_schema, &ctx, &stats, &merged_rows,
                                     BlockBatchLimit(100));
        std::unique_ptr<BlockIterator> topn_iter;
        ASSERT_TRUE(builder.build(BlockIteratorBuilder::Mode::TOPN, &topn_iter).ok());
        Block block = read_schema->create_read_block();
        bool eof = false;
        ASSERT_TRUE(topn_iter->next_block(&block, &eof).ok());
        EXPECT_EQ(rows_of(block), (std::vector<Row> {{42, 420}}));
        EXPECT_GT(stats.block_fetch_ns, 0);
    }
}

} // namespace doris::block_iterator_builder_test
