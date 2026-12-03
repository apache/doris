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

// of SegmentIterator::_can_opt_limit_reads() and its dependent state. Mirrors
// the convention in segment_iterator_apply_index_expr_test.cpp.
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "gtest/gtest.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "storage/iterator/vgeneric_iterators.h"
#include "storage/olap_common.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/comparison_predicate.h"
#include "storage/predicate/null_predicate.h"
#include "storage/row_cursor.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/tablet/tablet_schema_helper.h"
#include "testutil/mock/mock_runtime_state.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "storage/segment/segment_iterator.h"
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

namespace doris::segment_v2 {

static MutableColumnPtr make_int_column(size_t rows) {
    auto column = ColumnVector<TYPE_INT>::create();
    column->reserve(rows);
    for (size_t i = 0; i < rows; ++i) {
        column->insert_value(1);
    }
    return column;
}

static MutableColumnPtr make_int_sequence_column(size_t rows) {
    auto column = ColumnVector<TYPE_INT>::create();
    column->reserve(rows);
    for (size_t i = 0; i < rows; ++i) {
        column->insert_value(cast_set<int32_t>(i));
    }
    return column;
}

class SegmentIteratorLimitOptTest : public ::testing::Test {
protected:
    void SetUp() override {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        auto* col = schema_pb.add_column();
        col->set_unique_id(0);
        col->set_name("k1");
        col->set_type("INT");
        col->set_is_key(true);
        col->set_is_nullable(true);

        _tablet_schema = std::make_shared<TabletSchema>();
        _tablet_schema->init_from_pb(schema_pb);
        // Read schema covers all tablet columns in order, so ordinal == tablet cid.
        _read_schema = std::make_shared<ReadSchema>(_tablet_schema->columns());
    }

    // Build a SegmentIterator with minimal opts for _can_opt_limit_reads() testing.
    // The segment pointer is null — only _opts and internal maps are accessed.
    std::unique_ptr<SegmentIterator> make_iter() {
        StorageReadOptions opts(_stats);
        auto iter = std::make_unique<SegmentIterator>(nullptr, _read_schema, opts);
        // delete_condition_predicates is default-constructed (empty)
        return iter;
    }

    std::shared_ptr<TabletSchema> _tablet_schema;
    ReadSchemaSPtr _read_schema;
    OlapReaderStatistics _stats;
};

// No limit at all → optimization disabled.
TEST_F(SegmentIteratorLimitOptTest, no_limit_returns_false) {
    auto iter = make_iter();
    iter->_opts.read_limit = 0;
    EXPECT_FALSE(iter->_can_opt_limit_reads());
}

// topn_limit > 0, no predicates, no delete conditions → should return true.
// All columns pass the index check vacuously because
// _column_predicate_index_exec_status is empty and default_return=true.
TEST_F(SegmentIteratorLimitOptTest, topn_limit_no_predicates) {
    auto iter = make_iter();
    iter->_opts.read_limit = 100;
    EXPECT_TRUE(iter->_can_opt_limit_reads());
}

// If SegmentIterator still needs to evaluate a pushed conjunct, raw reads cannot
// be capped by LIMIT. The limit must be applied after filtering selected rows.
TEST_F(SegmentIteratorLimitOptTest, pushed_conjunct_requires_post_filter_limit) {
    auto iter = make_iter();
    iter->_opts.read_limit = 100;
    iter->_is_need_expr_eval = true;
    EXPECT_FALSE(iter->_can_opt_limit_reads());

    iter = make_iter();
    iter->_opts.read_limit = 100;
    iter->_is_need_vec_eval = true;
    EXPECT_FALSE(iter->_can_opt_limit_reads());

    iter = make_iter();
    iter->_opts.read_limit = 100;
    iter->_is_need_short_eval = true;
    EXPECT_FALSE(iter->_can_opt_limit_reads());
}

TEST_F(SegmentIteratorLimitOptTest, read_limit_shrinks_materialized_columns) {
    auto iter = make_iter();
    iter->_opts.read_limit = 20;
    iter->_rows_returned = 0;

    Block block;
    block.insert({make_int_column(0), std::make_shared<DataTypeInt32>(), "not_materialized"});
    block.insert({make_int_column(100), std::make_shared<DataTypeInt32>(), "delete_sign"});
    uint16_t selected_size = 100;

    ASSERT_TRUE(iter->_apply_read_limit_to_selected_rows(&block, selected_size).ok());
    EXPECT_EQ(20, selected_size);
    EXPECT_EQ(0, block.get_by_position(0).column->size());
    EXPECT_EQ(20, block.get_by_position(1).column->size());
}

TEST_F(SegmentIteratorLimitOptTest, reverse_read_limit_keeps_suffix_rows) {
    auto iter = make_iter();
    iter->_opts.read_limit = 20;
    iter->_opts.read_orderby_key_reverse = true;
    iter->_rows_returned = 0;
    iter->_sel_rowid_idx.resize(100);
    for (uint16_t i = 0; i < 100; ++i) {
        iter->_sel_rowid_idx[i] = i;
    }

    Block block;
    block.insert({make_int_sequence_column(100), std::make_shared<DataTypeInt32>(), "k1"});
    uint16_t selected_size = 100;

    ASSERT_TRUE(iter->_apply_read_limit_to_selected_rows(&block, selected_size).ok());
    EXPECT_EQ(20, selected_size);
    EXPECT_EQ(20, block.get_by_position(0).column->size());
    EXPECT_EQ(80, assert_cast<const ColumnVector<TYPE_INT>*>(block.get_by_position(0).column.get())
                          ->get_data()[0]);
    EXPECT_EQ(99, assert_cast<const ColumnVector<TYPE_INT>*>(block.get_by_position(0).column.get())
                          ->get_data()[19]);
    EXPECT_EQ(80, iter->_sel_rowid_idx[0]);
    EXPECT_EQ(99, iter->_sel_rowid_idx[19]);
}

// Has delete condition predicates → should return false even with limit set.
TEST_F(SegmentIteratorLimitOptTest, delete_predicates_returns_false) {
    auto iter = make_iter();
    iter->_opts.read_limit = 100;

    // Add a column predicate to delete_condition_predicates so
    // num_of_column_predicate() > 0.
    auto null_pred = NullPredicate::create_shared(0, "k1", true, PrimitiveType::TYPE_INT);
    auto single = SingleColumnBlockPredicate::create_unique(null_pred);
    iter->_opts.delete_condition_predicates->add_column_predicate(std::move(single));

    EXPECT_FALSE(iter->_can_opt_limit_reads());
}

// Column has a predicate that did NOT pass inverted index → should return false.
TEST_F(SegmentIteratorLimitOptTest, column_predicate_not_passed_index) {
    auto iter = make_iter();
    iter->_opts.read_limit = 100;

    auto pred = NullPredicate::create_shared(0, "k1", true, PrimitiveType::TYPE_INT);
    iter->_column_predicate_index_exec_status[0][pred] = false;

    EXPECT_FALSE(iter->_can_opt_limit_reads());
}

// Column has a predicate that passed inverted index → should return true.
TEST_F(SegmentIteratorLimitOptTest, column_predicate_passed_index) {
    auto iter = make_iter();
    iter->_opts.read_limit = 100;

    auto pred = NullPredicate::create_shared(0, "k1", true, PrimitiveType::TYPE_INT);
    iter->_column_predicate_index_exec_status[0][pred] = true;

    EXPECT_TRUE(iter->_can_opt_limit_reads());
}

namespace {
constexpr auto kReadLimitEofDir = "./ut_dir/segment_iter_read_limit_eof";

TabletSchemaSPtr make_two_col_schema() {
    auto schema = std::make_shared<TabletSchema>();
    schema->append_column(*create_int_key(0, false));
    schema->append_column(
            *create_int_value(1, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, true));
    schema->set_storage_page_size(4096);
    return schema;
}

void write_int_segment(const TabletSchemaSPtr& schema, uint32_t seg_id, int32_t start_key,
                       int32_t num_rows, std::shared_ptr<Segment>* out_seg) {
    const auto path = std::string(kReadLimitEofDir) + "/seg_" + std::to_string(seg_id) + ".dat";
    auto fs = io::global_local_filesystem();
    io::FileWriterPtr file;
    ASSERT_TRUE(fs->create_file(path, &file).ok());
    VerticalSegmentWriterOptions writer_opts;
    writer_opts.num_rows_per_block = 64;
    TestVerticalSegmentWriter writer(file.get(), seg_id, schema, nullptr, nullptr, writer_opts,
                                     nullptr);
    ASSERT_TRUE(writer.init().ok());
    RowCursor row;
    ASSERT_TRUE(row.init_scan_key(schema, {Field::create_field<TYPE_INT>(0),
                                           Field::create_field<TYPE_INT>(0)})
                        .ok());
    for (int32_t i = 0; i < num_rows; ++i) {
        const int32_t k = start_key + i;
        row.mutable_field(0) = Field::create_field<TYPE_INT>(k);
        row.mutable_field(1) = Field::create_field<TYPE_INT>(k * 10);
        ASSERT_TRUE(writer.append_row(row).ok());
    }
    uint64_t index_size = 0;
    uint64_t file_size = 0;
    ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
    ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
    ASSERT_TRUE(file->close().ok());
    ASSERT_TRUE(Segment::open(fs, path, 200, seg_id, RowsetId {.version = 1}, schema,
                              io::FileReaderOptions {}, out_seg)
                        .ok());
}
} // namespace

TEST_F(SegmentIteratorLimitOptTest, read_limit_eof_preserves_block_columns) {
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->delete_directory(kReadLimitEofDir).ok());
    ASSERT_TRUE(fs->create_directory(kReadLimitEofDir).ok());

    auto schema = make_two_col_schema();
    auto read_schema = std::make_shared<ReadSchema>(schema->columns());
    std::shared_ptr<Segment> seg;
    ASSERT_NO_FATAL_FAILURE(write_int_segment(schema, 0, 0, 20, &seg));

    MockRuntimeState state;
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    opts.runtime_state = &state;
    opts.block_row_max = 3;
    opts.read_limit = 5;

    std::unique_ptr<RowwiseIterator> iter;
    ASSERT_TRUE(seg->new_iterator(read_schema, opts, &iter).ok());

    Block block = read_schema->create_read_block();
    ASSERT_TRUE(iter->next_batch(&block).ok());
    EXPECT_EQ(3, block.rows());

    block.clear_column_data();
    ASSERT_TRUE(iter->next_batch(&block).ok());
    EXPECT_EQ(2, block.rows());

    // Polling again after reaching read_limit must return END_OF_FILE without nulling columns.
    block.clear_column_data();
    Status st = iter->next_batch(&block);
    EXPECT_TRUE(st.is<ErrorCode::END_OF_FILE>()) << st;
    ASSERT_NE(nullptr, block.get_by_position(0).column.get());
    ASSERT_NE(nullptr, block.get_by_position(1).column.get());
    EXPECT_EQ(0, block.get_by_position(0).column->size());
    EXPECT_EQ(0, block.get_by_position(1).column->size());

    // Subsequent EOF polls on the same Block remain safe.
    st = iter->next_batch(&block);
    EXPECT_TRUE(st.is<ErrorCode::END_OF_FILE>()) << st;
    ASSERT_NE(nullptr, block.get_by_position(0).column.get());
    ASSERT_NE(nullptr, block.get_by_position(1).column.get());

    iter.reset();
    seg.reset();
    EXPECT_TRUE(fs->delete_directory(kReadLimitEofDir).ok());
}

TEST_F(SegmentIteratorLimitOptTest, union_iterator_reuses_block_after_read_limit_eof) {
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->delete_directory(kReadLimitEofDir).ok());
    ASSERT_TRUE(fs->create_directory(kReadLimitEofDir).ok());

    auto schema = make_two_col_schema();
    auto read_schema = std::make_shared<ReadSchema>(schema->columns());
    std::shared_ptr<Segment> seg0;
    std::shared_ptr<Segment> seg1;
    ASSERT_NO_FATAL_FAILURE(write_int_segment(schema, 0, 0, 20, &seg0));
    ASSERT_NO_FATAL_FAILURE(write_int_segment(schema, 1, 100, 20, &seg1));

    MockRuntimeState state;
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    opts.runtime_state = &state;
    opts.block_row_max = 4;
    opts.read_limit = 5;

    RowwiseIteratorUPtr iter0;
    RowwiseIteratorUPtr iter1;
    ASSERT_TRUE(seg0->new_iterator(read_schema, opts, &iter0).ok());
    ASSERT_TRUE(seg1->new_iterator(read_schema, opts, &iter1).ok());
    std::vector<RowwiseIteratorUPtr> seg_iters;
    seg_iters.push_back(std::move(iter0));
    seg_iters.push_back(std::move(iter1));
    auto union_iter = new_union_iterator(std::move(seg_iters), read_schema);
    ASSERT_TRUE(union_iter->init(opts).ok());

    Block block = read_schema->create_read_block();
    std::vector<int32_t> keys;
    while (true) {
        block.clear_column_data();
        Status st = union_iter->next_batch(&block);
        if (st.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        ASSERT_TRUE(st.ok()) << st;
        const auto& col0 = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
        keys.insert(keys.end(), col0.get_data().begin(), col0.get_data().end());
    }

    const std::vector<int32_t> expected = {0, 1, 2, 3, 4, 100, 101, 102, 103, 104};
    EXPECT_EQ(expected, keys);
    ASSERT_NE(nullptr, block.get_by_position(0).column.get());
    ASSERT_NE(nullptr, block.get_by_position(1).column.get());

    union_iter.reset();
    seg0.reset();
    seg1.reset();
    EXPECT_TRUE(fs->delete_directory(kReadLimitEofDir).ok());
}

TEST_F(SegmentIteratorLimitOptTest, read_limit_eof_with_pushed_predicate_preserves_columns) {
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->delete_directory(kReadLimitEofDir).ok());
    ASSERT_TRUE(fs->create_directory(kReadLimitEofDir).ok());

    auto schema = make_two_col_schema();
    auto read_schema = std::make_shared<ReadSchema>(schema->columns());
    std::shared_ptr<Segment> seg;
    ASSERT_NO_FATAL_FAILURE(write_int_segment(schema, 0, 0, 20, &seg));

    MockRuntimeState state;
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    opts.runtime_state = &state;
    opts.block_row_max = 4;
    opts.read_limit = 5;

    auto ge_pred = ComparisonPredicateBase<TYPE_INT, PredicateType::GE>::create_shared(
            0, schema->column(0).name(), Field::create_field<TYPE_INT>(2));
    opts.column_predicates = {ge_pred};
    auto block_pred = AndBlockColumnPredicate::create_shared();
    block_pred->add_column_predicate(SingleColumnBlockPredicate::create_unique(ge_pred));
    opts.col_id_to_predicates.emplace(0, std::move(block_pred));

    std::unique_ptr<RowwiseIterator> iter;
    ASSERT_TRUE(seg->new_iterator(read_schema, opts, &iter).ok());

    Block block = read_schema->create_read_block();
    std::vector<int32_t> keys;
    while (true) {
        block.clear_column_data();
        Status st = iter->next_batch(&block);
        if (st.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        ASSERT_TRUE(st.ok()) << st;
        const auto& col0 = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
        keys.insert(keys.end(), col0.get_data().begin(), col0.get_data().end());
    }

    const std::vector<int32_t> expected = {2, 3, 4, 5, 6};
    EXPECT_EQ(expected, keys);
    ASSERT_NE(nullptr, block.get_by_position(0).column.get());
    ASSERT_NE(nullptr, block.get_by_position(1).column.get());

    iter.reset();
    seg.reset();
    EXPECT_TRUE(fs->delete_directory(kReadLimitEofDir).ok());
}

} // namespace doris::segment_v2
