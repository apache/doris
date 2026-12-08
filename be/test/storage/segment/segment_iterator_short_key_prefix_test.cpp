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

#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "exprs/hybrid_set.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/runtime_state.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/olap_scan_common.h"
#include "storage/predicate/column_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/row_cursor.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/scoped_temp_dir.h"
#include "util/string_util.h"
#include "util/uid_util.h"

namespace doris::segment_v2 {

class SegmentIteratorShortKeyPrefixTest : public testing::Test {
protected:
    Status build_segment(SortType sort_type = SortType::LEXICAL) {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_sort_type(sort_type);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(128);
        pb.set_next_column_unique_id(2);
        auto* key = pb.add_column();
        key->set_unique_id(0);
        key->set_name("k");
        key->set_type("VARCHAR");
        key->set_is_key(true);
        key->set_is_nullable(false);
        key->set_length(64);
        key->set_index_length(36);
        auto* value = pb.add_column();
        value->set_unique_id(1);
        value->set_name("id");
        value->set_type("INT");
        value->set_is_key(false);
        value->set_is_nullable(false);
        value->set_length(4);
        value->set_aggregation("NONE");
        _schema = std::make_shared<TabletSchema>();
        _schema->init_from_pb(pb);
        _schema->set_storage_page_size(4096);

        auto fs = io::global_local_filesystem();
        auto path = (_dir.path() / "prefix.dat").string();
        io::FileWriterPtr file;
        RETURN_IF_ERROR(fs->create_file(path, &file));
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 128;
        TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options,
                                         nullptr);
        RETURN_IF_ERROR(writer.init());
        RowCursor row;
        RETURN_IF_ERROR(row.init_scan_key(
                _schema, {Field(PrimitiveType::TYPE_NULL), Field(PrimitiveType::TYPE_NULL)}));
        const std::vector<std::string> prefixes {"aaa", "abc", "abd", "zzz"};
        for (int rid = 0; rid < 4096; ++rid) {
            const auto& prefix = prefixes[rid / 1024];
            auto number = std::to_string(10000000 + rid);
            row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>(prefix + number +
                                                                     (rid % 2 ? "other" : "tail"));
            row.mutable_field(1) = Field::create_field<TYPE_INT>(rid);
            RETURN_IF_ERROR(writer.append_row(row));
        }
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        RETURN_IF_ERROR(writer.finalize_columns(&index_size));
        RETURN_IF_ERROR(writer.finalize_footer(&file_size));
        RETURN_IF_ERROR(file->close());
        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        return Segment::open(fs, path, 100, 0, ids.next_id(), _schema, io::FileReaderOptions {},
                             &_segment);
    }

    Status scan(StorageReadOptions& options, std::vector<int32_t>& ids) {
        options.runtime_state = &_state;
        options.use_page_cache = false;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        auto read_schema = std::make_shared<ReadSchema>(_schema->columns());
        std::unique_ptr<RowwiseIterator> iter;
        RETURN_IF_ERROR(_segment->new_iterator(read_schema, options, &iter));
        Block block = read_schema->create_read_block();
        while (true) {
            block.clear_column_data();
            auto st = iter->next_batch(&block);
            if (st.is<ErrorCode::END_OF_FILE>()) {
                break;
            }
            RETURN_IF_ERROR(st);
            const auto& id_column =
                    assert_cast<const ColumnInt32&>(*block.get_by_position(1).column);
            for (size_t i = 0; i < block.rows(); ++i) {
                ids.push_back(id_column.get_element(i));
            }
        }
        return Status::OK();
    }

    test::ScopedTempDirectory _dir {"SegmentIteratorShortKeyPrefixTest"};
    TabletSchemaSPtr _schema;
    std::shared_ptr<Segment> _segment;
    RuntimeState _state;
};

TEST_F(SegmentIteratorShortKeyPrefixTest, LegacyZOrderRequiresInPredicateWhenSeeksAreSkipped) {
    ASSERT_TRUE(build_segment(SortType::ZORDER).ok());
    ASSERT_EQ(_schema->sort_type(), SortType::ZORDER);
    // A single key's Z-order equals its lexical order. Persist and restore the schema marker
    // rather than relying on the FE ReadSchema, which does not carry the legacy sort type.
    TabletSchemaPB persisted;
    _schema->to_schema_pb(&persisted);
    auto restored = std::make_shared<TabletSchema>();
    restored->init_from_pb(persisted);
    ASSERT_EQ(restored->sort_type(), SortType::ZORDER);
    _schema = std::move(restored);
    UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
    ASSERT_TRUE(Segment::open(io::global_local_filesystem(), (_dir.path() / "prefix.dat").string(),
                              100, 0, ids.next_id(), _schema, io::FileReaderOptions {}, &_segment)
                        .ok());

    RowCursor key;
    ASSERT_TRUE(key.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>("abc10001024tail")})
                        .ok());
    OlapReaderStatistics without_in_stats;
    StorageReadOptions without_in(without_in_stats);
    without_in.key_ranges.emplace_back(&key, true, &key, true);
    std::vector<int32_t> all;
    ASSERT_TRUE(scan(without_in, all).ok());
    ASSERT_EQ(all.size(), 4096);
    EXPECT_EQ(without_in_stats.rows_key_range_filtered, 0);

    // IN('abc10001024tail','zzz10003072tail') exceeds budget 1 before the prefix
    // intersection. abc10001026tail also has the prefix but must not pass the IN predicate.
    auto set = build_set<TYPE_VARCHAR>();
    for (const std::string value : {"abc10001024tail", "zzz10003072tail"}) {
        const StringRef ref(value);
        set->insert(&ref);
    }
    auto in = create_in_list_predicate<PredicateType::IN_LIST>(
            0, "k", std::make_shared<DataTypeString>(64, TYPE_VARCHAR), set, false);
    OlapReaderStatistics with_in_stats;
    StorageReadOptions with_in(with_in_stats);
    with_in.key_ranges.emplace_back(&key, true, &key, true);
    with_in.column_predicates.push_back(in);
    auto predicates = AndBlockColumnPredicate::create_shared();
    predicates->add_column_predicate(SingleColumnBlockPredicate::create_unique(in));
    with_in.col_id_to_predicates.emplace(0, std::move(predicates));
    std::vector<int32_t> selected;
    ASSERT_TRUE(scan(with_in, selected).ok());
    EXPECT_EQ(selected, (std::vector<int32_t> {1024, 3072}));
    EXPECT_EQ(with_in_stats.rows_key_range_filtered, 0);
}

TEST_F(SegmentIteratorShortKeyPrefixTest, TypedPrefixRangeFiltersRowsAndRetainsFewerDataPages) {
    ASSERT_TRUE(build_segment().ok());
    OlapReaderStatistics full_stats;
    StorageReadOptions full_options(full_stats);
    std::vector<int32_t> all;
    ASSERT_TRUE(scan(full_options, all).ok());
    ASSERT_EQ(all.size(), 4096);
    for (size_t i = 0; i < all.size(); ++i) {
        ASSERT_EQ(all[i], i);
    }

    auto upper = next_lexicographic_prefix("abc");
    ASSERT_TRUE(upper.has_value());
    ColumnValueRange<TYPE_VARCHAR> range("k", false, 0, 0);
    ASSERT_TRUE(range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, "abc").ok());
    ASSERT_TRUE(range.add_range(SQLFilterOp::FILTER_LESS, *upper).ok());
    OlapScanKeys scan_keys;
    bool exact = true, eos = false, should_break = false;
    ASSERT_TRUE(scan_keys.extend_scan_key(range, 1024, &exact, &eos, &should_break).ok());
    EXPECT_TRUE(exact);
    EXPECT_FALSE(eos);
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    RowCursor lower_cursor, upper_cursor;
    ASSERT_TRUE(lower_cursor.init_scan_key(_schema, {keys[0]->begin_scan_range.get_field(0)}).ok());
    ASSERT_TRUE(upper_cursor.init_scan_key(_schema, {keys[0]->end_scan_range.get_field(0)}).ok());
    OlapReaderStatistics prefix_stats;
    StorageReadOptions prefix_options(prefix_stats);
    prefix_options.key_ranges.emplace_back(&lower_cursor, keys[0]->begin_include, &upper_cursor,
                                           keys[0]->end_include);
    std::vector<int32_t> candidates;
    ASSERT_TRUE(scan(prefix_options, candidates).ok());
    ASSERT_EQ(candidates.size(), 1024);
    for (size_t i = 0; i < candidates.size(); ++i) {
        ASSERT_EQ(candidates[i], i + 1024);
    }
    EXPECT_EQ(full_stats.rows_key_range_filtered, 0);
    EXPECT_EQ(prefix_stats.rows_key_range_filtered, 3072);

    // Count logical candidate data pages from independent ordinal metadata after both scans.
    // These metadata reads must not contaminate either scan's page/byte statistics.
    OlapReaderStatistics metadata_stats;
    StorageReadOptions metadata_options(metadata_stats);
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(
            _segment->get_column_reader_for_pruning(_schema->column(0), metadata_options, &reader)
                    .ok());
    OrdinalIndexReader* index = nullptr;
    ASSERT_TRUE(reader->get_ordinal_index_reader(index, &metadata_stats).ok());
    ASSERT_NE(index, nullptr);
    int retained = 0;
    for (int i = 0; i < index->num_data_pages(); ++i) {
        retained += index->get_first_ordinal(i) < 2048 && index->get_last_ordinal(i) >= 1024;
    }
    EXPECT_GT(retained, 0);
    EXPECT_LT(retained, index->num_data_pages());
    std::cout << "ShortKey prefix: rows_filtered=" << prefix_stats.rows_key_range_filtered
              << ", key_data_pages=" << retained << '/' << index->num_data_pages()
              << ", accessed_pages=" << prefix_stats.total_pages_num << '/'
              << full_stats.total_pages_num
              << ", compressed_bytes=" << prefix_stats.compressed_bytes_read << '/'
              << full_stats.compressed_bytes_read << std::endl;
}

} // namespace doris::segment_v2
