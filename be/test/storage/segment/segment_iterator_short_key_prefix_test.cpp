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
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "exprs/function/like.h"
#include "exprs/function_context.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/runtime_state.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/olap_scan_common.h"
#include "storage/predicate/like_column_predicate.h"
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
    Status build_segment() {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_sort_type(SortType::LEXICAL);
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
            const auto& id_col = assert_cast<const ColumnInt32&>(*block.get_by_position(1).column);
            for (size_t i = 0; i < block.rows(); ++i) {
                ids.push_back(id_col.get_element(i));
            }
        }
        return Status::OK();
    }

    test::ScopedTempDirectory _dir {"SegmentIteratorShortKeyPrefixTest"};
    TabletSchemaSPtr _schema;
    std::shared_ptr<Segment> _segment;
    RuntimeState _state;
};

TEST_F(SegmentIteratorShortKeyPrefixTest, TypedPrefixRangeFiltersRowsAndRetainsFewerDataPages) {
    ASSERT_TRUE(build_segment().ok());

    OlapReaderStatistics full_stats;
    StorageReadOptions full_options(full_stats);
    std::vector<int32_t> all;
    ASSERT_TRUE(scan(full_options, all).ok());
    ASSERT_EQ(all.size(), 4096);

    // 1. Short prefix ("abc") prunes 3072 of 4096 rows and reduces accessed pages.
    {
        auto upper = next_lexicographic_prefix("abc");
        ASSERT_TRUE(upper.has_value());
        ColumnValueRange<TYPE_VARCHAR> range("k", false, 0, 0);
        ASSERT_TRUE(range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, "abc").ok());
        ASSERT_TRUE(range.add_range(SQLFilterOp::FILTER_LESS, *upper).ok());
        OlapScanKeys scan_keys;
        bool exact = true;
        bool eos = false;
        bool should_break = false;
        ASSERT_TRUE(scan_keys.extend_scan_key(range, 1024, &exact, &eos, &should_break).ok());
        EXPECT_TRUE(exact);
        EXPECT_FALSE(eos);
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        RowCursor lower_cursor;
        RowCursor upper_cursor;
        ASSERT_TRUE(
                lower_cursor.init_scan_key(_schema, {keys[0]->begin_scan_range.get_field(0)}).ok());
        ASSERT_TRUE(
                upper_cursor.init_scan_key(_schema, {keys[0]->end_scan_range.get_field(0)}).ok());

        OlapReaderStatistics prefix_stats;
        StorageReadOptions prefix_options(prefix_stats);
        prefix_options.key_ranges = {
                {&lower_cursor, keys[0]->begin_include, &upper_cursor, keys[0]->end_include}};
        std::vector<int32_t> candidates;
        ASSERT_TRUE(scan(prefix_options, candidates).ok());
        ASSERT_EQ(candidates.size(), 1024);
        for (size_t i = 0; i < candidates.size(); ++i) {
            ASSERT_EQ(candidates[i], static_cast<int32_t>(i + 1024));
        }
        EXPECT_EQ(full_stats.rows_key_range_filtered, 0);
        EXPECT_EQ(prefix_stats.rows_key_range_filtered, 3072);

        OlapReaderStatistics metadata_stats;
        StorageReadOptions metadata_options(metadata_stats);
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(_segment->get_column_reader_for_pruning(_schema->column(0), metadata_options,
                                                            &reader)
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
        EXPECT_LT(prefix_stats.total_pages_num, full_stats.total_pages_num);
        std::cout << "ShortKey prefix: rows_filtered=" << prefix_stats.rows_key_range_filtered
                  << ", key_data_pages=" << retained << '/' << index->num_data_pages()
                  << ", accessed_pages=" << prefix_stats.total_pages_num << '/'
                  << full_stats.total_pages_num
                  << ", compressed_bytes=" << prefix_stats.compressed_bytes_read << '/'
                  << full_stats.compressed_bytes_read << std::endl;
    }

    // 2. Long prefix (>15 bytes, e.g. 15-byte "abc10001024tail" vs 16-byte "abc10001024other")
    // continues pruning without falling back to a full scan.
    {
        const std::string long_prefix = "abc10001024tail";    // 15 bytes
        const std::string longer_prefix = "abc10001025other"; // 16 bytes
        for (const auto& [pfx, expected_id] : std::vector<std::pair<std::string, int32_t>> {
                     {long_prefix, 1024}, {longer_prefix, 1025}}) {
            auto upper = next_lexicographic_prefix(pfx);
            ASSERT_TRUE(upper.has_value());
            RowCursor lo;
            RowCursor hi;
            ASSERT_TRUE(lo.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(pfx)}).ok());
            ASSERT_TRUE(
                    hi.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(*upper)}).ok());
            OlapReaderStatistics stats;
            StorageReadOptions opts(stats);
            opts.key_ranges = {{&lo, true, &hi, false}};
            std::vector<int32_t> rows;
            ASSERT_TRUE(scan(opts, rows).ok());
            EXPECT_EQ(rows, (std::vector<int32_t> {expected_id}));
            EXPECT_EQ(stats.rows_key_range_filtered, 4095);
        }
    }
}

TEST_F(SegmentIteratorShortKeyPrefixTest, LongPrefixSeekCrossesSharedTruncatedShortKeyBlocks) {
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_sort_type(SortType::LEXICAL);
    pb.set_num_short_key_columns(1);
    pb.set_num_rows_per_row_block(128);
    pb.set_next_column_unique_id(2);
    auto* key = pb.add_column();
    key->set_unique_id(0);
    key->set_name("k");
    key->set_type("VARCHAR");
    key->set_is_key(true);
    key->set_is_nullable(false);
    key->set_length(256);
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
    auto path = (_dir.path() / "long_prefix_blocks.dat").string();
    io::FileWriterPtr file;
    ASSERT_TRUE(fs->create_file(path, &file).ok());
    VerticalSegmentWriterOptions options;
    options.num_rows_per_block = 128;
    TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options, nullptr);
    ASSERT_TRUE(writer.init().ok());

    // 1024 rows across 8 short-key blocks (128 rows/block):
    //   blocks 0..5 share identical 36-byte truncated short-key index bytes (40*'a'),
    //   and target rows [200, 450) span block 1 -> block 2 -> block 3 boundaries (255/256, 383/384).
    //   blocks 6..7 use 40*'z' so short-key seek prunes both before and after matching blocks.
    RowCursor row;
    ASSERT_TRUE(row.init_scan_key(_schema, {Field(PrimitiveType::TYPE_NULL),
                                            Field(PrimitiveType::TYPE_NULL)})
                        .ok());
    const std::string shared_a(40, 'a');
    const std::string shared_z(40, 'z');
    for (int rid = 0; rid < 1024; ++rid) {
        std::string k;
        auto suffix = std::to_string(10000 + rid);
        if (rid < 200) {
            k = shared_a + "0000" + suffix;
        } else if (rid < 450) {
            k = shared_a + "1111" + suffix;
        } else if (rid < 700) {
            k = shared_a + "2222" + suffix;
        } else {
            k = shared_z + "9999" + suffix;
        }
        row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>(k);
        row.mutable_field(1) = Field::create_field<TYPE_INT>(rid);
        ASSERT_TRUE(writer.append_row(row).ok());
    }
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
    ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
    ASSERT_TRUE(file->close());

    UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
    ASSERT_TRUE(Segment::open(fs, path, 101, 0, ids.next_id(), _schema, io::FileReaderOptions {},
                              &_segment)
                        .ok());

    // 44-byte prefix (> 36-byte short-key index truncation) whose matches cross 2 block boundaries.
    const std::string pfx = shared_a + "1111";
    auto upper = next_lexicographic_prefix(pfx);
    ASSERT_TRUE(upper.has_value());
    RowCursor lo;
    RowCursor hi;
    ASSERT_TRUE(lo.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(pfx)}).ok());
    ASSERT_TRUE(hi.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(*upper)}).ok());
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    opts.key_ranges = {{&lo, true, &hi, false}};
    std::vector<int32_t> rows;
    ASSERT_TRUE(scan(opts, rows).ok());
    ASSERT_EQ(rows.size(), 250);
    for (size_t i = 0; i < rows.size(); ++i) {
        ASSERT_EQ(rows[i], static_cast<int32_t>(200 + i));
    }
    EXPECT_EQ(stats.rows_key_range_filtered, 1024 - 250);

    // Exact boundary rows on both sides of the block 1 -> block 2 split (255 vs 256).
    for (int expected_id : {255, 256, 383, 384}) {
        const std::string exact_pfx = pfx + std::to_string(10000 + expected_id);
        auto exact_upper = next_lexicographic_prefix(exact_pfx);
        ASSERT_TRUE(exact_upper.has_value());
        RowCursor b_lo;
        RowCursor b_hi;
        ASSERT_TRUE(
                b_lo.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(exact_pfx)}).ok());
        ASSERT_TRUE(b_hi.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(*exact_upper)})
                            .ok());
        OlapReaderStatistics b_stats;
        StorageReadOptions b_opts(b_stats);
        b_opts.key_ranges = {{&b_lo, true, &b_hi, false}};
        std::vector<int32_t> b_rows;
        ASSERT_TRUE(scan(b_opts, b_rows).ok());
        EXPECT_EQ(b_rows, (std::vector<int32_t> {expected_id}));
        EXPECT_EQ(b_stats.rows_key_range_filtered, 1023);
    }
}

TEST_F(SegmentIteratorShortKeyPrefixTest, CharKeyPrefixSeeksCoverPaddingTruncationAndBlocks) {
    // 1. CHAR(4) short-key seeks: prefix < 4, == 4, > 4 (truncated by RowCursor), trailing space.
    {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_sort_type(SortType::LEXICAL);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(128);
        pb.set_next_column_unique_id(2);
        auto* key = pb.add_column();
        key->set_unique_id(0);
        key->set_name("k");
        key->set_type("CHAR");
        key->set_is_key(true);
        key->set_is_nullable(false);
        key->set_length(4);
        key->set_index_length(4);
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
        auto path = (_dir.path() / "char4.dat").string();
        io::FileWriterPtr file;
        ASSERT_TRUE(fs->create_file(path, &file).ok());
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 128;
        TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options,
                                         nullptr);
        ASSERT_TRUE(writer.init().ok());

        const std::vector<std::string> vals {"abb", "abc", "abc ", "abc1", "abcd", "abd"};
        RowCursor row;
        ASSERT_TRUE(row.init_scan_key(_schema, {Field(PrimitiveType::TYPE_NULL),
                                                Field(PrimitiveType::TYPE_NULL)})
                            .ok());
        for (int rid = 0; rid < static_cast<int>(vals.size()); ++rid) {
            row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>(vals[rid]);
            row.mutable_field(1) = Field::create_field<TYPE_INT>(rid);
            ASSERT_TRUE(writer.append_row(row).ok());
        }
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
        ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
        ASSERT_TRUE(file->close());

        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        ASSERT_TRUE(Segment::open(fs, path, 102, 0, ids.next_id(), _schema,
                                  io::FileReaderOptions {}, &_segment)
                            .ok());

        auto seek_prefix = [&](const std::string& pfx, const std::vector<int32_t>& expected) {
            auto upper = next_lexicographic_prefix(pfx);
            ASSERT_TRUE(upper.has_value());
            RowCursor lo;
            RowCursor hi;
            ASSERT_TRUE(lo.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(pfx)}).ok());
            ASSERT_TRUE(
                    hi.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(*upper)}).ok());
            OlapReaderStatistics stats;
            StorageReadOptions opts(stats);
            opts.key_ranges = {{&lo, true, &hi, false}};
            std::vector<int32_t> rows;
            ASSERT_TRUE(scan(opts, rows).ok());
            EXPECT_EQ(rows, expected) << "prefix=" << pfx;
            EXPECT_EQ(stats.rows_key_range_filtered,
                      static_cast<int64_t>(vals.size() - expected.size()));
        };

        seek_prefix("abc", {1, 2, 3, 4});
        seek_prefix("abc ", {2});
        seek_prefix("abcd", {4});
        seek_prefix("abcd1", {});
        // Over-length prefix with 0xff carry (`abcd\xff` -> upper `abce`) yields safe superset.
        seek_prefix(std::string("abcd\xff", 5), {});
    }

    // 2. CHAR(64) with index_length=36 crossing multiple shared truncated short-key blocks.
    {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_sort_type(SortType::LEXICAL);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(128);
        pb.set_next_column_unique_id(2);
        auto* key = pb.add_column();
        key->set_unique_id(0);
        key->set_name("k");
        key->set_type("CHAR");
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
        auto path = (_dir.path() / "char64_blocks.dat").string();
        io::FileWriterPtr file;
        ASSERT_TRUE(fs->create_file(path, &file).ok());
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 128;
        TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options,
                                         nullptr);
        ASSERT_TRUE(writer.init().ok());

        RowCursor row;
        ASSERT_TRUE(row.init_scan_key(_schema, {Field(PrimitiveType::TYPE_NULL),
                                                Field(PrimitiveType::TYPE_NULL)})
                            .ok());
        const std::string shared_a(40, 'a');
        const std::string shared_z(40, 'z');
        for (int rid = 0; rid < 1024; ++rid) {
            std::string k;
            auto suffix = std::to_string(10000 + rid);
            if (rid < 200) {
                k = shared_a + "0000" + suffix;
            } else if (rid < 450) {
                k = shared_a + "1111" + suffix;
            } else if (rid < 700) {
                k = shared_a + "2222" + suffix;
            } else {
                k = shared_z + "9999" + suffix;
            }
            row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>(k);
            row.mutable_field(1) = Field::create_field<TYPE_INT>(rid);
            ASSERT_TRUE(writer.append_row(row).ok());
        }
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
        ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
        ASSERT_TRUE(file->close());

        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        ASSERT_TRUE(Segment::open(fs, path, 103, 0, ids.next_id(), _schema,
                                  io::FileReaderOptions {}, &_segment)
                            .ok());

        const std::string pfx = shared_a + "1111";
        auto upper = next_lexicographic_prefix(pfx);
        ASSERT_TRUE(upper.has_value());
        RowCursor lo;
        RowCursor hi;
        ASSERT_TRUE(lo.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(pfx)}).ok());
        ASSERT_TRUE(hi.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>(*upper)}).ok());
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.key_ranges = {{&lo, true, &hi, false}};
        std::vector<int32_t> rows;
        ASSERT_TRUE(scan(opts, rows).ok());
        ASSERT_EQ(rows.size(), 250);
        for (size_t i = 0; i < rows.size(); ++i) {
            ASSERT_EQ(rows[i], static_cast<int32_t>(200 + i));
        }
        EXPECT_EQ(stats.rows_key_range_filtered, 1024 - 250);
    }
}

TEST_F(SegmentIteratorShortKeyPrefixTest, LegacyZOrderSegmentPreservesExactPrefixResult) {
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_sort_type(SortType::ZORDER);
    pb.set_sort_col_num(1);
    pb.set_num_short_key_columns(1);
    pb.set_num_rows_per_row_block(128);
    pb.set_next_column_unique_id(2);
    auto* key = pb.add_column();
    key->set_unique_id(0);
    key->set_name("k");
    key->set_type("VARCHAR");
    key->set_is_key(true);
    key->set_is_nullable(false);
    key->set_length(32);
    key->set_index_length(32);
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
    auto path = (_dir.path() / "zorder_prefix.dat").string();
    io::FileWriterPtr file;
    ASSERT_TRUE(fs->create_file(path, &file).ok());
    VerticalSegmentWriterOptions options;
    options.num_rows_per_block = 128;
    TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options, nullptr);
    ASSERT_TRUE(writer.init().ok());
    RowCursor row;
    ASSERT_TRUE(row.init_scan_key(_schema, {Field(PrimitiveType::TYPE_NULL),
                                            Field(PrimitiveType::TYPE_NULL)})
                        .ok());
    row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>("abc1");
    row.mutable_field(1) = Field::create_field<TYPE_INT>(1);
    ASSERT_TRUE(writer.append_row(row).ok());
    row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>("zzz1");
    row.mutable_field(1) = Field::create_field<TYPE_INT>(2);
    ASSERT_TRUE(writer.append_row(row).ok());
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
    ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
    ASSERT_TRUE(file->close().ok());

    UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
    ASSERT_TRUE(Segment::open(fs, path, 104, 0, ids.next_id(), _schema, io::FileReaderOptions {},
                              &_segment)
                        .ok());

    RowCursor lo;
    RowCursor hi;
    ASSERT_TRUE(lo.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>("abc")}).ok());
    ASSERT_TRUE(hi.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>("abd")}).ok());

    // ZORDER skips _get_row_ranges_by_keys(), so key_ranges alone would expose nonmatching 'zzz1'.
    {
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.key_ranges = {{&lo, true, &hi, false}};
        std::vector<int32_t> rows;
        ASSERT_TRUE(scan(opts, rows).ok());
        EXPECT_EQ(stats.rows_key_range_filtered, 0);
        EXPECT_EQ(rows, (std::vector<int32_t> {1, 2}));
    }

    // Keeping the original LIKE predicate (as OlapScanLocalState does for ZORDER) preserves
    // exact results and excludes 'zzz1'.
    {
        auto fn_ctx = FunctionContext::create_context(
                &_state, std::make_shared<DataTypeUInt8>(),
                {std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>()});
        auto like_state = std::make_shared<LikeState>();
        like_state->is_like_pattern = true;
        const std::string pat = "abc%";
        ASSERT_TRUE(
                FunctionLike::construct_like_const_state(fn_ctx.get(), StringRef(pat), like_state)
                        .ok());
        fn_ctx->set_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL, like_state);
        auto pred = LikeColumnPredicate::create_shared(false, 0, "k", fn_ctx.get(), StringRef(pat));

        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.key_ranges = {{&lo, true, &hi, false}};
        opts.column_predicates.push_back(pred);
        std::vector<int32_t> rows;
        ASSERT_TRUE(scan(opts, rows).ok());
        EXPECT_EQ(stats.rows_key_range_filtered, 0);
        EXPECT_EQ(rows, (std::vector<int32_t> {1}));
    }
}

} // namespace doris::segment_v2
