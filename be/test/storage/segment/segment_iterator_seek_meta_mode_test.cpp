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

#include <gen_cpp/Descriptors_constants.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/types.h"
#include "io/fs/file_reader_writer_fwd.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/row_cursor.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/common.h"
#include "storage/segment/parsed_page.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris::segment_v2 {
namespace segment_iterator_seek_meta_mode_test {

std::atomic<int64_t> g_next_id {950000};

TColumnAccessPath make_meta_access_path(const std::vector<std::string>& path) {
    TColumnAccessPath access_path;
    access_path.__set_version(g_Descriptors_constants.TCOLUMN_ACCESS_PATH_VERSION_TYPED);
    access_path.__set_type(TAccessPathType::META);
    TMetaAccessPath meta_access_path;
    meta_access_path.__set_path(path);
    access_path.__set_meta_access_path(meta_access_path);
    return access_path;
}

TabletSchemaSPtr make_varchar_key_schema() {
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    pb.set_num_short_key_columns(1);
    pb.set_num_rows_per_row_block(16);
    pb.set_compress_kind(COMPRESS_NONE);
    pb.set_next_column_unique_id(3);

    ColumnPB* k1 = pb.add_column();
    k1->set_unique_id(1);
    k1->set_name("k1");
    k1->set_type("VARCHAR");
    k1->set_is_key(true);
    k1->set_is_nullable(true);
    k1->set_length(64);
    // 4-byte prefix index forces short-key binary search to read full column values
    // whenever distinct keys share the leading 4 bytes ("key_").
    k1->set_index_length(4);

    ColumnPB* v = pb.add_column();
    v->set_unique_id(2);
    v->set_name("v");
    v->set_type("INT");
    v->set_is_key(false);
    v->set_is_nullable(false);
    v->set_length(4);
    v->set_index_length(4);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(pb);
    return schema;
}

TabletSchemaSPtr make_int_key_schema(KeysType keys_type = DUP_KEYS) {
    TabletSchemaPB pb;
    pb.set_keys_type(keys_type);
    pb.set_num_short_key_columns(1);
    pb.set_num_rows_per_row_block(16);
    pb.set_compress_kind(COMPRESS_NONE);
    pb.set_next_column_unique_id(3);

    ColumnPB* k1 = pb.add_column();
    k1->set_unique_id(1);
    k1->set_name("k1");
    k1->set_type("INT");
    k1->set_is_key(true);
    k1->set_is_nullable(true);
    k1->set_length(4);
    k1->set_index_length(4);

    ColumnPB* v = pb.add_column();
    v->set_unique_id(2);
    v->set_name("v");
    v->set_type("INT");
    v->set_is_key(false);
    v->set_is_nullable(false);
    v->set_length(4);
    v->set_index_length(4);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(pb);
    return schema;
}

std::string pad4(int n) {
    std::string s = std::to_string(n);
    if (s.size() < 4) {
        s.insert(0, 4 - s.size(), '0');
    }
    return s;
}

std::vector<int32_t> make_iota_range(int32_t start, size_t count) {
    std::vector<int32_t> expected(count);
    for (size_t idx = 0; idx < count; ++idx) {
        expected[idx] = start + static_cast<int32_t>(idx);
    }
    return expected;
}

Status write_and_open_segment(const std::string& seg_path, const TabletSchemaSPtr& tablet_schema,
                              int64_t tablet_id, const RowsetId& rowset_id, int num_rows,
                              const std::function<Field(int)>& make_key_field,
                              SegmentSharedPtr* out_segment, bool enable_mow = false) {
    auto fs = io::global_local_filesystem();
    io::FileWriterPtr file;
    RETURN_IF_ERROR(fs->create_file(seg_path, &file));

    VerticalSegmentWriterOptions writer_opts;
    writer_opts.num_rows_per_block = 16;
    writer_opts.enable_unique_key_merge_on_write = enable_mow;
    TestVerticalSegmentWriter writer(file.get(), 0, tablet_schema, nullptr, nullptr, writer_opts,
                                     nullptr);
    RETURN_IF_ERROR(writer.init());

    RowCursor row;
    RETURN_IF_ERROR(row.init_scan_key(tablet_schema,
                                      {Field(), Field::create_field<TYPE_INT>(int32_t {0})}));
    for (int i = 0; i < num_rows; ++i) {
        row.mutable_field(0) = make_key_field(i);
        row.mutable_field(1) = Field::create_field<TYPE_INT>(static_cast<int32_t>(i));
        RETURN_IF_ERROR(writer.append_row(row));
    }
    uint64_t index_size = 0;
    uint64_t file_size = 0;
    RETURN_IF_ERROR(writer.finalize_columns(&index_size));
    RETURN_IF_ERROR(writer.finalize_footer(&file_size));
    RETURN_IF_ERROR(file->close());

    return Segment::open(fs, seg_path, tablet_id, 0, rowset_id, tablet_schema,
                         io::FileReaderOptions {}, out_segment);
}

Status collect_offset_only_string_scan(const SegmentSharedPtr& segment,
                                       const TabletSchemaSPtr& tablet_schema,
                                       const std::vector<TColumnAccessPath>& access_paths,
                                       const RowCursor& lower_key, const RowCursor& upper_key,
                                       size_t expected_str_len, std::vector<int32_t>* out_v,
                                       bool* all_lengths_match, bool* all_non_null,
                                       bool* chars_offset_consistent) {
    auto read_schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    MockRuntimeState runtime_state;
    runtime_state._query_options.__set_enable_prune_nested_column(true);
    OlapReaderStatistics stats;
    StorageReadOptions read_opts(stats);
    read_opts.runtime_state = &runtime_state;
    read_opts.io_ctx.reader_type = ReaderType::READER_QUERY;
    read_opts.block_row_max = 128;
    read_opts.all_access_paths[1] = access_paths;
    read_opts.key_ranges.emplace_back(&lower_key, true, &upper_key, true);

    std::unique_ptr<RowwiseIterator> iter;
    RETURN_IF_ERROR(segment->new_iterator(read_schema, read_opts, &iter));

    *all_lengths_match = true;
    *all_non_null = true;
    *chars_offset_consistent = true;
    Block block = read_schema->create_read_block();
    while (true) {
        block.clear_column_data();
        Status st = iter->next_batch(&block);
        if (st.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        RETURN_IF_ERROR(st);

        const auto& k1_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& k1_str = assert_cast<const ColumnString&>(k1_nullable.get_nested_column());
        const auto& v_col = assert_cast<const ColumnInt32&>(*block.get_by_position(1).column);
        for (size_t r = 0; r < block.rows(); ++r) {
            *all_non_null = *all_non_null && !k1_nullable.is_null_at(r);
            *all_lengths_match =
                    *all_lengths_match && (k1_str.get_data_at(r).size == expected_str_len);
            out_v->push_back(v_col.get_element(r));
        }
        *chars_offset_consistent = *chars_offset_consistent &&
                                   (k1_str.get_chars().size() == k1_str.get_offsets().back());
    }
    return Status::OK();
}

Status collect_null_only_int_scan(const SegmentSharedPtr& segment,
                                  const TabletSchemaSPtr& tablet_schema, const RowCursor& lower_key,
                                  const RowCursor& upper_key, std::vector<int32_t>* out_v,
                                  bool* all_non_null, bool* all_default_zero) {
    auto read_schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    MockRuntimeState runtime_state;
    runtime_state._query_options.__set_enable_prune_nested_column(true);
    OlapReaderStatistics stats;
    StorageReadOptions read_opts(stats);
    read_opts.runtime_state = &runtime_state;
    read_opts.io_ctx.reader_type = ReaderType::READER_QUERY;
    read_opts.block_row_max = 128;
    read_opts.all_access_paths[1] = {make_meta_access_path({"k1", ColumnIterator::ACCESS_NULL})};
    read_opts.key_ranges.emplace_back(&lower_key, true, &upper_key, true);

    std::unique_ptr<RowwiseIterator> iter;
    RETURN_IF_ERROR(segment->new_iterator(read_schema, read_opts, &iter));

    *all_non_null = true;
    *all_default_zero = true;
    Block block = read_schema->create_read_block();
    while (true) {
        block.clear_column_data();
        Status st = iter->next_batch(&block);
        if (st.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        RETURN_IF_ERROR(st);

        const auto& k1_nullable =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& k1_int = assert_cast<const ColumnInt32&>(k1_nullable.get_nested_column());
        const auto& v_col = assert_cast<const ColumnInt32&>(*block.get_by_position(1).column);
        for (size_t r = 0; r < block.rows(); ++r) {
            *all_non_null = *all_non_null && !k1_nullable.is_null_at(r);
            *all_default_zero = *all_default_zero && (k1_int.get_element(r) == 0);
            out_v->push_back(v_col.get_element(r));
        }
    }
    return Status::OK();
}

Status check_ordinals_dict_encoding(const SegmentSharedPtr& segment, const TabletColumn& column,
                                    const std::vector<ordinal_t>& ordinals, bool expected_is_dict,
                                    bool* all_matched) {
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    std::unique_ptr<ColumnIterator> iter;
    RETURN_IF_ERROR(segment->new_column_iterator(column, &iter, &opts));
    ColumnIteratorOptions iter_opts {
            .use_page_cache = false,
            .file_reader = segment->file_reader().get(),
            .stats = &stats,
            .io_ctx = opts.io_ctx,
    };
    RETURN_IF_ERROR(iter->init(iter_opts));
    auto* file_iter = dynamic_cast<FileColumnIterator*>(iter.get());
    if (file_iter == nullptr) {
        return Status::InternalError("Expected FileColumnIterator");
    }
    *all_matched = true;
    for (ordinal_t ord : ordinals) {
        RETURN_IF_ERROR(file_iter->seek_to_ordinal(ord));
        *all_matched = *all_matched &&
                       (file_iter->get_current_page()->is_dict_encoding == expected_is_dict);
    }
    return Status::OK();
}

} // namespace segment_iterator_seek_meta_mode_test

class SegmentIteratorSeekMetaModeTest : public testing::Test {
protected:
    void SetUp() override {
        const int64_t id = ++segment_iterator_seek_meta_mode_test::g_next_id;
        _test_dir = "./ut_dir/segment_iterator_seek_meta_mode_" + std::to_string(id);
        _tablet_id = id;
        _rowset_id.init(2, id, 0, 0);
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->delete_directory(_test_dir).ok());
        ASSERT_TRUE(fs->create_directory(_test_dir).ok());
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_test_dir).ok());
    }

    std::string _test_dir;
    int64_t _tablet_id = 0;
    RowsetId _rowset_id;
};

TEST_F(SegmentIteratorSeekMetaModeTest, OffsetOnlyPlainStringKeySeek) {
    using namespace segment_iterator_seek_meta_mode_test;
    auto tablet_schema = make_varchar_key_schema();
    // Cap the dictionary page at 16 bytes so it fills after the first two non-null keys and
    // forces all subsequent data pages (including every probed and scanned ordinal) to fall
    // back to plain data pages.
    tablet_schema->set_storage_dict_page_size(16);
    tablet_schema->set_storage_page_size(64);

    // 96 rows across 6 short-key blocks: 4 NULLs followed by 92 unique strings sharing
    // the 4-byte short-key prefix "key_".
    SegmentSharedPtr segment;
    ASSERT_TRUE(
            write_and_open_segment(
                    _test_dir + "/seg_offset_plain.dat", tablet_schema, _tablet_id, _rowset_id, 96,
                    [](int i) {
                        return i < 4 ? Field()
                                     : Field::create_field<TYPE_VARCHAR>(String("key_" + pad4(i)));
                    },
                    &segment)
                    .ok());

    bool probed_pages_are_plain = false;
    ASSERT_TRUE(check_ordinals_dict_encoding(segment, tablet_schema->column(0),
                                             {16, 17, 25, 48, 70, 95}, false,
                                             &probed_pages_are_plain)
                        .ok());
    ASSERT_TRUE(probed_pages_are_plain);

    RowCursor lower_key;
    RowCursor upper_key;
    ASSERT_TRUE(lower_key
                        .init_scan_key(tablet_schema,
                                       {Field::create_field<TYPE_VARCHAR>(String("key_0025"))})
                        .ok());
    ASSERT_TRUE(upper_key
                        .init_scan_key(tablet_schema,
                                       {Field::create_field<TYPE_VARCHAR>(String("key_0070"))})
                        .ok());

    std::vector<int32_t> got_v;
    bool all_lengths_match = false;
    bool all_non_null = false;
    bool chars_offset_consistent = false;
    ASSERT_TRUE(collect_offset_only_string_scan(
                        segment, tablet_schema,
                        {make_meta_access_path({"k1", ColumnIterator::ACCESS_OFFSET}),
                         make_meta_access_path({"k1", ColumnIterator::ACCESS_NULL})},
                        lower_key, upper_key, 8U, &got_v, &all_lengths_match, &all_non_null,
                        &chars_offset_consistent)
                        .ok());

    EXPECT_TRUE(all_non_null);
    EXPECT_TRUE(all_lengths_match);
    EXPECT_TRUE(chars_offset_consistent);
    EXPECT_EQ(got_v, make_iota_range(25, 46));
}

TEST_F(SegmentIteratorSeekMetaModeTest, OffsetOnlyDictEncodedStringKeySeek) {
    using namespace segment_iterator_seek_meta_mode_test;
    auto tablet_schema = make_varchar_key_schema();

    // Low-cardinality keys trigger BinaryDictPage encoding while sharing the 4-byte "key_" prefix.
    SegmentSharedPtr segment;
    ASSERT_TRUE(write_and_open_segment(
                        _test_dir + "/seg_offset_dict.dat", tablet_schema, _tablet_id, _rowset_id,
                        96,
                        [](int i) {
                            if (i < 12) {
                                return Field();
                            }
                            if (i < 36) {
                                return Field::create_field<TYPE_VARCHAR>(String("key_a"));
                            }
                            if (i < 72) {
                                return Field::create_field<TYPE_VARCHAR>(String("key_bbb"));
                            }
                            return Field::create_field<TYPE_VARCHAR>(String("key_ccccc"));
                        },
                        &segment)
                        .ok());

    bool probed_pages_are_dict = false;
    ASSERT_TRUE(check_ordinals_dict_encoding(segment, tablet_schema->column(0), {0, 16, 36, 72, 95},
                                             true, &probed_pages_are_dict)
                        .ok());
    ASSERT_TRUE(probed_pages_are_dict);

    RowCursor target_key;
    ASSERT_TRUE(target_key
                        .init_scan_key(tablet_schema,
                                       {Field::create_field<TYPE_VARCHAR>(String("key_bbb"))})
                        .ok());

    std::vector<int32_t> got_v;
    bool all_lengths_match = false;
    bool all_non_null = false;
    bool chars_offset_consistent = false;
    ASSERT_TRUE(collect_offset_only_string_scan(
                        segment, tablet_schema,
                        {make_meta_access_path({"k1", ColumnIterator::ACCESS_OFFSET})}, target_key,
                        target_key, 7U, &got_v, &all_lengths_match, &all_non_null,
                        &chars_offset_consistent)
                        .ok());

    EXPECT_TRUE(all_non_null);
    EXPECT_TRUE(all_lengths_match);
    EXPECT_TRUE(chars_offset_consistent);
    EXPECT_EQ(got_v, make_iota_range(36, 36));
}

TEST_F(SegmentIteratorSeekMetaModeTest, NullMapOnlyIntKeySeek) {
    using namespace segment_iterator_seek_meta_mode_test;
    auto tablet_schema = make_int_key_schema();

    SegmentSharedPtr segment;
    ASSERT_TRUE(write_and_open_segment(
                        _test_dir + "/seg_null_only_int.dat", tablet_schema, _tablet_id, _rowset_id,
                        96,
                        [](int i) {
                            return i < 10 ? Field()
                                          : Field::create_field<TYPE_INT>(
                                                    static_cast<int32_t>(1000 + i));
                        },
                        &segment)
                        .ok());

    RowCursor lower_key;
    RowCursor upper_key;
    ASSERT_TRUE(
            lower_key.init_scan_key(tablet_schema, {Field::create_field<TYPE_INT>(int32_t {1022})})
                    .ok());
    ASSERT_TRUE(
            upper_key.init_scan_key(tablet_schema, {Field::create_field<TYPE_INT>(int32_t {1068})})
                    .ok());

    std::vector<int32_t> got_v;
    bool all_non_null = false;
    bool all_default_zero = false;
    ASSERT_TRUE(collect_null_only_int_scan(segment, tablet_schema, lower_key, upper_key, &got_v,
                                           &all_non_null, &all_default_zero)
                        .ok());

    EXPECT_TRUE(all_non_null);
    EXPECT_TRUE(all_default_zero);
    EXPECT_EQ(got_v, make_iota_range(22, 47));
}

TEST_F(SegmentIteratorSeekMetaModeTest, PrimaryKeyIndexUniqueTableMultiRangeSeek) {
    using namespace segment_iterator_seek_meta_mode_test;
    auto tablet_schema = make_int_key_schema(UNIQUE_KEYS);

    SegmentSharedPtr segment;
    ASSERT_TRUE(write_and_open_segment(
                        _test_dir + "/seg_pk_mow_int.dat", tablet_schema, _tablet_id, _rowset_id,
                        96,
                        [](int i) {
                            return Field::create_field<TYPE_INT>(static_cast<int32_t>(1000 + i));
                        },
                        &segment, /*enable_mow=*/true)
                        .ok());

    RowCursor lower1;
    RowCursor upper1;
    RowCursor lower2;
    RowCursor upper2;
    ASSERT_TRUE(lower1.init_scan_key(tablet_schema, {Field::create_field<TYPE_INT>(int32_t {1020})})
                        .ok());
    ASSERT_TRUE(upper1.init_scan_key(tablet_schema, {Field::create_field<TYPE_INT>(int32_t {1024})})
                        .ok());
    ASSERT_TRUE(lower2.init_scan_key(tablet_schema, {Field::create_field<TYPE_INT>(int32_t {1060})})
                        .ok());
    ASSERT_TRUE(upper2.init_scan_key(tablet_schema, {Field::create_field<TYPE_INT>(int32_t {1064})})
                        .ok());

    auto read_schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    MockRuntimeState runtime_state;
    runtime_state._query_options.__set_enable_prune_nested_column(true);
    OlapReaderStatistics stats;
    StorageReadOptions read_opts(stats);
    read_opts.runtime_state = &runtime_state;
    read_opts.io_ctx.reader_type = ReaderType::READER_QUERY;
    read_opts.block_row_max = 128;
    read_opts.all_access_paths[1] = {make_meta_access_path({"k1", ColumnIterator::ACCESS_NULL})};
    read_opts.key_ranges.emplace_back(&lower1, true, &upper1, true);
    read_opts.key_ranges.emplace_back(&lower2, true, &upper2, true);

    std::unique_ptr<RowwiseIterator> iter;
    ASSERT_TRUE(segment->new_iterator(read_schema, read_opts, &iter).ok());
    ASSERT_NE(segment->get_primary_key_index(), nullptr);

    std::vector<int32_t> got_v;
    Block block = read_schema->create_read_block();
    while (true) {
        block.clear_column_data();
        Status st = iter->next_batch(&block);
        if (st.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        ASSERT_TRUE(st.ok()) << st;
        const auto& v_col = assert_cast<const ColumnInt32&>(*block.get_by_position(1).column);
        for (size_t r = 0; r < block.rows(); ++r) {
            got_v.push_back(v_col.get_element(r));
        }
    }

    const std::vector<int32_t> expected_v = {20, 21, 22, 23, 24, 60, 61, 62, 63, 64};
    EXPECT_EQ(got_v, expected_v);
}

} // namespace doris::segment_v2
