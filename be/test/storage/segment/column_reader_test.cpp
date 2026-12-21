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
#include "storage/segment/column_reader.h"

#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/cast_set.h"
#include "common/config.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_vector.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_system.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "storage/olap_common.h"
#include "storage/segment/column_reader_cache.h"
#include "storage/segment/column_writer.h"
#include "storage/segment/common.h"
#include "storage/segment/mock/mock_segment.h"
#include "storage/segment/options.h"
#include "storage/segment/page_builder.h"
#include "storage/segment/page_decoder.h"
#include "storage/segment/rle_page.h"
#include "storage/segment/segment.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "util/defer_op.h"
#include "util/json/path_in_data.h"
#include "util/slice.h"

namespace doris::segment_v2 {
class ColumnReaderTest : public ::testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}
};

TEST_F(ColumnReaderTest, StructAccessPaths) {
    auto create_struct_iterator = []() {
        auto null_reader = std::make_shared<ColumnReader>();
        auto null_iterator = std::make_unique<FileColumnIterator>(null_reader);

        std::vector<ColumnIteratorUPtr> sub_column_iterators;
        auto sub_reader1 = std::make_shared<ColumnReader>();
        auto sub_iterator1 = std::make_unique<FileColumnIterator>(sub_reader1);
        sub_iterator1->set_column_name("sub_col_1");
        auto sub_reader2 = std::make_shared<ColumnReader>();
        auto sub_iterator2 = std::make_unique<FileColumnIterator>(sub_reader2);
        sub_iterator2->set_column_name("sub_col_2");

        sub_column_iterators.emplace_back(std::move(sub_iterator1));
        sub_column_iterators.emplace_back(std::move(sub_iterator2));
        auto iterator = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                   std::move(null_iterator),
                                                                   std::move(sub_column_iterators));
        return iterator;
    };

    auto iterator = create_struct_iterator();
    auto st = iterator->set_access_paths(TColumnAccessPaths {}, TColumnAccessPaths {});

    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_reading_flag, ColumnIterator::ReadingFlag::NORMAL_READING);

    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();

    TColumnAccessPaths predicate_access_paths;
    predicate_access_paths.emplace_back();

    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);
    // empty paths leads to error
    ASSERT_FALSE(st.ok());

    // Only reading sub_col_1
    // sub_col_2 should be set to SKIP_READING
    all_access_paths[0].data_access_path.path = {"self", "sub_col_1"};

    predicate_access_paths[0].data_access_path.path = {"self", "sub_col_1"};

    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);
    // invalid name leads to error
    ASSERT_FALSE(st.ok());

    iterator->set_column_name("self");
    // now column name is "self", should be ok
    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);
    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_reading_flag, ColumnIterator::ReadingFlag::READING_FOR_PREDICATE);

    ASSERT_EQ(iterator->_sub_column_iterators[0]->_reading_flag,
              ColumnIterator::ReadingFlag::READING_FOR_PREDICATE);
    ASSERT_EQ(iterator->_sub_column_iterators[1]->_reading_flag,
              ColumnIterator::ReadingFlag::SKIP_READING);

    // Reading all sub columns
    all_access_paths[0].data_access_path.path = {"self"};
    iterator = create_struct_iterator();
    iterator->set_column_name("self");
    st = iterator->set_access_paths(all_access_paths, predicate_access_paths);

    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_reading_flag, ColumnIterator::ReadingFlag::READING_FOR_PREDICATE);

    ASSERT_EQ(iterator->_sub_column_iterators[0]->_reading_flag,
              ColumnIterator::ReadingFlag::READING_FOR_PREDICATE);
    ASSERT_EQ(iterator->_sub_column_iterators[1]->_reading_flag,
              ColumnIterator::ReadingFlag::NEED_TO_READ);
}

TEST_F(ColumnReaderTest, MultiAccessPaths) {
    auto create_struct_iterator = []() {
        auto null_reader = std::make_shared<ColumnReader>();
        auto null_iterator = std::make_unique<FileColumnIterator>(null_reader);

        std::vector<ColumnIteratorUPtr> sub_column_iterators;
        auto sub_reader1 = std::make_shared<ColumnReader>();
        auto sub_iterator1 = std::make_unique<FileColumnIterator>(sub_reader1);
        sub_iterator1->set_column_name("sub_col_1");
        auto sub_reader2 = std::make_shared<ColumnReader>();
        auto sub_iterator2 = std::make_unique<FileColumnIterator>(sub_reader2);
        sub_iterator2->set_column_name("sub_col_2");

        sub_column_iterators.emplace_back(std::move(sub_iterator1));
        sub_column_iterators.emplace_back(std::move(sub_iterator2));
        auto iterator = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                   std::move(null_iterator),
                                                                   std::move(sub_column_iterators));
        return iterator;
    };

    auto create_struct_iterator2 = [](ColumnIteratorUPtr&& nested_iterator) {
        auto null_reader = std::make_shared<ColumnReader>();
        auto null_iterator = std::make_unique<FileColumnIterator>(null_reader);

        std::vector<ColumnIteratorUPtr> sub_column_iterators;
        auto sub_reader1 = std::make_shared<ColumnReader>();
        auto sub_iterator1 = std::make_unique<FileColumnIterator>(sub_reader1);
        sub_iterator1->set_column_name("sub_col_1");

        sub_column_iterators.emplace_back(std::move(sub_iterator1));
        sub_column_iterators.emplace_back(std::move(nested_iterator));
        auto iterator = std::make_unique<StructFileColumnIterator>(std::make_shared<ColumnReader>(),
                                                                   std::move(null_iterator),
                                                                   std::move(sub_column_iterators));
        return iterator;
    };

    auto struct_iterator = create_struct_iterator();
    struct_iterator->set_column_name("struct");

    auto map_iterator = std::make_unique<MapFileColumnIterator>(
            std::make_shared<ColumnReader>(),
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()), // null iterator
            std::make_unique<OffsetFileColumnIterator>(
                    std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>())),
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()),
            std::move(struct_iterator));

    auto array_iterator = std::make_unique<ArrayFileColumnIterator>(
            std::make_shared<ColumnReader>(),
            std::make_unique<OffsetFileColumnIterator>(
                    std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>())),
            std::move(map_iterator),
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));

    // here create:
    // struct<
    //      sub_col_1,
    //      sub_col_2: array<
    //          map<
    //              key,
    //              value: struct<
    //                  sub_col_1,
    //                  sub_col_2
    //              >
    //          >
    //      >
    //  >
    array_iterator->set_column_name("sub_col_2");
    auto iterator = create_struct_iterator2(std::move(array_iterator));
    TColumnAccessPaths all_access_paths;
    all_access_paths.emplace_back();

    // all access paths:
    // self.sub_col_2.*.KEYS
    // predicates paths empty
    all_access_paths[0].data_access_path.path = {"self", "sub_col_2", "*", "KEYS"};

    TColumnAccessPaths predicate_access_paths;

    iterator->set_column_name("self");
    auto st = iterator->set_access_paths(all_access_paths, predicate_access_paths);

    ASSERT_TRUE(st.ok()) << "failed to set access paths: " << st.to_string();
    ASSERT_EQ(iterator->_reading_flag, ColumnIterator::ReadingFlag::NEED_TO_READ);

    ASSERT_EQ(iterator->_sub_column_iterators[0]->_reading_flag,
              ColumnIterator::ReadingFlag::SKIP_READING);
    ASSERT_EQ(iterator->_sub_column_iterators[1]->_reading_flag,
              ColumnIterator::ReadingFlag::NEED_TO_READ);

    auto* array_iter =
            static_cast<ArrayFileColumnIterator*>(iterator->_sub_column_iterators[1].get());
    ASSERT_EQ(array_iter->_item_iterator->_reading_flag, ColumnIterator::ReadingFlag::NEED_TO_READ);

    auto* map_iter = static_cast<MapFileColumnIterator*>(array_iter->_item_iterator.get());
    ASSERT_EQ(map_iter->_key_iterator->_reading_flag, ColumnIterator::ReadingFlag::NEED_TO_READ);
    ASSERT_EQ(map_iter->_val_iterator->_reading_flag, ColumnIterator::ReadingFlag::SKIP_READING);
}

TEST_F(ColumnReaderTest, OffsetPeekUsesPageSentinelWhenNoRemaining) {
    // create a bare FileColumnIterator with a dummy ColumnReader
    auto reader = std::make_shared<ColumnReader>();
    auto file_iter = std::make_unique<FileColumnIterator>(reader);
    auto* page = file_iter->get_current_page();

    // simulate a page that has no remaining offsets in decoder but has a valid
    // next_array_item_ordinal recorded in footer
    page->num_rows = 0;
    page->offset_in_page = 0;
    page->next_array_item_ordinal = 12345;

    OffsetFileColumnIterator offset_iter(std::move(file_iter));
    ordinal_t offset = 0;
    auto st = offset_iter._peek_one_offset(&offset);

    ASSERT_TRUE(st.ok()) << "peek one offset failed: " << st.to_string();
    ASSERT_EQ(static_cast<ordinal_t>(12345), offset);
}

TEST_F(ColumnReaderTest, OffsetCalculateOffsetsUsesPageSentinelForLastOffset) {
    // create offset iterator with a page whose sentinel offset is set in footer
    auto reader = std::make_shared<ColumnReader>();
    auto file_iter = std::make_unique<FileColumnIterator>(reader);
    auto* page = file_iter->get_current_page();

    // simulate page with no remaining values, but a valid next_array_item_ordinal
    page->num_rows = 0;
    page->offset_in_page = 0;
    page->next_array_item_ordinal = 15;

    OffsetFileColumnIterator offset_iter(std::move(file_iter));

    // prepare in-memory column offsets:
    // offsets_data = [first_column_offset, first_storage_offset, next_storage_offset_placeholder]
    // first_column_offset = 100
    // first_storage_offset = 10
    // placeholder real next_storage_offset will be fetched from page sentinel (15)
    ColumnArray::ColumnOffsets column_offsets;
    auto& data = column_offsets.get_data();
    data.push_back(100); // index 0: first_column_offset
    data.push_back(10);  // index 1: first_storage_offset
    data.push_back(12);  // index 2: placeholder storage offset for middle element

    auto st = offset_iter._calculate_offsets(1, column_offsets);
    ASSERT_TRUE(st.ok()) << "calculate offsets failed: " << st.to_string();

    // after calculation:
    // data[1] = 100 + (12 - 10) = 102
    // data[2] = 100 + (15 - 10) = 105 (using page sentinel as next_storage_offset)
    ASSERT_EQ(static_cast<ordinal_t>(100), data[0]);
    ASSERT_EQ(static_cast<ordinal_t>(102), data[1]);
    ASSERT_EQ(static_cast<ordinal_t>(105), data[2]);
}

TEST_F(ColumnReaderTest, MapReadByRowidsSkipReadingResizesDestination) {
    // create a basic map iterator with dummy readers/iterators
    auto map_reader = std::make_shared<ColumnReader>();
    auto null_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto offsets_iter = std::make_unique<OffsetFileColumnIterator>(
            std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>()));
    auto key_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());
    auto val_iter = std::make_unique<FileColumnIterator>(std::make_shared<ColumnReader>());

    MapFileColumnIterator map_iter(map_reader, std::move(null_iter), std::move(offsets_iter),
                                   std::move(key_iter), std::move(val_iter));
    map_iter.set_column_name("map_col");
    map_iter.set_reading_flag(ColumnIterator::ReadingFlag::SKIP_READING);

    // prepare an empty ColumnMap as destination
    auto keys = ColumnInt32::create();
    auto values = ColumnInt32::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().push_back(0);
    auto column_map = ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
    MutableColumnPtr dst = std::move(column_map);

    const rowid_t rowids[] = {1, 5, 7};
    size_t count = sizeof(rowids) / sizeof(rowids[0]);
    auto st = map_iter.read_by_rowids(rowids, count, dst);

    ASSERT_TRUE(st.ok()) << "read_by_rowids failed: " << st.to_string();
    ASSERT_EQ(count, dst->size());
}

TEST_F(ColumnReaderTest, RleReadByRowidsCursorSyncAndPageTailRepeat) {
    constexpr size_t kNumRows = 192;
    std::vector<uint8_t> expected(kNumRows);
    for (size_t i = 0; i < kNumRows; ++i) {
        expected[i] = static_cast<uint8_t>(((i * 7 + 3) % 11) < 5 ? 1 : 0);
    }

    auto fs = io::global_local_filesystem();
    const std::string test_dir = "./ut_dir/column_reader_test_rle";
    const bool old_disable_storage_page_cache = config::disable_storage_page_cache;
    config::disable_storage_page_cache = true;
    Defer cleanup([&] {
        config::disable_storage_page_cache = old_disable_storage_page_cache;
        EXPECT_TRUE(fs->delete_directory(test_dir).ok());
    });
    ASSERT_TRUE(fs->delete_directory(test_dir).ok());
    ASSERT_TRUE(fs->create_directory(test_dir).ok());

    for (EncodingTypePB encoding : {RLE, PLAIN_ENCODING, BIT_SHUFFLE}) {
        const std::string file_name =
                test_dir + "/bool_col_" + std::to_string(static_cast<int>(encoding));
        io::FileWriterPtr file_writer;
        ASSERT_TRUE(fs->create_file(file_name, &file_writer).ok());

        ColumnMetaPB meta;
        meta.set_column_id(0);
        meta.set_unique_id(0);
        meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_BOOL));
        meta.set_length(1);
        meta.set_encoding(encoding);
        meta.set_compression(segment_v2::CompressionTypePB::NO_COMPRESSION);
        meta.set_is_nullable(false);

        ColumnWriterOptions writer_options;
        writer_options.meta = &meta;
        writer_options.data_page_size = 12;
        writer_options.need_zone_map = false;

        TabletColumn tablet_col(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                FieldType::OLAP_FIELD_TYPE_BOOL);
        tablet_col.set_is_nullable(false);

        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(
                ColumnWriter::create(writer_options, &tablet_col, file_writer.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        for (size_t off = 0; off < kNumRows; off += 64) {
            ASSERT_TRUE(writer->append(nullptr, expected.data() + off,
                                       std::min<size_t>(64, kNumRows - off))
                                .ok());
        }
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(file_writer->close().ok());

        io::FileReaderSPtr file_reader;
        ASSERT_TRUE(fs->open_file(file_name, &file_reader).ok());
        std::shared_ptr<ColumnReader> reader;
        ASSERT_TRUE(
                ColumnReader::create(ColumnReaderOptions {}, meta, kNumRows, file_reader, &reader)
                        .ok());

        ColumnIteratorUPtr it;
        ASSERT_TRUE(reader->new_iterator(&it, &tablet_col).ok());
        OlapReaderStatistics stats;
        ColumnIteratorOptions opts;
        opts.file_reader = file_reader.get();
        opts.stats = &stats;
        ASSERT_TRUE(it->init(opts).ok());
        ASSERT_TRUE(it->seek_to_ordinal(0).ok());

        auto* file_it = static_cast<FileColumnIterator*>(it.get());
        const ordinal_t page0_rows = file_it->get_current_page()->num_rows;
        ASSERT_GT(page0_rows, 8u);
        ASSERT_LT(page0_rows, kNumRows);
        const rowid_t page0_tail = cast_set<rowid_t>(page0_rows - 1);

        // 1. Sparse read inside page 0 must keep offset_in_page synchronized with the decoder
        //    so seeking back to r0 followed by next_batch returns all remaining rows.
        const rowid_t r0 = 2;
        const rowid_t r1 = cast_set<rowid_t>(page0_rows - 2);
        const std::vector<rowid_t> in_page0 = {r0, r1};
        MutableColumnPtr sparse_out = ColumnUInt8::create();
        ASSERT_TRUE(it->read_by_rowids(in_page0.data(), in_page0.size(), sparse_out).ok());
        ASSERT_EQ(2u, sparse_out->size());
        const auto& sparse_vals = assert_cast<const ColumnUInt8&>(*sparse_out).get_data();
        EXPECT_EQ(expected[r0], sparse_vals[0]);
        EXPECT_EQ(expected[r1], sparse_vals[1]);

        const ordinal_t expected_cursor = (encoding == RLE) ? (r1 + 1) : r0;
        EXPECT_EQ(expected_cursor, file_it->get_current_page()->data_decoder->current_index());
        EXPECT_EQ(expected_cursor, file_it->get_current_page()->offset_in_page);

        ASSERT_TRUE(it->seek_to_ordinal(r0).ok());
        MutableColumnPtr seq_out = ColumnUInt8::create();
        size_t seq_n = kNumRows - r0;
        bool has_null = false;
        ASSERT_TRUE(it->next_batch(&seq_n, seq_out, &has_null).ok());
        ASSERT_EQ(kNumRows - r0, seq_n);
        ASSERT_EQ(seq_n, seq_out->size());
        const auto& seq_vals = assert_cast<const ColumnUInt8&>(*seq_out).get_data();
        for (size_t i = 0; i < seq_n; ++i) {
            EXPECT_EQ(expected[r0 + i], seq_vals[i]) << "encoding=" << encoding << " i=" << i;
        }

        // 2. Repeated page-tail reads, backward batch starts in the same page, and cross-page reads.
        const std::vector<std::vector<rowid_t>> batches = {
                {page0_tail, page0_tail},
                {page0_tail},
                {2, page0_tail},
                {2, 5},
                {3, cast_set<rowid_t>(page0_rows + 1), 190},
        };
        for (size_t b = 0; b < batches.size(); ++b) {
            MutableColumnPtr out = ColumnUInt8::create();
            ASSERT_TRUE(it->read_by_rowids(batches[b].data(), batches[b].size(), out).ok())
                    << "encoding=" << encoding << " b=" << b;
            ASSERT_EQ(batches[b].size(), out->size());
            const auto& vals = assert_cast<const ColumnUInt8&>(*out).get_data();
            for (size_t i = 0; i < batches[b].size(); ++i) {
                EXPECT_EQ(expected[batches[b][i]], vals[i])
                        << "encoding=" << encoding << " b=" << b << " i=" << i;
            }
        }
    }
}

TEST(RlePageDecoderTest, ReadByRowidsDuplicateOutOfOrderAndTailRepeat) {
    constexpr size_t kSize = 64;
    uint8_t bools[kSize];
    for (size_t i = 0; i < kSize; ++i) {
        bools[i] = (i < 20) ? 0 : ((i < 40) ? 1 : static_cast<uint8_t>(i & 1));
    }

    PageBuilderOptions builder_options;
    builder_options.data_page_size = 256 * 1024;
    PageBuilder* builder = nullptr;
    ASSERT_TRUE(RlePageBuilder<FieldType::OLAP_FIELD_TYPE_BOOL>::create(&builder, builder_options)
                        .ok());
    std::unique_ptr<PageBuilder> page_builder(builder);
    size_t add_count = kSize;
    ASSERT_TRUE(page_builder->add(bools, &add_count).ok());
    OwnedSlice slice;
    ASSERT_TRUE(page_builder->finish(&slice).ok());

    RlePageDecoder<FieldType::OLAP_FIELD_TYPE_BOOL> decoder(slice.slice(), PageDecoderOptions {});
    ASSERT_TRUE(decoder.init().ok());

    const ordinal_t page_first_ordinal = 100;
    const rowid_t rowids[] = {163, 163, 100, 145, 112, 112, 163, 200};
    MutableColumnPtr col = ColumnUInt8::create();
    size_t n = std::size(rowids);
    ASSERT_TRUE(decoder.read_by_rowids(rowids, page_first_ordinal, &n, col).ok());
    ASSERT_EQ(7u, n);
    ASSERT_EQ(7u, col->size());
    const auto& vals = assert_cast<const ColumnUInt8&>(*col).get_data();
    for (size_t i = 0; i < 7; ++i) {
        EXPECT_EQ(bools[rowids[i] - page_first_ordinal], vals[i]) << "i=" << i;
    }

    // Re-reading after reaching page tail (_cur_index == _num_elements).
    ASSERT_EQ(kSize, decoder.current_index());
    const rowid_t second_batch[] = {163, 105, 163};
    size_t n2 = std::size(second_batch);
    ASSERT_TRUE(decoder.read_by_rowids(second_batch, page_first_ordinal, &n2, col).ok());
    ASSERT_EQ(3u, n2);
    ASSERT_EQ(10u, col->size());
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(bools[second_batch[i] - page_first_ordinal], vals[7 + i]) << "i=" << i;
    }

    // Row IDs below page_first_ordinal stop cleanly at the page boundary.
    const rowid_t backward_cross_page[] = {120, 99};
    size_t n3 = std::size(backward_cross_page);
    ASSERT_TRUE(decoder.read_by_rowids(backward_cross_page, page_first_ordinal, &n3, col).ok());
    ASSERT_EQ(1u, n3);
    ASSERT_EQ(11u, col->size());
    EXPECT_EQ(bools[20], vals[10]);

    // Truncated page (4-byte header declaring 8 elements, empty payload) returns Corruption.
    const uint8_t truncated_page[RLE_PAGE_HEADER_SIZE] = {8, 0, 0, 0};
    RlePageDecoder<FieldType::OLAP_FIELD_TYPE_BOOL> trunc_decoder(
            Slice(truncated_page, sizeof(truncated_page)), PageDecoderOptions {});
    ASSERT_TRUE(trunc_decoder.init().ok());
    const rowid_t trunc_rowids[] = {0};
    size_t trunc_n = 1;
    MutableColumnPtr trunc_col = ColumnUInt8::create();
    EXPECT_TRUE(trunc_decoder.read_by_rowids(trunc_rowids, 0, &trunc_n, trunc_col)
                        .is<ErrorCode::CORRUPTION>());
}

} // namespace doris::segment_v2
