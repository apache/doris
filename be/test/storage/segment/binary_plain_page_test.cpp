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

#include "storage/segment/binary_plain_page.h"

#include <gtest/gtest.h>

#include <array>
#include <iostream>
#include <vector>

#include "common/logging.h"
#include "core/column/column_string.h"
#include "storage/olap_common.h"
#include "storage/segment/page_builder.h"
#include "storage/segment/page_decoder.h"
#include "storage/types.h"

namespace doris {
namespace segment_v2 {

class BinaryPlainPageTest : public testing::Test {
public:
    BinaryPlainPageTest() {}

    virtual ~BinaryPlainPageTest() {}

    template <class PageBuilderType, class PageDecoderType>
    void TestBinarySeekByValueSmallPage() {
        std::vector<Slice> slices;
        slices.emplace_back("Hello");
        slices.emplace_back(",");
        slices.emplace_back("Doris");

        PageBuilderOptions options;
        options.data_page_size = 256 * 1024;
        PageBuilder* builder = nullptr;
        ASSERT_TRUE(PageBuilderType::create(&builder, options).ok());
        std::unique_ptr<PageBuilder> page_builder(builder);
        size_t count = slices.size();

        Slice* ptr = &slices[0];
        Status ret = page_builder->add(reinterpret_cast<const uint8_t*>(ptr), &count);
        EXPECT_TRUE(ret.ok());

        OwnedSlice owned_slice;
        EXPECT_TRUE(page_builder->finish(&owned_slice).ok());

        PageDecoderOptions decoder_options;
        PageDecoderType page_decoder(owned_slice.slice(), decoder_options);
        Status status = page_decoder.init();
        EXPECT_TRUE(status.ok());

        //test1
        size_t size = 3;
        MutableColumnPtr column = ColumnString::create();
        status = page_decoder.next_batch(&size, column);
        EXPECT_TRUE(status.ok());

        EXPECT_EQ(3, size);
        EXPECT_EQ("Hello", column->get_data_at(0).to_string());
        EXPECT_EQ(",", column->get_data_at(1).to_string());
        EXPECT_EQ("Doris", column->get_data_at(2).to_string());

        MutableColumnPtr column2 = ColumnString::create();
        size_t fetch_num = 1;
        EXPECT_TRUE(page_decoder.seek_to_position_in_page(2).ok());
        status = page_decoder.next_batch(&fetch_num, column2);
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(1, fetch_num);
        EXPECT_EQ("Doris", column2->get_data_at(0).to_string());
    }
};

TEST_F(BinaryPlainPageTest, TestBinaryPlainPageBuilderSeekByValueSmallPage) {
    TestBinarySeekByValueSmallPage<BinaryPlainPageBuilder<FieldType::OLAP_FIELD_TYPE_VARCHAR>,
                                   BinaryPlainPageDecoder<FieldType::OLAP_FIELD_TYPE_VARCHAR>>();
}

TEST_F(BinaryPlainPageTest, FilterBeforeMaterializingPlainStrings) {
    using Builder = BinaryPlainPageBuilder<FieldType::OLAP_FIELD_TYPE_VARCHAR>;
    using Decoder = BinaryPlainPageDecoder<FieldType::OLAP_FIELD_TYPE_VARCHAR>;
    const std::array<Slice, 6> values {Slice("check"), Slice("out"),      Slice("retry checkout"),
                                       Slice(""),      Slice("checkout"), Slice("xyz")};

    PageBuilder* builder = nullptr;
    const PageBuilderOptions options;
    ASSERT_TRUE(Builder::create(&builder, options).ok());
    std::unique_ptr<PageBuilder> page_builder(builder);
    size_t count = values.size();
    ASSERT_TRUE(page_builder->add(reinterpret_cast<const uint8_t*>(values.data()), &count).ok());
    ASSERT_EQ(values.size(), count);
    OwnedSlice page;
    ASSERT_TRUE(page_builder->finish(&page).ok());
    Decoder decoder(page.slice(), {});
    ASSERT_TRUE(decoder.init().ok());

    const StringRef needle("checkout", 8);
    const StringSearch searcher(&needle);
    PlainStringFilterStats stats;
    std::array<uint8_t, 6> keep {1, 1, 1, 1, 1, 1};
    const PlainStringFilter filter {.searcher = &searcher, .keep = keep.data(), .stats = &stats};

    MutableColumnPtr column = ColumnString::create();
    count = values.size() - 1;
    ASSERT_TRUE(decoder.next_batch_filtered(&count, column, filter).ok());
    ASSERT_EQ(5, count);
    ASSERT_EQ(5, column->size());
    EXPECT_EQ((std::array<uint8_t, 6> {0, 0, 1, 0, 1, 1}), keep);
    EXPECT_EQ("", column->get_data_at(0).to_string());
    EXPECT_EQ("", column->get_data_at(1).to_string());
    EXPECT_EQ("retry checkout", column->get_data_at(2).to_string());
    EXPECT_EQ("", column->get_data_at(3).to_string());
    EXPECT_EQ("checkout", column->get_data_at(4).to_string());
    EXPECT_EQ(5, stats.values_checked);
    EXPECT_EQ(3, stats.values_rejected);
    EXPECT_EQ(8, stats.bytes_skipped);

    // An unfiltered read still sees the original page bytes and cursor.
    count = 1;
    ASSERT_TRUE(decoder.next_batch(&count, column).ok());
    ASSERT_EQ(6, column->size());
    EXPECT_EQ("xyz", column->get_data_at(5).to_string());

    const std::array<rowid_t, 5> rowids {100, 102, 104, 105, 110};
    keep.fill(1);
    stats = {};
    MutableColumnPtr sparse = ColumnString::create();
    count = rowids.size();
    ASSERT_TRUE(decoder.read_by_rowids_filtered(rowids.data(), 100, &count, sparse, filter).ok());
    ASSERT_EQ(4, count);
    ASSERT_EQ(4, sparse->size());
    EXPECT_EQ((std::array<uint8_t, 6> {0, 1, 1, 0, 1, 1}), keep);
    EXPECT_EQ("", sparse->get_data_at(0).to_string());
    EXPECT_EQ("retry checkout", sparse->get_data_at(1).to_string());
    EXPECT_EQ("checkout", sparse->get_data_at(2).to_string());
    EXPECT_EQ("", sparse->get_data_at(3).to_string());
    EXPECT_EQ(4, stats.values_checked);
    EXPECT_EQ(2, stats.values_rejected);
    EXPECT_EQ(8, stats.bytes_skipped);

    // Rejection by another column is preserved even if this value matches.
    keep.fill(1);
    keep[0] = 0;
    stats = {};
    MutableColumnPtr all_match = ColumnString::create();
    ASSERT_TRUE(decoder.seek_to_position_in_page(4).ok());
    count = 1;
    ASSERT_TRUE(decoder.next_batch_filtered(&count, all_match, filter).ok());
    ASSERT_EQ(1, all_match->size());
    EXPECT_EQ("checkout", all_match->get_data_at(0).to_string());
    EXPECT_EQ(0, keep[0]);
    EXPECT_EQ(0, stats.values_rejected);

    keep.fill(1);
    stats = {};
    MutableColumnPtr all_rejected = ColumnString::create();
    ASSERT_TRUE(decoder.seek_to_position_in_page(0).ok());
    count = 2;
    ASSERT_TRUE(decoder.next_batch_filtered(&count, all_rejected, filter).ok());
    ASSERT_EQ(2, all_rejected->size());
    EXPECT_EQ("", all_rejected->get_data_at(0).to_string());
    EXPECT_EQ("", all_rejected->get_data_at(1).to_string());
    EXPECT_EQ(2, stats.values_rejected);
    EXPECT_EQ(8, stats.bytes_skipped);
}

TEST_F(BinaryPlainPageTest, BulkFilterFindsMatchOverlappingCrossRowOccurrence) {
    using Builder = BinaryPlainPageBuilder<FieldType::OLAP_FIELD_TYPE_VARCHAR>;
    using Decoder = BinaryPlainPageDecoder<FieldType::OLAP_FIELD_TYPE_VARCHAR>;
    const std::array<Slice, 7> values {Slice("skip"), Slice("AB"), Slice(""),  Slice("ABA"),
                                       Slice("AB"),   Slice("A"),  Slice("zz")};

    PageBuilder* builder = nullptr;
    const PageBuilderOptions options;
    ASSERT_TRUE(Builder::create(&builder, options).ok());
    std::unique_ptr<PageBuilder> page_builder(builder);
    size_t count = values.size();
    ASSERT_TRUE(page_builder->add(reinterpret_cast<const uint8_t*>(values.data()), &count).ok());
    ASSERT_EQ(values.size(), count);
    OwnedSlice page;
    ASSERT_TRUE(page_builder->finish(&page).ok());
    Decoder decoder(page.slice(), {});
    ASSERT_TRUE(decoder.init().ok());
    ASSERT_TRUE(decoder.seek_to_position_in_page(1).ok());

    // The first ABA crosses the AB/ABA row boundary and overlaps the valid match.
    // Resume at the next row, where the valid match starts, even across an empty row.
    const StringRef needle("ABA", 3);
    const StringSearch searcher(&needle);
    PlainStringFilterStats stats;
    std::array<uint8_t, 6> keep {1, 1, 1, 1, 1, 1};
    const PlainStringFilter filter {.searcher = &searcher, .keep = keep.data(), .stats = &stats};
    MutableColumnPtr column = ColumnString::create();
    count = keep.size();

    ASSERT_TRUE(decoder.next_batch_filtered(&count, column, filter).ok());
    ASSERT_EQ(keep.size(), count);
    ASSERT_EQ(keep.size(), column->size());
    EXPECT_EQ((std::array<uint8_t, 6> {0, 0, 1, 0, 0, 0}), keep);
    std::array<std::string, 6> actual_values;
    for (size_t row = 0; row < actual_values.size(); ++row) {
        actual_values[row] = column->get_data_at(row).to_string();
    }
    const std::array<std::string, 6> expected_values {"", "", "ABA", "", "", ""};
    EXPECT_EQ(expected_values, actual_values);

    const std::array<int64_t, 3> actual_stats {stats.values_checked, stats.values_rejected,
                                               stats.bytes_skipped};
    const std::array<int64_t, 3> expected_stats {6, 5, 7};
    EXPECT_EQ(expected_stats, actual_stats);
}

} // namespace segment_v2
} // namespace doris
