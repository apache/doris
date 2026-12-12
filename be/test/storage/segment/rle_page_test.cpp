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

#include "storage/segment/rle_page.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <iterator>
#include <limits>
#include <memory>
#include <vector>

#include "core/assert_cast.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_factory.hpp"
#include "storage/segment/options.h"
#include "storage/segment/page_builder.h"
#include "storage/segment/page_decoder.h"
#include "storage/segment/parsed_page.h"
#include "storage/segment/sparse_page.h"

using doris::segment_v2::PageBuilderOptions;
using doris::segment_v2::PageDecoderOptions;

namespace doris {

class RlePageTest : public testing::Test {
public:
    virtual ~RlePageTest() {}

    template <FieldType type, class PageDecoderType>
    void copy_one(PageDecoderType* decoder, typename TypeTraits<type>::CppType* ret) {
        auto column = DataTypeFactory::instance().create_data_type(type, 0, 0)->create_column();

        size_t n = 1;
        EXPECT_TRUE(decoder->next_batch(&n, column).ok());
        EXPECT_EQ(1, n);
        *ret = *reinterpret_cast<const typename TypeTraits<type>::CppType*>(
                column->get_raw_data().data);
    }

    template <FieldType Type, class PageBuilderType, class PageDecoderType>
    void test_encode_decode_page_template(typename TypeTraits<Type>::CppType* src, size_t size) {
        typedef typename TypeTraits<Type>::CppType CppType;
        PageBuilderOptions builder_options;
        builder_options.data_page_size = 256 * 1024;
        segment_v2::PageBuilder* builder = nullptr;
        ASSERT_TRUE(PageBuilderType::create(&builder, builder_options).ok());
        std::unique_ptr<segment_v2::PageBuilder> rle_page_builder(builder);
        EXPECT_TRUE(rle_page_builder->add(reinterpret_cast<const uint8_t*>(src), &size).ok());
        OwnedSlice s;
        EXPECT_TRUE(rle_page_builder->finish(&s).ok());
        EXPECT_EQ(size, rle_page_builder->count());

        PageDecoderOptions decodeder_options;
        PageDecoderType rle_page_decoder(s.slice(), decodeder_options);
        Status status = rle_page_decoder.init();
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(0, rle_page_decoder.current_index());
        EXPECT_EQ(size, rle_page_decoder.count());

        auto column = DataTypeFactory::instance().create_data_type(Type, 0, 0)->create_column();
        size_t size_to_fetch = size;
        // The analyzer wrongly thinks the decoder is still being constructed.
        // NOLINTNEXTLINE(clang-analyzer-optin.cplusplus.VirtualCall)
        status = rle_page_decoder.next_batch(&size_to_fetch, column);
        EXPECT_TRUE(status.ok());
        EXPECT_EQ(size, size_to_fetch);

        const auto* values = reinterpret_cast<const CppType*>(column->get_raw_data().data);
        for (uint i = 0; i < size; i++) {
            if (src[i] != values[i]) {
                FAIL() << "Fail at index " << i << " inserted=" << src[i] << " got=" << values[i];
            }
        }

        // Test Seek within block by ordinal
        for (int i = 0; i < 100; i++) {
            int seek_off = random() % size;
            EXPECT_TRUE(rle_page_decoder.seek_to_position_in_page(seek_off).ok());
            EXPECT_EQ((int32_t)(seek_off), rle_page_decoder.current_index());
            CppType ret;
            copy_one<Type, PageDecoderType>(&rle_page_decoder, &ret);
            EXPECT_EQ(values[seek_off], ret);
        }
    }
};

// Test for rle block, for INT32, BOOL
TEST_F(RlePageTest, TestRleInt32BlockEncoderRandom) {
    const uint32_t size = 10000;

    std::unique_ptr<int32_t[]> ints(new int32_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = random();
    }

    test_encode_decode_page_template<FieldType::OLAP_FIELD_TYPE_INT,
                                     segment_v2::RlePageBuilder<FieldType::OLAP_FIELD_TYPE_INT>,
                                     segment_v2::RlePageDecoder<FieldType::OLAP_FIELD_TYPE_INT>>(
            ints.get(), size);
}

TEST_F(RlePageTest, TestRleInt32BlockEncoderEqual) {
    const uint32_t size = 10000;

    std::unique_ptr<int32_t[]> ints(new int32_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = 12345;
    }

    test_encode_decode_page_template<FieldType::OLAP_FIELD_TYPE_INT,
                                     segment_v2::RlePageBuilder<FieldType::OLAP_FIELD_TYPE_INT>,
                                     segment_v2::RlePageDecoder<FieldType::OLAP_FIELD_TYPE_INT>>(
            ints.get(), size);
}

TEST_F(RlePageTest, TestRleInt32BlockEncoderSequence) {
    const uint32_t size = 10000;

    std::unique_ptr<int32_t[]> ints(new int32_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = 12345 + i;
    }

    test_encode_decode_page_template<FieldType::OLAP_FIELD_TYPE_INT,
                                     segment_v2::RlePageBuilder<FieldType::OLAP_FIELD_TYPE_INT>,
                                     segment_v2::RlePageDecoder<FieldType::OLAP_FIELD_TYPE_INT>>(
            ints.get(), size);
}

TEST_F(RlePageTest, TestRleInt32BlockEncoderSize) {
    size_t size = 100;

    std::unique_ptr<int32_t[]> ints(new int32_t[size]);
    for (int i = 0; i < size; i++) {
        ints.get()[i] = 0;
    }
    PageBuilderOptions builder_options;
    builder_options.data_page_size = 256 * 1024;
    segment_v2::PageBuilder* builder = nullptr;
    ASSERT_TRUE(segment_v2::RlePageBuilder<FieldType::OLAP_FIELD_TYPE_INT>::create(&builder,
                                                                                   builder_options)
                        .ok());
    std::unique_ptr<segment_v2::PageBuilder> rle_page_builder(builder);
    EXPECT_TRUE(rle_page_builder->add(reinterpret_cast<const uint8_t*>(ints.get()), &size).ok());
    OwnedSlice s;
    EXPECT_TRUE(rle_page_builder->finish(&s).ok());
    // 4 bytes header
    // 2 bytes indicate_value(): 0x64 << 1 | 1 = 201
    // 4 bytes values
    EXPECT_EQ(10, s.slice().size);
}

TEST_F(RlePageTest, TestRleBoolBlockEncoderRandom) {
    const uint32_t size = 10000;

    std::unique_ptr<uint8_t[]> bools(new uint8_t[size]);
    for (int i = 0; i < size; i++) {
        if (random() % 2 == 0) {
            bools.get()[i] = true;
        } else {
            bools.get()[i] = false;
        }
    }

    test_encode_decode_page_template<FieldType::OLAP_FIELD_TYPE_BOOL,
                                     segment_v2::RlePageBuilder<FieldType::OLAP_FIELD_TYPE_BOOL>,
                                     segment_v2::RlePageDecoder<FieldType::OLAP_FIELD_TYPE_BOOL>>(
            bools.get(), size);
}

TEST_F(RlePageTest, BooleanBatchReadAcrossRuns) {
    constexpr auto type = FieldType::OLAP_FIELD_TYPE_BOOL;
    std::vector<uint8_t> values(1536);
    for (size_t i = 128; i < 1392; ++i) {
        values[i] = (i + 1) % 2;
    }
    std::fill(values.begin() + 1392, values.end(), 1);

    segment_v2::PageBuilder* builder = nullptr;
    ASSERT_TRUE(segment_v2::RlePageBuilder<type>::create(&builder, PageBuilderOptions {}).ok());
    std::unique_ptr<segment_v2::PageBuilder> page_builder(builder);
    size_t count = values.size();
    ASSERT_TRUE(page_builder->add(values.data(), &count).ok());
    ASSERT_EQ(values.size(), count);
    OwnedSlice page;
    ASSERT_TRUE(page_builder->finish(&page).ok());

    PageDecoderOptions options;
    segment_v2::RlePageDecoder<type> decoder(page.slice(), options);
    ASSERT_TRUE(decoder.init().ok());
    MutableColumnPtr column = ColumnUInt8::create();
    auto& data = assert_cast<ColumnUInt8&>(*column).get_data();
    data.push_back(1);
    size_t offset = 0;
    for (size_t batch_size : {131, 397, 65, 1000}) {
        size_t n = batch_size;
        ASSERT_TRUE(decoder.next_batch(&n, column).ok());
        ASSERT_EQ(std::min(batch_size, values.size() - offset), n);
        offset += n;
        ASSERT_EQ(offset, decoder.current_index());
        ASSERT_EQ(offset + 1, data.size());
    }
    ASSERT_EQ(values.size(), offset);
    ASSERT_EQ(1, data[0]);
    EXPECT_TRUE(std::equal(values.begin(), values.end(), data.begin() + 1));

    ASSERT_TRUE(decoder.seek_to_position_in_page(135).ok());
    const segment_v2::rowid_t rowids[] = {135, 137, 167};
    size_t n = std::size(rowids);
    ASSERT_TRUE(decoder.read_by_rowids(rowids, 0, &n, column).ok());
    ASSERT_EQ(std::size(rowids), n);
    for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(values[rowids[i]], data[values.size() + 1 + i]);
    }
    n = 133;
    ASSERT_TRUE(decoder.next_batch(&n, column).ok());
    ASSERT_EQ(133, n);
    EXPECT_TRUE(std::equal(values.begin() + 168, values.begin() + 168 + n, data.end() - n));
}

TEST_F(RlePageTest, SignedIntegerBatchReadAcrossRuns) {
    auto check = [this]<FieldType type>() {
        using T = typename TypeTraits<type>::CppType;
        // A full-width literal run followed by a repeated negative value.
        std::vector<T> values(128, -17);
        for (int i = 0; i < 64; ++i) {
            values[i] = std::numeric_limits<T>::min() + i;
        }
        test_encode_decode_page_template<type, segment_v2::RlePageBuilder<type>,
                                         segment_v2::RlePageDecoder<type>>(values.data(),
                                                                           values.size());
    };
    check.template operator()<FieldType::OLAP_FIELD_TYPE_TINYINT>();
    check.template operator()<FieldType::OLAP_FIELD_TYPE_SMALLINT>();
    check.template operator()<FieldType::OLAP_FIELD_TYPE_INT>();
    check.template operator()<FieldType::OLAP_FIELD_TYPE_BIGINT>();
}

TEST_F(RlePageTest, TruncatedInt32BatchPreservesColumnAndPosition) {
    constexpr auto type = FieldType::OLAP_FIELD_TYPE_INT;
    for (const uint8_t indicator : {3, 16}) {
        // One complete repeated value, then a run with only three bytes of its first INT32.
        const uint8_t bytes[] = {9, 0, 0, 0, 2, 42, 0, 0, 0, indicator, 1, 2, 3};
        segment_v2::RlePageDecoder<type> decoder(Slice(bytes, sizeof(bytes)), {});
        ASSERT_TRUE(decoder.init().ok());
        MutableColumnPtr column = ColumnInt32::create();
        auto& data = assert_cast<ColumnInt32&>(*column).get_data();
        data.push_back(-1);
        size_t n = 9;
        EXPECT_FALSE(decoder.next_batch(&n, column).ok());
        ASSERT_EQ(1, data.size());
        EXPECT_EQ(-1, data[0]);
        EXPECT_EQ(0, decoder.current_index());
        n = 1;
        ASSERT_TRUE(decoder.next_batch(&n, column).ok());
        ASSERT_EQ(2, data.size());
        EXPECT_EQ(42, data[1]);
    }
}

TEST_F(RlePageTest, TestRleBoolBlockEncoderSize) {
    size_t size = 100;

    std::unique_ptr<uint8_t[]> bools(new uint8_t[size]);
    for (int i = 0; i < size; i++) {
        bools.get()[i] = true;
    }
    PageBuilderOptions builder_options;
    builder_options.data_page_size = 256 * 1024;
    segment_v2::PageBuilder* builder = nullptr;
    ASSERT_TRUE(segment_v2::RlePageBuilder<FieldType::OLAP_FIELD_TYPE_BOOL>::create(&builder,
                                                                                    builder_options)
                        .ok());
    std::unique_ptr<segment_v2::PageBuilder> rle_page_builder(builder);
    EXPECT_TRUE(rle_page_builder->add(reinterpret_cast<const uint8_t*>(bools.get()), &size).ok());
    OwnedSlice s;
    EXPECT_TRUE(rle_page_builder->finish(&s).ok());
    // 4 bytes header
    // 2 bytes indicate_value(): 0x64 << 1 | 1 = 201
    // 1 bytes values
    EXPECT_EQ(7, s.slice().size);
}

} // namespace doris

namespace doris::segment_v2 {

TEST(SparsePageTest, BlockBoundariesRunsAndSeek) {
    for (uint32_t rows : {65536, 65537, 100000, 131072, 262145}) {
        SparsePageBuilder builder(65536);
        builder.add_non_nulls(0, 1);
        builder.add_non_nulls(31, 2);
        builder.add_non_nulls(rows - 1, 1);
        DataPageFooterPB footer;
        footer.set_num_values(rows);
        OwnedSlice encoded;
        ASSERT_TRUE(builder.finish(&footer, 64, true, &encoded));
        ASSERT_EQ(encoded.slice().size, 8 + 4 * ((rows - 1) / 65536));
        SparsePositions positions;
        ASSERT_TRUE(positions.init(encoded.slice(), rows).ok());
        ASSERT_EQ(positions.size(), 4);
        EXPECT_EQ(positions.seek(0), 0);
        EXPECT_EQ(positions.seek(rows - 1), 3);
        EXPECT_EQ(positions.seek(31), 1);
        bool is_null = true;
        EXPECT_EQ(positions.next_run(&is_null, 10), 2);
        EXPECT_FALSE(is_null);
        EXPECT_EQ(positions.next_run(&is_null, rows), rows - 34);
        EXPECT_TRUE(is_null);
        EXPECT_EQ(positions.next_run(&is_null, 0), 0);
        EXPECT_EQ(positions.next_run(&is_null, 10), 1);
        EXPECT_FALSE(is_null);
        EXPECT_EQ(positions.seek(rows), 4);
        EXPECT_EQ(positions.next_run(&is_null, 10), 0);
        EXPECT_EQ(positions.seek(1), 1);
        EXPECT_EQ(positions.next_run(&is_null, 100), 30);
        EXPECT_TRUE(is_null);
    }
}

TEST(SparsePageTest, EmptyBlocksAndCrossBlockRun) {
    constexpr uint32_t rows = 6 * 65536;
    // Block 0 is empty, a two-row run crosses 1/2, 3 and 5 are empty.
    SparsePageBuilder builder(65536);
    builder.add_non_nulls(131071, 2);
    builder.add_non_nulls(262144, 1);
    DataPageFooterPB footer;
    footer.set_num_values(rows);
    OwnedSlice encoded;
    ASSERT_TRUE(builder.finish(&footer, 80, true, &encoded));
    ASSERT_EQ(encoded.slice().size, 26);
    const auto* data = reinterpret_cast<const uint8_t*>(encoded.slice().data);
    const uint32_t ends[] = {0, 1, 2, 2, 3};
    for (size_t i = 0; i < std::size(ends); ++i) {
        EXPECT_EQ(decode_fixed32_le(data + 4 * i), ends[i]);
    }
    EXPECT_EQ(decode_fixed16_le(data + 20), 65535);
    EXPECT_EQ(decode_fixed16_le(data + 22), 0);
    EXPECT_EQ(decode_fixed16_le(data + 24), 0);
    SparsePositions positions;
    ASSERT_TRUE(positions.init(encoded.slice(), rows).ok());
    bool is_null = false;
    EXPECT_EQ(positions.next_run(&is_null, rows), 131071);
    EXPECT_TRUE(is_null);
    EXPECT_EQ(positions.next_run(&is_null, rows), 2);
    EXPECT_FALSE(is_null);
    EXPECT_EQ(positions.seek(196608), 2);
    EXPECT_EQ(positions.next_run(&is_null, rows), 65536);
    EXPECT_TRUE(is_null);
    EXPECT_EQ(positions.seek(rows), 3);
    const rowid_t ids[] = {0, 65536, 131071, 131072, 131073, 262144, rows - 1, rows};
    std::vector<uint8_t> map(std::size(ids) - 1);
    EXPECT_EQ(positions.gather(ids, 0, std::size(ids), map.data(), true), map.size());
    EXPECT_EQ(map, (std::vector<uint8_t> {1, 1, 0, 0, 1, 0, 1}));
    EXPECT_EQ(positions.seek(131072), 1);
    EXPECT_EQ(positions.seek(131071), 0);
    EXPECT_FALSE(positions.decode(map.data(), 2, true));
    EXPECT_EQ(map[0], 0);
    EXPECT_EQ(map[1], 0);
}

TEST(SparsePageTest, BoolBatchRowidsAndRewind) {
    for (uint32_t rows : {4096, 70000, 196613}) {
        SparsePageBuilder builder(65536);
        std::vector<uint8_t> values_in(rows);
        for (uint32_t row = 0; row < rows; ++row) {
            values_in[row] = row % 137 == 0;
        }
        builder.add_bools(0, values_in.data(), 101);
        builder.add_bools(101, values_in.data() + 101, rows - 101);
        DataPageFooterPB footer;
        footer.set_num_values(rows);
        OwnedSlice encoded;
        ASSERT_TRUE(builder.finish(&footer, rows / 32, false, &encoded));
        std::unique_ptr<PageDecoder> decoder;
        ASSERT_TRUE(create_sparse_bool_decoder(encoded.slice(), rows, &decoder).ok());
        auto column = ColumnUInt8::create();
        MutableColumnPtr dst = std::move(column);
        size_t count = rows;
        ASSERT_TRUE(decoder->next_batch(&count, dst).ok());
        ASSERT_EQ(count, rows);
        for (size_t i = 0; i < rows; ++i) {
            EXPECT_EQ(assert_cast<ColumnUInt8&>(*dst).get_data()[i], i % 137 == 0);
        }
        ASSERT_TRUE(decoder->seek_to_position_in_page(136).ok());
        dst->clear();
        count = 3;
        ASSERT_TRUE(decoder->next_batch(&count, dst).ok());
        EXPECT_EQ(assert_cast<ColumnUInt8&>(*dst).get_data()[1], 1);
        const rowid_t picked[] = {10, 11, 147, 148, 284, rows + 10};
        dst->clear();
        count = std::size(picked);
        ASSERT_TRUE(decoder->read_by_rowids(picked, 10, &count, dst).ok());
        ASSERT_EQ(count, 5);
        const auto& values = assert_cast<ColumnUInt8&>(*dst).get_data();
        EXPECT_EQ(values[0], 1);
        EXPECT_EQ(values[1], 0);
        EXPECT_EQ(values[2], 1);
        EXPECT_EQ(values[3], 0);
        EXPECT_EQ(values[4], 1);
        count = 10;
        ASSERT_TRUE(decoder->next_batch(&count, dst).ok());
        EXPECT_EQ(decoder->current_index(), 285);
    }
}

TEST(SparsePageTest, DensePrefixStopsCollection) {
    SparsePageBuilder builder(65536);
    DataPageFooterPB footer;
    footer.set_num_values(131072);
    OwnedSlice encoded;
    // A dense prefix exhausts the first block's budget. Don't emit partial
    // positions even if the rest of the page is all false / NULL.
    std::vector<uint8_t> dense(3072, 1);
    builder.add_bools(0, dense.data(), dense.size());
    EXPECT_LT(builder.size(), dense.size() * sizeof(uint32_t));
    EXPECT_FALSE(builder.finish(&footer, 8192, false, &encoded));
    builder.add_non_nulls(0, dense.size());
    EXPECT_EQ(builder.size(), 0);
    EXPECT_FALSE(builder.finish(&footer, 8192, true, &encoded));
    builder.add_bools(100000, dense.data(), dense.size());
    EXPECT_TRUE(builder.finish(&footer, 8192, false, &encoded));
}

TEST(SparsePageTest, SelectionAndReset) {
    SparsePageBuilder builder(1024);
    DataPageFooterPB footer;
    footer.set_num_values(4096);
    OwnedSlice encoded;
    EXPECT_FALSE(builder.finish(&footer, 3, true, &encoded));
    builder.add_non_nulls(0, 4096); // exceed the scratch budget
    EXPECT_FALSE(builder.finish(&footer, 512, true, &encoded));
    builder.add_non_nulls(0, 129); // more than 1/32
    EXPECT_FALSE(builder.finish(&footer, 512, true, &encoded));
    builder.add_non_nulls(0, 100); // one short RLE run
    EXPECT_FALSE(builder.finish(&footer, 6, true, &encoded));
    EXPECT_FALSE(footer.has_sparse_layout());
    for (size_t i = 0; i < 128; ++i) {
        builder.add_non_nulls(i * 32, 1);
    }
    EXPECT_TRUE(builder.finish(&footer, 512, true, &encoded));
    EXPECT_EQ(footer.sparse_layout(), DataPageFooterPB::SPARSE_NULL);
    EXPECT_EQ(footer.sparse_positions_size(), 256);
    EXPECT_EQ(builder.size(), 0);
}

TEST(SparsePageTest, InvalidBlockDirectory) {
    SparsePositions positions;
    uint8_t bytes[12] = {};
    EXPECT_FALSE(positions.init(Slice(bytes, 6), 131073).ok()); // missing directory
    encode_fixed32_le(bytes, 3);
    EXPECT_FALSE(positions.init(Slice(bytes, 12), 131073).ok()); // end past size
    encode_fixed32_le(bytes, 2);
    encode_fixed32_le(bytes + 4, 1);
    encode_fixed16_le(bytes + 10, 1);
    EXPECT_FALSE(positions.init(Slice(bytes, 12), 131073).ok()); // decreasing ends
    encode_fixed32_le(bytes, 1);
    EXPECT_FALSE(positions.init(Slice(bytes, 12), 131073).ok()); // last block has only row 0
    encode_fixed16_le(bytes + 10, 0);
    EXPECT_TRUE(positions.init(Slice(bytes, 12), 131073).ok());
}

TEST(SparsePageTest, CorruptPositions) {
    uint8_t bytes[4];
    encode_fixed16_le(bytes, 3);
    encode_fixed16_le(bytes + 2, 3);
    SparsePositions positions;
    EXPECT_FALSE(positions.init(Slice(bytes, 4), 10).ok());
    encode_fixed16_le(bytes + 2, 2);
    EXPECT_FALSE(positions.init(Slice(bytes, 4), 10).ok());
    encode_fixed16_le(bytes + 2, 10);
    EXPECT_FALSE(positions.init(Slice(bytes, 4), 10).ok());
    EXPECT_FALSE(positions.init(Slice(bytes, 3), 10).ok());

    const EncodingInfo* encoding;
    ASSERT_TRUE(EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_BOOL, RLE, &encoding).ok());
    DataPageFooterPB footer;
    footer.set_num_values(10);
    footer.set_sparse_layout(DataPageFooterPB::SPARSE_BOOL);
    footer.set_sparse_positions_size(20);
    ParsedPage page;
    EXPECT_FALSE(ParsedPage::create(PageHandle(), Slice(bytes, 4), footer, encoding, PagePointer(),
                                    0, &page)
                         .ok());
    footer.set_sparse_positions_size(2);
    footer.set_nullmap_size(1);
    EXPECT_FALSE(ParsedPage::create(PageHandle(), Slice(bytes, 4), footer, encoding, PagePointer(),
                                    0, &page)
                         .ok());
    // One non-NULL position but two stored values.
    faststring payload;
    RleEncoder<bool> encoder(&payload, 1);
    encoder.Reserve(4, 0);
    encoder.Put(false, 2);
    encoder.Flush();
    encode_fixed32_le(payload.data(), 2);
    payload.append(bytes, 2);
    footer.set_nullmap_size(0);
    footer.set_sparse_layout(DataPageFooterPB::SPARSE_NULL);
    EXPECT_FALSE(ParsedPage::create(PageHandle(), Slice(payload), footer, encoding, PagePointer(),
                                    0, &page)
                         .ok());
    // An old reader sees UNKNOWN_ENCODING when parsing the new column marker.
    EXPECT_FALSE(
            EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_BOOL, UNKNOWN_ENCODING, &encoding).ok());
}

} // namespace doris::segment_v2
