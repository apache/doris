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

#include <memory>

#include "core/data_type/data_type_factory.hpp"
#include "storage/segment/encoding_info.h"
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

class SparseSmallintTest : public testing::Test {
protected:
    static constexpr uint32_t rows = 131075;
    std::vector<int16_t> values = std::vector<int16_t>(rows);
    OwnedSlice body {sizeof(uint32_t) + rows * sizeof(int16_t)};
    Slice payload;
    Slice trailer;
    std::unique_ptr<PageDecoder> decoder;

    void SetUp() override {
        values[0] = INT16_MIN;
        values[65535] = -7;
        values[65536] = 256;
        values[65538] = INT16_MAX;
        values.back() = 1;
        memcpy(body.data(), &rows, sizeof(rows));
        memcpy(body.data() + sizeof(rows), values.data(), rows * sizeof(int16_t));
        DataPageFooterPB footer;
        footer.set_num_values(rows);
        SparsePageBuilder builder(rows * 2);
        ASSERT_TRUE(builder.finish_smallint(&footer, &body));
        ASSERT_EQ(footer.sparse_layout(), DataPageFooterPB::SPARSE_ZERO);
        const size_t bytes = 5 * sizeof(int16_t);
        payload = Slice(body.data(), bytes);
        trailer = Slice(body.data() + bytes, footer.sparse_positions_size());
        ASSERT_TRUE(create_sparse_smallint_decoder(payload, trailer, rows, &decoder).ok());
    }
};

TEST_F(SparseSmallintTest, DecodeAndRewind) {
    MutableColumnPtr dst = ColumnInt16::create();
    size_t count = rows;
    ASSERT_TRUE(decoder->next_batch(&count, dst).ok());
    ASSERT_EQ(count, rows);
    const auto& result = assert_cast<ColumnInt16&>(*dst).get_data();
    EXPECT_TRUE(std::equal(values.begin(), values.end(), result.begin()));
    const rowid_t picked[] = {10, 11, 65545, 65546, 65548, 10 + rows};
    dst->clear();
    count = std::size(picked);
    ASSERT_TRUE(decoder->read_by_rowids(picked, 10, &count, dst).ok());
    ASSERT_EQ(count, 5);
    for (size_t i = 0; i < count; ++i) {
        EXPECT_EQ(result[i], values[picked[i] - 10]);
    }
}

TEST_F(SparseSmallintTest, IntersectCandidateRowids) {
    int16_t out[5];
    rowid_t filtered[] = {10, 11, 65546, 65547, rows + 9};
    ASSERT_TRUE(decoder->seek_to_position_in_page(0).ok());
    ASSERT_EQ(select_sparse_smallint(decoder.get(), filtered, 5, out), 3);
    EXPECT_EQ(filtered[0], 10);
    EXPECT_EQ(filtered[1], 65546);
    EXPECT_EQ(filtered[2], rows + 9);
    EXPECT_EQ(out[0], INT16_MIN);
    EXPECT_EQ(out[1], 256);
    EXPECT_EQ(out[2], 1);
}

TEST_F(SparseSmallintTest, EmptyBatchThenContiguousHits) {
    int16_t out[4];
    ASSERT_TRUE(decoder->seek_to_position_in_page(65533).ok());
    rowid_t empty[] = {65543, 65544};
    ASSERT_EQ(select_sparse_smallint(decoder.get(), empty, 2, out), 0);
    rowid_t contiguous[] = {65545, 65546, 65547, 65548};
    ASSERT_EQ(select_sparse_smallint(decoder.get(), contiguous, 4, out), 3);
    EXPECT_EQ(contiguous[2], 65548);
    EXPECT_EQ(out[0], -7);
    EXPECT_EQ(out[1], 256);
    EXPECT_EQ(out[2], INT16_MAX);
}

TEST_F(SparseSmallintTest, InvalidPayload) {
    EXPECT_FALSE(create_sparse_smallint_decoder(Slice(body.data(), payload.size - 2), trailer, rows,
                                                &decoder)
                         .ok());
    memset(body.data(), 0, sizeof(int16_t));
    EXPECT_FALSE(create_sparse_smallint_decoder(payload, trailer, rows, &decoder).ok());
}

TEST(SparsePageTest, SmallintThresholdAndReset) {
    constexpr uint32_t rows = 1024;
    SparsePageBuilder builder(rows * 2);
    for (size_t nonzero : {0, 33, 1024, 32, 1}) {
        DataPageFooterPB footer;
        footer.set_num_values(rows);
        OwnedSlice body(sizeof(uint32_t) + rows * sizeof(int16_t));
        memcpy(body.data(), &rows, sizeof(rows));
        memset(body.data() + sizeof(rows), 0, rows * sizeof(int16_t));
        memset(body.data() + sizeof(rows), 0xff, nonzero * sizeof(int16_t));
        EXPECT_EQ(builder.finish_smallint(&footer, &body), nonzero > 0 && nonzero <= 32);
        EXPECT_EQ(builder.size(), 0);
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
    // The encoding registry must reject UNKNOWN_ENCODING instead of selecting a decoder.
    EXPECT_FALSE(
            EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_BOOL, UNKNOWN_ENCODING, &encoding).ok());
}

} // namespace doris::segment_v2
