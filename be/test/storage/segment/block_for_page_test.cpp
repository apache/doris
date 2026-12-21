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

#include "storage/segment/block_for_page.h"

#include <gtest/gtest.h>

#include <array>
#include <random>

#include "core/column/column_vector.h"
#include "storage/segment/page_builder.h"
#include "storage/segment/page_decoder.h"
#include "storage/storage_layout.h"
#include "storage/tablet/tablet_schema.h"
#include "util/coding.h"
#include "util/defer_op.h"

namespace doris::segment_v2 {

namespace {
std::string make_values(size_t width, size_t rows, std::mt19937_64& rng) {
    std::string plain;
    put_fixed32_le(&plain, rows);
    for (size_t i = 0; i < rows; ++i) {
        std::string cell(width, '\x55');
        if (i / 64 == 1) {
            cell[0] = static_cast<char>(i);
        } else if (i / 64 == 2) {
            for (auto& byte : cell) {
                byte = static_cast<char>(rng());
            }
        }
        plain.append(cell);
    }
    return plain;
}

void check_round_trip(const EncodingInfo& info, PageBuilder& builder, const std::string& plain,
                      size_t rows) {
    size_t added = rows;
    ASSERT_TRUE(builder.add(reinterpret_cast<const uint8_t*>(plain.data() + 4), &added).ok());
    ASSERT_EQ(rows, added);
    OwnedSlice encoded;
    ASSERT_TRUE(builder.finish(&encoded).ok());
    const std::string tail("\0\x85\x01\0", 4);
    auto disk = encoded.slice().to_string() + tail;
    Slice slice(disk);
    std::unique_ptr<DataPage> page;
    ASSERT_TRUE(info.get_data_page_pre_decoder()
                        ->decode(&page, &slice, tail.size(), false, DATA_PAGE, "test")
                        .ok());
    EXPECT_EQ(plain + tail, slice.to_string());
    std::unique_ptr<PageDecoder> reader;
    ASSERT_TRUE(info.create_page_decoder(Slice(slice.data, plain.size()), {}, reader).ok());
    ASSERT_TRUE(reader->init().ok());
    EXPECT_EQ(rows, reader->count());
    ASSERT_TRUE(builder.reset().ok());
}
} // namespace

TEST(BlockForPageTest, EveryFixedWidthStorageTypeRoundTripsToPlain) {
    constexpr FieldType types[] = {
#define FIXED_TYPE(ft) FieldType::ft,
            DORIS_APPLY_FOR_FIXED_WIDTH_STORAGE_LAYOUT_TYPES(FIXED_TYPE)
#undef FIXED_TYPE
    };
    std::mt19937_64 rng(42);
    for (auto type : types) {
        SCOPED_TRACE(static_cast<int>(type));
        const auto width = field_type_size(type);
        const EncodingInfo* info = nullptr;
        ASSERT_TRUE(EncodingInfo::get(type, BLOCK_FOR_ENCODING, &info).ok());
        std::unique_ptr<PageBuilder> builder;
        ASSERT_TRUE(info->create_page_builder({}, builder).ok());
        for (size_t rows : {0, 1, 31, 32, 63, 64, 65, 193}) {
            SCOPED_TRACE(rows);
            check_round_trip(*info, *builder, make_values(width, rows, rng), rows);
        }
    }
}

TEST(BlockForPageTest, OnDiskBitsAndPlainRowIdReads) {
    const EncodingInfo* info = nullptr;
    ASSERT_TRUE(EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_INT, BLOCK_FOR_ENCODING, &info).ok());
    std::unique_ptr<PageBuilder> builder;
    PageBuilderOptions options;
    options.data_page_size = 5 * sizeof(int32_t);
    ASSERT_TRUE(info->create_page_builder(options, builder).ok());
    std::array<int32_t, 6> values = {-4, -3, -2, -1, -4, -3};
    size_t n = values.size();
    ASSERT_TRUE(builder->add(reinterpret_cast<const uint8_t*>(values.data()), &n).ok());
    ASSERT_EQ(5, n);
    ASSERT_TRUE(builder->is_page_full());
    OwnedSlice encoded;
    ASSERT_TRUE(builder->finish(&encoded).ok());
    const std::string expected("\x05\0\0\0\x40\x02\xfc\xff\xff\xff\xe4\0", 12);
    EXPECT_EQ(expected, encoded.slice().to_string());
    Slice slice = encoded.slice();
    std::unique_ptr<DataPage> page;
    ASSERT_TRUE(info->get_data_page_pre_decoder()
                        ->decode(&page, &slice, 0, false, DATA_PAGE, "test")
                        .ok());
    std::unique_ptr<PageDecoder> reader;
    ASSERT_TRUE(info->create_page_decoder(slice, {}, reader).ok());
    ASSERT_TRUE(reader->init().ok());
    MutableColumnPtr column = ColumnInt32::create();
    n = 1;
    ASSERT_TRUE(reader->peek_next_batch(&n, column).ok());
    EXPECT_EQ(0, reader->current_index());
    EXPECT_EQ(-4, static_cast<const ColumnInt32&>(*column).get_data()[0]);
    column = ColumnInt32::create();
    rowid_t ids[] = {101, 103};
    n = 2;
    ASSERT_TRUE(reader->read_by_rowids(ids, 100, &n, column).ok());
    EXPECT_EQ(n, 2);
    const auto& ints = static_cast<const ColumnInt32&>(*column);
    EXPECT_EQ(ints.get_data()[0], -3);
    EXPECT_EQ(ints.get_data()[1], -1);
}

TEST(BlockForPageTest, WideBaseWithCarryAndShortTail) {
    for (const size_t width : {12, 16, 32}) {
        std::string plain;
        put_fixed32_le(&plain, 65);
        for (size_t i = 0; i < 65; ++i) {
            std::string cell(width, '\x25');
            const uint64_t low = UINT64_MAX - 31 + i;
            memcpy(cell.data(), &low, sizeof(low));
            cell[8] += (i >= 32);
            plain += cell;
        }
        OwnedSlice encoded;
        ASSERT_TRUE(encode_block_for_page(Slice(plain), width, false, &encoded).ok());
        ASSERT_EQ(6, encoded.slice()[5]);
        Slice slice = encoded.slice();
        std::unique_ptr<DataPage> page;
        ASSERT_TRUE(
                BlockForPagePreDecoder(width).decode(&page, &slice, 0, false, DATA_PAGE, "").ok());
        EXPECT_EQ(plain, slice.to_string());
    }
}

TEST(BlockForPageTest, SignedRangeAcrossZero) {
    for (const size_t width : {1, 2, 4, 8, 16, 32}) {
        std::string plain;
        put_fixed32_le(&plain, 64);
        plain.append(32 * width, static_cast<char>(0xff));
        plain.append(32 * width, 0);
        OwnedSlice encoded;
        ASSERT_TRUE(encode_block_for_page(Slice(plain), width, true, &encoded).ok());
        EXPECT_EQ(1, encoded.slice()[5]);
        Slice slice = encoded.slice();
        std::unique_ptr<DataPage> page;
        ASSERT_TRUE(
                BlockForPagePreDecoder(width).decode(&page, &slice, 0, false, DATA_PAGE, "").ok());
        EXPECT_EQ(plain, slice.to_string());
    }
}

TEST(BlockForPageTest, EveryResidualWidthAndPartialBlocks) {
    // A 16-byte cell can save space even when its residual needs all 64 bits.
    std::mt19937_64 random(19);
    for (int bits = 0; bits <= 64; ++bits) {
        const uint64_t mask = bits == 64 ? UINT64_MAX : (uint64_t {1} << bits) - 1;
        std::string plain;
        put_fixed32_le(&plain, 95);
        for (size_t i = 0; i < 95; ++i) {
            std::array<uint64_t, 2> cell {random() & mask, 3};
            if (i % 64 == 0) {
                cell[0] = 0;
            }
            if (i % 64 == 1) {
                cell[0] = mask;
            }
            plain.append(reinterpret_cast<const char*>(cell.data()), sizeof(cell));
        }
        OwnedSlice encoded;
        ASSERT_TRUE(encode_block_for_page(Slice(plain), 16, false, &encoded).ok());
        ASSERT_EQ(bits, encoded.slice()[5]);
        Slice slice = encoded.slice();
        std::unique_ptr<DataPage> page;
        ASSERT_TRUE(BlockForPagePreDecoder(16).decode(&page, &slice, 0, false, DATA_PAGE, "").ok());
        EXPECT_EQ(plain, slice.to_string()) << bits;
    }
}

TEST(BlockForPageTest, ReadsDeclaredGroupSize) {
    for (const uint8_t rows : {32, 64, 128}) {
        std::string disk;
        put_fixed32_le(&disk, rows + 1);
        disk.push_back(static_cast<char>(rows));
        disk.append("\0\x07\0\x09", 4);
        std::unique_ptr<DataPage> page;
        Slice slice(disk);
        ASSERT_TRUE(BlockForPagePreDecoder(1).decode(&page, &slice, 0, false, DATA_PAGE, "").ok());
        EXPECT_EQ(slice.to_string().substr(4), std::string(rows, 7) + char(9));
    }
}

TEST(BlockForPageTest, RejectInvalidBlocks) {
    BlockForPagePreDecoder decoder(sizeof(int32_t));
    std::unique_ptr<DataPage> page;
    auto rejects = [&](std::string bytes, size_t tail = 0) {
        Slice slice(bytes);
        EXPECT_FALSE(decoder.decode(&page, &slice, tail, false, DATA_PAGE, "test").ok());
        EXPECT_EQ(nullptr, page);
    };
    rejects("", 1);
    rejects(std::string("\xff\xff\xff\xff\x40", 5));
    rejects(std::string("\1\0\0\0\0", 5));
    rejects(std::string("\1\0\0\0\x40\x21\0\0\0\0", 10));
    rejects(std::string("\2\0\0\0\x40\xff\0\0\0\0", 10));
    rejects(std::string("\2\0\0\0\x40\x08\0\0\0\0\0", 11));
    rejects(std::string("\0\0\0\0\x40\0", 6));
}

TEST(BlockForPageTest, FormatAndSortKeySelection) {
    auto saved = config::enable_sort_key_block_for;
    Defer restore([&] { config::enable_sort_key_block_for = saved; });
    TabletColumn column;
    for (auto format : {TABLET_STORAGE_FORMAT_V2, TABLET_STORAGE_FORMAT_V3}) {
        column.set_type(FieldType::OLAP_FIELD_TYPE_DECIMAL256);
        config::enable_sort_key_block_for = false;
        EXPECT_EQ(BIT_SHUFFLE, EncodingInfo::resolve_default_encoding(format, column, true));
        config::enable_sort_key_block_for = true;
        EXPECT_EQ(BIT_SHUFFLE, EncodingInfo::resolve_default_encoding(format, column));
        const auto expected = format == TABLET_STORAGE_FORMAT_V3 ? BLOCK_FOR_ENCODING : BIT_SHUFFLE;
        EXPECT_EQ(expected, EncodingInfo::resolve_default_encoding(format, column, true));
        column.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
        EXPECT_EQ(DICT_ENCODING, EncodingInfo::resolve_default_encoding(format, column, true));
    }
}

} // namespace doris::segment_v2
