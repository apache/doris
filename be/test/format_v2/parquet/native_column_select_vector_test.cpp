// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <unordered_set>
#include <vector>

#include "core/column/column_nullable.h"
#include "format_v2/parquet/reader/native/common.h"

namespace doris::format::parquet::native {

namespace column_select_vector_test {

constexpr size_t rows = 6;
constexpr size_t pattern_count = 1 << rows;
constexpr size_t filter_offset = 2;
using ReadType = ColumnSelectVector::DataReadType;

std::vector<uint16_t> encode_null_runs(size_t null_bits) {
    std::vector<uint16_t> runs {0};
    bool last_is_null = false;
    for (size_t row = 0; row < rows; ++row) {
        const bool is_null = (null_bits >> row) & 1;
        if (is_null != last_is_null) {
            runs.push_back(0);
            last_is_null = is_null;
        }
        ++runs.back();
    }
    return runs;
}

void check_read_types(ColumnSelectVector& selection, const std::vector<ReadType>& expected) {
    size_t row = 0;
    ReadType type;
    while (const size_t count = selection.get_next_run<true>(&type)) {
        ASSERT_LE(row + count, expected.size());
        for (size_t end = row + count; row < end; ++row) {
            EXPECT_EQ(type, expected[row]);
        }
    }
    EXPECT_EQ(row, expected.size());
}

void check_filter_pattern(ColumnSelectVector& selection, const std::vector<uint16_t>& null_runs,
                          size_t null_bits, size_t keep_bits,
                          const std::unordered_set<size_t>* skipped) {
    // Keep the entire bitmap mixed even when the current slice is all keep or all drop.
    std::vector<uint8_t> filter_bytes {0, 1};
    std::vector<ReadType> expected_types;
    NullMap expected_nulls {1, 0};
    size_t null_count = 0;
    size_t kept_count = 0;
    for (size_t row = 0; row < rows; ++row) {
        while (skipped != nullptr && skipped->contains(filter_bytes.size())) {
            filter_bytes.push_back(0xff);
        }
        const bool keep = (keep_bits >> row) & 1;
        const bool is_null = (null_bits >> row) & 1;
        const uint8_t keep_byte = row % 2 == 0 ? 1 : 0xff;
        filter_bytes.push_back(keep ? keep_byte : 0);
        null_count += is_null;
        if (keep) {
            ++kept_count;
            expected_nulls.push_back(is_null);
            expected_types.push_back(is_null ? ColumnSelectVector::NULL_DATA
                                             : ColumnSelectVector::CONTENT);
        } else {
            expected_types.push_back(is_null ? ColumnSelectVector::FILTERED_NULL
                                             : ColumnSelectVector::FILTERED_CONTENT);
        }
    }
    FilterMap filter;
    ASSERT_TRUE(filter.init(filter_bytes.data(), filter_bytes.size(), false).ok());
    ASSERT_TRUE(filter.has_filter());
    NullMap output_nulls {1, 0};
    ASSERT_TRUE(
            selection.init(null_runs, rows, &output_nulls, &filter, filter_offset, skipped).ok());
    EXPECT_EQ(selection.num_values(), rows);
    EXPECT_EQ(selection.num_nulls(), null_count);
    EXPECT_EQ(selection.num_filtered(), rows - kept_count);
    EXPECT_EQ(output_nulls, expected_nulls);
    check_read_types(selection, expected_types);
}

} // namespace column_select_vector_test

TEST(NativeColumnSelectVectorTest, MatchesPerRowReferenceAcrossFilterAndNullPatterns) {
    using namespace column_select_vector_test;
    // These are absolute filter indices. Their filter bytes are deliberately nonzero.
    const std::unordered_set<size_t> skipped_indices {2, 5, 8};
    ColumnSelectVector selection;
    for (size_t null_bits = 0; null_bits < pattern_count; ++null_bits) {
        const auto null_runs = encode_null_runs(null_bits);
        for (size_t keep_bits = 0; keep_bits < pattern_count; ++keep_bits) {
            SCOPED_TRACE(::testing::Message()
                         << "null bits=" << null_bits << " keep bits=" << keep_bits);
            check_filter_pattern(selection, null_runs, null_bits, keep_bits, nullptr);
            check_filter_pattern(selection, null_runs, null_bits, keep_bits, &skipped_indices);
        }
    }
}

TEST(NativeColumnSelectVectorTest, ReusesSelectionForAnEmptyFilteredSlice) {
    const uint8_t filter_bytes[] {1, 0, 1};
    FilterMap filter;
    ASSERT_TRUE(filter.init(filter_bytes, 3, false).ok());

    ColumnSelectVector selection;
    const std::vector<uint16_t> null_runs {1, 1, 1};
    ASSERT_TRUE(selection.init(null_runs, 3, nullptr, &filter, 0).ok());
    EXPECT_EQ(selection.num_filtered(), 1);
    EXPECT_EQ(selection.num_nulls(), 1);

    const std::vector<uint16_t> empty_runs {0};
    ASSERT_TRUE(selection.init(empty_runs, 0, nullptr, &filter, 3).ok());
    EXPECT_EQ(selection.num_values(), 0);
    EXPECT_EQ(selection.num_nulls(), 0);
    EXPECT_EQ(selection.num_filtered(), 0);
    ColumnSelectVector::DataReadType type;
    EXPECT_EQ(selection.get_next_run<true>(&type), 0);
}

TEST(NativeColumnSelectVectorTest, PreservesNullBitsAcrossUnalignedFilterRuns) {
    using namespace column_select_vector_test;
    const std::vector<uint16_t> runs {31, 32, 33, 65, 16};
    std::vector<uint8_t> bytes {1, 0};
    std::vector<ReadType> expected;
    NullMap expected_nulls {0};
    bool is_null = false;
    for (const auto length : runs) {
        for (size_t i = 0; i < length; ++i) {
            const bool keep = i % 3 != 1;
            const uint8_t keep_byte = i % 2 == 0 ? 0x80 : 2;
            bytes.push_back(keep ? keep_byte : 0);
            if (keep) {
                expected_nulls.push_back(is_null);
                expected.push_back(is_null ? ColumnSelectVector::NULL_DATA
                                           : ColumnSelectVector::CONTENT);
            } else {
                expected.push_back(is_null ? ColumnSelectVector::FILTERED_NULL
                                           : ColumnSelectVector::FILTERED_CONTENT);
            }
        }
        is_null = !is_null;
    }
    FilterMap filter;
    ASSERT_TRUE(filter.init(bytes.data(), bytes.size(), false).ok());
    ColumnSelectVector selection;
    NullMap nulls {0};
    ASSERT_TRUE(selection.init(runs, expected.size(), &nulls, &filter, filter_offset).ok());
    EXPECT_EQ(selection.num_nulls(), 97);
    EXPECT_EQ(selection.num_filtered(), expected.size() - (expected_nulls.size() - 1));
    EXPECT_EQ(nulls, expected_nulls);
    check_read_types(selection, expected);
}

TEST(NativeColumnSelectVectorTest, CompactsOverlappingGroupsWithinTheInputSpan) {
    // 15 IDs always take the scalar path. On AVX-512F hosts 49 IDs cover overlapping
    // full stores, an empty group and a scalar tail. Guard both ends of the unaligned span.
    constexpr uint16_t sizes[] = {15, 16, 17, 49};
    for (const uint16_t count : sizes) {
        SCOPED_TRACE(count);
        constexpr uint32_t guard = 0xdeadbeef;
        std::vector<uint32_t> storage(count + 2, guard);
        auto ids = std::span(storage).subspan(1, count);
        std::vector<uint8_t> mask(count);
        std::vector<uint32_t> expected;
        for (size_t i = 0; i < count; ++i) {
            ids[i] = static_cast<uint32_t>(i + 1);
            mask[i] = i != 0 && (i < 32 || i >= 48);
            if (mask[i]) {
                expected.push_back(ids[i]);
            }
        }
        FilterMap filter;
        ASSERT_TRUE(filter.init(mask.data(), count, false).ok());
        ColumnSelectVector selection;
        const std::vector<uint16_t> runs {count};
        ASSERT_TRUE(selection.init(runs, count, nullptr, &filter, 0).ok());
        ASSERT_EQ(selection.compact_non_null_indices(ids), expected.size());
        EXPECT_TRUE(std::ranges::equal(expected, ids.first(expected.size())));
        EXPECT_EQ(storage.front(), guard);
        EXPECT_EQ(storage.back(), guard);
    }
}

TEST(NativeColumnSelectVectorTest, CompactsNonNullDictionaryIdsInInputOrder) {
    constexpr size_t count = 69;
    const std::vector<uint16_t> null_runs {count};
    std::vector<uint8_t> filter_bytes(count + 2);
    filter_bytes[1] = 1;
    ColumnSelectVector selection;
    for (const size_t mode : {0, 1, 2, 3}) {
        std::vector<uint32_t> ids;
        std::vector<uint32_t> expected;
        for (size_t i = 0; i < count; ++i) {
            ids.push_back(static_cast<uint32_t>(1000 + i));
            const bool keep = mode == 1 || (mode == 2 && i % 3 != 1) ||
                              (mode == 3 && (i < 16 || i == 34 || i == count - 1));
            filter_bytes[i + 2] = keep ? (i % 2 == 0 ? 1 : 0xff) : 0;
            if (keep) {
                expected.push_back(ids.back());
            }
        }
        FilterMap filter;
        ASSERT_TRUE(filter.init(filter_bytes.data(), filter_bytes.size(), false).ok());
        ASSERT_TRUE(selection.init(null_runs, count, nullptr, &filter, 2).ok());
        const size_t kept = selection.compact_non_null_indices(ids);
        ids.resize(kept);
        EXPECT_EQ(ids, expected);
        ColumnSelectVector::DataReadType type;
        EXPECT_EQ(selection.get_next_run<true>(&type), 0);
    }
}

} // namespace doris::format::parquet::native
