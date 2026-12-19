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
#include <unordered_set>
#include <vector>

#include "format_v2/parquet/reader/native/common.h"

namespace doris::format::parquet::native {

TEST(ParquetNonNullSelectionTest, ReusesRangeBufferAcrossBatches) {
    ParquetSelection result;
    result.ranges.reserve(64);
    const auto capacity = result.ranges.capacity();
    ColumnSelectVector selection;
    for (const uint16_t rows : {uint16_t {65}, uint16_t {32}, uint16_t {1}, uint16_t {33}}) {
        const std::vector<uint16_t> runs {rows};
        for (int mode : {0, 1, 2}) {
            // The unused first byte keeps the filter active for an all-selected slice.
            std::vector<uint8_t> mask {0};
            for (size_t i = 0; i < rows; ++i) {
                mask.push_back(mode == 1 || (mode == 0 && i % 2 == 0));
            }
            FilterMap filter;
            ASSERT_TRUE(filter.init(mask.data(), mask.size(), false).ok());
            ASSERT_TRUE(selection.init(runs, rows, nullptr, &filter, 1).ok());
            selection.consume_filtered_non_null_selection(result);
            EXPECT_EQ(result.total_values, rows);
            EXPECT_EQ(result.ranges.capacity(), capacity);
            size_t selected = 0;
            std::vector<uint8_t> actual(rows, 0);
            for (const auto& range : result.ranges) {
                ASSERT_LE(range.first + range.count, rows);
                selected += range.count;
                std::fill_n(actual.begin() + range.first, range.count, 1);
            }
            EXPECT_EQ(result.selected_values, selected);
            EXPECT_TRUE(std::equal(actual.begin(), actual.end(), mask.begin() + 1));
        }
    }
}

TEST(ParquetNonNullSelectionTest, PreservesRangesAcrossBitmapBoundaries) {
    constexpr uint16_t rows = 99;
    const std::vector<uint16_t> runs {rows};
    const std::unordered_set<size_t> skipped {5, 15, 50, 70};
    const std::vector<ParquetSelectionRange> sparse {
            {.first = 0, .count = 1},
            {.first = 30, .count = 36},
            {.first = 67, .count = 1},
            {.first = 95, .count = 4},
    };
    ColumnSelectVector selection;
    // The decoder reuses this buffer across fragments, including all-pass and empty ones.
    ParquetSelection result;
    result.ranges.reserve(sparse.size());
    const auto capacity = result.ranges.capacity();
    for (const auto& expected :
         {sparse, std::vector<ParquetSelectionRange> {{.first = 0, .count = rows}},
          std::vector<ParquetSelectionRange> {}}) {
        const std::unordered_set<size_t>* index_sets[] = {nullptr, &skipped};
        for (const auto* skipped_indices : index_sets) {
            std::vector<uint8_t> filter_bytes {0, 1};
            size_t expected_count = 0;
            for (const auto& range : expected) {
                expected_count += range.count;
            }
            for (size_t row = 0; row < rows; ++row) {
                while (skipped_indices != nullptr &&
                       skipped_indices->contains(filter_bytes.size())) {
                    filter_bytes.push_back(0xff);
                }
                const bool keep = std::ranges::any_of(expected, [row](const auto& range) {
                    return row >= range.first && row < range.first + range.count;
                });
                filter_bytes.push_back(keep ? (row % 2 == 0 ? 1 : 0xff) : 0);
            }
            FilterMap filter;
            ASSERT_TRUE(filter.init(filter_bytes.data(), filter_bytes.size(), false).ok());
            ASSERT_TRUE(selection.init(runs, rows, nullptr, &filter, 2, skipped_indices).ok());
            selection.consume_filtered_non_null_selection(result);
            EXPECT_EQ(result.ranges.capacity(), capacity);
            EXPECT_EQ(result.total_values, rows);
            EXPECT_EQ(result.selected_values, expected_count);
            ASSERT_EQ(result.ranges.size(), expected.size());
            for (size_t i = 0; i < expected.size(); ++i) {
                EXPECT_EQ(result.ranges[i].first, expected[i].first);
                EXPECT_EQ(result.ranges[i].count, expected[i].count);
            }
            ColumnSelectVector::DataReadType read_type;
            EXPECT_EQ(selection.get_next_run<true>(&read_type), 0);
        }
    }
}

TEST(ParquetNonNullSelectionTest, MatchesScalarReferenceForPartialBlocks) {
    constexpr uint16_t batch_sizes[] = {0, 1, 31, 32, 33, 63, 64, 65, 257};
    for (const uint16_t rows : batch_sizes) {
        for (size_t phase = 0; phase < 32; ++phase) {
            SCOPED_TRACE(::testing::Message() << "rows=" << rows << " phase=" << phase);
            std::vector<uint8_t> mask {0, 1};
            std::vector<size_t> expected;
            for (size_t row = 0; row < rows; ++row) {
                const bool keep = (row + phase) % 47 < 35 && (row + phase) % 7 != 0;
                mask.push_back(keep ? uint8_t {0xff} : uint8_t {0});
                if (keep) {
                    expected.push_back(row);
                }
            }
            FilterMap filter;
            ASSERT_TRUE(filter.init(mask.data(), mask.size(), false).ok());
            const std::vector<uint16_t> runs {rows};
            ColumnSelectVector selection;
            ASSERT_TRUE(selection.init(runs, rows, nullptr, &filter, 2).ok());
            const auto actual = selection.consume_filtered_non_null_selection();
            EXPECT_EQ(actual.total_values, rows);
            EXPECT_EQ(actual.selected_values, expected.size());
            std::vector<size_t> selected;
            size_t previous_end = 0;
            for (const auto& range : actual.ranges) {
                EXPECT_GT(range.count, 0);
                EXPECT_TRUE(selected.empty() || range.first > previous_end);
                ASSERT_LE(range.first + range.count, rows);
                for (size_t row = range.first; row < range.first + range.count; ++row) {
                    selected.push_back(row);
                }
                previous_end = range.first + range.count;
            }
            EXPECT_EQ(selected, expected);
        }
    }
}

} // namespace doris::format::parquet::native
