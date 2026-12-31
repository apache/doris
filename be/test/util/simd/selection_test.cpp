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

#include "util/simd/selection.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <random>
#include <vector>

namespace doris::simd {
namespace {
constexpr size_t MASK_ROWS = bits_mask_length();
constexpr uint16_t CANARY = 0xa55a;

void check_selection(const std::array<uint8_t, MASK_ROWS>& flags, uint16_t base) {
    std::array<uint16_t, MASK_ROWS + 2> output;
    output.fill(CANARY);
    const auto count =
            append_selected_indices(bytes_mask_to_bits_mask(flags.data()), base, output.data() + 1);
    std::vector<uint16_t> expected;
    for (size_t i = 0; i < flags.size(); ++i) {
        if (flags[i]) {
            expected.push_back(base + i);
        }
    }
    ASSERT_EQ(count, expected.size());
    EXPECT_TRUE(std::equal(expected.begin(), expected.end(), output.begin() + 1));
    EXPECT_EQ(output.front(), CANARY);
    EXPECT_EQ(output.back(), CANARY);
}

void check_filter_compaction(const std::vector<uint8_t>& filter) {
    const auto size = static_cast<uint16_t>(filter.size());
    std::vector<uint16_t> positions(size);
    std::vector<uint32_t> rows(size);
    std::vector<uint16_t> expected_indices;
    std::vector<uint16_t> expected_positions;
    std::vector<uint32_t> expected_rows;
    for (uint16_t i = 0; i < size; ++i) {
        positions[i] = static_cast<uint16_t>(size - i);
        rows[i] = 0xf0000000U + 3U * i;
        if (filter[i]) {
            expected_indices.push_back(i);
            expected_positions.push_back(positions[i]);
            expected_rows.push_back(rows[i]);
        }
    }

    std::vector<uint16_t> indices(size + 2, CANARY);
    ASSERT_EQ(filter_to_selector(filter.data(), size, indices.data() + 1), expected_indices.size());
    EXPECT_TRUE(std::equal(expected_indices.begin(), expected_indices.end(), indices.begin() + 1));
    EXPECT_EQ(indices.front(), CANARY);
    EXPECT_EQ(indices.back(), CANARY);

    positions.push_back(CANARY);
    ASSERT_EQ(filter_in_place(positions.data(), filter.data(), size), expected_positions.size());
    EXPECT_TRUE(
            std::equal(expected_positions.begin(), expected_positions.end(), positions.begin()));
    EXPECT_EQ(positions.back(), CANARY);

    // The out-of-place path has room for exactly the survivors, even for sparse masks.
    std::vector<uint32_t> output(expected_rows.size() + 2, CANARY);
    ASSERT_EQ(filter_to(rows.data(), filter.data(), size, output.data() + 1), expected_rows.size());
    EXPECT_TRUE(std::equal(expected_rows.begin(), expected_rows.end(), output.begin() + 1));
    EXPECT_EQ(output.front(), CANARY);
    EXPECT_EQ(output.back(), CANARY);
}
} // namespace

TEST(SelectionTest, FilterCompactionMatchesScalarAtBoundaries) {
    std::mt19937 random(31943);
    for (const size_t size :
         std::array<size_t, 9> {0, 1, MASK_ROWS - 1, MASK_ROWS, MASK_ROWS + 1, 2 * MASK_ROWS,
                                3 * MASK_ROWS + 7, 4096, 65535}) {
        SCOPED_TRACE(size);
        std::vector<uint8_t> filter(size);
        for (const auto rate : {0, 1, 50, 99, 100}) {
            SCOPED_TRACE(rate);
            for (auto& flag : filter) {
                flag = random() % 100 < rate;
            }
            ASSERT_NO_FATAL_FAILURE(check_filter_compaction(filter));
        }
    }
}

TEST(SelectionTest, FilterCompactionOverlappingFullGroup) {
    std::vector<uint8_t> filter(3 * MASK_ROWS + 1, 1);
    filter[0] = 0; // The next full group must move left by one element.
    std::fill_n(filter.begin() + 2 * MASK_ROWS, MASK_ROWS, 0);
    ASSERT_NO_FATAL_FAILURE(check_filter_compaction(filter));
}

TEST(SelectionTest, EmptyFullAndSingleBit) {
    std::array<uint8_t, MASK_ROWS> flags {};
    check_selection(flags, 0);
    flags.fill(1);
    check_selection(flags, 0);
    check_selection(flags, 65536 - MASK_ROWS);
    for (size_t bit = 0; bit < flags.size(); ++bit) {
        flags.fill(0);
        flags[bit] = 1;
        check_selection(flags, 17);
        check_selection(flags, 65536 - MASK_ROWS);
    }
}

TEST(SelectionTest, ExhaustiveByteMasks) {
    for (size_t group = 0; group < MASK_ROWS; group += 8) {
        for (unsigned mask = 0; mask < 256; ++mask) {
            std::array<uint8_t, MASK_ROWS> flags {};
            for (unsigned bit = 0; bit < 8; ++bit) {
                flags[group + bit] = (mask >> bit) & 1;
            }
            check_selection(flags, 0);
            check_selection(flags, 65536 - MASK_ROWS);
        }
    }
}

TEST(SelectionTest, ExhaustiveMixedMasks) {
    for (unsigned mask = 0; mask < 65536; ++mask) {
        std::array<uint8_t, MASK_ROWS> flags {};
        for (size_t bit = 0; bit < MASK_ROWS; ++bit) {
            const unsigned pattern = bit < 16 ? mask : ~mask;
            flags[bit] = (pattern >> (bit % 16)) & 1;
        }
        check_selection(flags, 19);
    }
}

TEST(SelectionTest, ConsecutiveMasks) {
    constexpr size_t rows = 65536 - MASK_ROWS;
    std::mt19937 random(20261029);
    for (const unsigned rate : {0, 1, 5, 10, 50, 90, 99, 100}) {
        std::vector<uint8_t> flags(rows);
        std::vector<uint16_t> expected;
        for (size_t i = 0; i < rows; ++i) {
            flags[i] = random() % 100 < rate;
            if (flags[i]) {
                expected.push_back(i);
            }
        }
        std::vector<uint16_t> output(rows + 2, CANARY);
        size_t count = 0;
        for (size_t base = 0; base < rows; base += MASK_ROWS) {
            count += append_selected_indices(bytes_mask_to_bits_mask(flags.data() + base), base,
                                             output.data() + 1 + count);
        }
        ASSERT_EQ(count, expected.size());
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), output.begin() + 1));
        EXPECT_EQ(output.front(), CANARY);
        EXPECT_EQ(output.back(), CANARY);
    }
}

} // namespace doris::simd
