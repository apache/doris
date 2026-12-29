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
#include <array>
#include <cstdint>
#include <numeric>
#include <vector>

#include "format_v2/parquet/selection_mask_compaction.h"
#include "format_v2/parquet/selection_vector.h"
#include "runtime/thread_context.h"

namespace doris::format::parquet {
namespace {

TEST(ParquetSelectionCompactionTest, ChargesExpandedSelectionToQuery) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-selection");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto charged = [&] {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        return tracker->consumption();
    };
    const auto before = charged();
    for (int64_t rows : {8192, 65535}) {
        SelectionVector selection(rows);
        ASSERT_EQ(charged(), before);
        ASSERT_EQ(selection.append_mask(0, 0, 1ULL << 13), 1);
        EXPECT_EQ(charged() - before, 2 * rows);
        const uint8_t* filter = nullptr;
        ASSERT_TRUE(selection.materialize_filter(1, rows, &filter).ok());
        ASSERT_NE(filter, nullptr);
        ASSERT_EQ(filter[13], 1);
        EXPECT_EQ(charged() - before, 3 * rows);
    }
    EXPECT_EQ(charged(), before);
}

TEST(ParquetSelectionCompactionTest, ImplicitRowsAndVectorTail) {
    for (size_t count : {0, 1, 31, 32, 33, 63, 64, 65, 4097, 65535}) {
        SCOPED_TRACE(count);
        SelectionVector selection(count);
        std::vector<uint8_t> mask(std::max(count, size_t {1}), 0);
        std::vector<SelectionVector::Index> expected;
        for (size_t i = 0; i < count; ++i) {
            if (i % 7 < 3 && (i < 32 || i >= 64)) {
                mask[i] = i % 2 == 0 ? 0x80 : 2;
                expected.push_back(static_cast<SelectionVector::Index>(i));
            }
        }
        ASSERT_EQ(selection.compact_with_selection_filter(mask.data(), count), expected.size());
        ASSERT_TRUE(selection.verify(expected.size(), count).ok());
        for (size_t i = 0; i < expected.size(); ++i) {
            ASSERT_EQ(selection.get_index(i), expected[i]);
        }
    }
}

TEST(ParquetSelectionCompactionTest, InPlaceCascadeInvalidatesMaterializedMask) {
    constexpr size_t rows = 130;
    SelectionVector selection(rows);
    std::array<uint8_t, rows> row_mask {};
    for (size_t i = 0; i < rows; i += 2) {
        row_mask[i] = 1;
    }
    const size_t count = selection.compact_with_row_filter(row_mask.data(), rows);
    ASSERT_EQ(count, 65);
    const uint8_t* materialized = nullptr;
    ASSERT_TRUE(selection.materialize_filter(count, rows, &materialized).ok());
    ASSERT_TRUE(std::equal(row_mask.begin(), row_mask.end(), materialized));

    std::array<uint8_t, rows / 2> mask {};
    mask[3] = 1;
    std::fill(mask.begin() + 32, mask.end(), 0xFF);
    ASSERT_EQ(selection.compact_with_selection_filter(mask.data(), count), 34);
    ASSERT_TRUE(selection.materialize_filter(34, rows, &materialized).ok());
    for (size_t i = 0; i < rows; ++i) {
        ASSERT_EQ(materialized[i], i == 6 || (i >= 64 && i % 2 == 0)) << i;
    }
}

TEST(ParquetSelectionCompactionTest, PackedWordsKeepOnlySetRowsAcrossBatchResets) {
    SelectionVector selection(205);
    auto kept = selection.append_mask(0, 0, UINT64_MAX);
    EXPECT_EQ(kept, 64);
    EXPECT_FALSE(selection.is_set());
    kept = selection.append_mask(kept, 64, (uint64_t {1} << 63) | 2);
    kept = selection.append_mask(kept, 128, UINT64_MAX);
    kept = selection.append_mask(kept, 192, 0x1001);
    ASSERT_EQ(kept, 132);
    const uint8_t* filter = nullptr;
    ASSERT_TRUE(selection.materialize_filter(kept, 205, &filter).ok());
    ASSERT_NE(filter, nullptr);
    for (int i = 0; i < 205; ++i) {
        EXPECT_EQ(filter[i], i < 64 || i == 65 || (i >= 127 && i <= 192) || i == 204) << i;
    }

    selection.resize(205);
    EXPECT_EQ(selection.append_mask(0, 0, 0), 0);
    EXPECT_FALSE(selection.is_set());
    kept = selection.append_mask(0, 64, 0x80);
    ASSERT_EQ(kept, 1);
    ASSERT_TRUE(selection.materialize_filter(kept, 205, &filter).ok());
    ASSERT_NE(filter, nullptr);
    EXPECT_EQ(filter[71], 1);
    EXPECT_EQ(std::count(filter, filter + 205, 1), 1);
}

TEST(ParquetSelectionCompactionTest, DenseAndEmptySelections) {
    constexpr size_t rows = 65;
    SelectionVector selection(rows);
    std::array<uint8_t, rows> mask;
    mask.fill(1);
    ASSERT_EQ(selection.compact_with_selection_filter(mask.data(), rows), rows);
    const uint8_t* materialized = mask.data();
    ASSERT_TRUE(selection.materialize_filter(rows, rows, &materialized).ok());
    EXPECT_EQ(materialized, nullptr);

    mask.fill(0);
    ASSERT_EQ(selection.compact_with_selection_filter(mask.data(), rows), 0);
    ASSERT_TRUE(selection.materialize_filter(0, rows, &materialized).ok());
    EXPECT_TRUE(std::all_of(materialized, materialized + rows,
                            [](uint8_t value) { return value == 0; }));
}

TEST(ParquetSelectionCompactionTest, SimdPreservesBorrowedBufferAndUnsignedIndices) {
    if (!detail::supports_parquet_mask_compress()) {
        GTEST_SKIP() << "AVX-512 VBMI2 is unavailable";
    }
    constexpr size_t rows = 65;
    std::array<uint16_t, rows + 2> source;
    std::iota(source.begin(), source.end(), uint16_t {65000});
    std::array<uint8_t, rows> mask {};
    mask[4] = 0xFF;
    mask[64] = 1;

    const auto result = detail::compact_parquet_selection_mask(source.data() + 1, source.data() + 1,
                                                               mask.data(), mask.size());
    EXPECT_EQ(result.count, 2);
    EXPECT_FALSE(result.identity);
    EXPECT_EQ(source[0], 65000);
    EXPECT_EQ(source[1], 65005);
    EXPECT_EQ(source[2], 65065);
    EXPECT_EQ(source[3], 65003);
    EXPECT_EQ(source.back(), 65066);
}

} // namespace
} // namespace doris::format::parquet
