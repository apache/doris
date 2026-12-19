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

#include "core/block/block.h"
#include "format_v2/parquet/parquet_scan.h"
#include "format_v2/parquet/selection_mask_compaction.h"
#include "format_v2/parquet/selection_vector.h"

namespace doris::format::parquet {
namespace {

TEST(ParquetSelectionCompactionTest, RowMaskPrunesEmptyGranulesWithoutFragmentingSurvivors) {
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->matching_rows = std::make_shared<roaring::Roaring>();
    ctx->base_granule = 1;
    ctx->filter_result = std::make_shared<std::vector<bool>>(4, false);
    auto plan = std::make_shared<RowGroupScanPlan>();
    auto& group = plan->row_groups.emplace_back();
    group.first_file_row = 2043;
    group.row_group_rows = 8200;
    group.selected_ranges = {{.start = 0, .length = 8200}};
    // Adjacent granules contain hits at their common boundary. Both partial
    // edges of the group extend beyond the cached rows and must survive.
    (*ctx->filter_result)[1] = true;
    (*ctx->filter_result)[2] = true;
    ctx->matching_rows->add(6143);
    ctx->matching_rows->add(6144);
    ParquetScanScheduler scheduler;
    scheduler.set_plan(plan);
    scheduler.set_condition_cache_context(ctx);
    ASSERT_EQ(plan->row_groups.size(), 1);
    const auto& ranges = plan->row_groups.front().selected_ranges;
    ASSERT_EQ(ranges.size(), 3);
    EXPECT_EQ(ranges[0].start, 0);
    EXPECT_EQ(ranges[0].length, 5);
    EXPECT_EQ(ranges[1].start, 4096 - 2043);
    EXPECT_EQ(ranges[1].length, 4096);
    EXPECT_EQ(ranges[2].start, 10240 - 2043);
    EXPECT_EQ(ranges[2].length, 3);
    // The parent can still hand this group off to a child.
    EXPECT_EQ(scheduler.condition_cache_filtered_rows(), 0);
    EXPECT_EQ(scheduler._pending_cache_filtered_rows, 4096);

    auto empty = std::make_shared<RowGroupScanPlan>();
    auto& rejected = empty->row_groups.emplace_back();
    rejected.first_file_row = 2048;
    rejected.row_group_rows = 2048;
    rejected.selected_ranges = {{.start = 0, .length = 2048}};
    scheduler.set_plan(empty);
    scheduler.set_condition_cache_context(ctx);
    EXPECT_TRUE(scheduler.empty());
    EXPECT_EQ(scheduler.condition_cache_filtered_rows(), 2048);
    EXPECT_EQ(scheduler._pending_cache_filtered_rows, 0);
}

TEST(ParquetSelectionCompactionTest, SparseRowGroupsKeepLastSurvivorAcrossCacheHit) {
    constexpr int64_t granule = ConditionCacheContext::GRANULE_SIZE;
    constexpr int64_t rows = 1024 * granule;
    auto make_plan = [] {
        auto plan = std::make_shared<RowGroupScanPlan>();
        for (int i : {0, 2}) {
            auto& group = plan->row_groups.emplace_back();
            group.first_file_row = i * rows;
            group.row_group_rows = rows;
            group.selected_ranges = {{.start = 0, .length = rows}};
        }
        return plan;
    };

    for (bool exact : {false, true}) {
        auto ctx = std::make_shared<ConditionCacheContext>();
        // Two retained groups and one guard bit. The middle group was pruned.
        ctx->filter_result = std::make_shared<std::vector<bool>>(2049, false);
        if (exact) {
            ctx->matching_rows = std::make_shared<roaring::Roaring>();
        }
        ParquetScanScheduler writer;
        writer.set_plan(make_plan());
        writer.set_condition_cache_context(ctx);
        SelectionVector selection(1);
        writer.mark_condition_cache_granules(selection, 1, 0);
        writer.mark_condition_cache_granules(selection, 1, 3 * rows - 1);

        // A sibling extends the coarse bitmap. No valid position may become false.
        ctx->filter_result->resize(3073, false);
        ctx->filter_result->back() = true;
        ctx->is_hit = true;
        auto hit = make_plan();
        ParquetScanScheduler reader;
        reader.set_plan(hit);
        reader.set_condition_cache_context(ctx);
        ASSERT_EQ(hit->row_groups.size(), 2);
        const auto& ranges = hit->row_groups.back().selected_ranges;
        ASSERT_EQ(ranges.size(), 1);
        EXPECT_EQ(ranges.front().start, rows - granule);
        EXPECT_EQ(ranges.front().length, granule);
        EXPECT_EQ(ctx->num_granules, 3072);
        if (exact) {
            ASSERT_NE(ctx->matching_rows, nullptr);
            EXPECT_TRUE(ctx->matching_rows->contains(static_cast<uint32_t>(3 * rows - 1)));
        }
    }
}

TEST(ParquetSelectionCompactionTest, EmptyCachedBatchSkipsOnceWithoutRefiltering) {
    struct Cursor : ParquetColumnReader {
        int64_t skipped = 0;
        Status read(int64_t, MutableColumnPtr&, int64_t*) override {
            return Status::InternalError("Unexpected value read");
        }
        Status skip(int64_t rows) override {
            skipped += rows;
            return Status::OK();
        }
    };
    ParquetScanScheduler scheduler;
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->matching_rows = std::make_shared<roaring::Roaring>();
    ctx->filter_result = std::make_shared<std::vector<bool>>(32, false);
    scheduler._condition_cache_ctx = ctx;
    FileScanRequest request;
    request.predicate_columns.push_back(LocalColumnIndex::local(0));
    request.local_positions.emplace(LocalColumnId(0), LocalIndex(0));
    auto reader = std::make_unique<Cursor>();
    auto* cursor = reader.get();
    scheduler._current_predicate_columns.emplace(LocalColumnId(0), std::move(reader));
    SelectionVector selection(32);
    uint16_t kept = 32;
    int64_t filtered = 0;
    bool compact = false;
    Block block;
    ASSERT_TRUE(scheduler
                        .read_filter_columns(32, request, &block, &selection, &kept, &filtered,
                                             &compact)
                        .ok());
    EXPECT_EQ(kept, 0);
    EXPECT_EQ(cursor->skipped, 32);
    EXPECT_TRUE(compact);
    EXPECT_EQ(scheduler.condition_cache_filtered_rows(), 32);
}

TEST(ParquetSelectionCompactionTest, CachedSelectionUsesFileCoordinatesAndKeepsUnknownRows) {
    ConditionCacheContext ctx;
    constexpr int64_t granule = ConditionCacheContext::GRANULE_SIZE;
    ctx.is_hit = true;
    ctx.base_granule = 10003;
    ctx.filter_result = std::make_shared<std::vector<bool>>(20, true);
    IColumn::Filter scratch;
    SelectionVector selection;
    for (const uint16_t count : std::array<uint16_t, 6> {1, 31, 32, 255, 8192, 32768}) {
        const int64_t first = ctx.base_granule * granule + 61;
        for (size_t stride : {0, 1, 7, 103}) {
            ctx.matching_rows = std::make_shared<roaring::Roaring>();
            std::vector<size_t> expected;
            for (size_t row = 0; row < count; ++row) {
                const bool keep = stride && row % stride == 0;
                if (keep) {
                    ctx.matching_rows->add(static_cast<uint32_t>(first + row));
                    expected.push_back(row);
                }
            }
            selection.resize(count);
            const auto kept = detail::select_cached_rows(ctx, first, count, &selection, &scratch);
            ASSERT_EQ(kept, expected.size());
            for (size_t i = 0; i < kept; ++i) {
                EXPECT_EQ(selection.get_index(i), expected[i]);
            }
        }
        for (auto start :
             {ctx.base_granule * granule - 1, (ctx.base_granule + 20) * granule + 1 - count,
              (int64_t {1} << 32) + 1 - count}) {
            selection.resize(count);
            EXPECT_EQ(detail::select_cached_rows(ctx, start, count, &selection, &scratch), count);
            EXPECT_FALSE(selection.is_set());
        }
    }
}

TEST(ParquetSelectionCompactionTest, CachedRowsMergeChildrenAndKeepLastUint32) {
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->base_granule = UINT32_MAX / ConditionCacheContext::GRANULE_SIZE;
    ctx->filter_result = std::make_shared<std::vector<bool>>(1, false);
    ctx->matching_rows = std::make_shared<roaring::Roaring>();
    ParquetScanScheduler scheduler;
    scheduler._condition_cache_ctx = ctx;
    SelectionVector selection(3);
    scheduler.mark_condition_cache_granules(selection, 3, UINT32_MAX - 2);
    ASSERT_TRUE(ctx->filter_result->front());
    roaring::Roaring other;
    other.add(UINT32_MAX - 8);
    other.add(UINT32_MAX - 2);
    *ctx->matching_rows |= other;
    ctx->is_hit = true;
    IColumn::Filter scratch;
    selection.resize(9);
    ASSERT_EQ(detail::select_cached_rows(*ctx, UINT32_MAX - 8, 9, &selection, &scratch), 4);
    EXPECT_EQ(selection.get_index(0), 0);
    EXPECT_EQ(selection.get_index(1), 6);
    EXPECT_EQ(selection.get_index(2), 7);
    EXPECT_EQ(selection.get_index(3), 8);
    selection.resize(9);
    EXPECT_EQ(detail::select_cached_rows(*ctx, UINT32_MAX - 7, 9, &selection, &scratch), 9);
    EXPECT_FALSE(selection.is_set());
    ctx->matching_rows.reset();
    EXPECT_EQ(detail::select_cached_rows(*ctx, UINT32_MAX - 8, 9, &selection, &scratch), 9);
    EXPECT_FALSE(selection.is_set());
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
