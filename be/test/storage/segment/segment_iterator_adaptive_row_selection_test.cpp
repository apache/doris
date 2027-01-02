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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>
#include <span>
#include <vector>

#include "storage/segment/adaptive_row_selection.h"

namespace doris::segment_v2 {
namespace {

using ReadMode = AdaptiveRowSelection::Mode;
using ReadPolicy = AdaptiveRowSelection::ReadPolicy;

TEST(AdaptiveRowSelectionTest, DenseExpressionReusesTheMaskUntilAnotherConsumerNeedsIds) {
    std::vector<rowid_t> candidates(4096);
    std::iota(candidates.begin(), candidates.end(), 100);
    AdaptiveRowSelection selection;
    selection.reset(candidates);
    IColumn::Filter filter(4096, 1);
    filter[11] = filter[2047] = filter[4000] = 0;
    const auto* original = filter.data();
    const auto& block_filter = selection.apply_filter(filter);
    EXPECT_EQ(4093, selection.size());
    EXPECT_EQ(original, block_filter.data());
    ASSERT_EQ(4096, block_filter.size());
    EXPECT_EQ(0, block_filter[11]);

    const auto plan = selection.plan(ReadPolicy::ADAPTIVE);
    ASSERT_EQ(ReadMode::RANGE_FILTER, plan.mode);
    EXPECT_EQ(100, plan.first);
    EXPECT_EQ(4096, plan.count);
    EXPECT_EQ(original, plan.filter->data());
    EXPECT_TRUE(selection._selector.empty());
    EXPECT_TRUE(selection._rowids.empty());
    const auto gather = selection.plan(ReadPolicy::ROWIDS_ONLY);
    ASSERT_EQ(ReadMode::ROWIDS, gather.mode);
    ASSERT_EQ(4093, gather.rowids.size());
    EXPECT_EQ(112, gather.rowids[11]);
    EXPECT_EQ(gather.rowids.data(), selection.rowids().data());
    EXPECT_EQ(plan.filter, selection.plan(ReadPolicy::ADAPTIVE).filter);
}

TEST(AdaptiveRowSelectionTest, PhysicalHolesAndTrimmedEnds) {
    AdaptiveRowSelection selection;
    const rowid_t candidates[] = {7, 10, 11, 12, 13, 15, 16, 17, 30};
    selection.reset(candidates);
    IColumn::Filter filter(9, 1);
    filter[0] = filter[8] = 0;
    selection.apply_filter(filter);
    const auto plan = selection.plan(ReadPolicy::ADAPTIVE);
    ASSERT_EQ(ReadMode::RANGE_FILTER, plan.mode);
    EXPECT_EQ(10, plan.first);
    ASSERT_EQ(8, plan.count);
    for (size_t i = 0; i < plan.count; ++i) {
        EXPECT_EQ(i != 4, (*plan.filter)[i]);
    }
    selection.keep_slice(4, 3);
    EXPECT_EQ(ReadMode::RANGE, selection.plan(ReadPolicy::ADAPTIVE).mode);
    EXPECT_EQ(15, selection.plan(ReadPolicy::ADAPTIVE).first);
    selection.keep_slice(0, 0);
    EXPECT_EQ(ReadMode::EMPTY, selection.plan(ReadPolicy::ADAPTIVE).mode);
    EXPECT_TRUE(selection.rowids().empty());
}

std::vector<rowid_t> rows_from_plan(const AdaptiveRowSelection::ReadPlan& plan) {
    if (plan.mode == ReadMode::ROWIDS) {
        return {plan.rowids.begin(), plan.rowids.end()};
    }
    std::vector<rowid_t> rows;
    for (size_t i = 0; i < plan.count; ++i) {
        if (!plan.filter || (*plan.filter)[i]) {
            rows.push_back(plan.first + static_cast<rowid_t>(i));
        }
    }
    return rows;
}

void check_mixed_predicate_rows(AdaptiveRowSelection& selection) {
    const auto plan = selection.plan(ReadPolicy::ADAPTIVE);
    ASSERT_EQ(ReadMode::ROWIDS, plan.mode);
    ASSERT_EQ(129, plan.rowids.size());
    EXPECT_EQ(101, plan.rowids[0]);
    EXPECT_EQ(104, plan.rowids[2]);
    EXPECT_EQ(229, plan.rowids[127]);
    EXPECT_EQ(355, plan.rowids[128]);
    const auto forced = selection.plan(ReadPolicy::PREFER_RANGE);
    ASSERT_EQ(ReadMode::RANGE_FILTER, forced.mode);
    EXPECT_TRUE(std::ranges::equal(plan.rowids, rows_from_plan(forced)));
}

TEST(AdaptiveRowSelectionTest, MixedPredicatesReplanAfterExpressionAndLimit) {
    std::vector<rowid_t> candidates(256);
    std::iota(candidates.begin(), candidates.end(), 100);
    AdaptiveRowSelection selection;
    selection.reset(candidates);
    selection.evaluate_vector_predicates([](bool* flags) {
        std::fill_n(flags, 256, true);
        flags[3] = false;
    });
    ASSERT_EQ(ReadMode::RANGE_FILTER, selection.plan(ReadPolicy::ADAPTIVE).mode);
    ASSERT_EQ(255, selection.rowids().size());
    IColumn::Filter filter(255, 0);
    std::fill(filter.begin() + 1, filter.begin() + 129, 1);
    filter[254] = 1;
    const auto& block_filter = selection.apply_filter(filter);
    ASSERT_EQ(129, selection.size());
    ASSERT_EQ(255, block_filter.size());
    EXPECT_EQ(1, block_filter[254]);
    ASSERT_NO_FATAL_FAILURE(check_mixed_predicate_rows(selection));
    selection.keep_slice(127, 2);
    EXPECT_EQ(229, selection.rowids()[0]);
    EXPECT_EQ(355, selection.rowids()[1]);
}

TEST(AdaptiveRowSelectionTest, VectorFlagsAndExpressionMasksProduceTheSameSelector) {
    std::vector<rowid_t> candidates(259);
    std::iota(candidates.begin(), candidates.end(), 77);
    AdaptiveRowSelection vector_rows;
    AdaptiveRowSelection expression_rows;
    vector_rows.reset(candidates);
    expression_rows.reset(candidates);
    IColumn::Filter mask(candidates.size(), 0);
    std::vector<uint16_t> indices;
    for (uint16_t i = 0; i < candidates.size(); ++i) {
        // Exercise empty, full and partial SIMD words and a scalar tail.
        if (i < 64 || (i >= 128 && i % 3 == 0) || i == 90) {
            mask[i] = 1;
            indices.push_back(i);
        }
    }
    vector_rows.evaluate_vector_predicates([&](bool* flags) { std::ranges::copy(mask, flags); });
    expression_rows.apply_filter(mask);
    for (auto* selection : {&vector_rows, &expression_rows}) {
        ASSERT_EQ(indices.size(), selection->size());
        EXPECT_TRUE(std::equal(indices.begin(), indices.end(), selection->selector()));
        selection->refine_selector([](uint16_t* sel, uint16_t n) {
            sel[0] = sel[n - 1];
            return uint16_t {1};
        });
        EXPECT_EQ(candidates.back(), selection->rowids()[0]);
    }
}

TEST(AdaptiveRowSelectionTest, SelectorUsesActivePrefixAndPreservesAllPassCache) {
    const rowid_t candidates[] = {10, 15, 20, 25, 30, 35};
    AdaptiveRowSelection selection;
    selection.reset(candidates);
    selection.evaluate_vector_predicates([](bool* flags) {
        std::fill_n(flags, 6, true);
        flags[0] = flags[3] = false;
    });
    const auto cached = selection.rowids();
    ASSERT_EQ(4, cached.size());
    IColumn::Filter all(4, 1);
    selection.apply_filter(all);
    EXPECT_EQ(4, selection.size());
    EXPECT_EQ(4, selection._rowids.size());

    IColumn::Filter partial {0, 1, 0, 1};
    selection.apply_filter(partial);
    ASSERT_EQ(2, selection.size());
    EXPECT_EQ(2, selection.selector()[0]);
    EXPECT_EQ(5, selection.selector()[1]);
    EXPECT_EQ(20, selection.rowids()[0]);
    EXPECT_EQ(35, selection.rowids()[1]);

    IColumn::Filter empty(2, 0);
    selection.apply_filter(empty);
    EXPECT_EQ(0, selection.size());
    EXPECT_TRUE(selection.rowids().empty());
}

TEST(AdaptiveRowSelectionTest, ShortCircuitClearsCachedSelection) {
    const rowid_t candidates[] = {10, 11, 12};
    AdaptiveRowSelection selection;
    selection.reset(candidates);
    IColumn::Filter first {1, 0, 1};
    selection.apply_filter(first);
    ASSERT_EQ(2, selection.rowids().size());
    IColumn::Filter empty(2, 0);
    const auto& block_filter = selection.apply_filter(empty, true);
    EXPECT_EQ(2, block_filter.size());
    EXPECT_EQ(0, selection.size());
    EXPECT_EQ(ReadMode::EMPTY, selection.plan(ReadPolicy::ADAPTIVE).mode);
    EXPECT_TRUE(selection.rowids().empty());
}

TEST(AdaptiveRowSelectionTest, SpanAndBatchBoundaries) {
    AdaptiveRowSelection selection;
    const rowid_t extremes[] = {0, std::numeric_limits<rowid_t>::max()};
    selection.reset(extremes);
    EXPECT_EQ(ReadMode::ROWIDS, selection.plan(ReadPolicy::ADAPTIVE).mode);
    EXPECT_EQ(ReadMode::ROWIDS, selection.plan(ReadPolicy::PREFER_RANGE).mode);
    std::vector<rowid_t> candidates(std::numeric_limits<uint16_t>::max());
    std::iota(candidates.begin(), candidates.end(), 0);
    candidates.back()++;
    selection.reset(candidates);
    EXPECT_EQ(ReadMode::ROWIDS, selection.plan(ReadPolicy::ADAPTIVE).mode);
    selection.keep_slice(0, candidates.size() - 1);
    EXPECT_EQ(ReadMode::RANGE, selection.plan(ReadPolicy::ADAPTIVE).mode);
    EXPECT_EQ(candidates.size() - 1, selection.plan(ReadPolicy::ADAPTIVE).count);
}

void check_composed_masks(AdaptiveRowSelection& selection, const IColumn::Filter& first,
                          IColumn::Filter& second, unsigned pattern,
                          const std::vector<rowid_t>& expected) {
    IColumn::Filter first_mask(first.begin(), first.end());
    selection.apply_filter(first_mask);
    const size_t count = second.size();
    ASSERT_EQ(count, selection.size());
    const auto& block_filter = selection.apply_filter(second);
    ASSERT_EQ(expected.size(), selection.size());
    ASSERT_EQ(count, block_filter.size());
    for (size_t i = 0; i < count; ++i) {
        ASSERT_EQ((pattern >> i) & 1, block_filter[i]);
    }
    ASSERT_EQ(expected, rows_from_plan(selection.plan(ReadPolicy::ADAPTIVE)));
    ASSERT_TRUE(std::ranges::equal(expected, selection.rowids()));
}

// Compare the actual read plans against a scalar scan over every pair of masks.
TEST(AdaptiveRowSelectionTest, ComposedFiltersPreserveCandidateOrder) {
    const rowid_t candidates[] = {10, 11, 13, 14, 15, 16, 17, 18};
    AdaptiveRowSelection selection;
    for (unsigned a = 0; a < 256; ++a) {
        IColumn::Filter first(8, 0);
        uint16_t count = 0;
        for (size_t i = 0; i < 8; ++i) {
            first[i] = (a >> i) & 1;
            count += first[i];
        }
        for (unsigned b = 0; b < (1U << count); ++b) {
            selection.reset(candidates);
            IColumn::Filter second(count, 0);
            std::vector<rowid_t> expected;
            unsigned pos = 0;
            for (size_t i = 0; i < 8; ++i) {
                if (first[i]) {
                    second[pos] = (b >> pos) & 1;
                    if (second[pos++]) {
                        expected.push_back(candidates[i]);
                    }
                }
            }
            SCOPED_TRACE(::testing::Message() << a << " " << b);
            ASSERT_NO_FATAL_FAILURE(check_composed_masks(selection, first, second, b, expected));
        }
    }
}

} // namespace
} // namespace doris::segment_v2
