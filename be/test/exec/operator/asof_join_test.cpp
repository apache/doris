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
// Must precede exec/common/join_utils.h below. AsofIndexGroup::sort_and_finalize calls the
// global pdqsort, which ADL cannot reach from std::vector's iterators, so the name has to be
// visible where the template is defined rather than where it is instantiated. join_utils.h
// deliberately does not include it: core/column/column.h stopped pulling exec/sort/hybrid_sorter.h
// (pdqsort + timsort) out of 808 TUs, and production TUs reach join_utils.h through headers that
// already supply pdqsort. Only this test pays for it.
#include <pdqsort.h>

#include <array>
#include <functional>
#include <initializer_list>
#include <type_traits>
#include <utility>
#include <vector>

#include "core/column/column_vector.h"
#include "core/value/timestamp_ns_value.h"
#include "core/value/timestamptz_value.h"
#include "exec/common/asof_grouping.h"
#include "exec/common/hash_table/join_hash_table.h"
#include "exec/common/join_utils.h"

namespace doris {
static ColumnPtr make_int32_column(const std::vector<int32_t>& values) {
    auto col = ColumnInt32::create();
    for (auto v : values) {
        col->insert_value(v);
    }
    return col;
}

static ColumnPtr make_datev2_column(const std::vector<uint32_t>& values) {
    auto col = ColumnDateV2::create();
    for (auto v : values) {
        col->insert_value(v);
    }
    return col;
}

template <typename IntType>
static AsofIndexGroup<IntType> make_group(
        std::initializer_list<std::pair<IntType, uint32_t>> rows) {
    AsofIndexGroup<IntType> group;
    for (const auto& [value, row_idx] : rows) {
        group.add_row(value, row_idx);
    }
    group.sort_and_finalize();
    return group;
}

template <typename IntType>
static void expect_sorted(const DorisVector<IntType>& values) {
    for (size_t i = 1; i < values.size(); ++i) {
        EXPECT_LE(values[i - 1], values[i]);
    }
}

static bool contains_row(uint32_t row_idx, std::initializer_list<uint32_t> candidates) {
    for (uint32_t candidate : candidates) {
        if (candidate == row_idx) {
            return true;
        }
    }
    return false;
}

class AsofIndexGroupFinalizeTest : public ::testing::Test {};

TEST_F(AsofIndexGroupFinalizeTest, EmptyGroup) {
    AsofIndexGroup<uint32_t> group;
    group.sort_and_finalize();
    EXPECT_TRUE(group.entries.empty());
    EXPECT_TRUE(group.asof_values.empty());
    EXPECT_TRUE(group.row_indexes.empty());
}

TEST_F(AsofIndexGroupFinalizeTest, SortAndFinalizeBuildsSoA) {
    auto group = make_group<uint32_t>({{40, 1}, {10, 2}, {30, 3}, {20, 4}, {50, 5}});
    EXPECT_TRUE(group.entries.empty());
    EXPECT_EQ(group.asof_values, (DorisVector<uint32_t> {10, 20, 30, 40, 50}));
    EXPECT_EQ(group.row_indexes, (DorisVector<uint32_t> {2, 4, 3, 1, 5}));
    EXPECT_EQ(group.values_data(), group.asof_values.data());
}

TEST_F(AsofIndexGroupFinalizeTest, SortAndFinalizeRetainsValueRowAlignment) {
    std::vector<std::pair<uint32_t, uint32_t>> rows = {{30, 7}, {10, 2}, {30, 5}, {20, 9}, {10, 4}};
    AsofIndexGroup<uint32_t> group;
    for (const auto& [value, row_idx] : rows) {
        group.add_row(value, row_idx);
    }
    group.sort_and_finalize();

    EXPECT_TRUE(group.entries.empty());
    expect_sorted(group.asof_values);
    ASSERT_EQ(group.asof_values.size(), rows.size());
    ASSERT_EQ(group.row_indexes.size(), rows.size());
    for (size_t i = 0; i < group.row_indexes.size(); ++i) {
        bool found = false;
        for (const auto& [value, row_idx] : rows) {
            if (row_idx == group.row_indexes[i]) {
                EXPECT_EQ(value, group.asof_values[i]);
                found = true;
                break;
            }
        }
        EXPECT_TRUE(found);
    }
}

TEST_F(AsofIndexGroupFinalizeTest, SingleElementSkipsPdqsort) {
    auto group = make_group<uint32_t>({{42, 7}});
    EXPECT_TRUE(group.entries.empty());
    ASSERT_EQ(group.asof_values.size(), 1U);
    EXPECT_EQ(group.asof_values[0], 42U);
    EXPECT_EQ(group.row_indexes[0], 7U);
}

TEST_F(AsofIndexGroupFinalizeTest, DoubleFinalizeIsIdempotent) {
    auto group = make_group<uint32_t>({{20, 2}, {10, 1}});
    EXPECT_EQ(group.asof_values, (DorisVector<uint32_t> {10, 20}));
    group.sort_and_finalize();
    EXPECT_EQ(group.asof_values, (DorisVector<uint32_t> {10, 20}));
    EXPECT_EQ(group.row_indexes, (DorisVector<uint32_t> {1, 2}));
}

TEST_F(AsofIndexGroupFinalizeTest, UInt64GroupsAreSupported) {
    auto group =
            make_group<uint64_t>({{30000000003ULL, 3}, {10000000001ULL, 1}, {20000000002ULL, 2}});
    EXPECT_EQ(group.asof_values,
              (DorisVector<uint64_t> {10000000001ULL, 20000000002ULL, 30000000003ULL}));
    EXPECT_EQ(group.row_indexes, (DorisVector<uint32_t> {1, 2, 3}));
}

TEST(AsofDenseGroupingTest, EligibilityLimits) {
    constexpr uint32_t limit = 1U << 18;
    EXPECT_TRUE(use_dense_asof_grouping(limit, limit));
    EXPECT_FALSE(use_dense_asof_grouping(limit - 1, limit));
    EXPECT_FALSE(use_dense_asof_grouping(limit, limit + 1));
}

TEST(AsofIndexReservationTest, EntriesCoexistWithBothSearchArrays) {
    constexpr size_t rows = 1U << 18;
    using Group = AsofIndexGroup<uint64_t>;
    EXPECT_EQ(estimate_asof_index_bytes<uint64_t>(0, 0, false), 0);
    EXPECT_EQ(estimate_asof_index_bytes<uint64_t>(rows, 1, true),
              sizeof(Group) + rows * (sizeof(Group::Entry) + sizeof(uint64_t) + sizeof(uint32_t)));
    EXPECT_EQ(estimate_asof_index_bytes<uint32_t>(rows, 1, true),
              sizeof(AsofIndexGroup<uint32_t>) +
                      rows * (sizeof(AsofIndexGroup<uint32_t>::Entry) + 2 * sizeof(uint32_t)));
    // Dense grouping pre-reserves the exact group count, so non-power-of-two group counts
    // should not incur vector-doubling or reallocation growth slack.
    constexpr size_t dense_groups = (1U << 17) + 1;
    EXPECT_EQ(estimate_asof_index_bytes<uint64_t>(rows, dense_groups, true),
              dense_groups * sizeof(Group) +
                      rows * (sizeof(Group::Entry) + sizeof(uint64_t) + sizeof(uint32_t)));
}

TEST(AsofIndexReservationTest, HashedGroupsGrowPastCapacity) {
    // Appending a ninth key can leave both the eight- and sixteen-group
    // buffers live while the group objects move to the larger allocation.
    using Group = AsofIndexGroup<int64_t>;
    const auto bytes = estimate_asof_index_bytes<int64_t>(9, 9, false);
    EXPECT_GE(bytes, 24 * sizeof(Group) + 16 * 2 * sizeof(uint32_t) + 8 * sizeof(Group::Entry));
    EXPECT_GT(bytes, estimate_asof_index_bytes<int64_t>(9, 1, false));
    EXPECT_GT(estimate_asof_index_bytes<int64_t>(200000000, 1, true), UINT32_MAX);
}

TEST(AsofDenseGroupingTest, MatchesChainOrderAndSkipsGroupsWithOnlyNullTimes) {
    // Pad to the counting threshold with NULL equality keys. Bucket 6 is
    // reserved for NULL, and 0 is the out-of-range probe bucket.
    constexpr size_t rows = 1U << 18;
    std::vector<uint32_t> buckets {0, 3, 1, 3, 5, 1, 5, 3};
    buckets.resize(rows, 6);
    const std::array<uint64_t, 8> values {0, 40, 60, 40, 70, 20, 80, 50};
    std::vector<uint8_t> time_nulls {1, 0, 1, 0, 1, 0, 1, 0};
    time_nulls.resize(rows, 0);
    AsofIndexGroups<uint64_t> groups;
    JoinHashTable<uint32_t, std::hash<uint32_t>, true> table;
    table.prepare_build<TJoinOp::ASOF_LEFT_OUTER_JOIN>(rows, 8, true, 6);
    table.init_asof_build(nullptr, false);
    const auto bytes = table.get_byte_size();
    table.build_asof_groups(
            buckets, time_nulls.data(), [&](uint32_t row) { return values.at(row); }, groups);

    EXPECT_EQ(table.get_byte_size(), bytes);
    EXPECT_TRUE(table.asof_key_links.empty());
    // Bucket 5 only has NULL timestamps, so it does not allocate a group slot.
    EXPECT_EQ(table.get_first(), (DorisVector<uint32_t> {0, 1, 0, 2, 0, 0, 0, 0}));
    ASSERT_EQ(groups.size(), 2);
    EXPECT_EQ(groups.capacity(), 2U);
    ASSERT_EQ(groups[0].entries.size(), 1);
    EXPECT_EQ(groups[0].entries[0].row_index, 5);
    EXPECT_EQ(groups[0].entries[0].asof_value, 20);
    ASSERT_EQ(groups[1].entries.size(), 3);
    EXPECT_EQ(groups[1].entries[0].row_index, 7);
    EXPECT_EQ(groups[1].entries[1].row_index, 3);
    EXPECT_EQ(groups[1].entries[2].row_index, 1);
    EXPECT_EQ(groups[1].entries[0].asof_value, 50);
    EXPECT_EQ(groups[1].entries[1].asof_value, 40);
    EXPECT_EQ(groups[1].entries[2].asof_value, 40);
}

TEST(AsofDenseGroupingTest, NonNullableTimesAndHighKeys) {
    const std::array<uint32_t, 4> keys {0, UINT32_MAX, UINT32_MAX - 2, UINT32_MAX};
    const std::array<uint32_t, 4> buckets {0, 3, 1, 3};
    const std::array<int64_t, 4> values {0, -20, 10, -10};
    AsofIndexGroups<int64_t> groups;
    JoinHashTable<uint32_t, std::hash<uint32_t>, true> table;
    table.prepare_build<TJoinOp::ASOF_LEFT_INNER_JOIN>(keys.size(), 8, false, 4);
    table.init_asof_build(keys.data(), false);
    const auto bytes = table.get_byte_size();
    table.build_asof_groups(
            buckets, nullptr, [&](uint32_t row) { return values[row]; }, groups);
    EXPECT_EQ(table.get_byte_size(), bytes);
    EXPECT_TRUE(table.asof_key_links.empty());
    EXPECT_EQ(table.get_first(), (DorisVector<uint32_t> {0, 2, 0, 1, 0, 0}));
    ASSERT_EQ(groups.size(), 2);
    for (auto& group : groups) {
        group.sort_and_finalize();
    }
    EXPECT_EQ(groups[0].row_indexes, (DorisVector<uint32_t> {1, 3}));
    EXPECT_EQ(groups[0].asof_values, (DorisVector<int64_t> {-20, -10}));
    EXPECT_EQ(groups[1].row_indexes, (DorisVector<uint32_t> {2}));
}

TEST(AsofHashedGroupingTest, DistinctKeyLinksSurviveCollisionsAndSkipNullTimes) {
    // Bucket zero is a real hash bucket. NULL-time rows (row 5 for key 11 and
    // row 6 for key 31) are skipped without allocating empty groups or links.
    const std::array<uint32_t, 8> keys {0, 11, 21, 11, 21, 11, 31, 0};
    JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
    table.prepare_build<TJoinOp::ASOF_LEFT_OUTER_JOIN>(keys.size(), 8, true, 0);
    table.init_asof_build(keys.data(), false);
    const auto null_bucket = table.get_bucket_size();
    const std::array<uint32_t, 8> buckets {0, 0, 0, 0, 0, 0, 0, null_bucket};
    const std::array<uint8_t, 8> time_nulls {1, 0, 0, 0, 0, 1, 1, 0};
    const std::array<uint64_t, 8> values {0, 10, 11, 10, 12, 0, 99, 13};
    AsofIndexGroups<uint64_t> groups;
    const auto bytes = table.get_byte_size();
    table.asof_key_links.reserve(8); // Count spare capacity as well as the two live links.
    table.build_asof_groups(
            buckets, time_nulls.data(), [&](uint32_t row) { return values[row]; }, groups);
    ASSERT_EQ(groups.size(), 2);
    ASSERT_EQ(table.asof_key_links.size(), 2);
    EXPECT_EQ(table.get_byte_size(),
              bytes + table.asof_key_links.capacity() * sizeof(table.asof_key_links[0]));
    DorisVector<uint32_t> heads {0, null_bucket, table.no_match_bucket(null_bucket)};
    table.pre_build_idxs(heads);
    EXPECT_EQ(heads[1], 0);
    EXPECT_EQ(heads[2], 0);
    // Reverse scan encounters valid row 4 (key 21) first, then valid row 3 (key 11);
    // key 31 only has a NULL timestamp so it is absent from both links and groups.
    EXPECT_EQ(table.find_asof_group(heads[0], 21U), 1);
    EXPECT_EQ(table.find_asof_group(heads[0], 11U), 2);
    EXPECT_EQ(table.find_asof_group(heads[0], 31U), 0);
    ASSERT_EQ(groups[1].entries.size(), 2);
    EXPECT_EQ(groups[1].entries[0].row_index, 3);
    EXPECT_EQ(groups[1].entries[1].row_index, 1);
    groups[0].sort_and_finalize();
    EXPECT_EQ((groups[0].find_best_match<true, false>(11)), 2);
    EXPECT_EQ((groups[0].find_best_match<false, true>(11)), 4);
}

TEST(AsofHashedGroupingTest, AllNullTimesProduceNoGroups) {
    // Dense path: all rows have NULL timestamps -> zero groups, zero heads.
    {
        constexpr size_t rows = 1U << 18;
        std::vector<uint32_t> buckets(rows, 1);
        buckets[0] = 0;
        std::vector<uint8_t> time_nulls(rows, 1);
        AsofIndexGroups<uint64_t> groups;
        JoinHashTable<uint32_t, std::hash<uint32_t>, true> table;
        table.prepare_build<TJoinOp::ASOF_LEFT_OUTER_JOIN>(rows, 8, true, 4);
        table.init_asof_build(nullptr, true);
        table.build_asof_groups(
                buckets, time_nulls.data(), [](uint32_t) -> uint64_t { return 0; }, groups);
        EXPECT_TRUE(groups.empty());
        EXPECT_EQ(groups.capacity(), 0U);
        EXPECT_EQ(table.get_first(), (DorisVector<uint32_t>(table.get_first().size(), 0)));
    }
    // Hashed path with keep_null_key=true: all rows have NULL timestamps -> zero groups and links.
    {
        const std::array<uint32_t, 5> keys {0, 11, 21, 0, 11};
        JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
        table.prepare_build<TJoinOp::ASOF_LEFT_OUTER_JOIN>(keys.size(), 8, true, 0);
        table.init_asof_build(keys.data(), true);
        const auto null_bucket = table.get_bucket_size();
        const std::array<uint32_t, 5> buckets {0, 0, 0, null_bucket, 1};
        const std::array<uint8_t, 5> time_nulls {1, 1, 1, 1, 1};
        AsofIndexGroups<uint64_t> groups;
        table.build_asof_groups(
                buckets, time_nulls.data(), [](uint32_t) -> uint64_t { return 0; }, groups);
        EXPECT_TRUE(groups.empty());
        EXPECT_TRUE(table.asof_key_links.empty());
        EXPECT_EQ(table.get_first(), (DorisVector<uint32_t>(table.get_first().size(), 0)));
    }
}

TEST(AsofHashedGroupingTest, PreservesFirstEncounterOrderOnCollisions) {
    // Reverse scan visits hot key 11 first (row 5), then cold keys 31 (row 4) and 21 (row 3),
    // then earlier rows of 11 (rows 2 and 1). Appending new links at the tail keeps key 11 at
    // the bucket head so subsequent build rows and probes hit it on the first comparison.
    const std::array<uint32_t, 6> keys {0, 11, 11, 21, 31, 11};
    const std::array<uint32_t, 6> buckets {0, 0, 0, 0, 0, 0};
    JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
    table.prepare_build<TJoinOp::ASOF_LEFT_INNER_JOIN>(keys.size(), 8, false, 0);
    table.init_asof_build(keys.data(), false);
    AsofIndexGroups<uint32_t> groups;
    table.build_asof_groups(
            buckets, nullptr, [](uint32_t row) { return row * 10; }, groups);

    ASSERT_EQ(groups.size(), 3);
    ASSERT_EQ(table.asof_key_links.size(), 3);
    EXPECT_EQ(table.get_first()[0], 1U);
    EXPECT_EQ(table.asof_key_links[0].build_row, 5U);
    EXPECT_EQ(table.asof_key_links[0].next, 2U);
    EXPECT_EQ(table.asof_key_links[1].build_row, 4U);
    EXPECT_EQ(table.asof_key_links[1].next, 3U);
    EXPECT_EQ(table.asof_key_links[2].build_row, 3U);
    EXPECT_EQ(table.asof_key_links[2].next, 0U);
    EXPECT_EQ(table.find_asof_group(1U, 11U), 1U);
    EXPECT_EQ(table.find_asof_group(1U, 31U), 2U);
    EXPECT_EQ(table.find_asof_group(1U, 21U), 3U);
    EXPECT_EQ(table.find_asof_group(1U, 41U), 0U);
    ASSERT_EQ(groups[0].entries.size(), 3);
    EXPECT_EQ(groups[0].entries[0].row_index, 5U);
    EXPECT_EQ(groups[0].entries[1].row_index, 2U);
    EXPECT_EQ(groups[0].entries[2].row_index, 1U);
}

TEST(AsofHashedGroupingTest, NullSafeBucketIsSeparateFromZero) {
    const std::array<uint32_t, 4> keys {};
    JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
    table.prepare_build<TJoinOp::ASOF_LEFT_INNER_JOIN>(keys.size(), 8, true, 0);
    table.init_asof_build(keys.data(), true);
    const auto null_bucket = table.get_bucket_size();
    const std::array<uint32_t, 4> buckets {0, 0, null_bucket, null_bucket};
    AsofIndexGroups<uint32_t> groups;
    table.build_asof_groups(
            buckets, nullptr, [](uint32_t row) { return row; }, groups);
    ASSERT_EQ(groups.size(), 2);
    ASSERT_EQ(table.asof_key_links.size(), 2);
    const auto& heads = table.get_first();
    EXPECT_NE(heads[0], heads[null_bucket]);
    EXPECT_EQ(heads[1], 0);
    EXPECT_EQ(table.find_asof_group(heads[0], 0U), 2);
    EXPECT_EQ(table.find_asof_group(heads[null_bucket], 0U), 1);
    EXPECT_EQ(groups[0].entries.size(), 2);
    EXPECT_EQ(groups[1].entries.size(), 1);
}

TEST_F(AsofIndexGroupFinalizeTest, CountsRetainedCapacityAfterReleasingEntries) {
    AsofIndexGroups<uint64_t> groups;
    EXPECT_EQ(finalize_asof_groups(groups), 0);

    groups.reserve(4);
    groups.emplace_back().add_row(20, 1);
    groups.front().entries.reserve(16);
    groups.front().asof_values.reserve(3);
    groups.front().row_indexes.reserve(5);
    groups.emplace_back(); // All times for this key are NULL.

    const size_t bytes = finalize_asof_groups(groups);
    const auto& group = groups.front();
    EXPECT_EQ(group.entries.capacity(), 0);
    EXPECT_EQ(bytes, groups.capacity() * sizeof(AsofIndexGroup<uint64_t>) +
                             group.asof_values.capacity() * sizeof(uint64_t) +
                             group.row_indexes.capacity() * sizeof(uint32_t));
    EXPECT_EQ((group.find_best_match<true, false>(20)), 1);
}

class AsofIndexGroupBoundTest : public ::testing::Test {};

TEST_F(AsofIndexGroupBoundTest, EmptyGroupBoundReturnsZero) {
    AsofIndexGroup<uint32_t> group;
    group.sort_and_finalize();
    EXPECT_EQ(group.lower_bound(42), 0U);
    EXPECT_EQ(group.upper_bound(42), 0U);
}

TEST_F(AsofIndexGroupBoundTest, UInt64LowerAndUpperBound) {
    auto group = make_group<uint64_t>(
            {{10000000001ULL, 1}, {20000000002ULL, 2}, {20000000002ULL, 3}, {40000000004ULL, 4}});
    EXPECT_EQ(group.lower_bound(5000000000ULL), 0U);
    EXPECT_EQ(group.upper_bound(5000000000ULL), 0U);
    EXPECT_EQ(group.lower_bound(20000000002ULL), 1U);
    EXPECT_EQ(group.upper_bound(20000000002ULL), 3U);
    EXPECT_EQ(group.lower_bound(30000000000ULL), 3U);
    EXPECT_EQ(group.upper_bound(30000000000ULL), 3U);
    EXPECT_EQ(group.lower_bound(50000000000ULL), 4U);
    EXPECT_EQ(group.upper_bound(50000000000ULL), 4U);
}

TEST_F(AsofIndexGroupBoundTest, LowerAndUpperBoundRespectDuplicates) {
    auto group = make_group<uint32_t>({{10, 1}, {20, 2}, {20, 3}, {40, 4}});
    EXPECT_EQ(group.lower_bound(5), 0U);
    EXPECT_EQ(group.upper_bound(5), 0U);
    EXPECT_EQ(group.lower_bound(20), 1U);
    EXPECT_EQ(group.upper_bound(20), 3U);
    EXPECT_EQ(group.lower_bound(30), 3U);
    EXPECT_EQ(group.upper_bound(30), 3U);
    EXPECT_EQ(group.lower_bound(50), 4U);
    EXPECT_EQ(group.upper_bound(50), 4U);
}

class AsofIndexGroupMatchTest : public ::testing::Test {
protected:
    AsofIndexGroup<uint32_t> group;

    void SetUp() override {
        group = make_group<uint32_t>({{10, 1}, {20, 2}, {30, 3}, {40, 4}, {50, 5}});
    }
};

TEST_F(AsofIndexGroupMatchTest, FourInequalitiesAcrossRepresentativeValues) {
    struct MatchCase {
        uint32_t probe;
        uint32_t ge;
        uint32_t gt;
        uint32_t le;
        uint32_t lt;
    };
    std::vector<MatchCase> cases = {{5, 0, 0, 1, 1},  {10, 1, 0, 1, 2}, {25, 2, 2, 3, 3},
                                    {30, 3, 2, 3, 4}, {50, 5, 4, 5, 0}, {100, 5, 5, 0, 0}};

    for (const auto& test_case : cases) {
        EXPECT_EQ((group.template find_best_match<true, false>(test_case.probe)), test_case.ge);
        EXPECT_EQ((group.template find_best_match<true, true>(test_case.probe)), test_case.gt);
        EXPECT_EQ((group.template find_best_match<false, false>(test_case.probe)), test_case.le);
        EXPECT_EQ((group.template find_best_match<false, true>(test_case.probe)), test_case.lt);
    }
}

TEST_F(AsofIndexGroupMatchTest, SingleElementGroupAcrossAllModes) {
    auto single = make_group<uint32_t>({{30, 3}});
    EXPECT_EQ((single.template find_best_match<true, false>(30)), 3U);
    EXPECT_EQ((single.template find_best_match<true, false>(40)), 3U);
    EXPECT_EQ((single.template find_best_match<true, false>(20)), 0U);
    EXPECT_EQ((single.template find_best_match<true, true>(30)), 0U);
    EXPECT_EQ((single.template find_best_match<true, true>(40)), 3U);
    EXPECT_EQ((single.template find_best_match<false, false>(30)), 3U);
    EXPECT_EQ((single.template find_best_match<false, false>(20)), 3U);
    EXPECT_EQ((single.template find_best_match<false, false>(40)), 0U);
    EXPECT_EQ((single.template find_best_match<false, true>(30)), 0U);
    EXPECT_EQ((single.template find_best_match<false, true>(20)), 3U);
    EXPECT_EQ((single.template find_best_match<false, true>(40)), 0U);
}

TEST_F(AsofIndexGroupMatchTest, AllEqualValuesAcrossAllModes) {
    auto equal_group = make_group<uint32_t>({{30, 1}, {30, 2}, {30, 3}});

    uint32_t row = equal_group.template find_best_match<true, false>(30);
    EXPECT_TRUE(contains_row(row, {1, 2, 3}));
    EXPECT_EQ((equal_group.template find_best_match<true, true>(30)), 0U);

    row = equal_group.template find_best_match<true, false>(40);
    EXPECT_TRUE(contains_row(row, {1, 2, 3}));

    row = equal_group.template find_best_match<false, false>(30);
    EXPECT_TRUE(contains_row(row, {1, 2, 3}));

    EXPECT_EQ((equal_group.template find_best_match<false, true>(30)), 0U);

    row = equal_group.template find_best_match<false, false>(20);
    EXPECT_TRUE(contains_row(row, {1, 2, 3}));
}

TEST_F(AsofIndexGroupMatchTest, LargeGroupBinarySearch) {
    AsofIndexGroup<uint32_t> large_group;
    for (uint32_t i = 1; i <= 1000; ++i) {
        large_group.add_row(i * 2, i);
    }
    large_group.sort_and_finalize();

    EXPECT_EQ((large_group.template find_best_match<true, false>(1)), 0U);
    EXPECT_EQ((large_group.template find_best_match<true, false>(500)), 250U);
    EXPECT_EQ((large_group.template find_best_match<true, false>(999)), 499U);
    EXPECT_EQ((large_group.template find_best_match<true, false>(1000)), 500U);
    EXPECT_EQ((large_group.template find_best_match<true, false>(1001)), 500U);
    EXPECT_EQ((large_group.template find_best_match<true, false>(2000)), 1000U);
    EXPECT_EQ((large_group.template find_best_match<true, false>(2001)), 1000U);

    EXPECT_EQ((large_group.template find_best_match<false, false>(1)), 1U);
    EXPECT_EQ((large_group.template find_best_match<false, false>(999)), 500U);
    EXPECT_EQ((large_group.template find_best_match<false, false>(2001)), 0U);

    EXPECT_EQ((large_group.template find_best_match<true, true>(2)), 0U);
    EXPECT_EQ((large_group.template find_best_match<true, true>(500)), 249U);
    EXPECT_EQ((large_group.template find_best_match<true, true>(1000)), 499U);
    EXPECT_EQ((large_group.template find_best_match<true, true>(2000)), 999U);
    EXPECT_EQ((large_group.template find_best_match<true, true>(2001)), 1000U);

    EXPECT_EQ((large_group.template find_best_match<false, true>(1)), 1U);
    EXPECT_EQ((large_group.template find_best_match<false, true>(2)), 2U);
    EXPECT_EQ((large_group.template find_best_match<false, true>(999)), 500U);
    EXPECT_EQ((large_group.template find_best_match<false, true>(2000)), 0U);
    EXPECT_EQ((large_group.template find_best_match<false, true>(2001)), 0U);
}

TEST_F(AsofIndexGroupMatchTest, EmptyGroupFindBestMatchReturnsZero) {
    AsofIndexGroup<uint32_t> empty_group;
    empty_group.sort_and_finalize();
    EXPECT_EQ((empty_group.template find_best_match<true, false>(42)), 0U);
    EXPECT_EQ((empty_group.template find_best_match<true, true>(42)), 0U);
    EXPECT_EQ((empty_group.template find_best_match<false, false>(42)), 0U);
    EXPECT_EQ((empty_group.template find_best_match<false, true>(42)), 0U);
}

TEST_F(AsofIndexGroupMatchTest, UInt64FindBestMatch) {
    auto group64 = make_group<uint64_t>(
            {{10000000001ULL, 1}, {20000000002ULL, 2}, {30000000003ULL, 3}, {40000000004ULL, 4}});
    EXPECT_EQ((group64.template find_best_match<true, false>(25000000000ULL)), 2U);
    EXPECT_EQ((group64.template find_best_match<true, true>(30000000003ULL)), 2U);
    EXPECT_EQ((group64.template find_best_match<false, false>(25000000000ULL)), 3U);
    EXPECT_EQ((group64.template find_best_match<false, true>(40000000004ULL)), 0U);
}

TEST_F(AsofIndexGroupMatchTest, TimestampNsKeyPreservesNanoseconds) {
    auto group = make_group<int64_t>({{-1, 1}, {0, 2}, {1, 3}});
    EXPECT_EQ((group.template find_best_match<true, false>(0)), 2U);
    EXPECT_EQ((group.template find_best_match<true, true>(0)), 1U);
    EXPECT_EQ((group.template find_best_match<false, false>(0)), 2U);
    EXPECT_EQ((group.template find_best_match<false, true>(0)), 3U);
}

class AsofColumnDispatchTest : public ::testing::Test {};

TEST_F(AsofColumnDispatchTest, DateV2Dispatch) {
    auto col = make_datev2_column({1, 2, 3});
    bool dispatched_to_datev2 = false;
    asof_column_dispatch(col.get(), [&](const auto* typed_col) {
        if constexpr (std::is_same_v<std::decay_t<decltype(*typed_col)>, ColumnDateV2>) {
            dispatched_to_datev2 = true;
        }
    });
    EXPECT_TRUE(dispatched_to_datev2);
}

TEST_F(AsofColumnDispatchTest, DateTimeV2Dispatch) {
    auto col = ColumnDateTimeV2::create();
    uint64_t v1 = 1, v2 = 2;
    col->insert_data(reinterpret_cast<const char*>(&v1), 0);
    col->insert_data(reinterpret_cast<const char*>(&v2), 0);
    bool dispatched_to_dtv2 = false;
    asof_column_dispatch(col.get(), [&](const auto* typed_col) {
        if constexpr (std::is_same_v<std::decay_t<decltype(*typed_col)>, ColumnDateTimeV2>) {
            dispatched_to_dtv2 = true;
        }
    });
    EXPECT_TRUE(dispatched_to_dtv2);
}

TEST_F(AsofColumnDispatchTest, TimestampTZDispatch) {
    auto col = ColumnTimeStampTz::create();
    uint64_t v1 = 1, v2 = 2;
    col->insert_data(reinterpret_cast<const char*>(&v1), 0);
    col->insert_data(reinterpret_cast<const char*>(&v2), 0);
    bool dispatched_to_tstz = false;
    asof_column_dispatch(col.get(), [&](const auto* typed_col) {
        if constexpr (std::is_same_v<std::decay_t<decltype(*typed_col)>, ColumnTimeStampTz>) {
            dispatched_to_tstz = true;
        }
    });
    EXPECT_TRUE(dispatched_to_tstz);
}

TEST_F(AsofColumnDispatchTest, TimestampNsDispatch) {
    auto col = ColumnTimeStampNs::create();
    col->insert_value(TimeStampNsValue(1));
    bool dispatched_to_timestamp_ns = false;
    asof_column_dispatch(col.get(), [&](const auto* typed_col) {
        if constexpr (std::is_same_v<std::decay_t<decltype(*typed_col)>, ColumnTimeStampNs>) {
            dispatched_to_timestamp_ns = true;
        }
    });
    EXPECT_TRUE(dispatched_to_timestamp_ns);
}

TEST_F(AsofColumnDispatchTest, FallbackDispatch) {
    auto col = make_int32_column({1, 2, 3});
    bool dispatched_to_icol = false;
    asof_column_dispatch(col.get(), [&](const auto* typed_col) {
        if constexpr (std::is_same_v<std::decay_t<decltype(*typed_col)>, IColumn>) {
            dispatched_to_icol = true;
        }
    });
    EXPECT_TRUE(dispatched_to_icol);
}

class AsofJoinHelperTest : public ::testing::Test {};

TEST_F(AsofJoinHelperTest, IsAsofJoinRuntime) {
    EXPECT_TRUE(is_asof_join(TJoinOp::ASOF_LEFT_INNER_JOIN));
    EXPECT_TRUE(is_asof_join(TJoinOp::ASOF_LEFT_OUTER_JOIN));
    EXPECT_FALSE(is_asof_join(TJoinOp::INNER_JOIN));
    EXPECT_FALSE(is_asof_join(TJoinOp::LEFT_OUTER_JOIN));
}

TEST_F(AsofJoinHelperTest, IsAsofJoinCompileTime) {
    static_assert(is_asof_join_op_v<TJoinOp::ASOF_LEFT_INNER_JOIN>);
    static_assert(is_asof_join_op_v<TJoinOp::ASOF_LEFT_OUTER_JOIN>);
    static_assert(!is_asof_join_op_v<TJoinOp::INNER_JOIN>);
    static_assert(!is_asof_join_op_v<TJoinOp::LEFT_OUTER_JOIN>);

    static_assert(!is_asof_outer_join_op_v<TJoinOp::ASOF_LEFT_INNER_JOIN>);
    static_assert(is_asof_outer_join_op_v<TJoinOp::ASOF_LEFT_OUTER_JOIN>);
    static_assert(!is_asof_outer_join_op_v<TJoinOp::INNER_JOIN>);
}

class AsofIndexVariantTest : public ::testing::Test {};

TEST_F(AsofIndexVariantTest, MonostateIsDefault) {
    AsofIndexVariant variant;
    EXPECT_TRUE(std::holds_alternative<std::monostate>(variant));
}

TEST_F(AsofIndexVariantTest, EmplaceUint32Groups) {
    AsofIndexVariant variant;
    auto& groups = variant.emplace<AsofIndexGroups<uint32_t>>();
    groups.emplace_back();
    groups[0].add_row(10, 1);
    groups[0].sort_and_finalize();
    EXPECT_TRUE(std::holds_alternative<AsofIndexGroups<uint32_t>>(variant));
    EXPECT_EQ(std::get<AsofIndexGroups<uint32_t>>(variant)[0].asof_values[0], 10U);
}

TEST_F(AsofIndexVariantTest, EmplaceUint64Groups) {
    AsofIndexVariant variant;
    auto& groups = variant.emplace<AsofIndexGroups<uint64_t>>();
    groups.emplace_back();
    groups[0].add_row(99999999999ULL, 1);
    groups[0].sort_and_finalize();
    EXPECT_TRUE(std::holds_alternative<AsofIndexGroups<uint64_t>>(variant));
    EXPECT_EQ(std::get<AsofIndexGroups<uint64_t>>(variant)[0].asof_values[0], 99999999999ULL);
}

TEST_F(AsofIndexVariantTest, EmplaceInt64Groups) {
    AsofIndexVariant variant;
    auto& groups = variant.emplace<AsofIndexGroups<int64_t>>();
    groups.emplace_back();
    groups[0].add_row(-1, 1);
    groups[0].add_row(0, 2);
    groups[0].sort_and_finalize();
    EXPECT_TRUE(std::holds_alternative<AsofIndexGroups<int64_t>>(variant));
    EXPECT_EQ(std::get<AsofIndexGroups<int64_t>>(variant)[0].asof_values[0], -1);
}

} // namespace doris
