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

#include "exec/common/hash_table/join_hash_table.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <functional>
#include <tuple>
#include <vector>

namespace doris {

template <TJoinOp::type Op>
static auto probe_right_half_join(JoinHashTable<uint32_t, std::hash<uint32_t>, false>& table,
                                  const std::vector<uint32_t>& keys,
                                  const std::vector<uint32_t>& heads, int probe_idx = 0,
                                  uint32_t build_idx = 0) {
    bool probe_visited = false;
    return table.template find_batch<Op>(keys.data(), heads.data(), probe_idx, build_idx,
                                         static_cast<int>(keys.size()), nullptr, probe_visited,
                                         nullptr, nullptr, false, false, false);
}

TEST(JoinHashTableTest, RightAntiResumesInsideCollidingChain) {
    JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
    // Each probe follows 1024 links after the head. The last probe matches only
    // the tail of the chain, just beyond the first pull's work budget.
    constexpr int rows = 1026;
    table.prepare_build<TJoinOp::RIGHT_ANTI_JOIN>(rows, 512, false, 0);
    std::vector<uint32_t> build_keys(rows, 1);
    build_keys[1] = 1 + table.get_bucket_size();
    build_keys[2] = 1 + 2 * table.get_bucket_size();
    std::vector<uint32_t> buckets(rows, 1);
    table.build(build_keys.data(), buckets.data(), rows, false);
    std::vector<uint32_t> keys(256, 1);
    keys.back() = build_keys[1];
    std::vector<uint32_t> heads(keys.size(), table.get_first()[1]);

    const auto [p, b, count] = probe_right_half_join<TJoinOp::RIGHT_ANTI_JOIN>(table, keys, heads);
    ASSERT_EQ(255, p);
    ASSERT_EQ(1, b);
    EXPECT_EQ(0, count);
    const auto& visited = table.get_visited();
    EXPECT_EQ(0, visited[1]);
    EXPECT_TRUE(std::all_of(visited.begin() + 3, visited.end(), [](auto v) { return v == 1; }));

    EXPECT_EQ((std::tuple {256, 0U, 0U}),
              probe_right_half_join<TJoinOp::RIGHT_ANTI_JOIN>(table, keys, heads, p, b));
    EXPECT_EQ(1, visited[1]);
    EXPECT_EQ(0, visited[2]);
}

TEST(JoinHashTableTest, RightSemiResumesOneLongChainAcrossMultiplePulls) {
    JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
    constexpr int limit = 1 << 18;
    constexpr int rows = 2 * limit + 2;
    table.prepare_build<TJoinOp::RIGHT_SEMI_JOIN>(rows, 512, false, 0);
    std::vector<uint32_t> build_keys(rows, 1);
    std::vector<uint32_t> buckets(rows, 1);
    table.build(build_keys.data(), buckets.data(), rows, false);
    const std::vector<uint32_t> keys = {1};
    const std::vector<uint32_t> heads = {table.get_first()[1]};
    const auto& visited = table.get_visited();

    int p = 0;
    uint32_t b = 0;
    uint32_t count = 0;
    for (uint32_t expected : {limit + 1, 1}) {
        std::tie(p, b, count) =
                probe_right_half_join<TJoinOp::RIGHT_SEMI_JOIN>(table, keys, heads, p, b);
        ASSERT_EQ(0, p);
        ASSERT_EQ(expected, b);
        EXPECT_EQ(0, count);
        EXPECT_EQ(0, visited[b]);
        EXPECT_EQ(1, visited[b + 1]);
    }
    EXPECT_EQ((std::tuple {1, 0U, 0U}),
              probe_right_half_join<TJoinOp::RIGHT_SEMI_JOIN>(table, keys, heads, p, b));
    EXPECT_TRUE(std::all_of(visited.begin() + 1, visited.end(), [](auto v) { return v == 1; }));
}

TEST(JoinHashTableTest, RightSemiBoundsMissesAndResumesAtNextRow) {
    JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
    table.prepare_build<TJoinOp::RIGHT_SEMI_JOIN>(2, 512, false, 0);
    const std::array<uint32_t, 2> build_keys = {0, 1};
    const std::array<uint32_t, 2> buckets = {0, 1};
    table.build(build_keys.data(), buckets.data(), 2, false);
    constexpr int limit = 1 << 18;
    std::vector<uint32_t> keys(limit + 1, 0);
    std::vector<uint32_t> heads(limit + 1, 0);
    keys.back() = 1;
    heads.back() = table.get_first()[1];

    const auto [p, b, count] = probe_right_half_join<TJoinOp::RIGHT_SEMI_JOIN>(table, keys, heads);
    ASSERT_EQ(limit, p);
    EXPECT_EQ(0, b);
    EXPECT_EQ(0, count);
    EXPECT_EQ(0, table.get_visited()[1]);
    EXPECT_EQ((std::tuple {limit + 1, 0U, 0U}),
              probe_right_half_join<TJoinOp::RIGHT_SEMI_JOIN>(table, keys, heads, p, b));
    EXPECT_EQ(1, table.get_visited()[1]);
}

TEST(JoinHashTableTest, NullAwareOtherConjunctSentinelResetsNullFlag) {
    JoinHashTable<uint32_t, std::hash<uint32_t>, false> table;
    table.prepare_build<TJoinOp::NULL_AWARE_LEFT_SEMI_JOIN>(2, 8, false, 0);

    const std::array<uint32_t, 2> build_keys = {0, 7};
    const std::array<uint32_t, 2> build_buckets = {
            0, table.hash(build_keys[1]) & (table.get_bucket_size() - 1)};
    table.build(build_keys.data(), build_buckets.data(), build_keys.size(), false);

    const std::array<uint32_t, 1> probe_keys = {42};
    const uint32_t probe_bucket = table.hash(probe_keys[0]) & (table.get_bucket_size() - 1);
    const std::array<uint32_t, 1> build_idx_map = {table.get_first()[probe_bucket]};
    std::array<uint32_t, 9> probe_idxs = {};
    std::array<uint32_t, 9> build_idxs = {};
    std::array<uint8_t, 9> null_flags = {};
    null_flags[0] = 1; // A previous NULL-key probe left a NULL mark at this output position.

    const auto [probe_idx, build_idx, matched_cnt, picking_null_keys] =
            table.find_null_aware_with_other_conjuncts(
                    probe_keys.data(), build_idx_map.data(), 0, 0, probe_keys.size(),
                    probe_idxs.data(), build_idxs.data(), null_flags.data(), false, nullptr);

    EXPECT_EQ(1, probe_idx);
    EXPECT_EQ(0, build_idx);
    ASSERT_EQ(1, matched_cnt);
    EXPECT_FALSE(picking_null_keys);
    EXPECT_EQ(0, probe_idxs[0]);
    EXPECT_EQ(0, build_idxs[0]);
    EXPECT_EQ(0, null_flags[0]);
}

} // namespace doris
