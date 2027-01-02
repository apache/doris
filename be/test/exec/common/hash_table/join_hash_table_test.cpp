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

#include <array>
#include <cstdint>
#include <functional>
#include <tuple>

namespace doris {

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

TEST(JoinHashTableTest, DirectMappingLeftSemiAntiSkipKeyCompare) {
    JoinHashTable<uint32_t, std::hash<uint32_t>, true> table;
    // Domain [10, 13] -> buckets 1..4; bucket 0 is out-of-range, bucket 5 is NULL.
    const std::array<uint32_t, 4> build_keys = {0, 10, 12, 12};
    const std::array<uint32_t, 4> build_buckets = {0, 1, 3, 3};
    table.prepare_build<TJoinOp::LEFT_SEMI_JOIN>(build_keys.size(), 8, false, 5);
    table.build(build_keys.data(), build_buckets.data(), static_cast<uint32_t>(build_keys.size()),
                false);

    // Intentionally use probe keys that differ from build_keys to verify DirectMapping
    // relies on bucket lookup alone without dereferencing build_keys/next.
    const std::array<uint32_t, 6> probe_keys = {0, 99, 11, 88, 13, 77};
    const std::array<uint32_t, 6> build_idx_map = {
            table.get_first()[0], table.get_first()[1], table.get_first()[2],
            table.get_first()[3], table.get_first()[4], table.get_first()[5]};
    const std::array<uint8_t, 6> probe_null_map = {0, 0, 0, 0, 0, 1};
    bool probe_visited = false;
    std::array<uint32_t, 6> build_idxs = {};

    {
        std::array<uint32_t, 6> probe_idxs = {};
        const auto [probe_idx, build_idx, matched_cnt] = table.find_batch<TJoinOp::LEFT_SEMI_JOIN>(
                probe_keys.data(), build_idx_map.data(), 0, 0, static_cast<int>(probe_keys.size()),
                probe_idxs.data(), probe_visited, build_idxs.data(), nullptr, false, false, false);
        EXPECT_EQ(6, probe_idx);
        EXPECT_EQ(0U, build_idx);
        ASSERT_EQ(2U, matched_cnt);
        EXPECT_EQ(1U, probe_idxs[0]);
        EXPECT_EQ(3U, probe_idxs[1]);
    }

    {
        std::array<uint32_t, 6> probe_idxs = {};
        const auto [probe_idx, build_idx, matched_cnt] = table.find_batch<TJoinOp::LEFT_ANTI_JOIN>(
                probe_keys.data(), build_idx_map.data(), 0, 0, static_cast<int>(probe_keys.size()),
                probe_idxs.data(), probe_visited, build_idxs.data(), probe_null_map.data(), false,
                false, false);
        EXPECT_EQ(6, probe_idx);
        EXPECT_EQ(0U, build_idx);
        ASSERT_EQ(4U, matched_cnt);
        EXPECT_EQ(0U, probe_idxs[0]);
        EXPECT_EQ(2U, probe_idxs[1]);
        EXPECT_EQ(4U, probe_idxs[2]);
        EXPECT_EQ(5U, probe_idxs[3]);
    }

    {
        std::array<uint32_t, 6> probe_idxs = {};
        const auto [probe_idx, build_idx, matched_cnt] =
                table.find_batch<TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN>(
                        probe_keys.data(), build_idx_map.data(), 0, 0,
                        static_cast<int>(probe_keys.size()), probe_idxs.data(), probe_visited,
                        build_idxs.data(), probe_null_map.data(), false, false, false);
        EXPECT_EQ(6, probe_idx);
        EXPECT_EQ(0U, build_idx);
        ASSERT_EQ(3U, matched_cnt);
        EXPECT_EQ(0U, probe_idxs[0]);
        EXPECT_EQ(2U, probe_idxs[1]);
        EXPECT_EQ(4U, probe_idxs[2]);
    }
}

TEST(JoinHashTableTest, DirectMappingLeftSemiMatchesNullWhenKeepNullKey) {
    JoinHashTable<uint32_t, std::hash<uint32_t>, true> table;
    const std::array<uint32_t, 3> build_keys = {0, 10, 0};
    const std::array<uint32_t, 3> build_buckets = {0, 1, 5};
    table.prepare_build<TJoinOp::LEFT_SEMI_JOIN>(build_keys.size(), 8, true, 5);
    table.build(build_keys.data(), build_buckets.data(), static_cast<uint32_t>(build_keys.size()),
                true);

    const std::array<uint32_t, 3> probe_keys = {0, 99, 0};
    const std::array<uint32_t, 3> build_idx_map = {table.get_first()[0], table.get_first()[1],
                                                   table.get_first()[5]};
    const std::array<uint8_t, 3> probe_null_map = {0, 0, 1};
    bool probe_visited = false;
    std::array<uint32_t, 3> probe_idxs = {};
    std::array<uint32_t, 3> build_idxs = {};

    const auto [probe_idx, build_idx, matched_cnt] = table.find_batch<TJoinOp::LEFT_SEMI_JOIN>(
            probe_keys.data(), build_idx_map.data(), 0, 0, static_cast<int>(probe_keys.size()),
            probe_idxs.data(), probe_visited, build_idxs.data(), probe_null_map.data(), false,
            false, false);
    EXPECT_EQ(3, probe_idx);
    EXPECT_EQ(0U, build_idx);
    ASSERT_EQ(2U, matched_cnt);
    EXPECT_EQ(1U, probe_idxs[0]);
    EXPECT_EQ(2U, probe_idxs[1]);
}

} // namespace doris
