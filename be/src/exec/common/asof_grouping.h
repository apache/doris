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

#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "exec/common/join_op_utils.h"

namespace doris {

inline bool use_dense_asof_grouping(size_t rows, uint32_t bucket_size, bool has_null_key) {
    // Limit the two 32-bit bucket arrays to 2 MiB and use the extra scan on large inputs.
    constexpr uint32_t MAX_BUCKETS = 1U << 18;
    constexpr size_t MIN_ROWS = 1U << 18;
    return rows >= MIN_ROWS && bucket_size <= MAX_BUCKETS && !has_null_key;
}

// The UInt32 direct hash table maps each real key to key - min_key + 1. Its
// reserved NULL bucket is outside bucket_heads. The caller has ruled out NULL
// equality keys, so every row other than the mock row has a bucket in this span.
template <typename IntType, typename ReadValue>
void group_dense_asof_rows(std::span<const uint32_t> keys, uint32_t min_key,
                           std::span<const uint32_t> bucket_heads, const uint8_t* time_nulls,
                           ReadValue read_value, std::vector<AsofIndexGroup<IntType>>& groups,
                           std::vector<uint32_t>& row_to_group) {
    std::vector<uint32_t> counts(bucket_heads.size());
    for (size_t row = 1; row < keys.size(); ++row) {
        const uint32_t bucket = keys[row] - min_key + 1;
        counts[bucket] += !time_nulls || !time_nulls[row];
    }

    std::vector<uint32_t> bucket_to_group(bucket_heads.size());
    for (uint32_t bucket = 1; bucket < bucket_heads.size(); ++bucket) {
        if (bucket_heads[bucket] != 0) {
            bucket_to_group[bucket] = static_cast<uint32_t>(groups.size());
            groups.emplace_back().entries.reserve(counts[bucket]);
        }
    }

    // Hash build inserts at the head. For example, rows 1 and 5 in the same
    // bucket are visited as 5 then 1 by both the hash chain and this scan.
    for (auto row = static_cast<uint32_t>(keys.size() - 1); row != 0; --row) {
        const uint32_t bucket = keys[row] - min_key + 1;
        const uint32_t group_id = bucket_to_group[bucket];
        row_to_group[row] = group_id;
        if (!time_nulls || !time_nulls[row]) {
            groups[group_id].add_row(read_value(row), row);
        }
    }
}

} // namespace doris
