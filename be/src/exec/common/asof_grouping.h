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

#include "core/custom_allocator.h"
#include "exec/common/join_op_utils.h"

namespace doris {

inline bool use_dense_asof_grouping(size_t rows, uint32_t bucket_size) {
    // Amortize the counting pass and keep the bucket heads within 1 MiB.
    constexpr uint32_t MAX_BUCKETS = 1U << 18;
    constexpr size_t MIN_ROWS = 1U << 18;
    return rows >= MIN_ROWS && bucket_size <= MAX_BUCKETS;
}

template <typename Key>
uint32_t find_asof_group(uint32_t head, const DorisVector<AsofKeyLink>& links,
                         const Key* build_keys, const Key& key) {
    while (head != 0) {
        const auto& link = links[head - 1];
        if (build_keys[link.build_row] == key) {
            break;
        }
        head = link.next;
    }
    return head;
}

// The prepared bucket numbers include the mock row at 0. The last head is
// reserved for NULL equality keys. The extra probe-only miss slot is excluded.
template <bool DirectMapping, typename Key, typename IntType, typename ReadValue>
void build_asof_groups(const Key* keys, std::span<const uint32_t> buckets,
                       std::span<uint32_t> heads, bool keep_null_key, const uint8_t* time_nulls,
                       ReadValue read_value, AsofIndexGroups<IntType>& groups,
                       DorisVector<AsofKeyLink>& links) {
    const auto null_bucket = static_cast<uint32_t>(heads.size() - 1);
    const auto last = static_cast<uint32_t>(buckets.size() - 1);
    if constexpr (DirectMapping) {
        if (use_dense_asof_grouping(buckets.size(), null_bucket)) {
            // Reuse heads as counts before assigning one-based group IDs. Store
            // count + 1 so a key with only NULL times still has an empty group.
            for (uint32_t row = 1; row <= last; ++row) {
                auto& count = heads[buckets[row]];
                count += (count == 0) + (!time_nulls || !time_nulls[row]);
            }
            if (!keep_null_key) {
                heads[null_bucket] = 0;
            }
            for (auto& head : heads) {
                if (head != 0) {
                    groups.emplace_back().entries.reserve(head - 1);
                    head = static_cast<uint32_t>(groups.size());
                }
            }
            for (uint32_t row = last; row != 0; --row) {
                const auto id = heads[buckets[row]];
                if (id != 0 && (!time_nulls || !time_nulls[row])) {
                    groups[id - 1].add_row(read_value(row), row);
                }
            }
            return;
        }
    }

    // Match the old prepend-and-traverse order, including ties. For example,
    // rows A1, B2, A3 in one bucket create two groups with A3 before A1.
    for (uint32_t row = last; row != 0; --row) {
        const uint32_t bucket = buckets[row];
        if (!keep_null_key && bucket == null_bucket) {
            continue;
        }
        auto& head = heads[bucket];
        uint32_t id = head;
        if constexpr (!DirectMapping) {
            id = find_asof_group(head, links, keys, keys[row]);
        }
        if (id == 0) {
            if constexpr (!DirectMapping) {
                links.push_back({row, head});
            }
            groups.emplace_back();
            head = id = static_cast<uint32_t>(groups.size());
        }
        if (!time_nulls || !time_nulls[row]) {
            groups[id - 1].add_row(read_value(row), row);
        }
    }
}

// Account for retained capacity as we finalize each group. For example, a
// group with only NULL times occupies a group slot but has no search arrays.
template <typename IntType>
size_t finalize_asof_groups(AsofIndexGroups<IntType>& groups,
                            const DorisVector<AsofKeyLink>& links) {
    auto bytes = [](const auto& v) { return v.capacity() * sizeof(v[0]); };
    size_t retained = bytes(groups) + bytes(links);
    for (auto& group : groups) {
        group.sort_and_finalize();
        retained += bytes(group.entries) + bytes(group.asof_values) + bytes(group.row_indexes);
    }
    return retained;
}

} // namespace doris
