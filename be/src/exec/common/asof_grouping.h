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

#include "exec/common/hash_table/join_hash_table.h"
#include "exec/common/join_op_utils.h"

namespace doris {

inline bool use_dense_asof_grouping(size_t rows, size_t bucket_size) {
    // Amortize the counting pass and keep the bucket heads within 1 MiB.
    constexpr uint32_t MAX_BUCKETS = 1U << 18;
    constexpr size_t MIN_ROWS = 1U << 18;
    return rows >= MIN_ROWS && bucket_size <= MAX_BUCKETS;
}

// Reuse direct bucket heads as counts, then replace each nonzero count
// with a one-based group ID. The last head is the NULL equality bucket.
template <bool HasNullTime, typename IntType, typename ReadValue>
void build_dense_asof_groups(std::span<const uint32_t> buckets, std::span<uint32_t> heads,
                             bool keep_null_key, const uint8_t* time_nulls, ReadValue read_value,
                             std::vector<AsofIndexGroup<IntType>>& groups) {
    const auto last = static_cast<uint32_t>(buckets.size() - 1);
    for (uint32_t row = 1; row <= last; ++row) {
        if constexpr (HasNullTime) {
            heads[buckets[row]] += !time_nulls[row];
        } else {
            ++heads[buckets[row]];
        }
    }
    if (!keep_null_key) {
        heads.back() = 0;
    }
    size_t num_groups = 0;
    for (uint32_t head : heads) {
        num_groups += head != 0;
    }
    groups.reserve(num_groups);
    for (auto& head : heads) {
        if (head != 0) {
            groups.emplace_back().entries.reserve(head);
            head = static_cast<uint32_t>(groups.size());
        }
    }
    for (uint32_t row = last; row != 0; --row) {
        if constexpr (HasNullTime) {
            if (time_nulls[row]) {
                continue;
            }
        }
        const auto id = heads[buckets[row]];
        if (id != 0) {
            groups[id - 1].add_row(read_value(row), row);
        }
    }
}

template <typename Key, typename Hash, bool DirectMapping>
uint32_t JoinHashTable<Key, Hash, DirectMapping>::_find_or_insert_asof_group(
        uint32_t& head, uint32_t row, uint32_t preferred_row) {
    uint32_t prev = 0;
    for (uint32_t id = head; id != 0;) {
        const auto& link = asof_key_links[id - 1];
        if (build_keys[link.build_row] == build_keys[row]) {
            return id;
        }
        prev = id;
        id = link.next;
    }

    // Cap the last vector growth when the distinct count is just over a power of two.
    const size_t max_links = _num_elem - 1;
    if (asof_key_links.size() == asof_key_links.capacity() &&
        asof_key_links.size() > max_links / 2) {
        asof_key_links.reserve(max_links);
    }
    const bool prepend =
            prev == 0 || (preferred_row != 0 && build_keys[preferred_row] == build_keys[row]);
    asof_key_links.push_back({row, prepend ? head : 0});
    const auto id = static_cast<uint32_t>(asof_key_links.size());
    if (prepend) {
        head = id;
    } else {
        asof_key_links[prev - 1].next = id;
    }
    return id;
}

// Skip the mock build row at 0. Bucket bucket_size holds NULL keys and the
// following slot is reserved for probe misses.
template <typename Key, typename Hash, bool DirectMapping>
template <typename IntType, typename ReadValue>
void JoinHashTable<Key, Hash, DirectMapping>::build_asof_groups(
        std::span<uint32_t> buckets, const uint8_t* time_nulls, ReadValue read_value,
        std::vector<AsofIndexGroup<IntType>>& groups) {
    const auto null_bucket = bucket_size;
    auto heads = std::span {first.data(), bucket_size + 1};
    const auto last = static_cast<uint32_t>(buckets.size() - 1);
    if constexpr (DirectMapping) {
        if (use_dense_asof_grouping(buckets.size(), null_bucket)) {
            if (time_nulls) {
                build_dense_asof_groups<true>(buckets, heads, _keep_null_key, time_nulls,
                                              read_value, groups);
            } else {
                build_dense_asof_groups<false>(buckets, heads, _keep_null_key, nullptr, read_value,
                                               groups);
            }
            return;
        }
    }

    // Walk backwards to preserve the old per-key order, including tied times.
    // With nullable times the last row of a hashed bucket may be ineligible.
    // Remember its key so it still leads the chain if an earlier row can match.
    // Reuse that row's consumed bucket slot for the live group ID.
    const bool remember_last = !DirectMapping && time_nulls != nullptr;
    for (uint32_t row = last; row != 0; --row) {
        const uint32_t bucket = buckets[row];
        if (!_keep_null_key && bucket == null_bucket) {
            continue;
        }
        auto& first_row = heads[bucket];
        if (remember_last && first_row == 0) {
            first_row = row;
            buckets[row] = 0;
        }
        if (time_nulls && time_nulls[row]) {
            continue;
        }
        auto& head = remember_last ? buckets[first_row] : first_row;
        uint32_t id = head;
        if constexpr (DirectMapping) {
            if (id == 0) {
                groups.emplace_back();
                head = id = static_cast<uint32_t>(groups.size());
            }
        } else {
            const uint32_t preferred = remember_last && time_nulls[first_row] ? first_row : 0;
            id = _find_or_insert_asof_group(head, row, preferred);
            if (id > groups.size()) {
                groups.emplace_back();
            }
        }
        groups[id - 1].add_row(read_value(row), row);
    }
    if (remember_last) {
        for (auto& head : heads) {
            if (head != 0) {
                head = buckets[head];
            }
        }
    }
}

} // namespace doris
