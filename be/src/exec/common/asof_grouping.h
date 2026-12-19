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

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>

#include "exec/common/hash_table/join_hash_table.h"
#include "exec/common/join_op_utils.h"

namespace doris {

inline bool use_dense_asof_grouping(size_t rows, size_t bucket_size) {
    // Amortize the counting pass and keep the bucket heads within 1 MiB.
    constexpr uint32_t MAX_BUCKETS = 1U << 18;
    constexpr size_t MIN_ROWS = 1U << 18;
    return rows >= MIN_ROWS && bucket_size <= MAX_BUCKETS;
}

// Reserve before insertion, when neither the number of distinct keys nor their
// distribution is known. The retained size after finalize misses both peaks.
// `bucket_rows` sizes the per-row bucket scratch when known NULL equality rows
// are skipped before entering groups (`rows` counts only eligible build rows).
template <typename IntType>
size_t estimate_asof_index_bytes(size_t rows, size_t max_groups, bool dense,
                                 size_t bucket_rows = 0) {
    using Group = AsofIndexGroup<IntType>;
    bucket_rows = std::max(bucket_rows, rows);
    if (bucket_rows == 0) {
        return 0;
    }
    const size_t buckets = bucket_rows * sizeof(uint32_t);
    if (rows == 0 || max_groups == 0) {
        return buckets;
    }
    // Dense grouping pre-reserves both the group array and each group's entries
    // from bucket counts, so neither doubles. A hashed group also has a
    // representative row and a link to the next group and grows by doubling.
    const size_t slots = dense ? max_groups : std::bit_ceil(max_groups);
    const size_t groups = slots * (sizeof(Group) + (dense ? 0 : 2 * sizeof(uint32_t)));
    const size_t entries = rows * sizeof(typename Group::Entry);
    const size_t search = rows * (sizeof(IntType) + sizeof(uint32_t));

    // A growing entry vector can temporarily hold both its old and new storage.
    // Only one vector grows at a time. Finalization instead keeps entries alive
    // while allocating the time and row ID arrays (28 bytes/row for one dense
    // DATETIMEV2 group). The bucket numbers are released before that phase.
    const size_t growth = dense ? 0 : std::max(entries, slots / 2 * sizeof(Group));
    const size_t grouping = buckets + growth;
    return groups + (dense ? entries : 2 * entries) + std::max(grouping, search);
}

// Skip the mock build row at 0. Bucket bucket_size holds NULL keys and the
// following slot is reserved for probe misses.
template <typename Key, typename Hash, bool DirectMapping>
template <typename IntType, typename ReadValue>
void JoinHashTable<Key, Hash, DirectMapping>::build_asof_groups(std::span<const uint32_t> buckets,
                                                                const uint8_t* time_nulls,
                                                                ReadValue read_value,
                                                                AsofIndexGroups<IntType>& groups) {
    const auto null_bucket = bucket_size;
    auto heads = std::span {first.data(), bucket_size + 1};
    const auto last = static_cast<uint32_t>(buckets.size() - 1);
    if constexpr (DirectMapping) {
        if (use_dense_asof_grouping(buckets.size(), null_bucket)) {
            // Reuse heads as counts before assigning one-based group IDs.
            // Rows with NULL ASOF times can never match, so omit them entirely.
            if (time_nulls) {
                for (uint32_t row = 1; row <= last; ++row) {
                    heads[buckets[row]] += !time_nulls[row];
                }
            } else {
                for (uint32_t row = 1; row <= last; ++row) {
                    ++heads[buckets[row]];
                }
            }
            if (!_keep_null_key) {
                heads[null_bucket] = 0;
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
            if (time_nulls) {
                for (uint32_t row = last; row != 0; --row) {
                    if (time_nulls[row]) {
                        continue;
                    }
                    const auto id = heads[buckets[row]];
                    if (id != 0) {
                        groups[id - 1].add_row(read_value(row), row);
                    }
                }
            } else {
                for (uint32_t row = last; row != 0; --row) {
                    const auto id = heads[buckets[row]];
                    if (id != 0) {
                        groups[id - 1].add_row(read_value(row), row);
                    }
                }
            }
            return;
        }
    }

    // Match the old prepend-and-traverse order, including ties. For example,
    // rows A1, B2, A3 in one bucket create two groups with A3 before A1.
    // Append colliding keys at the tail so the first-encountered key stays at
    // the bucket head for subsequent build rows and probes.
    for (uint32_t row = last; row != 0; --row) {
        if (time_nulls && time_nulls[row]) {
            continue;
        }
        const uint32_t bucket = buckets[row];
        if (!_keep_null_key && bucket == null_bucket) {
            continue;
        }
        auto& head = heads[bucket];
        uint32_t id = head;
        if constexpr (!DirectMapping) {
            uint32_t prev = 0;
            while (id != 0) {
                const auto& link = asof_key_links[id - 1];
                if (build_keys[link.build_row] == build_keys[row]) {
                    break;
                }
                prev = id;
                id = link.next;
            }
            if (id == 0) {
                asof_key_links.push_back({row, 0});
                groups.emplace_back();
                id = static_cast<uint32_t>(groups.size());
                if (prev == 0) {
                    head = id;
                } else {
                    asof_key_links[prev - 1].next = id;
                }
            }
        } else if (id == 0) {
            groups.emplace_back();
            head = id = static_cast<uint32_t>(groups.size());
        }
        groups[id - 1].add_row(read_value(row), row);
    }
}

// Account for retained capacity as we finalize each group.
template <typename IntType>
size_t finalize_asof_groups(AsofIndexGroups<IntType>& groups) {
    auto bytes = [](const auto& v) { return v.capacity() * sizeof(v[0]); };
    size_t retained = bytes(groups);
    for (auto& group : groups) {
        group.sort_and_finalize();
        retained += bytes(group.entries) + bytes(group.asof_values) + bytes(group.row_indexes);
    }
    return retained;
}

} // namespace doris
