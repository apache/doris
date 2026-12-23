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

#include <type_traits>
#include <vector>

#include "core/arena.h"
#include "core/types.h"
#include "exec/common/grouping_context.h"
#include "exec/common/hash_table/ph_hash_map.h"
#include "exec/common/hash_table/ph_hash_set.h"
#include "exec/common/hash_table/string_hash_map.h"

namespace doris {

template <typename Table>
void collect_distinct_rows(Table& table, const PreparedKeys<Table>& keys, Arena& arena,
                           IColumn::Selector& selected) {
    selected.clear();
    selected.reserve(keys.size());
    keys.for_each_key(table, [&](uint32_t row, auto insert) {
        insert(
                [&](const auto& ctor, auto key, auto&) {
                    construct_persistent_key(ctor, key, key, arena);
                    selected.push_back(row);
                },
                [&] { selected.push_back(row); });
    });
}

template <typename T, typename Hash = HashCRC32<T>>
using DistinctData = std::conditional_t<std::is_same_v<T, UInt8> || std::is_same_v<T, Int8>,
                                        SmallFixedSizeHashSet<T>, PHHashSet<T, Hash>>;

using DistinctDataWithStringKey = PHHashSet<StringRef>;

// todo: Need to implement StringHashSet like StringHashMap
using DistinctDataWithShortStringKey = PHHashSet<StringRef>;

struct DistinctDataVariants : GroupingDataVariants<DistinctData, DistinctDataWithStringKey,
                                                   DistinctDataWithShortStringKey> {};

} // namespace doris
