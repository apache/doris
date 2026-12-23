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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/ColumnsHashing.h
// and modified by Doris

#pragma once

#include <cstdint>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "common/compiler_util.h"
#include "core/arena.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type.h"
#include "core/string_ref.h"
#include "exec/common/hash_table/ph_hash_map.h"
#include "exec/common/hash_table/ph_hash_set.h"
#include "exec/common/hash_table/string_hash_map.h"

namespace doris {

using Sizes = std::vector<size_t>;

inline Sizes get_key_sizes(const std::vector<DataTypePtr>& data_types) {
    Sizes key_sizes;
    for (const auto& data_type : data_types) {
        key_sizes.emplace_back(data_type->get_size_of_value_in_memory() - data_type->is_nullable());
    }
    return key_sizes;
}

/// Sub-table group indices for StringHashTable batch operations.
/// StringHashTable dispatches keys to 6 sub-tables by string length:
///   group 0: empty strings (size == 0) → m0
///   group 1: size <= 2 → m1
///   group 2: size <= 4 → m2
///   group 3: size <= 8 → m3
///   group 4: size <= 16 → m4
///   group 5: size > 16 or trailing zero → ms
/// By pre-grouping row indices, we can process each sub-table in a batch,
/// achieving better cache locality and enabling prefetch within each group.
struct StringKeySubTableGroups {
    static constexpr int NUM_GROUPS = 6;
    // Row indices for each sub-table group
    DorisVector<uint32_t> group_row_indices[NUM_GROUPS];

    void build(std::span<const StringRef> keys) {
        for (auto& rows : group_row_indices) {
            rows.clear();
        }
        // First pass: count sizes for each group to reserve memory
        uint32_t counts[NUM_GROUPS] = {};
        for (const auto& key : keys) {
            ++counts[StringHashMapSubKeys::index(key)];
        }
        for (int g = 0; g < NUM_GROUPS; g++) {
            group_row_indices[g].reserve(counts[g]);
        }
        // Second pass: fill group indices
        for (uint32_t i = 0; i < keys.size(); ++i) {
            group_row_indices[StringHashMapSubKeys::index(keys[i])].push_back(i);
        }
    }
};

/// Compile-time key conversion for each sub-table group.
/// Groups 1-4 use to_string_key<T>(); groups 0 and 5 use StringRef directly.
template <int GroupIdx>
auto convert_key_for_submap(const StringRef& origin) {
    if constexpr (GroupIdx == 1) {
        return to_string_key<StringKey2>(origin);
    } else if constexpr (GroupIdx == 2) {
        return to_string_key<StringKey4>(origin);
    } else if constexpr (GroupIdx == 3) {
        return to_string_key<StringKey8>(origin);
    } else if constexpr (GroupIdx == 4) {
        return to_string_key<StringKey16>(origin);
    } else {
        return origin;
    }
}

template <typename Base>
struct DataWithNullKey;

template <typename Table>
inline constexpr bool stores_null_key = false;
template <typename Table>
inline constexpr bool stores_null_key<DataWithNullKey<Table>> = true;

template <typename Table>
inline constexpr bool uses_string_subtables =
        std::is_same_v<Table, StringHashMap<typename Table::mapped_type>> ||
        std::is_same_v<Table, DataWithNullKey<StringHashMap<typename Table::mapped_type>>>;

template <typename Table, typename Layout>
struct HashTableContext;

/// Borrowed until the input is released or the context prepares the next batch.
/// Independent of a particular table instance: bucketed aggregation partitions
/// these row numbers over multiple tables of the same type.
template <typename Table>
class PreparedKeys {
public:
    using Key = typename Table::key_type;
    using Mapped = typename Table::mapped_type;

    uint32_t size() const { return cast_set<uint32_t>(_keys.size()); }
    const Key& key_at(size_t row) const { return _keys[row]; }
    size_t hash_at(size_t row) const { return _hashes[row]; }

    template <bool read>
    ALWAYS_INLINE void prefetch(Table& table, size_t row) const {
        if (row < _keys.size()) {
            table.template prefetch<read>(_keys[row], _hashes[row]);
        }
    }

    Mapped* find(Table& table, size_t row) const
        requires(!std::is_void_v<Mapped>)
    {
        prefetch<true>(table, row + HASH_MAP_PREFETCH_DIST);
        return _find(table, row, table, _keys[row], _hashes[row]);
    }

    template <typename Creator, typename NullCreator>
    Mapped* lazy_emplace(Table& table, size_t row, Creator&& create,
                         NullCreator&& create_null) const {
        prefetch<false>(table, row + HASH_MAP_PREFETCH_DIST);
        return _emplace(table, row, table, _keys[row], _hashes[row], create, create_null);
    }

    template <typename Result>
    void find_batch(Table& table, Result&& result) const
        requires(!std::is_void_v<Mapped>)
    {
        _visit<true>(table, [&](uint32_t row, auto& target, const auto& key, size_t hash) {
            result(row, _find(table, row, target, key, hash));
        });
    }

    /// Give each row its own insertion operation. The caller can finish
    /// constructing the aggregate state after any subtable resize succeeds.
    template <typename F>
    void for_each_key(Table& table, F&& process) const {
        _visit<false>(table, [&](uint32_t row, auto& target, const auto& key, size_t hash) {
            process(row, [&](auto&& create, auto&& create_null) {
                return _emplace(table, row, target, key, hash, create, create_null);
            });
        });
    }

    // Rows were already scattered by bucket. Prefetch the next key in this
    // bucket, which need not be adjacent to the current key in the batch.
    template <typename F>
    void for_each_key(Table& table, std::span<const uint32_t> rows, F&& process) const {
        for (size_t i = 0; i < rows.size(); ++i) {
            if (i + HASH_MAP_PREFETCH_DIST < rows.size()) {
                prefetch<false>(table, rows[i + HASH_MAP_PREFETCH_DIST]);
            }
            const uint32_t row = rows[i];
            process(row, [&](auto&& create, auto&& create_null) {
                return _emplace(table, row, table, _keys[row], _hashes[row], create, create_null);
            });
        }
    }

private:
    template <typename, typename>
    friend struct HashTableContext;

    // Keys, hashes and the NULL mask use the original row order.
    PreparedKeys(const Key* keys, std::span<const size_t> hashes, const uint8_t* null_map,
                 StringKeySubTableGroups* string_scratch)
            : _keys(keys, hashes.size()),
              _hashes(hashes),
              _null_map(null_map),
              _string_scratch(string_scratch) {}

    std::span<const Key> _keys;
    std::span<const size_t> _hashes;
    const uint8_t* _null_map;
    StringKeySubTableGroups* _string_scratch;

    template <typename Target, typename K>
    ALWAYS_INLINE Mapped* _find(Table& table, size_t row, Target& target, const K& key,
                                size_t hash) const {
        if constexpr (stores_null_key<Table>) {
            if (_null_map[row]) {
                return table.has_null_key_data() ? &table.template get_null_key_data<Mapped>()
                                                 : nullptr;
            }
        }
        auto it = target.find(key, hash);
        if constexpr (std::is_same_v<Target, Table>) {
            return it ? ::lookup_result_get_mapped(it) : nullptr;
        } else {
            return it ? &it->get_second() : nullptr;
        }
    }

    template <typename Target, typename K, typename Creator, typename NullCreator>
    ALWAYS_INLINE Mapped* _emplace(Table& table, size_t row, Target& target, const K& key,
                                   size_t hash, Creator& create, NullCreator& create_null) const {
        if constexpr (stores_null_key<Table>) {
            if (_null_map[row]) {
                if (!table.has_null_key_data()) {
                    if constexpr (std::is_void_v<Mapped>) {
                        create_null();
                    } else {
                        create_null(table.template get_null_key_data<Mapped>());
                    }
                    // A failed creator must not publish a partially constructed group.
                    table.has_null_key_data() = true;
                }
                if constexpr (std::is_void_v<Mapped>) {
                    return nullptr;
                } else {
                    return &table.template get_null_key_data<Mapped>();
                }
            }
        }
        typename Target::LookupResult it;
        if constexpr (std::is_same_v<Target, Table>) {
            target.lazy_emplace(key, it, hash, create);
        } else {
            target.lazy_emplace_with_origin(key, _keys[row], it, hash, create);
        }
        if constexpr (std::is_void_v<Mapped>) {
            return nullptr;
        } else if constexpr (std::is_same_v<Target, Table>) {
            return ::lookup_result_get_mapped(it);
        } else {
            return &it->get_second();
        }
    }

    template <bool read, typename F>
    void _visit(Table& table, F&& visit) const {
        if constexpr (uses_string_subtables<Table>) {
            // Only full-batch traversal needs rows grouped by subtable. Point lookups
            // (notably dictionary loads and probes) never allocate these indices.
            _string_scratch->build(_keys);
            table.visit_submaps([&](auto index, auto& submap) {
                constexpr int group = decltype(index)::value;
                const auto& rows = _string_scratch->group_row_indices[group];
                for (size_t j = 0; j < rows.size(); ++j) {
                    if constexpr (group != 0) {
                        if (j + HASH_MAP_PREFETCH_DIST < rows.size()) {
                            submap.template prefetch<read>(
                                    _hashes[rows[j + HASH_MAP_PREFETCH_DIST]]);
                        }
                    }
                    const auto row = rows[j];
                    visit(row, submap, convert_key_for_submap<group>(_keys[row]),
                          group == 0 ? 0 : _hashes[row]);
                }
            });
        } else {
            const auto rows = size();
            for (uint32_t row = 0; row < rows; ++row) {
                prefetch<read>(table, row + HASH_MAP_PREFETCH_DIST);
                visit(row, table, _keys[row], _hashes[row]);
            }
        }
    }
};

/// Variable-sized lookup keys can outlive their input block. Fixed keys
/// (including packed short strings) are already stored by value.
template <typename Key>
void persist_key(Key& key, Arena& arena) {
    if constexpr (std::is_same_v<Key, StringRef>) {
        key.data = arena.insert(key.data, key.size);
    }
}

template <typename Ctor, typename K, typename Origin, typename... Args>
void construct_persistent_key(const Ctor& ctor, const K& key, Origin& origin, Arena& arena,
                              Args&&... args) {
    if constexpr (std::is_same_v<Origin, StringRef>) {
        try {
            persist_key(origin, arena);
        } catch (...) {
            // phmap claims the slot before invoking the constructor. Leave a
            // destructible entry without borrowed bytes and abort the operation.
            ctor(K {}, std::forward<Args>(args)...);
            throw;
        }
    }
    if constexpr (std::is_same_v<K, StringRef>) {
        ctor(origin, std::forward<Args>(args)...);
    } else {
        ctor(key, std::forward<Args>(args)...);
    }
}

} // namespace doris
