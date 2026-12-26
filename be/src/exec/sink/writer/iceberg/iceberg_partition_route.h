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
#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/string_ref.h"
#include "exec/common/hash_table/hash.h"
#include "util/hash_util.hpp"

namespace doris::iceberg {

// The transformed block owns the data and null maps for the duration of dispatch.
struct PartitionRouteField {
    const IColumn* values;
    const UInt8* nulls;

    std::optional<StringRef> value_at(size_t row) const {
        if (nulls && nulls[row]) {
            return std::nullopt;
        }
        return values->get_data_at(row);
    }
};

// Tuple keys borrow the first matching row from the transformed block.
struct PartitionRouteHash {
    std::span<const PartitionRouteField> fields;

    size_t operator()(size_t row) const {
        size_t seed = 0;
        for (const auto& field : fields) {
            const auto value = field.value_at(row);
            // Frame each field separately. NULL, empty strings and equal prefixes of
            // different lengths must not systematically fall into the same bucket.
            HashUtil::hash_combine(seed, value ? value->size : std::string_view::npos);
            if (value && value->size != 0) {
                seed = HashUtil::xxHash64WithSeed(value->data, value->size, seed);
            }
        }
        return seed;
    }
};

struct PartitionRouteEqual {
    std::span<const PartitionRouteField> fields;

    bool operator()(size_t lhs, size_t rhs) const {
        return std::ranges::all_of(fields, [lhs, rhs](const PartitionRouteField& field) {
            return field.value_at(lhs) == field.value_at(rhs);
        });
    }
};

// Optional index for one dispatch. Never allocate or resize on behalf of the cache.
// The writer owns the row lists in a node-based map, whose references survive rehash.
class PartitionRouteCache {
public:
    explicit PartitionRouteCache(const Block& transformed, const auto& partitions) {
        for (size_t i = 0; i < transformed.columns(); ++i) {
            const auto* column = transformed.get_by_position(i).column.get();
            // Static and void fields still participate in the canonical writer key.
            if (partitions[i].source_idx() < 0 || is_column_const(*column)) {
                continue;
            }
            if (_field_count == _fields.size()) {
                // Never use a prefix of a wide key.
                _disabled = true;
                return;
            }
            if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
                _fields[_field_count++] = {&nullable->get_nested_column(),
                                           nullable->get_null_map_data().data()};
            } else {
                _fields[_field_count++] = {column, nullptr};
            }
        }
        if (_field_count == 1) {
            _int_keys = check_and_get_column<ColumnInt32>(_fields[0].values);
        }
    }

    struct Slot {
        IColumn::Permutation* positions = nullptr;
        uint32_t row = 0;
        uint32_t tag = 0;
    };

    // A null slot means bypass. An empty slot becomes a hit only after the caller
    // resolves the real writer and records the first row in its list.
    Slot* probe(uint32_t row) {
        if (_disabled) {
            return nullptr;
        }
        if (_int_keys) {
            if (_fields[0].nulls && _fields[0].nulls[row]) {
                return &_null_slot;
            }
            return _probe_int(static_cast<uint32_t>(_int_keys->get_data()[row]));
        }
        const std::span fields(_fields.data(), _field_count);
        const size_t hash = PartitionRouteHash {fields}(row);
        const auto tag = static_cast<uint32_t>(hash);
        auto matches = [&](const Slot& slot) {
            return slot.tag == tag && PartitionRouteEqual {fields}(slot.row, row);
        };
        for (size_t i = 0; i < MAX_PROBES; ++i) {
            auto& slot = _slots[(hash + i) % _slots.size()];
            if (!slot.positions) {
                slot.row = row;
                slot.tag = tag;
                return &slot;
            }
            if (matches(slot)) {
                return &slot;
            }
        }

        // Give hot keys outside the probe window a second chance without evicting
        // primary entries. Use different hash bits for keys sharing a starting slot.
        auto& overflow = _overflow[(hash / _slots.size()) % _overflow.size()];
        if (!overflow.positions || !matches(overflow)) {
            overflow = {.row = row, .tag = tag};
        }
        return &overflow;
    }

private:
    // An INT tag is the entire key. Keep all keys up to the default writer limit
    // instead of letting colliding hot keys evict each other. The index is at most
    // half full, so even a miss at capacity can stop at an empty entry.
    Slot* _probe_int(uint32_t key) {
        const size_t hash = int_hash64(key);
        // An odd stride visits every bucket in a power-of-two index, even when
        // many keys share their low hash bits.
        const size_t step = (hash / _int_index.size()) | 1;
        size_t pos = hash % _int_index.size();
        while (auto index = _int_index[pos]) {
            auto& slot = _slots[index - 1];
            if (slot.tag == key) {
                return &slot;
            }
            pos = (pos + step) % _int_index.size();
        }
        if (_int_count == _slots.size()) {
            // A higher writer limit can expose more keys. Keep their reuse best-effort
            // without displacing any of the first CAPACITY distinct INTs.
            auto& overflow = _overflow[(hash / _slots.size()) % _overflow.size()];
            if (overflow.tag != key) {
                overflow = {.tag = key};
            }
            return &overflow;
        }
        auto& slot = _slots[_int_count];
        slot.tag = key;
        _int_index[pos] = ++_int_count;
        return &slot;
    }

    // Fixed storage independent of block size and writer limits.
    static constexpr size_t MAX_PROBES = 8;
    static constexpr size_t CAPACITY = 128;
    static_assert(CAPACITY <= UINT8_MAX && (CAPACITY & (CAPACITY - 1)) == 0);
    std::array<Slot, CAPACITY> _slots;
    // One-based slot numbers, zero means empty. Only used for a single INT field.
    std::array<uint8_t, 2 * CAPACITY> _int_index {};
    std::array<Slot, 8> _overflow;
    Slot _null_slot;
    std::array<PartitionRouteField, 8> _fields {};
    size_t _field_count = 0;
    const ColumnInt32* _int_keys = nullptr;
    uint8_t _int_count = 0;
    bool _disabled = false;
};

static_assert(sizeof(PartitionRouteCache) <= 3 * 1024);

} // namespace doris::iceberg
