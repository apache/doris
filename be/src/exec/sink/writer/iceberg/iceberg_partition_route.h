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

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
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

// The node-based writer map owns these groups. Rehashing the map and growing a
// permutation both preserve the address of the group for the entire dispatch.
struct PartitionRows {
    explicit PartitionRows(size_t first) : positions {first} {}
    PartitionRows(const PartitionRows&) = delete;
    PartitionRows& operator=(const PartitionRows&) = delete;

    IColumn::Permutation positions;
};

// Only the index is bounded. Once full, existing entries remain usable and
// uncached keys still go through the canonical writer lookup.
class PartitionRouteIndex {
public:
    explicit PartitionRouteIndex(const Block& block) : _block(block) {
        static_assert(sizeof(PartitionRouteIndex) <= 3 * 1024);
        size_t dynamic = 0;
        Field key {};
        for (size_t i = 0; i < _block.columns(); ++i) {
            auto field = _describe(i);
            if (i < _fields.size()) {
                _fields[i] = field;
            }
            if (field.values) {
                key = field;
                ++dynamic;
            }
        }
        if (dynamic == 1) {
            _ints = check_and_get_column<ColumnInt32>(key.values);
            _nulls = key.nulls;
        }
    }

    struct Lookup {
        PartitionRows* match;
        uint8_t* vacant;
        uint64_t tag;
    };

    void insert(const Lookup& result, PartitionRows& group) {
        if (result.vacant && _used < _entries.size()) {
            _entries[_used] = {.tag = result.tag, .group = &group};
            _children[_used] = {};
            ++_used;
            *result.vacant = static_cast<uint8_t>(_used);
        }
    }

    Lookup find(size_t row) {
        const uint64_t tag = _ints ? _int_key(row) : _hash(row);
        const uint64_t hash = _ints ? int_hash64(tag) : tag;
        auto* link = &_roots[hash % _roots.size()];
        // The low bits select a root. Each descent consumes one more bit.
        // Even identical full hashes cannot turn a bucket into an unbounded scan.
        for (unsigned bit = ROOT_BITS; *link; ++bit) {
            const auto index = *link - 1;
            const auto& entry = _entries[index];
            if (entry.tag == tag && (_ints || _equal(entry.group->positions[0], row))) {
                return {.match = entry.group, .vacant = nullptr, .tag = tag};
            }
            if (bit == 64) {
                return {.match = nullptr, .vacant = nullptr, .tag = tag};
            }
            link = &_children[index][(hash >> bit) & 1];
        }
        return {.match = nullptr, .vacant = link, .tag = tag};
    }

private:
    struct Field {
        const IColumn* values;
        const UInt8* nulls;
        enum class Floating { NONE, FLOAT32, FLOAT64 } floating;

        std::optional<StringRef> at(size_t row) const {
            if (nulls && nulls[row]) {
                return std::nullopt;
            }
            // Iceberg formats every NaN as "NaN". Empty bytes are unambiguous
            // within a fixed-width float field. Preserve the sign of zero.
            if ((floating == Floating::FLOAT64 &&
                 std::isnan(static_cast<const ColumnFloat64*>(values)->get_data()[row])) ||
                (floating == Floating::FLOAT32 &&
                 std::isnan(static_cast<const ColumnFloat32*>(values)->get_data()[row]))) {
                return StringRef("", 0);
            }
            return values->get_data_at(row);
        }
    };

    Field _describe(size_t i) const {
        const auto* column = _block.get_by_position(i).column.get();
        // Static partition fields are constant within the block.
        if (is_column_const(*column)) {
            return {};
        }
        const UInt8* nulls = nullptr;
        if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
            nulls = nullable->get_null_map_data().data();
            column = &nullable->get_nested_column();
        }
        auto type = Field::Floating::NONE;
        if (is_column<ColumnFloat64>(column)) {
            type = Field::Floating::FLOAT64;
        } else if (is_column<ColumnFloat32>(column)) {
            type = Field::Floating::FLOAT32;
        }
        return {.values = column, .nulls = nulls, .floating = type};
    }

    // Inline descriptors are a convenience, not a limit on key width.
    Field _field(size_t i) const { return i < _fields.size() ? _fields[i] : _describe(i); }

    uint64_t _int_key(size_t row) const {
        return _nulls && _nulls[row] ? (1ULL << 32) : static_cast<uint32_t>(_ints->get_data()[row]);
    }

    uint64_t _hash(size_t row) const {
        size_t seed = 0;
        for (size_t i = 0; i < _block.columns(); ++i) {
            auto field = _field(i);
            if (!field.values) {
                continue;
            }
            auto value = field.at(row);
            HashUtil::hash_combine(seed, value ? value->size : std::string_view::npos);
            if (value && value->size) {
                seed = HashUtil::xxHash64WithSeed(value->data, value->size, seed);
            }
        }
        return seed;
    }

    bool _equal(size_t a, size_t b) const {
        for (size_t i = 0; i < _block.columns(); ++i) {
            auto field = _field(i);
            if (field.values && field.at(a) != field.at(b)) {
                return false;
            }
        }
        return true;
    }

    static constexpr unsigned ROOT_BITS = 8;
    struct Entry {
        uint64_t tag;
        PartitionRows* group;
    };
    // Match the default writer limit without tying correctness to the runtime setting.
    static constexpr size_t CAPACITY = 128;
    static_assert(CAPACITY <= UINT8_MAX);
    // Zero denotes an empty link. Store one-based indices only after filling the entry.
    std::array<uint8_t, 1 << ROOT_BITS> _roots {};
    std::array<Entry, CAPACITY> _entries;
    std::array<std::array<uint8_t, 2>, CAPACITY> _children;
    size_t _used = 0;
    std::array<Field, 16> _fields;
    const Block& _block;
    const ColumnInt32* _ints = nullptr;
    const UInt8* _nulls = nullptr;
};

} // namespace doris::iceberg
