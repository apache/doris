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
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/custom_allocator.h"
#include "core/data_type/primitive_type.h"
#include "core/memcpy_small.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "exec/common/key_input.h"
#include "exec/common/template_helpers.hpp"
#include "util/simd/bits.h"

namespace doris {

// The same 64 bits can hold a BIGINT or two packed fields. Bind field
// types before their representation loses the distinction between INT and FLOAT.
struct PackedField {
    size_t width;
    PrimitiveType type;
};
using PackedFields = std::vector<PackedField>;

struct FixedKeyBuffer {
    const IColumn* prepare(const IColumn& input, const uint8_t* masked_payloads);
    size_t bytes() const { return copied_bytes; }
    FixedKeyBuffer() = default;
    FixedKeyBuffer(FixedKeyBuffer&&) = default;
    FixedKeyBuffer& operator=(FixedKeyBuffer&&) = default;
    void release() {
        owner.reset();
        copied_bytes = 0;
    }
    size_t copied_bytes = 0;
    ColumnPtr owner;
};

template <typename Key>
struct KeyVectorBuffer {
    DorisVector<Key> keys;
    size_t bytes() const { return keys.capacity() * sizeof(Key); }
};

template <typename KeyType>
struct SingleFixedKeyLayout {
    using Key = KeyType;
    using Buffer = FixedKeyBuffer;

    const Key* read(const KeyInput& columns, uint32_t, const uint8_t* masked_payloads,
                    Buffer& buffer) const {
        const auto* column = buffer.prepare(*columns.front(), masked_payloads);
        return reinterpret_cast<const Key*>(column->get_raw_data().data);
    }

    void append_keys(std::span<const Key> keys, MutableColumns& columns) const {
        if (!keys.empty()) {
            columns.front()->insert_many_raw_data(reinterpret_cast<const char*>(keys.data()),
                                                  keys.size());
        }
    }
};

template <typename F>
decltype(auto) with_string_key_column(const IColumn& column, F&& f) {
    const auto& nested = is_column_nullable(column)
                                 ? assert_cast<const ColumnNullable&>(column).get_nested_column()
                                 : column;
    if (nested.is_column_string64()) {
        return f(assert_cast<const ColumnString64&>(nested));
    }
    return f(assert_cast<const ColumnString&>(nested));
}

struct StringKeyLayout {
    using Key = StringRef;
    // The buffer owns the descriptors. The input column still owns their bytes.
    using Buffer = KeyVectorBuffer<Key>;

    const Key* read(const KeyInput& columns, uint32_t rows, const uint8_t* null_map,
                    Buffer& buffer) const;
    const Key* read(const KeyInput&&, uint32_t, const uint8_t*, Buffer&) const = delete;

    void append_keys(std::span<const Key> keys, MutableColumns& columns) const;
};

struct SerializedKeyLayout {
    using Key = StringRef;
    struct Buffer {
        Arena arena;
        DorisVector<Key> keys;

        void release() { arena.clear(); }
        size_t bytes() const { return keys.capacity() * sizeof(Key) + arena.size(); }
    };

    const Key* read(const KeyInput& columns, uint32_t rows, const uint8_t* null_map,
                    Buffer& buffer) const;
    // Deserialization advances the StringRef for each field in a composite key.
    void append_keys(std::span<Key> keys, MutableColumns& columns) const;
};

inline constexpr int PACKED_KEY_BITMAP_BITS = 8;

namespace key_layout_detail {

void write_float_field(PrimitiveType type, const IColumn& column, const uint8_t* nulls, char* dest,
                       size_t stride, uint32_t rows);

template <int N>
void pack_nullmaps_interleaved(const uint8_t* const* datas, const uint8_t* bit_offsets,
                               size_t row_numbers, size_t stride, uint8_t* __restrict out) {
    static_assert(N >= 1 && N <= PACKED_KEY_BITMAP_BITS);

    const uint8_t* __restrict p0 = (N > 0) ? datas[0] : nullptr;
    const uint8_t* __restrict p1 = (N > 1) ? datas[1] : nullptr;
    const uint8_t* __restrict p2 = (N > 2) ? datas[2] : nullptr;
    const uint8_t* __restrict p3 = (N > 3) ? datas[3] : nullptr;
    const uint8_t* __restrict p4 = (N > 4) ? datas[4] : nullptr;
    const uint8_t* __restrict p5 = (N > 5) ? datas[5] : nullptr;
    const uint8_t* __restrict p6 = (N > 6) ? datas[6] : nullptr;
    const uint8_t* __restrict p7 = (N > 7) ? datas[7] : nullptr;

    const uint8_t m0 = (N > 0) ? bit_offsets[0] : 0;
    const uint8_t m1 = (N > 1) ? bit_offsets[1] : 0;
    const uint8_t m2 = (N > 2) ? bit_offsets[2] : 0;
    const uint8_t m3 = (N > 3) ? bit_offsets[3] : 0;
    const uint8_t m4 = (N > 4) ? bit_offsets[4] : 0;
    const uint8_t m5 = (N > 5) ? bit_offsets[5] : 0;
    const uint8_t m6 = (N > 6) ? bit_offsets[6] : 0;
    const uint8_t m7 = (N > 7) ? bit_offsets[7] : 0;

    for (size_t i = 0; i < row_numbers; ++i) {
        uint8_t byte = 0;

        if constexpr (N > 0) {
            byte |= p0[i] << m0;
        }
        if constexpr (N > 1) {
            byte |= p1[i] << m1;
        }
        if constexpr (N > 2) {
            byte |= p2[i] << m2;
        }
        if constexpr (N > 3) {
            byte |= p3[i] << m3;
        }
        if constexpr (N > 4) {
            byte |= p4[i] << m4;
        }
        if constexpr (N > 5) {
            byte |= p5[i] << m5;
        }
        if constexpr (N > 6) {
            byte |= p6[i] << m6;
        }
        if constexpr (N > 7) {
            byte |= p7[i] << m7;
        }

        out[i * stride] |= byte;
    }
}

template <int N>
struct PackNullmapsReducer {
    static void run(const uint8_t* const* datas, const uint8_t* coefficients, size_t row_numbers,
                    size_t stride, uint8_t* __restrict out) {
        pack_nullmaps_interleaved<N>(datas, coefficients, row_numbers, stride, out);
    }
};

} // namespace key_layout_detail

// Fixed-width fields are packed in column order. If any column is nullable,
// byte zero is a bit per field, even when this particular batch has no NULLs.
template <typename KeyType>
class PackedKeyLayout {
public:
    using Key = KeyType;
    using Buffer = KeyVectorBuffer<Key>;

    explicit PackedKeyLayout(PackedFields fields) : _fields(std::move(fields)) {}

    const Key* read(const KeyInput& columns, uint32_t rows, const uint8_t*, Buffer& buffer) const {
        DCHECK_EQ(columns.size(), _fields.size());
        CHECK_LE(columns.size(), PACKED_KEY_BITMAP_BITS);
        if (rows == 0) {
            buffer.keys.clear();
            return buffer.keys.data();
        }
        std::array<const IColumn*, PACKED_KEY_BITMAP_BITS> fields;
        std::array<const uint8_t*, PACKED_KEY_BITMAP_BITS> nulls {};
        std::array<const uint8_t*, PACKED_KEY_BITMAP_BITS> active_maps;
        std::array<uint8_t, PACKED_KEY_BITMAP_BITS> bit_offsets;
        int active = 0;
        size_t offset = 0;
        for (size_t i = 0; i < columns.size(); ++i) {
            fields[i] = columns[i];
            if (const auto* nullable = check_and_get_column<ColumnNullable>(columns[i])) {
                offset = 1;
                fields[i] = &nullable->get_nested_column();
                const auto* map = nullable->get_null_map_data().data();
                if (simd::contain_one(map, rows)) {
                    nulls[i] = map;
                    active_maps[active] = map;
                    bit_offsets[active++] = static_cast<uint8_t>(i);
                }
            }
        }

        auto& keys = buffer.keys;
        if (offset != 0) {
            // Zero the bitmap on reuse, including batches with no active maps.
            keys.clear();
        }
        keys.resize(rows);
        auto* packed = reinterpret_cast<char*>(keys.data());
        if (active != 0) {
            constexpr_int_match<1, PACKED_KEY_BITMAP_BITS, key_layout_detail::PackNullmapsReducer>::
                    run(active, active_maps.data(), bit_offsets.data(), rows, sizeof(Key),
                        reinterpret_cast<uint8_t*>(packed));
        }

        for (size_t i = 0; i < columns.size(); ++i) {
            const auto* field = fields[i];
            const auto* map = nulls[i];
            if (is_float_or_double(_fields[i].type)) {
                key_layout_detail::write_float_field(_fields[i].type, *field, map, packed + offset,
                                                     sizeof(Key), rows);
                offset += _fields[i].width;
                continue;
            }
            _dispatch(_fields[i].width, packed + offset, field->get_raw_data().data,
                      [&]<typename Fixed, bool aligned>() {
                          // Keep restrict on the loop-local pointers even without inlining.
                          const char* __restrict src = field->get_raw_data().data;
                          char* __restrict dst = packed + offset;
                          if (map) {
                              const Fixed zero {};
                              for (size_t row = 0; row < rows; ++row) {
                                  memcpy_fixed<Fixed, aligned>(
                                          dst + row * sizeof(Key),
                                          map[row] ? reinterpret_cast<const char*>(&zero)
                                                   : src + row * sizeof(Fixed));
                              }
                          } else {
                              for (size_t row = 0; row < rows; ++row) {
                                  memcpy_fixed<Fixed, aligned>(dst + row * sizeof(Key),
                                                               src + row * sizeof(Fixed));
                              }
                          }
                      });
            offset += _fields[i].width;
        }
        return keys.data();
    }

    void append_keys(std::span<const Key> keys, MutableColumns& columns) const {
        if (keys.empty()) {
            return;
        }
        DCHECK_EQ(columns.size(), _fields.size());
        size_t offset =
                std::ranges::any_of(columns, [](const auto& col) { return col->is_nullable(); });
        const auto* packed = reinterpret_cast<const char*>(keys.data());
        for (size_t i = 0; i < columns.size(); ++i) {
            auto* field = columns[i].get();
            const auto start = field->size();
            field->resize(start + keys.size());
            if (field->is_nullable()) {
                auto& nullable = assert_cast<ColumnNullable&>(*field);
                auto& map = nullable.get_null_map_column().get_data();
                for (size_t row = 0; row < keys.size(); ++row) {
                    map[start + row] = (static_cast<uint8_t>(packed[row * sizeof(Key)]) >> i) & 1;
                }
                field = &nullable.get_nested_column();
            }
            // These are newly resized mutable output columns. get_raw_data returns a const view.
            auto* dst = const_cast<char*>(field->get_raw_data().data) + start * _fields[i].width;
            _dispatch(_fields[i].width, packed + offset, dst, [&]<typename Fixed, bool aligned>() {
                for (size_t row = 0; row < keys.size(); ++row) {
                    memcpy_fixed<Fixed, aligned>(dst + row * sizeof(Fixed),
                                                 packed + offset + row * sizeof(Key));
                }
            });
            offset += _fields[i].width;
        }
    }

private:
    // The stride must preserve alignment across rows in both directions. A
    // 12-byte UInt96 key, for example, cannot keep a UInt64 field aligned.
    static void _dispatch(size_t width, const char* packed, const char* field, auto&& copy) {
        auto dispatch = [&]<typename Fixed>() {
            if (sizeof(Key) % alignof(Fixed) == 0 &&
                reinterpret_cast<uintptr_t>(packed) % alignof(Fixed) == 0 &&
                reinterpret_cast<uintptr_t>(field) % alignof(Fixed) == 0) {
                copy.template operator()<Fixed, true>();
            } else {
                copy.template operator()<Fixed, false>();
            }
        };
        switch (width) {
        case sizeof(uint8_t):
            return dispatch.template operator()<uint8_t>();
        case sizeof(uint16_t):
            return dispatch.template operator()<uint16_t>();
        case sizeof(uint32_t):
            return dispatch.template operator()<uint32_t>();
        case sizeof(uint64_t):
            return dispatch.template operator()<uint64_t>();
        case sizeof(UInt128):
            return dispatch.template operator()<UInt128>();
        default:
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "pack_fixeds input invalid key size, key_size={}", width);
        }
    }

    PackedFields _fields;
};

} // namespace doris
