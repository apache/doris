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

#include "exec/common/hash_table/key_layout.h"

#include "common/compare.h"
#include "common/config.h"
#include "core/column/column_vector.h"

namespace doris {

const IColumn* FixedKeyBuffer::prepare(const IColumn& input, const uint8_t* masked_payloads) {
    release();
    const auto& source = input.is_nullable()
                                 ? assert_cast<const ColumnNullable&>(input).get_nested_column()
                                 : input;
    auto column = source.as_equality_key_column();
    // Null-safe JOIN can still compare the bytes in the shared NULL bucket.
    // Mutating a shared source here would change the projected column.
    if (masked_payloads && simd::contain_one(masked_payloads, source.size())) {
        auto copy = IColumn::mutate(std::move(column));
        copy->replace_column_null_data(masked_payloads);
        column = std::move(copy);
    }
    if (column.get() == &source) {
        return &source;
    }
    copied_bytes = column->allocated_bytes();
    owner = std::move(column);
    return owner.get();
}

void key_layout_detail::write_float_field(PrimitiveType type, const IColumn& column,
                                          const uint8_t* nulls, char* dest, size_t stride,
                                          uint32_t rows) {
    auto write = [&]<PrimitiveType T>() {
        const auto& values = assert_cast<const ColumnVector<T>&>(column).get_data();
        for (uint32_t row = 0; row < rows; ++row) {
            using Value = typename ColumnVector<T>::value_type;
            Value value = nulls && nulls[row] ? Value {} : values[row];
            NormalizeFloat(value);
            memcpy_fixed<Value, false>(dest + row * stride, reinterpret_cast<const char*>(&value));
        }
    };
    if (type == TYPE_FLOAT) {
        write.template operator()<TYPE_FLOAT>();
    } else {
        DCHECK_EQ(type, TYPE_DOUBLE);
        write.template operator()<TYPE_DOUBLE>();
    }
}

const StringRef* StringKeyLayout::read(const KeyInput& columns, uint32_t rows,
                                       const uint8_t* null_map, Buffer& buffer) const {
    auto& keys = buffer.keys;
    keys.resize(rows);
    with_string_key_column(*columns.front(), [&](const auto& strings) {
        for (uint32_t row = 0; row < rows; ++row) {
            // NULLs have a separate slot or join bucket. Ignore any residual
            // bytes below the mask, even when the join compares raw keys.
            keys[row] = null_map && null_map[row] ? StringRef {} : strings.get_data_at(row);
        }
    });
    return keys.data();
}

void StringKeyLayout::append_keys(std::span<const StringRef> keys, MutableColumns& columns) const {
    if (!keys.empty()) {
        columns.front()->reserve(columns.front()->size() + keys.size());
        columns.front()->insert_many_strings(keys.data(), keys.size());
    }
}

const StringRef* SerializedKeyLayout::read(const KeyInput& columns, uint32_t rows,
                                           const uint8_t* null_map, Buffer& buffer) const {
    buffer.release();
    auto& keys = buffer.keys;
    keys.resize(rows);
    if (rows == 0) {
        return keys.data();
    }
    const auto limit = static_cast<size_t>(config::pre_serialize_keys_limit_bytes);
    size_t stride = 0;
    bool compact = false;
    for (size_t i = 0; i < columns.size(); ++i) {
        const auto width = columns[i]->get_max_row_byte_size();
        if (width > limit / rows - stride) {
            compact = true;
            break;
        }
        stride += width;
    }

    // The compact path allocates each complete row once. An outer NULL
    // already has a dedicated bucket; nested NULLs stay in the encoding.
    if (compact) {
        for (uint32_t row = 0; row < rows; ++row) {
            if (null_map && columns.size() == 1 && null_map[row]) {
                keys[row] = StringRef {};
                continue;
            }
            size_t size = 0;
            for (size_t i = 0; i < columns.size(); ++i) {
                if (__builtin_add_overflow(size, columns[i]->serialize_size_at(row), &size)) {
                    throw Exception(ErrorCode::INTERNAL_ERROR, "Serialized key size overflow");
                }
            }
            auto* begin = buffer.arena.alloc(size);
            auto* pos = begin;
            for (size_t i = 0; i < columns.size(); ++i) {
                pos += columns[i]->serialize_key(pos, row);
            }
            DCHECK_EQ(pos, begin + size);
            keys[row] = StringRef(begin, size);
        }
    } else {
        char* data = buffer.arena.alloc(stride * rows);
        for (uint32_t row = 0; row < rows; ++row) {
            keys[row] = StringRef(data + row * stride, 0);
        }
        for (size_t i = 0; i < columns.size(); ++i) {
            const auto* column = columns[i];
            if (column->is_column_string() || column->is_column_string64()) {
                column->serialize(keys.data(), rows);
                continue;
            }
            for (uint32_t row = 0; row < rows; ++row) {
                keys[row].size += column->serialize_key(data + stride * row + keys[row].size, row);
                DCHECK_LE(keys[row].size, stride);
            }
        }
        if (null_map && columns.size() == 1) {
            for (uint32_t row = 0; row < rows; ++row) {
                if (null_map[row]) {
                    keys[row] = StringRef {};
                }
            }
        }
    }
    return keys.data();
}

void SerializedKeyLayout::append_keys(std::span<StringRef> keys, MutableColumns& columns) const {
    for (auto& column : columns) {
        column->deserialize(keys.data(), keys.size());
    }
}

} // namespace doris
