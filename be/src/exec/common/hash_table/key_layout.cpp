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

#include "common/config.h"

namespace doris {

const StringRef* StringKeyLayout::read(const EqualityKeyColumns& columns, uint32_t rows,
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

void StringKeyLayout::unpack(std::span<const StringRef> keys, MutableColumns& columns) const {
    if (!keys.empty()) {
        columns.front()->reserve(keys.size());
        columns.front()->insert_many_strings(keys.data(), keys.size());
    }
}

size_t SerializedKeyLayout::Buffer::estimate(const ColumnRawPtrs& columns, uint32_t rows) {
    size_t bytes = sizeof(StringRef) * rows;
    for (const auto* column : columns) {
        bytes += column->byte_size();
    }
    return bytes;
}

const StringRef* SerializedKeyLayout::read(const EqualityKeyColumns& columns, uint32_t rows,
                                           const uint8_t* null_map, Buffer& buffer) const {
    buffer.release();
    auto& keys = buffer.keys;
    keys.resize(rows);
    size_t stride = 0;
    for (size_t i = 0; i < columns.size(); ++i) {
        const auto* column = columns[i];
        stride += column->get_max_row_byte_size();
    }

    // One unusually large value can make a fixed stride too expensive.
    // In that case append the fields of each row contiguously in the arena.
    const size_t total_bytes = stride * rows;
    const auto limit = static_cast<size_t>(config::pre_serialize_keys_limit_bytes);
    if (total_bytes > limit) {
        for (uint32_t row = 0; row < rows; ++row) {
            const char* begin = nullptr;
            size_t size = 0;
            for (size_t i = 0; i < columns.size(); ++i) {
                const auto* column = columns[i];
                size += column->serialize_value_into_arena(row, buffer.arena, begin).size;
            }
            keys[row] = StringRef(begin, size);
        }
    } else {
        const char* data = buffer.arena.alloc(total_bytes);
        for (uint32_t row = 0; row < rows; ++row) {
            keys[row] = StringRef(data + row * stride, 0);
        }
        for (size_t i = 0; i < columns.size(); ++i) {
            const auto* column = columns[i];
            column->serialize(keys.data(), rows);
        }
    }
    // A single nullable JOIN key has its outer NULL map stripped before serialization.
    // The NULL bucket still compares keys, so ignore any hidden fields on those rows.
    if (null_map && columns.size() == 1) {
        for (uint32_t row = 0; row < rows; ++row) {
            if (null_map[row]) {
                keys[row] = StringRef {};
            }
        }
    }
    return keys.data();
}

void SerializedKeyLayout::unpack(std::span<StringRef> keys, MutableColumns& columns) const {
    for (auto& column : columns) {
        column->deserialize(keys.data(), keys.size());
    }
}

} // namespace doris
