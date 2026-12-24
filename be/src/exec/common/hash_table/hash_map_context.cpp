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

#include "exec/common/hash_table/hash_map_context.h"

#include "core/column/column_array.h"
#include "core/column/column_decimal.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"

namespace doris {
namespace {

template <typename... Columns>
bool is_fixed_serialized_column(const IColumn* column) {
    return (is_column<Columns>(column) || ...);
}

// A nullable integer can take either one byte or one plus its value width. Only
// accept concrete vectors/decimals here, never infer a fixed width from byte_size().
const IColumn* find_single_string_key(const ColumnRawPtrs& columns, size_t& fixed_bytes) {
    const IColumn* string_key = nullptr;
    for (const auto* column : columns) {
        if (is_column<ColumnString>(column) || is_column<ColumnString64>(column)) {
            if (string_key) {
                return nullptr;
            }
            string_key = column;
        } else if (is_fixed_serialized_column<ALL_COLUMNS_NUMERIC, ColumnIPv4, ColumnIPv6,
                                              ColumnUUID, ColumnTimeV2, ColumnOffset32,
                                              ColumnOffset64>(column)) {
            fixed_bytes += column->get_max_row_byte_size();
        } else {
            return nullptr;
        }
    }
    return string_key;
}

template <typename Offset>
bool serialize_compact_string_keys(const ColumnRawPtrs& columns, const ColumnStr<Offset>& strings,
                                   size_t fixed_bytes, uint32_t rows, StringRef* keys, Arena& arena,
                                   size_t limit) {
    const auto& offsets = strings.get_offsets();
    DCHECK_LE(rows, offsets.size());
    // Both ColumnString and ColumnString64 serialize a 32-bit length per row.
    fixed_bytes += sizeof(uint32_t);
    const size_t string_bytes = offsets[rows - 1];
    if (string_bytes > limit || fixed_bytes > (limit - string_bytes) / rows) {
        return false;
    }

    // Offsets already contain the prefix sums of the payload lengths. For a
    // BIGINT and strings of lengths 0, 3, 1 the keys start at 0, 12 and 27.
    const size_t total_bytes = fixed_bytes * rows + string_bytes;
    char* buffer = arena.alloc(total_bytes);
    for (size_t i = 0; i < rows; ++i) {
        keys[i] = StringRef(buffer + fixed_bytes * i + offsets[i - 1], 0);
    }
    for (const auto* column : columns) {
        column->serialize(keys, rows);
    }
#ifndef NDEBUG
    for (size_t i = 0; i < rows; ++i) {
        DCHECK_EQ(keys[i].size, fixed_bytes + (offsets[i] - offsets[i - 1]));
    }
#endif
    return true;
}

} // namespace

bool try_batch_serialize_keys(const ColumnRawPtrs& columns, uint32_t rows, StringRef* keys,
                              Arena& arena, size_t limit) {
    if (rows == 0) {
        return true;
    }
    size_t fixed_bytes = 0;
    if (columns.size() > 1) {
        if (const auto* strings = find_single_string_key(columns, fixed_bytes)) {
            if (const auto* str32 = check_and_get_column<ColumnString>(strings)) {
                return serialize_compact_string_keys(columns, *str32, fixed_bytes, rows, keys,
                                                     arena, limit);
            }
            return serialize_compact_string_keys(columns,
                                                 assert_cast<const ColumnString64&>(*strings),
                                                 fixed_bytes, rows, keys, arena, limit);
        }
    }

    // Other key shapes keep the existing fixed-stride layout and its size limit.
    size_t stride = 0;
    for (const auto* column : columns) {
        stride += column->get_max_row_byte_size();
    }
    if (stride > limit / rows) {
        return false;
    }
    char* buffer = arena.alloc(stride * rows);
    for (size_t i = 0; i < rows; ++i) {
        keys[i] = StringRef(buffer + i * stride, 0);
    }
    for (const auto* column : columns) {
        column->serialize(keys, rows);
    }
    return true;
}

} // namespace doris
