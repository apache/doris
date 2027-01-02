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

#include "core/types.h"
#include "exec/common/hash_table/hash_map_context.h"
#include "exprs/aggregate/aggregate_function.h"

namespace doris {

enum class HashKeyType {
    EMPTY = 0,
    without_key,
    serialized,
    int8_key,
    int16_key,
    int32_key,
    int64_key,
    int128_key,
    int256_key,
    string_key,
    fixed64,
    fixed72,
    fixed96,
    fixed104,
    fixed128,
    fixed136,
    fixed256
};

inline HashKeyType get_hash_key_type_with_fixed(size_t size) {
    if (size <= sizeof(UInt64)) {
        return HashKeyType::fixed64;
    } else if (size <= sizeof(UInt72)) {
        return HashKeyType::fixed72;
    } else if (size <= sizeof(UInt96)) {
        return HashKeyType::fixed96;
    } else if (size <= sizeof(UInt104)) {
        return HashKeyType::fixed104;
    } else if (size <= sizeof(UInt128)) {
        return HashKeyType::fixed128;
    } else if (size <= sizeof(UInt136)) {
        return HashKeyType::fixed136;
    } else if (size <= sizeof(UInt256)) {
        return HashKeyType::fixed256;
    } else {
        return HashKeyType::serialized;
    }
}

inline HashKeyType get_hash_key_type_fixed(const std::vector<DataTypePtr>& data_types) {
    if (data_types.size() >= PACKED_KEY_BITMAP_BITS) {
        return HashKeyType::serialized;
    }

    bool has_null = false;
    size_t key_byte_size = 0;

    for (const auto& data_type : data_types) {
        if (is_complex_type(data_type->get_primitive_type()) ||
            !data_type->have_maximum_size_of_value()) {
            return HashKeyType::serialized;
        }
        key_byte_size += data_type->get_size_of_value_in_memory();
        if (data_type->is_nullable()) {
            has_null = true;
            key_byte_size--;
        }
    }

    return get_hash_key_type_with_fixed(has_null + key_byte_size);
}

inline HashKeyType get_hash_key_type(const std::vector<DataTypePtr>& data_types) {
    // Reject binary before the multi-key serialization fallback can enable joins or grouping.
    for (const auto& type : data_types) {
        if (type->get_primitive_type() == TYPE_VARBINARY) {
            throw Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                            "VARBINARY hash keys are not supported");
        }
    }
    if (data_types.size() > 1) {
        return get_hash_key_type_fixed(data_types);
    }
    if (data_types.empty()) {
        return HashKeyType::without_key;
    }
    if (is_complex_type(data_types[0]->get_primitive_type())) {
        return HashKeyType::serialized;
    }

    auto t = remove_nullable(data_types[0]);
    if (t->get_primitive_type() == TYPE_VARIANT) {
        // Variant equality is defined by its canonical serialized value, so it cannot use a
        // fixed-width or string-key specialization even when it is the only grouping/join key.
        return HashKeyType::serialized;
    }
    if (!t->have_maximum_size_of_value()) {
        if (is_string_type(t->get_primitive_type()) || t->get_primitive_type() == TYPE_JSONB) {
            return HashKeyType::string_key;
        }
        throw Exception(ErrorCode::INTERNAL_ERROR, "meet invalid type, type={}", t->get_name());
    }

    size_t size = t->get_size_of_value_in_memory();
    if (size == sizeof(UInt8)) {
        return HashKeyType::int8_key;
    } else if (size == sizeof(UInt16)) {
        return HashKeyType::int16_key;
    } else if (size == sizeof(UInt32)) {
        return HashKeyType::int32_key;
    } else if (size == sizeof(UInt64)) {
        return HashKeyType::int64_key;
    } else if (size == sizeof(UInt128)) {
        return HashKeyType::int128_key;
    } else if (size == sizeof(UInt256)) {
        return HashKeyType::int256_key;
    } else {
        throw Exception(ErrorCode::INTERNAL_ERROR, "meet invalid type size, size={}, type={}", size,
                        t->get_name());
    }
}

// A physical layout can be bound before build values or a concrete table exist.
class KeyLayoutSpec {
public:
    explicit KeyLayoutSpec(const DataTypes& types)
            : KeyLayoutSpec(types, get_hash_key_type(types)) {}

    KeyLayoutSpec(const DataTypes& types, HashKeyType kind) : _kind(kind) {
        if (types.size() == 1) {
            _single = types.front();
        }
        if (kind >= HashKeyType::fixed64 && kind <= HashKeyType::fixed256) {
            for (const auto& type : types) {
                _fields.push_back(
                        {.width = type->get_size_of_value_in_memory() - type->is_nullable(),
                         .type = remove_nullable(type)->get_primitive_type()});
            }
        }
    }

    HashKeyType kind() const { return _kind; }

    // Includes allocator padding. A masked null-safe key and a normalized
    // floating key can share the same private column.
    size_t fixed_copy_bytes(size_t rows, bool replace_nulls) const {
        if (!rows || _kind < HashKeyType::int8_key || _kind > HashKeyType::int256_key ||
            (!replace_nulls && !is_float_or_double(single_type()))) {
            return 0;
        }
        const auto width = remove_nullable(_single)->get_size_of_value_in_memory();
        switch (width) {
        case 1:
            return PaddedPODArray<UInt8>::allocated_bytes_for_elements(rows);
        case 2:
            return PaddedPODArray<UInt16>::allocated_bytes_for_elements(rows);
        case 4:
            return PaddedPODArray<UInt32>::allocated_bytes_for_elements(rows);
        case 8:
            return PaddedPODArray<UInt64>::allocated_bytes_for_elements(rows);
        case 16:
            return PaddedPODArray<UInt128>::allocated_bytes_for_elements(rows);
        case 32:
            return PaddedPODArray<UInt256>::allocated_bytes_for_elements(rows);
        default:
            throw Exception(ErrorCode::INTERNAL_ERROR, "Invalid key width {}", width);
        }
    }

    size_t key_bytes(size_t rows, size_t variable_bytes, bool replace_nulls) const {
        if (_kind == HashKeyType::serialized) {
            return rows * sizeof(StringRef) + variable_bytes;
        }
        if (_kind == HashKeyType::string_key) {
            return rows * sizeof(StringRef);
        }
        if (!_fields.empty()) {
            // For example a ten-byte tuple occupies a twelve-byte UInt96.
            constexpr size_t widths[] = {sizeof(UInt64),  sizeof(UInt72),  sizeof(UInt96),
                                         sizeof(UInt104), sizeof(UInt128), sizeof(UInt136),
                                         sizeof(UInt256)};
            return rows *
                   widths[static_cast<size_t>(_kind) - static_cast<size_t>(HashKeyType::fixed64)];
        }
        return fixed_copy_bytes(rows, replace_nulls);
    }

    bool single_nullable() const { return _single && _single->is_nullable(); }
    PrimitiveType single_type() const { return remove_nullable(_single)->get_primitive_type(); }
    const PackedFields& packed_fields() const { return _fields; }

private:
    HashKeyType _kind;
    DataTypePtr _single;
    PackedFields _fields;
};

} // namespace doris
