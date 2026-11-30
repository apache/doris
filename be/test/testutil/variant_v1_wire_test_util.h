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

#include <gen_cpp/data.pb.h>

#include <cstring>
#include <initializer_list>
#include <string>
#include <vector>

#include "core/column/column_map.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_string.h"
#include "storage/olap_common.h"
#include "util/json/path_in_data.h"
#include "util/unaligned.h"

namespace doris::test {

struct LegacyVariantWirePath {
    PathInData path;
    DataTypePtr type;
    ColumnPtr values;
};

// Writes only the V1 Variant body. The caller owns the surrounding PBlock and Nullable framing.
inline std::string legacy_variant_wire_body(
        int version, uint32_t rows, const ColumnMap& sparse, const ColumnMap* doc = nullptr,
        std::initializer_list<LegacyVariantWirePath> paths = {}) {
    const auto string_type = std::make_shared<DataTypeString>();
    const DataTypeMap map_type(string_type, string_type);
    size_t size =
            2 * sizeof(uint32_t) + map_type.get_uncompressed_serialized_bytes(sparse, version);
    if (doc != nullptr) {
        size += map_type.get_uncompressed_serialized_bytes(*doc, version);
    }
    std::vector<std::string> metadata;
    for (const auto& [path, type, values] : paths) {
        PColumnMeta meta;
        type->to_pb_column_meta(&meta);
        path.to_protobuf(meta.mutable_column_path(), 0);
        metadata.push_back(meta.SerializeAsString());
        size += sizeof(uint32_t) + metadata.back().size() +
                type->get_uncompressed_serialized_bytes(*values, version);
    }

    std::string bytes(size, '\0');
    char* cursor = bytes.data();
    unaligned_store<uint32_t>(cursor, paths.size());
    cursor += sizeof(uint32_t);
    size_t index = 0;
    for (const auto& entry : paths) {
        const auto& meta = metadata[index++];
        unaligned_store<uint32_t>(cursor, meta.size());
        cursor += sizeof(uint32_t);
        std::memcpy(cursor, meta.data(), meta.size());
        cursor += meta.size();
        cursor = entry.type->serialize(*entry.values, cursor, version);
    }
    unaligned_store<uint32_t>(cursor, rows);
    cursor += sizeof(uint32_t);
    cursor = map_type.serialize(sparse, cursor, version);
    if (doc != nullptr) {
        cursor = map_type.serialize(*doc, cursor, version);
    }
    bytes.resize(cursor - bytes.data());
    return bytes;
}

// The optional integer cell lives in the first row only.
inline ColumnMap::MutablePtr legacy_variant_wire_map(size_t rows, const char* key = nullptr,
                                                     int32_t value = 0) {
    auto keys = ColumnString::create();
    auto values = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    if (key != nullptr) {
        keys->insert_data(key, std::strlen(key));
        char cell[1 + sizeof(value)] {static_cast<char>(FieldType::OLAP_FIELD_TYPE_INT)};
        unaligned_store<int32_t>(cell + 1, value);
        values->insert_data(cell, sizeof(cell));
    }
    for (size_t row = 0; row < rows; ++row) {
        offsets->insert_value(keys->size());
    }
    return ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
}

} // namespace doris::test
