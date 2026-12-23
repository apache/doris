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
#include <string_view>
#include <vector>

#include "core/column/column_map.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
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

inline PBlock legacy_variant_wire_with_sentinels(std::string_view body, uint32_t rows,
                                                 bool with_doc, std::string_view outer_nulls = {},
                                                 int version = 13) {
    const DataTypeInt64 bigint;
    auto head = ColumnInt64::create();
    auto tail = ColumnInt64::create();
    for (uint32_t row = 0; row < rows; ++row) {
        head->insert_value(100 + row);
        tail->insert_value(200 + row);
    }
    const auto nullable_size = outer_nulls.empty() ? 0 : sizeof(bool) + 2 * sizeof(size_t) + rows;
    std::string bytes(bigint.get_uncompressed_serialized_bytes(*head, version) + nullable_size +
                              body.size() +
                              bigint.get_uncompressed_serialized_bytes(*tail, version),
                      '\0');
    char* cursor = bigint.serialize(*head, bytes.data(), version);
    if (!outer_nulls.empty()) {
        const IColumn* row_shape = head.get();
        size_t saved_rows = 0;
        cursor = serialize_const_flag_and_row_num(&row_shape, cursor, &saved_rows);
        std::memcpy(cursor, outer_nulls.data(), saved_rows);
        cursor += saved_rows;
    }
    std::memcpy(cursor, body.data(), body.size());
    cursor += body.size();
    cursor = bigint.serialize(*tail, cursor, version);

    PBlock wire;
    wire.set_be_exec_version(version);
    bigint.to_pb_column_meta(wire.add_column_metas());
    auto* variant = wire.add_column_metas();
    variant->set_type(PGenericType::VARIANT);
    variant->set_is_nullable(!outer_nulls.empty());
    if (with_doc) {
        variant->set_variant_enable_doc_mode(false);
    }
    bigint.to_pb_column_meta(wire.add_column_metas());
    wire.set_column_values(bytes.data(), cursor - bytes.data());
    return wire;
}

// Keep each dotted key in one protobuf path component, as a V1 writer can.
inline PBlock legacy_variant_dotted_path_block(bool with_doc, bool shared_prefix) {
    const int version = with_doc ? 13 : 8;
    constexpr uint32_t rows = 1;
    const auto sparse = legacy_variant_wire_map(rows);
    const auto doc = with_doc ? legacy_variant_wire_map(rows) : ColumnMap::MutablePtr {};
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto make_path = [&](std::string_view key, int32_t value) {
        auto values = ColumnInt32::create();
        values->insert_value(value);
        return LegacyVariantWirePath {PathInData(PathInData::Parts {{key, false, 0}}), int_type,
                                      std::move(values)};
    };
    const auto ab = make_path("a.b", shared_prefix ? 1 : 7);
    const auto body = shared_prefix
                              ? legacy_variant_wire_body(version, rows, *sparse, doc.get(),
                                                         {ab, make_path("a.c", 2)})
                              : legacy_variant_wire_body(version, rows, *sparse, doc.get(), {ab});
    return legacy_variant_wire_with_sentinels(body, rows, with_doc, {}, version);
}

} // namespace doris::test
