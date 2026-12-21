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

#include "exec/sink/writer/deltalake/delta_write_validator.h"

#include <gen_cpp/ExternalTableSchema_types.h>

#include <algorithm>
#include <string>

#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"

namespace doris::deltalake {
namespace {

using schema::external::TField;
using schema::external::TFieldPtr;

Status validate_range(const TFieldPtr& ref, const IColumn& column, size_t begin, size_t end,
                      const std::string& parent, bool map_key = false);

Status validate_children(const TField& field, const IColumn& column, size_t begin, size_t end,
                         const std::string& path) {
    switch (field.type.type) {
    case TPrimitiveType::STRUCT: {
        const auto* structure = check_and_get_column<ColumnStruct>(column);
        const auto& children = field.nestedField.struct_field.fields;
        if (structure == nullptr || structure->tuple_size() != children.size()) {
            return Status::InvalidArgument("Delta struct '{}' does not match input columns", path);
        }
        for (size_t i = 0; i < children.size(); ++i) {
            RETURN_IF_ERROR(
                    validate_range(children[i], structure->get_column(i), begin, end, path));
        }
        break;
    }
    case TPrimitiveType::ARRAY: {
        const auto* array = check_and_get_column<ColumnArray>(column);
        if (array == nullptr) {
            return Status::InvalidArgument("Delta array '{}' does not match input column", path);
        }
        RETURN_IF_ERROR(validate_range(field.nestedField.array_field.item_field, array->get_data(),
                                       array->offset_at(begin), array->get_offsets()[end - 1],
                                       path));
        break;
    }
    case TPrimitiveType::MAP: {
        const auto* map = check_and_get_column<ColumnMap>(column);
        if (map == nullptr) {
            return Status::InvalidArgument("Delta map '{}' does not match input column", path);
        }
        const auto& entry = field.nestedField.map_field;
        size_t first = map->offset_at(begin);
        size_t last = map->get_offsets()[end - 1];
        RETURN_IF_ERROR(validate_range(entry.key_field, map->get_keys(), first, last, path, true));
        RETURN_IF_ERROR(validate_range(entry.value_field, map->get_values(), first, last, path));
        break;
    }
    default:
        break;
    }
    return Status::OK();
}

Status validate_range(const TFieldPtr& ref, const IColumn& input, size_t begin, size_t end,
                      const std::string& parent, bool map_key) {
    if (!ref.field_ptr) {
        return Status::InvalidArgument("Missing Delta write field below '{}'", parent);
    }
    if (begin == end) {
        return Status::OK();
    }
    const TField& field = *ref.field_ptr;
    if (field.is_optional && !map_key && field.type.type != TPrimitiveType::ARRAY &&
        field.type.type != TPrimitiveType::STRUCT && field.type.type != TPrimitiveType::MAP) {
        return Status::OK();
    }
    const IColumn* column = &input;
    if (auto* constant = check_and_get_column<ColumnConst>(input)) {
        column = &constant->get_data_column();
        begin = 0;
        end = 1;
    }

    const std::string path = parent.empty() ? field.name : parent + "." + field.name;
    const auto* nullable = check_and_get_column<ColumnNullable>(*column);
    if (nullable == nullptr) {
        return validate_children(field, *column, begin, end, path);
    }

    const auto& nulls = nullable->get_null_map_data();
    const auto* first = nulls.data() + begin;
    const auto* limit = nulls.data() + end;
    const auto is_null = [](UInt8 value) { return value != 0; };
    const auto* next_null = std::find_if(first, limit, is_null);
    if (next_null == limit) {
        return validate_children(field, nullable->get_nested_column(), begin, end, path);
    }
    if (map_key || !field.is_optional) {
        return Status::DataQualityError("Delta {} '{}' contains NULL",
                                        map_key ? "map key" : "required field", path);
    }
    // Nested slots under NULL parents may hold arbitrary defaults. Visit only visible intervals.
    while (first != limit) {
        if (first != next_null) {
            RETURN_IF_ERROR(validate_children(field, nullable->get_nested_column(),
                                              first - nulls.data(), next_null - nulls.data(),
                                              path));
        }
        first = std::find(next_null, limit, 0);
        next_null = std::find_if(first, limit, is_null);
    }
    return Status::OK();
}
} // namespace

Status validate_write_block(const schema::external::TSchema& schema, const Block& block) {
    const auto& fields = schema.root_field.fields;
    if (fields.size() != block.columns()) {
        return Status::InvalidArgument("Delta write schema has {} fields but block has {} columns",
                                       fields.size(), block.columns());
    }
    for (size_t i = 0; i < fields.size(); ++i) {
        RETURN_IF_ERROR(
                validate_range(fields[i], *block.get_by_position(i).column, 0, block.rows(), ""));
    }
    return Status::OK();
}
} // namespace doris::deltalake
