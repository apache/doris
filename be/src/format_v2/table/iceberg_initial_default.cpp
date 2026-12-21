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

#include "format_v2/table/iceberg_initial_default.h"

#include <rapidjson/document.h>

#include <algorithm>
#include <deque>
#include <string>
#include <utility>

#include "core/assert_cast.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/field.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "format/table/iceberg_default_value.h"
#include "format_v2/column_data.h"
#include "format_v2/table/iceberg_schema_utils.h"
#include "util/string_util.h"
#include "util/url_coding.h"

namespace doris::format::iceberg {
namespace {

Status build_null_default(const ColumnDefinition& field, const DataTypePtr& data_type,
                          Field* result) {
    DORIS_CHECK(data_type != nullptr);
    DORIS_CHECK(result != nullptr);
    if (field.is_optional.has_value() && !*field.is_optional) {
        return Status::InvalidArgument("Required Iceberg field '{}' has a null default",
                                       field.name);
    }
    if (!data_type->is_nullable()) {
        return Status::InternalError(
                "Optional Iceberg field '{}' has a null default, but its Doris type '{}' is not "
                "nullable",
                field.name, data_type->get_name());
    }
    *result = Field();
    return Status::OK();
}

const ColumnDefinition* find_struct_child(const ColumnDefinition& field, const std::string& name) {
    const auto exact_child = std::ranges::find_if(
            field.children, [&](const auto& candidate) { return iequal(candidate.name, name); });
    if (exact_child != field.children.end()) {
        return &*exact_child;
    }
    const auto aliased_child = std::ranges::find_if(field.children, [&](const auto& candidate) {
        return std::ranges::any_of(candidate.name_mapping,
                                   [&](const auto& alias) { return iequal(alias, name); });
    });
    return aliased_child == field.children.end() ? nullptr : &*aliased_child;
}

Status build_initial_default_field(const ColumnDefinition& field, const DataTypePtr& data_type,
                                   std::deque<std::string>* binary_storage, Field* result);

Status build_json_default_field(const ColumnDefinition& field, const DataTypePtr& data_type,
                                const rapidjson::Value& json_value,
                                std::deque<std::string>* binary_storage, Field* result);

Status build_json_struct_default(const ColumnDefinition& field, const DataTypePtr& value_type,
                                 const rapidjson::Value& json_value,
                                 std::deque<std::string>* binary_storage, Field* result) {
    if (!json_value.IsObject()) {
        return Status::InvalidArgument("Invalid Iceberg struct default for field '{}'", field.name);
    }

    const auto& struct_type = assert_cast<const DataTypeStruct&>(*value_type);
    Struct struct_value;
    struct_value.reserve(struct_type.get_elements().size());
    for (size_t index = 0; index < struct_type.get_elements().size(); ++index) {
        const auto* child = find_struct_child(field, struct_type.get_element_name(index));
        if (child == nullptr || !child->has_identifier_field_id()) {
            return Status::InvalidArgument(
                    "Iceberg struct default for field '{}' has incomplete child metadata",
                    field.name);
        }

        const std::string child_id = std::to_string(child->get_identifier_field_id());
        const auto member = json_value.FindMember(child_id.c_str());
        Field child_value;
        if (member == json_value.MemberEnd()) {
            RETURN_IF_ERROR(build_initial_default_field(*child, struct_type.get_element(index),
                                                        binary_storage, &child_value));
        } else {
            RETURN_IF_ERROR(build_json_default_field(*child, struct_type.get_element(index),
                                                     member->value, binary_storage, &child_value));
        }
        struct_value.push_back(std::move(child_value));
    }
    *result = Field::create_field<TYPE_STRUCT>(std::move(struct_value));
    return Status::OK();
}

// The child ColumnDefinition, recursively transported from the item TField, describes the element
// schema and its field-level default metadata. It cannot represent a particular list literal's
// length or per-position values, so the parent initial-default keeps those values in Iceberg's
// single-value JSON array.
Status build_json_array_default(const ColumnDefinition& field, const DataTypePtr& value_type,
                                const rapidjson::Value& json_value,
                                std::deque<std::string>* binary_storage, Field* result) {
    if (!json_value.IsArray() || field.children.size() != 1) {
        return Status::InvalidArgument("Invalid Iceberg list default for field '{}'", field.name);
    }

    const auto& array_type = assert_cast<const DataTypeArray&>(*value_type);
    Array array_value;
    array_value.reserve(json_value.Size());
    for (const auto& json_element : json_value.GetArray()) {
        Field element_value;
        RETURN_IF_ERROR(build_json_default_field(field.children.front(),
                                                 array_type.get_nested_type(), json_element,
                                                 binary_storage, &element_value));
        array_value.push_back(std::move(element_value));
    }
    *result = Field::create_field<TYPE_ARRAY>(std::move(array_value));
    return Status::OK();
}

// The child ColumnDefinitions, recursively transported from the key/value TFields, describe entry
// schemas and field-level default metadata. They cannot represent the number, order, or concrete
// values of map entries, so the parent initial-default keeps the entries in Iceberg's single-value
// JSON key/value arrays.
Status build_json_map_default(const ColumnDefinition& field, const DataTypePtr& value_type,
                              const rapidjson::Value& json_value,
                              std::deque<std::string>* binary_storage, Field* result) {
    if (!json_value.IsObject() || !json_value.HasMember("keys") || !json_value["keys"].IsArray() ||
        !json_value.HasMember("values") || !json_value["values"].IsArray() ||
        field.children.size() != 2) {
        return Status::InvalidArgument("Invalid Iceberg map default for field '{}'", field.name);
    }
    const auto& keys = json_value["keys"];
    const auto& values = json_value["values"];
    if (keys.Size() != values.Size()) {
        return Status::InvalidArgument(
                "Iceberg map default for field '{}' has {} keys but {} values", field.name,
                keys.Size(), values.Size());
    }

    const auto& map_type = assert_cast<const DataTypeMap&>(*value_type);
    Array key_fields;
    Array value_fields;
    key_fields.reserve(keys.Size());
    value_fields.reserve(values.Size());
    for (rapidjson::SizeType index = 0; index < keys.Size(); ++index) {
        Field key_value;
        Field mapped_value;
        RETURN_IF_ERROR(build_json_default_field(field.children[0], map_type.get_key_type(),
                                                 keys[index], binary_storage, &key_value));
        RETURN_IF_ERROR(build_json_default_field(field.children[1], map_type.get_value_type(),
                                                 values[index], binary_storage, &mapped_value));
        key_fields.push_back(std::move(key_value));
        value_fields.push_back(std::move(mapped_value));
    }
    Map map_value;
    map_value.push_back(Field::create_field<TYPE_ARRAY>(std::move(key_fields)));
    map_value.push_back(Field::create_field<TYPE_ARRAY>(std::move(value_fields)));
    *result = Field::create_field<TYPE_MAP>(std::move(map_value));
    return Status::OK();
}

Status build_json_scalar_default(const ColumnDefinition& field, const DataTypePtr& value_type,
                                 const rapidjson::Value& json_value,
                                 std::deque<std::string>* binary_storage, Field* result) {
    const auto primitive_type = value_type->get_primitive_type();
    if (primitive_type == TYPE_VARIANT) {
        return Status::InvalidArgument(
                "Iceberg VARIANT initial-default for field '{}' must be NULL", field.name);
    }
    std::string serialized_value = doris::iceberg::detail::json_scalar_text(json_value);
    const bool binary_like =
            field.initial_default_value_is_base64 || primitive_type == TYPE_VARBINARY;
    if (binary_like) {
        if (!json_value.IsString()) {
            return Status::InvalidArgument(
                    "Iceberg binary default for field '{}' is not a JSON string", field.name);
        }
        binary_storage->emplace_back();
        RETURN_IF_ERROR(doris::iceberg::detail::decode_json_binary(serialized_value,
                                                                   &binary_storage->back()));
        if (primitive_type == TYPE_VARBINARY) {
            *result = Field::create_field<TYPE_VARBINARY>(StringView(binary_storage->back()));
        } else if (is_string_type(primitive_type)) {
            *result = Field::create_field<TYPE_STRING>(binary_storage->back());
        } else {
            return Status::InvalidArgument(
                    "Iceberg binary default for field '{}' has incompatible Doris type '{}'",
                    field.name, value_type->get_name());
        }
        return Status::OK();
    }

    if (is_string_type(primitive_type)) {
        if (!json_value.IsString()) {
            return Status::InvalidArgument("Iceberg string default for field '{}' is not a string",
                                           field.name);
        }
        *result = Field::create_field<TYPE_STRING>(std::move(serialized_value));
        return Status::OK();
    }
    // TIMESTAMP_NS is a civil timestamp like DATETIMEV2. Only normalize its text here;
    // the original type below still parses all nine fractional digits.
    doris::iceberg::detail::normalize_timestamp_for_doris(
            primitive_type == TYPE_TIMESTAMP_NS ? TYPE_DATETIMEV2 : primitive_type,
            &serialized_value);
    if (doris::iceberg::detail::parse_non_finite_default(primitive_type, serialized_value,
                                                         result)) {
        return Status::OK();
    }
    RETURN_IF_ERROR(value_type->get_serde()->from_fe_string(serialized_value, *result));
    return Status::OK();
}

Status build_json_default_field(const ColumnDefinition& field, const DataTypePtr& data_type,
                                const rapidjson::Value& json_value,
                                std::deque<std::string>* binary_storage, Field* result) {
    DORIS_CHECK(data_type != nullptr);
    DORIS_CHECK(binary_storage != nullptr);
    DORIS_CHECK(result != nullptr);
    if (json_value.IsNull()) {
        return build_null_default(field, data_type, result);
    }

    const auto value_type = remove_nullable(data_type);
    switch (value_type->get_primitive_type()) {
    case TYPE_STRUCT:
        return build_json_struct_default(field, value_type, json_value, binary_storage, result);
    case TYPE_ARRAY:
        return build_json_array_default(field, value_type, json_value, binary_storage, result);
    case TYPE_MAP:
        return build_json_map_default(field, value_type, json_value, binary_storage, result);
    default:
        return build_json_scalar_default(field, value_type, json_value, binary_storage, result);
    }
}

Status build_initial_default_field(const ColumnDefinition& field, const DataTypePtr& data_type,
                                   std::deque<std::string>* binary_storage, Field* result) {
    DORIS_CHECK(data_type != nullptr);
    DORIS_CHECK(binary_storage != nullptr);
    DORIS_CHECK(result != nullptr);
    if (!field.initial_default_value.has_value()) {
        if (field.is_optional.has_value() && !*field.is_optional) {
            return Status::InvalidArgument(
                    "Required Iceberg field '{}' is missing from the data file and has no initial "
                    "default",
                    field.name);
        }
        return build_null_default(field, data_type, result);
    }

    const auto value_type = remove_nullable(data_type);
    const auto primitive_type = value_type->get_primitive_type();
    if (primitive_type == TYPE_VARIANT) {
        return Status::InvalidArgument(
                "Iceberg VARIANT initial-default for field '{}' must be NULL", field.name);
    }
    if (is_complex_type(primitive_type)) {
        rapidjson::Document document;
        document.Parse<rapidjson::kParseFullPrecisionFlag>(field.initial_default_value->data(),
                                                           field.initial_default_value->size());
        if (document.HasParseError()) {
            return Status::InvalidArgument("Invalid Iceberg JSON initial default for field '{}'",
                                           field.name);
        }
        return build_json_default_field(field, data_type, document, binary_storage, result);
    }

    if (field.initial_default_value_is_base64 || primitive_type == TYPE_VARBINARY) {
        binary_storage->emplace_back();
        if (!base64_decode(*field.initial_default_value, &binary_storage->back())) {
            return Status::InvalidArgument("Invalid Base64 Iceberg initial default for field {}",
                                           field.name);
        }
        if (primitive_type == TYPE_VARBINARY) {
            *result = Field::create_field<TYPE_VARBINARY>(StringView(binary_storage->back()));
        } else if (is_string_type(primitive_type)) {
            *result = Field::create_field<TYPE_STRING>(binary_storage->back());
        } else {
            return Status::InvalidArgument(
                    "Base64 Iceberg initial default has incompatible Doris type {} for field {}",
                    data_type->get_name(), field.name);
        }
        return Status::OK();
    }

    if (doris::iceberg::detail::parse_non_finite_default(primitive_type,
                                                         *field.initial_default_value, result)) {
        return Status::OK();
    }
    RETURN_IF_ERROR(value_type->get_serde()->from_fe_string(*field.initial_default_value, *result));
    return Status::OK();
}

Status build_initial_default_literal(const ColumnDefinition& table_field, VExprSPtr* literal) {
    DORIS_CHECK(table_field.type != nullptr);
    DORIS_CHECK(table_field.initial_default_value.has_value());
    DORIS_CHECK(literal != nullptr);

    std::deque<std::string> binary_storage;
    Field initial_default;
    RETURN_IF_ERROR(build_initial_default_field(table_field, table_field.type, &binary_storage,
                                                &initial_default));
    // VLiteral inserts the Field into an owning column before binary_storage is destroyed.
    *literal = VLiteral::create_shared(table_field.type, initial_default);
    return Status::OK();
}

} // namespace

Status prepare_iceberg_initial_default_exprs(ColumnDefinition* column) {
    DORIS_CHECK(column != nullptr);
    if (column->initial_default_value.has_value()) {
        VExprSPtr literal;
        RETURN_IF_ERROR(build_initial_default_literal(*column, &literal));
        column->default_expr = VExprContext::create_shared(std::move(literal));
    }
    for (auto& child : column->children) {
        RETURN_IF_ERROR(prepare_iceberg_initial_default_exprs(&child));
    }
    return Status::OK();
}

// Resolve the leaf while the root's binary storage is alive. A missing struct can have a
// non-NULL initial default whose key is NULL, or inherit a default from one of its children.
Status build_iceberg_missing_key_default(const std::vector<ColumnDefinition>& path,
                                         bool require_complete_metadata, VExprSPtr* literal) {
    DORIS_CHECK(!path.empty());
    DORIS_CHECK(literal != nullptr);
    const auto& root = path.front();
    std::deque<std::string> binary_storage;
    Field root_default;
    if (root.initial_default_value.has_value()) {
        RETURN_IF_ERROR(
                build_initial_default_field(root, root.type, &binary_storage, &root_default));
    } else {
        if (require_complete_metadata && !root.is_optional.has_value()) {
            return Status::InvalidArgument(
                    "Iceberg equality delete field '{}' is missing optionality metadata",
                    root.name);
        }
        if (root.is_optional.has_value() && !*root.is_optional) {
            return Status::InvalidArgument("Missing required field: {}", root.name);
        }
    }
    const Field* value = &root_default;
    for (size_t i = 1; i < path.size(); ++i) {
        const auto& parent = path[i - 1];
        if (remove_nullable(parent.type)->get_primitive_type() != TYPE_STRUCT) {
            return Status::NotSupported(
                    "Iceberg equality delete field {} has non-struct ancestor {}", path[i].name,
                    parent.name);
        }
        if (!value->is_null()) {
            DORIS_CHECK(value->get_type() == TYPE_STRUCT);
            const auto& children = value->get<TYPE_STRUCT>();
            const auto index = struct_child_index(parent, path[i]);
            DORIS_CHECK(index < children.size());
            value = &children[index];
        }
    }
    // Traversal through a nullable struct always produces a nullable leaf.
    const auto& type = path.back().type;
    *literal = value->is_null() ? nullptr
                                : VLiteral::create_shared(
                                          path.size() == 1 ? type : make_nullable(type), *value);
    return Status::OK();
}

} // namespace doris::format::iceberg
