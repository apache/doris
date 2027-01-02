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

#include "format_v2/lance/lance_arrow_helper.h"

#include <arrow/extension_type.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>

#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <utility>

#include "common/logging.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"

namespace doris::format::lance {

namespace {

constexpr std::string_view ARROW_EXTENSION_NAME = "ARROW:extension:name";
constexpr std::string_view ARROW_JSON_EXTENSION = "arrow.json";
constexpr std::string_view LANCE_JSON_EXTENSION = "lance.json";
constexpr std::string_view LANCE_BFLOAT16_EXTENSION = "lance.bfloat16";
constexpr std::string_view LANCE_BLOB_EXTENSION = "lance.blob.v2";

int arrow_time_precision(arrow::TimeUnit::type unit) {
    switch (unit) {
    case arrow::TimeUnit::SECOND:
        return 0;
    case arrow::TimeUnit::MILLI:
        return 3;
    case arrow::TimeUnit::MICRO:
    case arrow::TimeUnit::NANO:
        return 6;
    }
    return 6;
}

Status validate_extension_storage(std::string_view extension_name, std::string_view field_name,
                                  const arrow::DataType& storage_type,
                                  LanceExtensionKind* extension_kind) {
    if (extension_name == "arrow.uuid") {
        // The annotation distinguishes canonical UUID bytes from ordinary fixed-size binary.
        if (!storage_type.Equals(arrow::fixed_size_binary(16))) {
            return Status::NotSupported(
                    "Lance UUID extension for field '{}' requires FIXED_SIZE_BINARY(16), got {}",
                    field_name, storage_type.ToString());
        }
        *extension_kind = LanceExtensionKind::UUID;
        return Status::OK();
    }
    if (extension_name == ARROW_JSON_EXTENSION) {
        if (storage_type.id() != arrow::Type::STRING &&
            storage_type.id() != arrow::Type::LARGE_STRING) {
            return Status::NotSupported(
                    "Arrow JSON extension for Lance field '{}' requires UTF8 storage, got {}",
                    field_name, storage_type.ToString());
        }
        *extension_kind = LanceExtensionKind::JSON;
        return Status::OK();
    }
    if (extension_name == LANCE_JSON_EXTENSION) {
        if (storage_type.id() != arrow::Type::LARGE_BINARY) {
            return Status::NotSupported(
                    "Lance JSON extension for field '{}' requires LARGE_BINARY storage, got {}",
                    field_name, storage_type.ToString());
        }
        *extension_kind = LanceExtensionKind::JSON;
        return Status::OK();
    }
    if (extension_name == LANCE_BFLOAT16_EXTENSION) {
        if (!storage_type.Equals(arrow::fixed_size_binary(2))) {
            return Status::NotSupported(
                    "Lance BFloat16 extension for field '{}' requires FIXED_SIZE_BINARY(2) "
                    "storage, got {}",
                    field_name, storage_type.ToString());
        }
        *extension_kind = LanceExtensionKind::BFLOAT16;
        return Status::OK();
    }
    if (extension_name == LANCE_BLOB_EXTENSION) {
        if (storage_type.id() != arrow::Type::STRUCT) {
            return Status::NotSupported("Lance Blob v2 requires STRUCT storage for field '{}'",
                                        field_name);
        }
        *extension_kind = LanceExtensionKind::BLOB;
        return Status::OK();
    }
    return Status::NotSupported("unsupported Lance Arrow extension type '{}' for field '{}'",
                                extension_name, field_name);
}

Status arrow_decimal_to_doris_type(const arrow::Field& field, DataTypePtr* doris_type) {
    const auto& decimal = static_cast<const arrow::DecimalType&>(*field.type());
    const int precision = decimal.precision();
    const int scale = decimal.scale();
    if (precision <= 0 || precision > arrow::Decimal256Type::kMaxPrecision || scale < 0 ||
        scale > precision) {
        return Status::NotSupported(
                "unsupported Lance Arrow decimal type for field '{}': precision={}, scale={}",
                field.name(), precision, scale);
    }
    *doris_type = make_nullable(create_decimal(precision, scale, false));
    return Status::OK();
}

Status arrow_scalar_to_doris_type(const arrow::Field& field, DataTypePtr* doris_type) {
    const auto& arrow_type = field.type();
    const auto nullable_primitive = [&](PrimitiveType type, int scale = 0, int len = -1) {
        *doris_type = DataTypeFactory::instance().create_data_type(type, true, 0, scale, len);
        return Status::OK();
    };
    if (arrow_type->id() == arrow::Type::DICTIONARY) {
        return Status::NotSupported("unsupported Lance Arrow dictionary type for field '{}': {}",
                                    field.name(), arrow_type->ToString());
    }

    switch (arrow_type->id()) {
    case arrow::Type::NA:
        // Required Null leaves can bypass NullableSerDe through FE schema reconstruction.
        // Reject them before Arrow NA buffers reach the Boolean-backed physical SerDe.
        if (!field.nullable()) {
            return Status::NotSupported("non-nullable Lance Arrow Null field: {}", field.name());
        }
        return nullable_primitive(TYPE_NULL);
    case arrow::Type::BOOL:
        return nullable_primitive(TYPE_BOOLEAN);
    case arrow::Type::INT8:
        return nullable_primitive(TYPE_TINYINT);
    case arrow::Type::UINT8:
    case arrow::Type::INT16:
        return nullable_primitive(TYPE_SMALLINT);
    case arrow::Type::UINT16:
    case arrow::Type::INT32:
        return nullable_primitive(TYPE_INT);
    case arrow::Type::UINT32:
    case arrow::Type::INT64:
        return nullable_primitive(TYPE_BIGINT);
    case arrow::Type::UINT64:
        return nullable_primitive(TYPE_LARGEINT);
    case arrow::Type::HALF_FLOAT:
    case arrow::Type::FLOAT:
        return nullable_primitive(TYPE_FLOAT);
    case arrow::Type::DOUBLE:
        return nullable_primitive(TYPE_DOUBLE);
    case arrow::Type::STRING:
    case arrow::Type::LARGE_STRING:
        return nullable_primitive(TYPE_STRING);
    case arrow::Type::BINARY:
    case arrow::Type::LARGE_BINARY:
        return nullable_primitive(TYPE_VARBINARY, 0, std::numeric_limits<int32_t>::max());
    case arrow::Type::FIXED_SIZE_BINARY: {
        const auto binary = std::static_pointer_cast<arrow::FixedSizeBinaryType>(arrow_type);
        return nullable_primitive(TYPE_VARBINARY, 0, binary->byte_width());
    }
    case arrow::Type::DATE32:
    case arrow::Type::DATE64:
        return nullable_primitive(TYPE_DATEV2);
    case arrow::Type::TIME32:
    case arrow::Type::TIME64: {
        const auto time = std::static_pointer_cast<arrow::TimeType>(arrow_type);
        return nullable_primitive(TYPE_TIMEV2, arrow_time_precision(time->unit()));
    }
    case arrow::Type::TIMESTAMP: {
        const auto timestamp = std::static_pointer_cast<arrow::TimestampType>(arrow_type);
        const auto timestamp_type =
                timestamp->timezone().empty() ? TYPE_DATETIMEV2 : TYPE_TIMESTAMPTZ;
        return nullable_primitive(timestamp_type, arrow_time_precision(timestamp->unit()));
    }
    case arrow::Type::DURATION:
        return nullable_primitive(TYPE_BIGINT);
    case arrow::Type::DECIMAL128:
    case arrow::Type::DECIMAL256:
        return arrow_decimal_to_doris_type(field, doris_type);
    default:
        return Status::NotSupported("unsupported Lance Arrow type: {}", arrow_type->ToString());
    }
}

// Map Arrow fields recursively, preserving Null leaves in complex types.
Status arrow_field_to_doris_type(const std::shared_ptr<arrow::Field>& field,
                                 DataTypePtr* doris_type, bool top_level = false) {
    const auto nullable_extension = [&](PrimitiveType type) {
        *doris_type = DataTypeFactory::instance().create_data_type(type, true);
        return Status::OK();
    };
    LanceExtensionKind extension_kind;
    std::shared_ptr<arrow::DataType> arrow_type;
    RETURN_IF_ERROR(resolve_arrow_extension(field, &extension_kind, &arrow_type));
    switch (extension_kind) {
    case LanceExtensionKind::JSON:
        return nullable_extension(TYPE_JSONB);
    case LanceExtensionKind::UUID:
        return nullable_extension(TYPE_UUID);
    case LanceExtensionKind::BFLOAT16:
        return nullable_extension(TYPE_FLOAT);
    case LanceExtensionKind::BLOB:
        return top_level ? nullable_extension(TYPE_FILE)
                         : Status::NotSupported(
                                   "Lance BLOB currently supports only top-level scalar columns");
    case LanceExtensionKind::NONE:
        break;
    }

    switch (arrow_type->id()) {
    case arrow::Type::LIST:
    case arrow::Type::LARGE_LIST:
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto list = std::static_pointer_cast<arrow::BaseListType>(arrow_type);
        DataTypePtr value_type;
        RETURN_IF_ERROR(arrow_field_to_doris_type(list->value_field(), &value_type));
        *doris_type = make_nullable(std::make_shared<DataTypeArray>(value_type));
        return Status::OK();
    }
    case arrow::Type::MAP: {
        const auto map = std::static_pointer_cast<arrow::MapType>(arrow_type);
        DataTypePtr key_type;
        DataTypePtr item_type;
        RETURN_IF_ERROR(arrow_field_to_doris_type(map->key_field(), &key_type));
        RETURN_IF_ERROR(arrow_field_to_doris_type(map->item_field(), &item_type));
        *doris_type = make_nullable(std::make_shared<DataTypeMap>(key_type, item_type));
        return Status::OK();
    }
    case arrow::Type::STRUCT: {
        const auto struct_type = std::static_pointer_cast<arrow::StructType>(arrow_type);
        // Lance decodes STRUCT<>, but a Doris ColumnStruct takes its row count from its first
        // child, so a zero-field struct cannot be materialized at any nesting level.
        if (struct_type->num_fields() == 0) {
            return Status::NotSupported("unsupported Lance Arrow zero-field struct: {}",
                                        field->name());
        }
        DataTypes field_types;
        Strings field_names;
        field_types.reserve(struct_type->num_fields());
        field_names.reserve(struct_type->num_fields());
        for (const auto& child : struct_type->fields()) {
            DataTypePtr field_type;
            RETURN_IF_ERROR(arrow_field_to_doris_type(child, &field_type));
            field_types.emplace_back(std::move(field_type));
            field_names.emplace_back(child->name());
        }
        *doris_type = make_nullable(std::make_shared<DataTypeStruct>(field_types, field_names));
        return Status::OK();
    }
    default:
        return arrow_scalar_to_doris_type(*field, doris_type);
    }
}

} // namespace

Status resolve_arrow_extension(const std::shared_ptr<arrow::Field>& field,
                               LanceExtensionKind* extension_kind,
                               std::shared_ptr<arrow::DataType>* storage_type) {
    DORIS_CHECK(field != nullptr);
    DORIS_CHECK(extension_kind != nullptr);
    DORIS_CHECK(storage_type != nullptr);
    *extension_kind = LanceExtensionKind::NONE;
    *storage_type = field->type();

    std::optional<std::string> extension_name;
    if (field->HasMetadata()) {
        const auto metadata_name = field->metadata()->Get(ARROW_EXTENSION_NAME);
        if (metadata_name.ok() && !metadata_name.ValueUnsafe().empty()) {
            extension_name = metadata_name.ValueUnsafe();
        }
    }
    if (field->type()->id() == arrow::Type::EXTENSION) {
        const auto extension_type = std::dynamic_pointer_cast<arrow::ExtensionType>(field->type());
        if (extension_type == nullptr) {
            return Status::InvalidArgument("invalid Arrow extension type for Lance field '{}'",
                                           field->name());
        }
        if (extension_name.has_value() && *extension_name != extension_type->extension_name()) {
            return Status::InvalidArgument(
                    "conflicting Arrow extension names for Lance field '{}': '{}' and '{}'",
                    field->name(), *extension_name, extension_type->extension_name());
        }
        extension_name = extension_type->extension_name();
        *storage_type = extension_type->storage_type();
    }
    if (!extension_name.has_value()) {
        return Status::OK();
    }

    return validate_extension_storage(*extension_name, field->name(), **storage_type,
                                      extension_kind);
}

Status convert_arrow_schema_to_doris(const std::shared_ptr<arrow::Schema>& arrow_schema,
                                     std::vector<std::string>* column_names,
                                     std::vector<DataTypePtr>* column_types) {
    DORIS_CHECK(arrow_schema != nullptr);
    DORIS_CHECK(column_names != nullptr);
    DORIS_CHECK(column_types != nullptr);

    std::vector<std::string> parsed_names;
    std::vector<DataTypePtr> parsed_types;
    parsed_names.reserve(arrow_schema->num_fields());
    parsed_types.reserve(arrow_schema->num_fields());
    std::unordered_set<std::string> unique_names;
    unique_names.reserve(arrow_schema->num_fields());
    for (const auto& field : arrow_schema->fields()) {
        if (!unique_names.emplace(field->name()).second) {
            return Status::InvalidArgument("duplicate Lance schema column: {}", field->name());
        }
        DataTypePtr doris_type;
        const auto type_status = arrow_field_to_doris_type(field, &doris_type, true);
        if (type_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) {
            parsed_types.emplace_back(std::make_shared<DataTypeNothing>());
        } else {
            RETURN_IF_ERROR(type_status);
            DORIS_CHECK(doris_type != nullptr);
            parsed_types.emplace_back(std::move(doris_type));
        }
        parsed_names.emplace_back(field->name());
    }
    *column_names = std::move(parsed_names);
    *column_types = std::move(parsed_types);
    return Status::OK();
}

} // namespace doris::format::lance
