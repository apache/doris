// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "format_v2/parquet/parquet_column_schema.h"

#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/data_type_variant_v2.h"
#include "format_v2/file_reader.h"
#include "format_v2/parquet/native_schema_desc.h"
#include "format_v2/parquet/parquet_type.h"

namespace doris::format::parquet {
namespace {

ParquetTimeUnit native_time_unit(const tparquet::TimeUnit& unit) {
    if (unit.__isset.MILLIS) {
        return ParquetTimeUnit::MILLIS;
    }
    if (unit.__isset.MICROS) {
        return ParquetTimeUnit::MICROS;
    }
    if (unit.__isset.NANOS) {
        return ParquetTimeUnit::NANOS;
    }
    return ParquetTimeUnit::UNKNOWN;
}

ParquetExtraTypeInfo native_time_extra(ParquetTimeUnit unit) {
    switch (unit) {
    case ParquetTimeUnit::MILLIS:
        return ParquetExtraTypeInfo::UNIT_MS;
    case ParquetTimeUnit::MICROS:
        return ParquetExtraTypeInfo::UNIT_MICROS;
    case ParquetTimeUnit::NANOS:
        return ParquetExtraTypeInfo::UNIT_NS;
    case ParquetTimeUnit::UNKNOWN:
    default:
        return ParquetExtraTypeInfo::NONE;
    }
}

void fill_native_type_descriptor(const NativeFieldSchema& field, ParquetTypeDescriptor* result) {
    DORIS_CHECK(result != nullptr);
    const auto& schema = field.parquet_schema;
    result->doris_type = field.data_type;
    result->unsupported_reason = field.unsupported_reason;
    result->physical_type = static_cast<tparquet::Type::type>(field.physical_type);
    result->fixed_length = schema.__isset.type_length ? schema.type_length : -1;
    if (schema.__isset.logicalType) {
        const auto& logical = schema.logicalType;
        if (logical.__isset.STRING) {
            result->is_string_annotation = true;
        } else if (logical.__isset.UUID) {
            result->is_uuid = true;
        } else if (logical.__isset.DECIMAL) {
            result->is_decimal = true;
            result->decimal_precision = logical.DECIMAL.precision;
            result->decimal_scale = logical.DECIMAL.scale;
        } else if (logical.__isset.INTEGER) {
            result->integer_bit_width = logical.INTEGER.bitWidth;
            result->is_unsigned_integer = !logical.INTEGER.isSigned;
        } else if (logical.__isset.TIME) {
            result->time_unit = native_time_unit(logical.TIME.unit);
            result->extra_type_info = native_time_extra(result->time_unit);
            if (logical.TIME.isAdjustedToUTC) {
                result->unsupported_reason =
                        "Parquet TIME with isAdjustedToUTC=true is not supported";
            }
        } else if (logical.__isset.TIMESTAMP) {
            result->is_timestamp = true;
            result->timestamp_is_adjusted_to_utc = logical.TIMESTAMP.isAdjustedToUTC;
            result->time_unit = native_time_unit(logical.TIMESTAMP.unit);
            result->extra_type_info = native_time_extra(result->time_unit);
        } else if (logical.__isset.FLOAT16) {
            result->extra_type_info = ParquetExtraTypeInfo::FLOAT16;
        }
    } else if (schema.__isset.converted_type) {
        switch (schema.converted_type) {
        case tparquet::ConvertedType::UTF8:
            result->is_string_annotation = true;
            break;
        case tparquet::ConvertedType::DECIMAL:
            result->is_decimal = true;
            result->decimal_precision = schema.__isset.precision ? schema.precision : -1;
            result->decimal_scale = schema.__isset.scale ? schema.scale : -1;
            break;
        case tparquet::ConvertedType::INT_8:
        case tparquet::ConvertedType::UINT_8:
            result->integer_bit_width = 8;
            result->is_unsigned_integer = schema.converted_type == tparquet::ConvertedType::UINT_8;
            break;
        case tparquet::ConvertedType::INT_16:
        case tparquet::ConvertedType::UINT_16:
            result->integer_bit_width = 16;
            result->is_unsigned_integer = schema.converted_type == tparquet::ConvertedType::UINT_16;
            break;
        case tparquet::ConvertedType::INT_32:
        case tparquet::ConvertedType::UINT_32:
            result->integer_bit_width = 32;
            result->is_unsigned_integer = schema.converted_type == tparquet::ConvertedType::UINT_32;
            break;
        case tparquet::ConvertedType::INT_64:
        case tparquet::ConvertedType::UINT_64:
            result->integer_bit_width = 64;
            result->is_unsigned_integer = schema.converted_type == tparquet::ConvertedType::UINT_64;
            break;
        case tparquet::ConvertedType::TIMESTAMP_MILLIS:
        case tparquet::ConvertedType::TIMESTAMP_MICROS:
            result->is_timestamp = true;
            result->timestamp_is_adjusted_to_utc = true;
            result->time_unit = schema.converted_type == tparquet::ConvertedType::TIMESTAMP_MILLIS
                                        ? ParquetTimeUnit::MILLIS
                                        : ParquetTimeUnit::MICROS;
            result->extra_type_info = native_time_extra(result->time_unit);
            break;
        case tparquet::ConvertedType::TIME_MILLIS:
        case tparquet::ConvertedType::TIME_MICROS:
            result->unsupported_reason = "Parquet TIME with isAdjustedToUTC=true is not supported";
            break;
        default:
            break;
        }
    }

    if (result->is_decimal) {
        switch (result->physical_type) {
        case tparquet::Type::INT32:
            result->extra_type_info = ParquetExtraTypeInfo::DECIMAL_INT32;
            break;
        case tparquet::Type::INT64:
            result->extra_type_info = ParquetExtraTypeInfo::DECIMAL_INT64;
            break;
        case tparquet::Type::BYTE_ARRAY:
        case tparquet::Type::FIXED_LEN_BYTE_ARRAY:
            result->extra_type_info = ParquetExtraTypeInfo::DECIMAL_BYTE_ARRAY;
            break;
        default:
            break;
        }
    } else if (result->physical_type == tparquet::Type::INT96) {
        result->is_timestamp = true;
        result->extra_type_info = ParquetExtraTypeInfo::IMPALA_TIMESTAMP;
    }
    result->is_string_like = !result->is_decimal &&
                             result->extra_type_info != ParquetExtraTypeInfo::FLOAT16 &&
                             (result->physical_type == tparquet::Type::BYTE_ARRAY ||
                              result->physical_type == tparquet::Type::FIXED_LEN_BYTE_ARRAY);
}

void propagate_native_max_levels(ParquetColumnSchema* schema) {
    DORIS_CHECK(schema != nullptr);
    for (const auto& child : schema->children) {
        DORIS_CHECK(child != nullptr);
        propagate_native_max_levels(child.get());
        schema->max_definition_level =
                std::max(schema->max_definition_level, child->max_definition_level);
        schema->max_repetition_level =
                std::max(schema->max_repetition_level, child->max_repetition_level);
    }
}

void rebuild_logical_complex_type(ParquetColumnSchema* schema, bool force = false) {
    DORIS_CHECK(schema != nullptr);
    schema->contains_variant = schema->kind == ParquetColumnSchemaKind::VARIANT;
    for (const auto& child : schema->children) {
        schema->contains_variant |= child->contains_variant;
    }
    // Replacing Variant DATE leaves also needs a forced rebuild of their physical STRUCT;
    // retaining the old DATEV2 child type would send raw epoch days to the wrong SerDe.
    if (!force && (schema->kind == ParquetColumnSchemaKind::VARIANT || !schema->contains_variant)) {
        return;
    }

    DataTypePtr logical_type;
    if (schema->kind == ParquetColumnSchemaKind::LIST) {
        DORIS_CHECK(schema->children.size() == 1);
        logical_type = std::make_shared<DataTypeArray>(schema->children[0]->type);
    } else if (schema->kind == ParquetColumnSchemaKind::MAP) {
        DORIS_CHECK(schema->children.size() == 2);
        logical_type = std::make_shared<DataTypeMap>(make_nullable(schema->children[0]->type),
                                                     make_nullable(schema->children[1]->type));
    } else {
        DORIS_CHECK(schema->kind == ParquetColumnSchemaKind::STRUCT ||
                    schema->kind == ParquetColumnSchemaKind::VARIANT);
        DataTypes child_types;
        Strings child_names;
        child_types.reserve(schema->children.size());
        child_names.reserve(schema->children.size());
        for (const auto& child : schema->children) {
            child_types.push_back(child->type);
            child_names.push_back(child->name);
        }
        logical_type =
                std::make_shared<DataTypeStruct>(std::move(child_types), std::move(child_names));
    }
    auto& target = schema->kind == ParquetColumnSchemaKind::VARIANT ? schema->variant_physical_type
                                                                    : schema->type;
    target = target->is_nullable() ? make_nullable(logical_type) : std::move(logical_type);
}

bool preserve_variant_date_storage(ParquetColumnSchema* schema, bool variant_owned = false) {
    // Ordinary nested schemas need no Variant DATE normalization. Reuse the cached flag
    // instead of walking every ARRAY/STRUCT child again at each file split.
    if (!variant_owned && !schema->contains_variant) {
        return false;
    }
    variant_owned |= schema->kind == ParquetColumnSchemaKind::VARIANT;
    if (schema->kind == ParquetColumnSchemaKind::PRIMITIVE) {
        // Variant DATE is a Gregorian int32, not a Doris calendar value. In particular,
        // 0000-02-29 (-719469) must survive even though DATEV2 cannot represent that day.
        if (variant_owned && remove_nullable(schema->type)->get_primitive_type() == TYPE_DATEV2) {
            DataTypePtr raw_type = std::make_shared<DataTypeInt32>();
            schema->type =
                    schema->type->is_nullable() ? make_nullable(raw_type) : std::move(raw_type);
            schema->type_descriptor.doris_type = schema->type;
            schema->type_descriptor.is_variant_date = true;
            return true;
        }
        return false;
    }
    bool changed = false;
    for (const auto& child : schema->children) {
        changed |= preserve_variant_date_storage(child.get(), variant_owned);
    }
    if (changed) {
        rebuild_logical_complex_type(schema, true);
    }
    return changed;
}

std::unique_ptr<ParquetColumnSchema> build_native_node_schema(const NativeFieldSchema& field,
                                                              int32_t local_id) {
    auto result = std::make_unique<ParquetColumnSchema>();
    result->local_id = local_id;
    result->parquet_field_id = field.field_id;
    result->name = field.name;
    result->variant_physical_type = field.variant_physical_type;
    if (field.variant_physical_type != nullptr) {
        DataTypePtr variant_type = std::make_shared<DataTypeVariantV2>();
        result->type = field.variant_physical_type->is_nullable()
                               ? make_nullable(std::move(variant_type))
                               : std::move(variant_type);
    } else {
        result->type = field.data_type;
    }
    result->definition_level = field.definition_level;
    result->repetition_level = field.repetition_level;
    result->max_definition_level = field.definition_level;
    result->max_repetition_level = field.repetition_level;
    result->nullable_definition_level = field.data_type != nullptr && field.data_type->is_nullable()
                                                ? field.definition_level - field.repetition_level
                                                : 0;
    result->repeated_ancestor_definition_level = field.repeated_parent_def_level;
    result->repeated_repetition_level = field.repetition_level;

    const auto primitive_type = remove_nullable(field.data_type)->get_primitive_type();
    if (field.children.empty()) {
        result->kind = ParquetColumnSchemaKind::PRIMITIVE;
        result->leaf_column_id = field.physical_column_index;
        fill_native_type_descriptor(field, &result->type_descriptor);
        return result;
    }
    if (field.variant_physical_type != nullptr) {
        result->kind = ParquetColumnSchemaKind::VARIANT;
        result->contains_variant = true;
    } else if (primitive_type == TYPE_ARRAY) {
        result->kind = ParquetColumnSchemaKind::LIST;
    } else if (primitive_type == TYPE_MAP) {
        result->kind = ParquetColumnSchemaKind::MAP;
    } else {
        result->kind = ParquetColumnSchemaKind::STRUCT;
    }
    result->children.reserve(field.children.size());
    for (size_t child_idx = 0; child_idx < field.children.size(); ++child_idx) {
        result->children.push_back(
                build_native_node_schema(field.children[child_idx], cast_set<int32_t>(child_idx)));
        result->contains_variant |= result->children.back()->contains_variant;
    }
    // A nested Variant changes its public child type from the physical STRUCT carrier. Rebuild
    // every enclosing complex type so file-block columns keep the same logical shape as readers.
    rebuild_logical_complex_type(result.get());
    propagate_native_max_levels(result.get());
    return result;
}

Status apply_variant_schema_override(const NativeFieldSchema& native_schema,
                                     const format::LocalColumnIndex& override,
                                     ParquetColumnSchema* field) {
    DORIS_CHECK(field != nullptr);
    if (field->local_id != override.local_id()) {
        return Status::InvalidArgument("Variant schema override local id {} does not match {}",
                                       override.local_id(), field->local_id);
    }
    if (override.project_all_children) {
        if (field->kind == ParquetColumnSchemaKind::VARIANT) {
            return Status::OK();
        }
        if (field->kind != ParquetColumnSchemaKind::STRUCT) {
            return Status::Corruption("Parquet Variant {} must use a group carrier",
                                      native_schema.name);
        }
        RETURN_IF_ERROR(validate_variant_layout(native_schema));
        field->variant_physical_type = field->type;
        DataTypePtr variant_type = std::make_shared<DataTypeVariantV2>();
        field->type = field->type->is_nullable() ? make_nullable(std::move(variant_type))
                                                 : std::move(variant_type);
        field->kind = ParquetColumnSchemaKind::VARIANT;
        field->contains_variant = true;
        // Table-format overrides can create Variant carriers without a Parquet annotation.
        // Apply the same physical DATE representation as annotated Variant schemas.
        preserve_variant_date_storage(field);
        return Status::OK();
    }
    for (const auto& child_override : override.children) {
        const auto child_idx = child_override.local_id();
        if (child_idx < 0 || child_idx >= static_cast<int32_t>(field->children.size()) ||
            child_idx >= static_cast<int32_t>(native_schema.children.size())) {
            return Status::InvalidArgument("Invalid nested Variant schema override {} under {}",
                                           child_idx, field->name);
        }
        RETURN_IF_ERROR(apply_variant_schema_override(native_schema.children[child_idx],
                                                      child_override,
                                                      field->children[child_idx].get()));
    }
    rebuild_logical_complex_type(field);
    return Status::OK();
}

} // namespace

Status build_parquet_column_schema(const NativeFieldDescriptor& schema,
                                   std::vector<std::unique_ptr<ParquetColumnSchema>>* fields) {
    if (fields == nullptr) {
        return Status::InvalidArgument("fields is null");
    }
    fields->clear();
    const auto& native_fields = schema.get_fields_schema();
    fields->reserve(native_fields.size());
    for (size_t field_idx = 0; field_idx < native_fields.size(); ++field_idx) {
        // Unsupported logical leaves stay in the file schema so request-level validation can
        // ignore unprojected fields and COUNT(*) placeholders without weakening real projections.
        // The scan projection and native readers must share one tree; rebuilding wrappers through
        // Arrow changes legacy LIST/STRUCT boundaries and makes valid nested values look absent.
        fields->push_back(
                build_native_node_schema(native_fields[field_idx], cast_set<int32_t>(field_idx)));
        preserve_variant_date_storage(fields->back().get());
    }
    return Status::OK();
}

Status apply_output_bindings(const std::vector<format::FileColumnReadBinding>& bindings,
                             std::vector<std::unique_ptr<ParquetColumnSchema>>* fields) {
    const auto bind = [&](auto&& self, const format::FileColumnReadBinding& binding, size_t depth,
                          auto* children) -> Status {
        const auto id = binding.path[depth].value();
        const auto found = std::ranges::find_if(
                *children, [id](const auto& child) { return child->local_id == id; });
        if (found == children->end()) {
            return Status::InvalidArgument("Invalid file-local output binding column {}", id);
        }
        auto* field = found->get();
        if (depth + 1 < binding.path.size()) {
            RETURN_IF_ERROR(self(self, binding, depth + 1, &field->children));
            rebuild_logical_complex_type(field, true);
            field->type_descriptor.doris_type = field->type;
            return Status::OK();
        }
        const auto primitive = remove_nullable(field->type)->get_primitive_type();
        if (binding.representation != format::FileValueRepresentation::BINARY ||
            (primitive != TYPE_GEOMETRY && primitive != TYPE_GEOGRAPHY &&
             primitive != TYPE_VARBINARY)) {
            return Status::InvalidArgument(
                    "Unsupported physical output representation for column {}", id);
        }
        auto binary = std::make_shared<DataTypeVarbinary>();
        field->type = field->type->is_nullable() ? make_nullable(binary) : binary;
        field->type_descriptor.doris_type = field->type;
        return Status::OK();
    };
    for (const auto& binding : bindings) {
        if (binding.path.empty()) {
            return Status::InvalidArgument("Empty file-local output binding");
        }
        RETURN_IF_ERROR(bind(bind, binding, 0, fields));
    }
    return Status::OK();
}

bool apply_uuid_types(format::ColumnDefinition* column, ParquetColumnSchema* schema) {
    DORIS_CHECK(column->local_id == schema->local_id);
    const auto requested = remove_nullable(column->type)->get_primitive_type();
    const auto physical = remove_nullable(schema->type)->get_primitive_type();
    auto& descriptor = schema->type_descriptor;
    // Hudi's default Avro writer stores UUID as unannotated FIXED(16). Decoding these bytes
    // as text before a UUID cast produces NULL, for example for fedcba98-7654-3210-8123-456789abcdef.
    if (requested == TYPE_UUID && (physical == TYPE_STRING || physical == TYPE_VARBINARY) &&
        descriptor.physical_type == tparquet::Type::FIXED_LEN_BYTE_ARRAY &&
        descriptor.fixed_length == 16 && !descriptor.is_decimal &&
        !descriptor.is_string_annotation && descriptor.unsupported_reason.empty()) {
        schema->type = column->type->is_nullable() && !schema->type->is_nullable()
                               ? remove_nullable(column->type)
                               : column->type;
        descriptor.doris_type = schema->type;
        // Physical bounds are binary, not the canonical UUID text seen by predicates.
        descriptor.is_uuid = true;
        return true;
    }
    if (schema->children.empty()) {
        // A legacy STRING UUID still needs the ordinary text-to-UUID cast; do not reinterpret it.
        column->type = make_nullable(schema->type);
        return false;
    }
    DORIS_CHECK(column->children.size() == schema->children.size());
    bool changed = false;
    for (size_t i = 0; i < column->children.size(); ++i) {
        changed |= apply_uuid_types(&column->children[i], schema->children[i].get());
    }
    if (changed) {
        rebuild_logical_complex_type(schema, true);
        column->type = make_nullable(schema->type);
    }
    return changed;
}

Status apply_variant_schema_overrides(
        const NativeFieldDescriptor& native_schema,
        const std::vector<format::LocalColumnIndex>& variant_schema_overrides,
        std::vector<std::unique_ptr<ParquetColumnSchema>>* fields) {
    if (fields == nullptr) {
        return Status::InvalidArgument("fields is null");
    }
    const auto& native_fields = native_schema.get_fields_schema();
    for (const auto& override : variant_schema_overrides) {
        const auto local_id = override.local_id();
        if (local_id < 0 || local_id >= static_cast<int32_t>(fields->size()) ||
            local_id >= static_cast<int32_t>(native_fields.size())) {
            return Status::InvalidArgument("Invalid Variant schema override root {}", local_id);
        }
        RETURN_IF_ERROR(apply_variant_schema_override(native_fields[local_id], override,
                                                      (*fields)[local_id].get()));
    }
    return Status::OK();
}

} // namespace doris::format::parquet
