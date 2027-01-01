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

#include "format_v2/lance/lance_reader_helper.h"

#include <arrow/array.h>
#include <arrow/buffer_builder.h>
#include <arrow/builder.h>
#include <arrow/c/bridge.h>
#include <arrow/extension_type.h>
#include <arrow/type.h>
#include <arrow/util/bit_run_reader.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/decimal.h>
#include <arrow/util/key_value_metadata.h>
#include <fmt/format.h>
#include <lance/lance.h>

#include <bit>
#include <limits>
#include <optional>
#include <unordered_set>

#include "common/config.h"
#include "common/logging.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type_serde/arrow_validation.h"
#include "exec/common/endian.h"

namespace doris::format::lance {

RuntimeProfile::Counter* add_lance_counter(RuntimeProfile* profile, const char* name,
                                           TUnit::type unit, const char* group) {
    // These counters label sections; they do not represent time or a sum of their children.
    ADD_CHILD_COUNTER_WITH_LEVEL(profile, group, TUnit::NONE, LANCE_READER_PROFILE, 1);
    return ADD_CHILD_COUNTER_WITH_LEVEL(profile, name, unit, group, 1);
}

namespace {

bool needs_decimal128(const arrow::DataType& type) {
    return type.id() == arrow::Type::DECIMAL256 &&
           static_cast<const arrow::Decimal256Type&>(type).precision() <=
                   arrow::Decimal128Type::kMaxPrecision;
}

constexpr std::string_view ARROW_EXTENSION_NAME = "ARROW:extension:name";
constexpr std::string_view ARROW_JSON_EXTENSION = "arrow.json";
constexpr std::string_view LANCE_JSON_EXTENSION = "lance.json";
constexpr std::string_view LANCE_BFLOAT16_EXTENSION = "lance.bfloat16";

enum class LanceExtensionKind {
    NONE,
    JSON,
    BFLOAT16,
    UUID,
};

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

// Extract and validate extension names from metadata and registered Arrow types.
Status get_lance_extension(const std::shared_ptr<arrow::Field>& field,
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

    if (*extension_name == "arrow.uuid") {
        // The annotation distinguishes canonical UUID bytes from ordinary fixed-size binary.
        if (!(*storage_type)->Equals(arrow::fixed_size_binary(16))) {
            return Status::NotSupported(
                    "Lance UUID extension for field '{}' requires FIXED_SIZE_BINARY(16), got {}",
                    field->name(), (*storage_type)->ToString());
        }
        *extension_kind = LanceExtensionKind::UUID;
        return Status::OK();
    }
    if (*extension_name == ARROW_JSON_EXTENSION) {
        if ((*storage_type)->id() != arrow::Type::STRING &&
            (*storage_type)->id() != arrow::Type::LARGE_STRING) {
            return Status::NotSupported(
                    "Arrow JSON extension for Lance field '{}' requires UTF8 storage, got {}",
                    field->name(), (*storage_type)->ToString());
        }
        *extension_kind = LanceExtensionKind::JSON;
        return Status::OK();
    }
    if (*extension_name == LANCE_JSON_EXTENSION) {
        if ((*storage_type)->id() != arrow::Type::LARGE_BINARY) {
            return Status::NotSupported(
                    "Lance JSON extension for field '{}' requires LARGE_BINARY storage, got {}",
                    field->name(), (*storage_type)->ToString());
        }
        *extension_kind = LanceExtensionKind::JSON;
        return Status::OK();
    }
    if (*extension_name == LANCE_BFLOAT16_EXTENSION) {
        if ((*storage_type)->id() != arrow::Type::FIXED_SIZE_BINARY ||
            std::static_pointer_cast<arrow::FixedSizeBinaryType>(*storage_type)->byte_width() !=
                    2) {
            return Status::NotSupported(
                    "Lance BFloat16 extension for field '{}' requires FIXED_SIZE_BINARY(2) "
                    "storage, got {}",
                    field->name(), (*storage_type)->ToString());
        }
        *extension_kind = LanceExtensionKind::BFLOAT16;
        return Status::OK();
    }
    return Status::NotSupported("unsupported Lance Arrow extension type '{}' for field '{}'",
                                *extension_name, field->name());
}

// Map Arrow fields recursively, preserving Null leaves in complex types.
Status arrow_field_to_doris_type(const std::shared_ptr<arrow::Field>& field,
                                 DataTypePtr* doris_type) {
    const auto nullable_primitive = [&](PrimitiveType type, int precision = 0, int scale = 0,
                                        int len = -1) {
        *doris_type =
                DataTypeFactory::instance().create_data_type(type, true, precision, scale, len);
        return Status::OK();
    };

    LanceExtensionKind extension_kind;
    std::shared_ptr<arrow::DataType> arrow_type;
    RETURN_IF_ERROR(get_lance_extension(field, &extension_kind, &arrow_type));
    switch (extension_kind) {
    case LanceExtensionKind::JSON:
        return nullable_primitive(TYPE_JSONB);
    case LanceExtensionKind::UUID:
        return nullable_primitive(TYPE_UUID);
    case LanceExtensionKind::BFLOAT16:
        return nullable_primitive(TYPE_FLOAT);
    case LanceExtensionKind::NONE:
        break;
    }
    if (arrow_type->id() == arrow::Type::DICTIONARY) {
        return Status::NotSupported("unsupported Lance Arrow dictionary type for field '{}': {}",
                                    field->name(), arrow_type->ToString());
    }

    switch (arrow_type->id()) {
    case arrow::Type::NA:
        // Required Null leaves can bypass NullableSerDe through FE schema reconstruction.
        // Reject them before Arrow NA buffers reach the Boolean-backed physical SerDe.
        if (!field->nullable()) {
            return Status::NotSupported("non-nullable Lance Arrow Null field: {}", field->name());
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
        return nullable_primitive(TYPE_VARBINARY, 0, 0, std::numeric_limits<int32_t>::max());
    case arrow::Type::FIXED_SIZE_BINARY: {
        const auto binary = std::static_pointer_cast<arrow::FixedSizeBinaryType>(arrow_type);
        return nullable_primitive(TYPE_VARBINARY, 0, 0, binary->byte_width());
    }
    case arrow::Type::DATE32:
    case arrow::Type::DATE64:
        return nullable_primitive(TYPE_DATEV2);
    case arrow::Type::TIME32:
    case arrow::Type::TIME64: {
        const auto time = std::static_pointer_cast<arrow::TimeType>(arrow_type);
        return nullable_primitive(TYPE_TIMEV2, 0, arrow_time_precision(time->unit()));
    }
    case arrow::Type::TIMESTAMP: {
        const auto timestamp = std::static_pointer_cast<arrow::TimestampType>(arrow_type);
        const auto doris_type = timestamp->timezone().empty() ? TYPE_DATETIMEV2 : TYPE_TIMESTAMPTZ;
        return nullable_primitive(doris_type, 0, arrow_time_precision(timestamp->unit()));
    }
    case arrow::Type::DURATION:
        return nullable_primitive(TYPE_BIGINT);
    case arrow::Type::DECIMAL128:
    case arrow::Type::DECIMAL256: {
        const auto decimal = std::static_pointer_cast<arrow::DecimalType>(arrow_type);
        const int precision = decimal->precision();
        const int scale = decimal->scale();
        if (precision <= 0 || precision > arrow::Decimal256Type::kMaxPrecision || scale < 0 ||
            scale > precision) {
            return Status::NotSupported(
                    "unsupported Lance Arrow decimal type for field '{}': precision={}, scale={}",
                    field->name(), precision, scale);
        }
        const PrimitiveType doris_decimal_type = precision <= 9    ? TYPE_DECIMAL32
                                                 : precision <= 18 ? TYPE_DECIMAL64
                                                 : precision <= 38 ? TYPE_DECIMAL128I
                                                                   : TYPE_DECIMAL256;
        return nullable_primitive(doris_decimal_type, precision, scale);
    }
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
        return Status::NotSupported("unsupported Lance Arrow type: {}", arrow_type->ToString());
    }
}

// Widen little-endian Lance BFloat16 values to Arrow Float32 without precision loss.
Status convert_bfloat16_array(const std::shared_ptr<arrow::Array>& array,
                              arrow::MemoryPool* memory_pool,
                              std::shared_ptr<arrow::Array>* normalized) {
    DORIS_CHECK(array != nullptr);
    DORIS_CHECK(memory_pool != nullptr);
    DORIS_CHECK(normalized != nullptr);
    const auto fixed_binary = std::dynamic_pointer_cast<arrow::FixedSizeBinaryArray>(array);
    if (fixed_binary == nullptr || fixed_binary->byte_width() != 2) {
        return Status::InvalidArgument("invalid Lance BFloat16 array storage: {}",
                                       array->type()->ToString());
    }
    if (config::enable_arrow_input_validation) {
        check_arrow_fixed_width_buffer(*fixed_binary, sizeof(uint16_t));
    }

    arrow::FloatBuilder builder(memory_pool);
    auto arrow_status = builder.Reserve(fixed_binary->length());
    if (!arrow_status.ok()) {
        return Status::InternalError("reserve Lance BFloat16 output failed: {}",
                                     arrow_status.message());
    }
    for (int64_t row = 0; row < fixed_binary->length(); ++row) {
        if (fixed_binary->IsNull(row)) {
            arrow_status = builder.AppendNull();
        } else {
            const auto bits = LittleEndian::Load16(fixed_binary->GetValue(row));
            arrow_status = builder.Append(std::bit_cast<float>(static_cast<uint32_t>(bits) << 16));
        }
        if (!arrow_status.ok()) {
            return Status::InternalError("append Lance BFloat16 value failed: {}",
                                         arrow_status.message());
        }
    }
    std::shared_ptr<arrow::FloatArray> result;
    arrow_status = builder.Finish(&result);
    if (!arrow_status.ok()) {
        return Status::InternalError("finish Lance BFloat16 conversion failed: {}",
                                     arrow_status.message());
    }
    *normalized = std::move(result);
    return Status::OK();
}

// Rebuild a nested Arrow type after one or more child arrays changed physical type.
Status set_lance_nested_type(std::string_view field_name,
                             const std::shared_ptr<arrow::DataType>& source_type,
                             const arrow::FieldVector& child_fields,
                             std::shared_ptr<arrow::ArrayData>* data) {
    switch (source_type->id()) {
    case arrow::Type::LIST:
        (*data)->type = arrow::list(child_fields[0]);
        break;
    case arrow::Type::LARGE_LIST:
        (*data)->type = arrow::large_list(child_fields[0]);
        break;
    case arrow::Type::FIXED_SIZE_LIST:
        (*data)->type = arrow::fixed_size_list(
                child_fields[0],
                std::static_pointer_cast<arrow::FixedSizeListType>(source_type)->list_size());
        break;
    case arrow::Type::STRUCT:
        (*data)->type = arrow::struct_(child_fields);
        break;
    case arrow::Type::MAP: {
        const auto map_type = std::static_pointer_cast<arrow::MapType>(source_type);
        auto normalized_type = arrow::MapType::Make(child_fields[0], map_type->keys_sorted());
        if (!normalized_type.ok()) {
            return Status::InvalidArgument("normalize Lance map field '{}' failed: {}", field_name,
                                           normalized_type.status().message());
        }
        (*data)->type = std::move(normalized_type).ValueUnsafe();
        break;
    }
    default:
        return Status::InvalidArgument("Lance field '{}' has unexpected child-bearing type {}",
                                       field_name, source_type->ToString());
    }
    return Status::OK();
}

// Materialize the visible range into an offset-zero Arrow array for Doris SerDes.
Status compact_lance_array(const std::shared_ptr<arrow::Array>& array,
                           arrow::MemoryPool* memory_pool,
                           std::shared_ptr<arrow::Array>* compacted) {
    DORIS_CHECK(memory_pool != nullptr);
    const auto validation = array->ValidateFull();
    if (!validation.ok()) {
        return Status::InvalidArgument("validate sliced Lance array failed: {}",
                                       validation.message());
    }
    auto builder_result = arrow::MakeBuilder(array->type(), memory_pool);
    if (!builder_result.ok()) {
        return Status::InternalError("create sliced Lance array builder failed: {}",
                                     builder_result.status().message());
    }
    auto builder = std::move(builder_result).ValueUnsafe();
    auto arrow_status = builder->Reserve(array->length());
    if (!arrow_status.ok()) {
        return Status::InternalError("reserve sliced Lance array builder failed: {}",
                                     arrow_status.message());
    }
    arrow_status = builder->AppendArraySlice(*array->data(), 0, array->length());
    if (!arrow_status.ok()) {
        return Status::InternalError("copy sliced Lance array failed: {}", arrow_status.message());
    }
    arrow_status = builder->Finish(compacted);
    if (!arrow_status.ok()) {
        return Status::InternalError("finish sliced Lance array copy failed: {}",
                                     arrow_status.message());
    }
    if ((*compacted)->offset() != 0) {
        return Status::InternalError("compacted Lance array retained offset {}",
                                     (*compacted)->offset());
    }
    return Status::OK();
}

// Compact a sliced variable-offset parent and all of its visible descendants.
template <typename ArrayType>
Status compact_lance_offset_array(const std::shared_ptr<arrow::Array>& array,
                                  arrow::MemoryPool* memory_pool,
                                  std::shared_ptr<arrow::Array>* compacted) {
    const auto offset_array = std::dynamic_pointer_cast<ArrayType>(array);
    if (offset_array == nullptr) {
        return Status::InvalidArgument("invalid sliced Lance offset array: {}",
                                       array->type()->ToString());
    }
    const auto child_begin = static_cast<int64_t>(offset_array->value_offset(0));
    const auto child_end = static_cast<int64_t>(offset_array->value_offset(offset_array->length()));
    const auto& values = offset_array->values();
    if (child_begin < 0 || child_end < child_begin || child_end > values->length()) {
        return Status::InvalidArgument("invalid sliced Lance offsets [{}, {}) for child length {}",
                                       child_begin, child_end, values->length());
    }
    if (array->offset() == 0 && child_begin == 0 && child_end == values->length()) {
        *compacted = array;
        return Status::OK();
    }
    return compact_lance_array(array, memory_pool, compacted);
}

// Compact sliced arrays and nested children only when Doris cannot consume their current layout.
Status compact_lance_array_if_needed(const std::shared_ptr<arrow::Array>& array,
                                     arrow::MemoryPool* memory_pool,
                                     std::shared_ptr<arrow::Array>* compacted) {
    switch (array->type_id()) {
    case arrow::Type::LIST:
        return compact_lance_offset_array<arrow::ListArray>(array, memory_pool, compacted);
    case arrow::Type::LARGE_LIST:
        return compact_lance_offset_array<arrow::LargeListArray>(array, memory_pool, compacted);
    case arrow::Type::MAP:
        return compact_lance_offset_array<arrow::MapArray>(array, memory_pool, compacted);
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto list = std::dynamic_pointer_cast<arrow::FixedSizeListArray>(array);
        if (list == nullptr) {
            return Status::InvalidArgument("invalid sliced Lance fixed-size list array: {}",
                                           array->type()->ToString());
        }
        const auto child_begin = list->value_offset(0);
        const auto child_length = list->length() * list->value_length();
        const auto& values = list->values();
        if (child_begin < 0 || child_length < 0 || child_begin > values->length() - child_length) {
            return Status::InvalidArgument(
                    "invalid sliced Lance fixed-size list range [{}, {}) for child length {}",
                    child_begin, child_begin + child_length, values->length());
        }
        if (array->offset() == 0 && child_begin == 0 && child_length == values->length()) {
            *compacted = array;
            return Status::OK();
        }
        return compact_lance_array(array, memory_pool, compacted);
    }
    case arrow::Type::STRUCT: {
        const auto struct_array = std::dynamic_pointer_cast<arrow::StructArray>(array);
        if (struct_array == nullptr) {
            return Status::InvalidArgument("invalid sliced Lance struct array: {}",
                                           array->type()->ToString());
        }
        bool requires_compaction = array->offset() != 0;
        for (const auto& child : array->data()->child_data) {
            requires_compaction |= child->length != array->length();
        }
        if (!requires_compaction) {
            *compacted = array;
            return Status::OK();
        }
        return compact_lance_array(array, memory_pool, compacted);
    }
    default:
        if (array->offset() == 0) {
            *compacted = array;
            return Status::OK();
        }
        return compact_lance_array(array, memory_pool, compacted);
    }
}

// Keep the same logical parent rows while trimming unrelated child values. Child data
// remains a view of the source buffers until it is normalized.
template <typename ListArray>
Status trim_lance_list(const ListArray& list, arrow::MemoryPool* memory_pool,
                       std::shared_ptr<arrow::ArrayData>* trimmed) {
    const auto begin = list.value_offset(0);
    const auto end = list.value_offset(list.length());
    const auto& values = list.values();
    if (begin < 0 || end < begin || end > values->length()) {
        return Status::InvalidArgument("invalid Lance list child range [{}, {}) for length {}",
                                       begin, end, values->length());
    }
    if (list.offset() == 0 && begin == 0 && end == values->length()) {
        return Status::OK();
    }
    using Offset = typename ListArray::offset_type;
    arrow::TypedBufferBuilder<Offset> offsets(memory_pool);
    auto status = offsets.Reserve(list.length() + 1);
    if (!status.ok()) {
        return Status::InternalError("reserve rebased Lance list offsets failed: {}",
                                     status.message());
    }
    auto previous = begin;
    for (int64_t row = 0; row <= list.length(); ++row) {
        const auto offset = list.value_offset(row);
        if (offset < previous || offset > end) {
            return Status::InvalidArgument("invalid Lance list offset {} at row {}", offset, row);
        }
        offsets.UnsafeAppend(offset - begin);
        previous = offset;
    }
    auto buffer = offsets.Finish();
    if (!buffer.ok()) {
        return Status::InternalError("finish rebased Lance list offsets failed: {}",
                                     buffer.status().message());
    }
    *trimmed = list.data()->Copy();
    (*trimmed)->buffers[1] = std::move(buffer).ValueUnsafe();
    (*trimmed)->child_data[0] = values->data()->Slice(begin, end - begin);
    return Status::OK();
}

Status trim_lance_decimal_parent(const arrow::Array& array, arrow::MemoryPool* memory_pool,
                                 std::shared_ptr<arrow::ArrayData>* trimmed) {
    switch (array.type_id()) {
    case arrow::Type::LIST:
    case arrow::Type::MAP:
        RETURN_IF_ERROR(
                trim_lance_list(static_cast<const arrow::ListArray&>(array), memory_pool, trimmed));
        break;
    case arrow::Type::LARGE_LIST:
        RETURN_IF_ERROR(trim_lance_list(static_cast<const arrow::LargeListArray&>(array),
                                        memory_pool, trimmed));
        break;
    case arrow::Type::STRUCT:
    case arrow::Type::FIXED_SIZE_LIST: {
        const int64_t width =
                array.type_id() == arrow::Type::STRUCT
                        ? 1
                        : static_cast<const arrow::FixedSizeListType&>(*array.type()).list_size();
        const auto& children = array.data()->child_data;
        for (const auto& child : children) {
            if (width < 0 ||
                (width > 0 && array.offset() + array.length() > child->length / width)) {
                return Status::InvalidArgument("invalid Lance {} child range",
                                               array.type()->ToString());
            }
            const int64_t length = array.length() * width;
            if (array.offset() != 0 || child->length != length) {
                if (*trimmed == nullptr) {
                    *trimmed = array.data()->Copy();
                }
            }
        }
        if (*trimmed != nullptr) {
            for (auto& child : (*trimmed)->child_data) {
                child = child->Slice(array.offset() * width, array.length() * width);
            }
        }
        break;
    }
    default:
        return Status::OK();
    }
    if (*trimmed != nullptr) {
        if (array.offset() != 0 && array.null_bitmap_data() != nullptr) {
            auto bitmap = arrow::internal::CopyBitmap(memory_pool, array.null_bitmap_data(),
                                                      array.offset(), array.length());
            if (!bitmap.ok()) {
                return Status::InternalError("copy sliced Lance validity bitmap failed: {}",
                                             bitmap.status().message());
            }
            (*trimmed)->buffers[0] = std::move(bitmap).ValueUnsafe();
        }
        (*trimmed)->offset = 0;
    }
    return Status::OK();
}

} // namespace

Status LanceArrowArrayNormalizer::_narrow_decimal256_array(
        const arrow::Decimal256Array& array, std::span<const RowRange> visible_rows,
        arrow::MemoryPool* memory_pool, std::shared_ptr<arrow::Array>* normalized) const {
    const auto& decimal = static_cast<const arrow::Decimal256Type&>(*array.type());
    const auto target_type = arrow::decimal128(decimal.precision(), decimal.scale());
    const auto max_value = arrow::Decimal256::GetMaxValue(decimal.precision());
    const auto min_value = -max_value;
    arrow::Decimal128Builder builder(target_type, memory_pool);
    const auto reserved = builder.Reserve(array.length());
    if (!reserved.ok()) {
        return Status::InternalError("reserve Lance decimal field '{}' failed: {}", _field_name,
                                     reserved.message());
    }
    auto visible = visible_rows.begin();
    for (int64_t row = 0; row < array.length(); ++row) {
        if (array.IsNull(row)) {
            builder.UnsafeAppendNull();
            continue;
        }
        while (visible != visible_rows.end() && row >= visible->end) {
            ++visible;
        }
        if (visible == visible_rows.end() || row < visible->begin) {
            // Keep the slot valid for required children, including Map keys.
            builder.UnsafeAppend(arrow::Decimal128(0));
            continue;
        }
        const arrow::Decimal256 value(array.GetValue(row));
        // Compare signed bounds directly. Taking the absolute value of -2^255 wraps around.
        if (value < min_value || value > max_value) {
            return Status::InvalidArgument(
                    "Lance decimal field '{}' value at row {} is out of "
                    "range for {}",
                    _field_name, row, target_type->ToString());
        }
        const auto words = value.little_endian_array();
        builder.UnsafeAppend(
                arrow::Decimal128(arrow::Decimal128::LittleEndianArray, {words[0], words[1]}));
    }
    const auto finished = builder.Finish(normalized);
    if (!finished.ok()) {
        return Status::InternalError("finish Lance decimal field '{}' failed: {}", _field_name,
                                     finished.message());
    }
    return Status::OK();
}

// Map sorted, disjoint ranges in the parent's logical rows to the child's logical rows.
Status LanceArrowArrayNormalizer::_get_visible_child_rows(const arrow::Array& parent,
                                                          int64_t child_length,
                                                          std::span<const RowRange> visible_rows,
                                                          DorisVector<RowRange>* child_rows) {
    const auto append_child_rows = [&](auto child_offset) -> Status {
        for (const auto& range : visible_rows) {
            const auto status = arrow::internal::VisitSetBitRuns(
                    parent.null_bitmap_data(), parent.offset() + range.begin,
                    range.end - range.begin, [&](int64_t start, int64_t length) {
                        const int64_t begin = child_offset(range.begin + start);
                        const int64_t end = child_offset(range.begin + start + length);
                        if (begin < 0 || end < begin || end > child_length ||
                            (!child_rows->empty() && begin < child_rows->back().end)) {
                            return arrow::Status::Invalid("invalid visible child range");
                        }
                        if (begin != end) {
                            if (!child_rows->empty() && begin == child_rows->back().end) {
                                child_rows->back().end = end;
                            } else {
                                child_rows->push_back({begin, end});
                            }
                        }
                        return arrow::Status::OK();
                    });
            if (!status.ok()) {
                return Status::InvalidArgument("invalid Lance {} child range: {}",
                                               parent.type()->ToString(), status.message());
            }
        }
        return Status::OK();
    };
    switch (parent.type_id()) {
    case arrow::Type::STRUCT:
        return append_child_rows([&](int64_t row) { return parent.offset() + row; });
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto& list = static_cast<const arrow::FixedSizeListArray&>(parent);
        const int64_t width = list.list_type()->list_size();
        if (width < 0 || (width > 0 && parent.offset() + parent.length() > child_length / width)) {
            return Status::InvalidArgument("invalid Lance fixed-size list child range");
        }
        return append_child_rows([&](int64_t row) { return list.value_offset(row); });
    }
    case arrow::Type::LIST:
    case arrow::Type::MAP: {
        const auto& list = static_cast<const arrow::ListArray&>(parent);
        return append_child_rows([&](int64_t row) { return list.value_offset(row); });
    }
    case arrow::Type::LARGE_LIST: {
        const auto& list = static_cast<const arrow::LargeListArray&>(parent);
        return append_child_rows([&](int64_t row) { return list.value_offset(row); });
    }
    default:
        return Status::InvalidArgument("unexpected Lance decimal parent type {}",
                                       parent.type()->ToString());
    }
}

Status LanceArrowArrayNormalizer::create(const std::shared_ptr<arrow::Field>& field,
                                         LanceArrowArrayNormalizer* normalizer) {
    DORIS_CHECK(field != nullptr);
    DORIS_CHECK(normalizer != nullptr);

    LanceExtensionKind extension_kind;
    std::shared_ptr<arrow::DataType> storage_type;
    RETURN_IF_ERROR(get_lance_extension(field, &extension_kind, &storage_type));

    LanceArrowArrayNormalizer result;
    result._field_name = field->name();
    result._storage_type = std::move(storage_type);
    result._unwrap_registered_extension = field->type()->id() == arrow::Type::EXTENSION;
    result._convert_bfloat16 = extension_kind == LanceExtensionKind::BFLOAT16;
    result._contains_narrow_decimal = needs_decimal128(*result._storage_type);
    result._requires_special_handling = result._unwrap_registered_extension ||
                                        result._convert_bfloat16 || result._contains_narrow_decimal;
    result._child_normalizers.reserve(result._storage_type->num_fields());
    for (const auto& child_field : result._storage_type->fields()) {
        LanceArrowArrayNormalizer child_normalizer;
        RETURN_IF_ERROR(create(child_field, &child_normalizer));
        result._requires_special_handling |= child_normalizer._requires_special_handling;
        result._contains_narrow_decimal |= child_normalizer._contains_narrow_decimal;
        result._child_normalizers.emplace_back(std::move(child_normalizer));
    }
    *normalizer = std::move(result);
    return Status::OK();
}

Status LanceArrowArrayNormalizer::normalize_for_doris(
        const std::shared_ptr<arrow::Array>& array, arrow::MemoryPool* memory_pool,
        std::shared_ptr<arrow::Array>* normalized) const {
    DORIS_CHECK(array != nullptr);
    DORIS_CHECK(memory_pool != nullptr);
    DORIS_CHECK(normalized != nullptr);

    if (_contains_narrow_decimal) {
        // Validate the buffer layout before reading offsets and bitmaps. Precision is checked
        // only for decimal values that are visible through every parent.
        const auto validation = array->Validate();
        if (!validation.ok()) {
            return Status::InvalidArgument("invalid Lance Arrow array for field '{}': {}",
                                           _field_name, validation.message());
        }
    }
    const RowRange all_rows {0, array->length()};
    const auto visible_rows = std::span(&all_rows, array->length() == 0 ? 0 : 1);
    return _normalize(array, visible_rows, memory_pool, normalized);
}

Status LanceArrowArrayNormalizer::_normalize(const std::shared_ptr<arrow::Array>& array,
                                             std::span<const RowRange> visible_rows,
                                             arrow::MemoryPool* memory_pool,
                                             std::shared_ptr<arrow::Array>* normalized) const {
    // The schema binding already resolved extension metadata and nested special types. For common
    // arrays, runtime work is limited to checking whether the visible slice needs compaction.
    if (!_requires_special_handling) {
        return compact_lance_array_if_needed(array, memory_pool, normalized);
    }

    auto storage_array = array;
    if (_unwrap_registered_extension && array->type_id() == arrow::Type::EXTENSION) {
        const auto extension_array = std::dynamic_pointer_cast<arrow::ExtensionArray>(array);
        if (extension_array == nullptr) {
            return Status::InvalidArgument("invalid Arrow extension array: {}",
                                           array->type()->ToString());
        }
        storage_array = extension_array->storage();
    }
    if (storage_array->type_id() != _storage_type->id()) {
        return Status::InvalidArgument(
                "Lance field '{}' storage type {} does not match array type {}", _field_name,
                _storage_type->ToString(), storage_array->type()->ToString());
    }
    if (_convert_bfloat16) {
        return convert_bfloat16_array(storage_array, memory_pool, normalized);
    }
    if (needs_decimal128(*_storage_type)) {
        // Doris chooses decimal storage width from precision. Its narrow decimal SerDes
        // consume Arrow Decimal128 even when Lance stores the value in Decimal256.
        return _narrow_decimal256_array(static_cast<const arrow::Decimal256Array&>(*storage_array),
                                        visible_rows, memory_pool, normalized);
    }

    std::shared_ptr<arrow::ArrayData> trimmed;
    if (_contains_narrow_decimal) {
        RETURN_IF_ERROR(trim_lance_decimal_parent(*storage_array, memory_pool, &trimmed));
        if (trimmed != nullptr) {
            storage_array = arrow::MakeArray(trimmed);
        }
    }

    // Normalize special children before compacting the parent. Arrow cannot create a builder
    // for list/struct types whose child is still an ExtensionType (Arrow 24 returns
    // NotImplemented), while the rebuilt physical type can be compacted normally.
    const auto& child_data = storage_array->data()->child_data;
    if (_child_normalizers.size() != child_data.size()) {
        return Status::InvalidArgument(
                "Lance field '{}' has {} child fields but its Arrow array has {} children",
                _field_name, _child_normalizers.size(), child_data.size());
    }

    arrow::FieldVector normalized_fields;
    std::shared_ptr<arrow::ArrayData> normalized_data;
    for (size_t child_idx = 0; child_idx < _child_normalizers.size(); ++child_idx) {
        const auto& child_normalizer = _child_normalizers[child_idx];
        if (!child_normalizer._requires_special_handling && trimmed == nullptr) {
            continue;
        }
        auto child_array = arrow::MakeArray(child_data[child_idx]);
        DorisVector<RowRange> child_rows;
        if (child_normalizer._contains_narrow_decimal) {
            RETURN_IF_ERROR(_get_visible_child_rows(*storage_array, child_array->length(),
                                                    visible_rows, &child_rows));
        }
        std::shared_ptr<arrow::Array> normalized_child;
        RETURN_IF_ERROR(child_normalizer._normalize(child_array, child_rows, memory_pool,
                                                    &normalized_child));
        if (normalized_child.get() == child_array.get()) {
            continue;
        }
        if (normalized_data == nullptr) {
            normalized_data = storage_array->data()->Copy();
            normalized_fields = storage_array->type()->fields();
        }
        normalized_data->child_data[child_idx] = normalized_child->data();
        normalized_fields[child_idx] =
                normalized_fields[child_idx]->WithType(normalized_child->type());
    }
    if (normalized_data != nullptr) {
        RETURN_IF_ERROR(set_lance_nested_type(_field_name, storage_array->type(), normalized_fields,
                                              &normalized_data));
        storage_array = arrow::MakeArray(std::move(normalized_data));
    }

    // Compact only after child types are physical, so MakeBuilder never sees a nested
    // ExtensionType. This also preserves the existing zero-copy path when no slice is present.
    if (trimmed != nullptr && storage_array->type_id() != arrow::Type::STRUCT &&
        storage_array->null_count() != 0) {
        return compact_lance_array(storage_array, memory_pool, normalized);
    }
    return compact_lance_array_if_needed(storage_array, memory_pool, normalized);
}

#ifdef BE_TEST
// Expose Lance Arrow normalization for allocation-sensitive unit tests.
Status normalize_lance_arrow_array_for_test(const std::shared_ptr<arrow::Field>& field,
                                            const std::shared_ptr<arrow::Array>& array,
                                            std::shared_ptr<arrow::Array>* normalized,
                                            arrow::MemoryPool* memory_pool) {
    LanceArrowArrayNormalizer normalizer;
    RETURN_IF_ERROR(LanceArrowArrayNormalizer::create(field, &normalizer));
    return normalizer.normalize_for_doris(
            array, memory_pool != nullptr ? memory_pool : arrow::default_memory_pool(), normalized);
}
#endif

Status import_lance_dataset_schema(LanceDataset* dataset, std::shared_ptr<arrow::Schema>* schema) {
    DORIS_CHECK(dataset != nullptr);
    DORIS_CHECK(schema != nullptr);

    ArrowSchema arrow_schema {};
    if (lance_dataset_schema(dataset, &arrow_schema) != 0) {
        return lance_error("get Lance dataset schema");
    }
    auto imported_schema = arrow::ImportSchema(&arrow_schema);
    if (!imported_schema.ok()) {
        if (arrow_schema.release != nullptr) {
            arrow_schema.release(&arrow_schema);
        }
        return Status::InternalError("import Lance Arrow schema failed: {}",
                                     imported_schema.status().message());
    }
    *schema = std::move(imported_schema).ValueUnsafe();
    return Status::OK();
}

void LanceDatasetDeleter::operator()(LanceDataset* dataset) const {
    lance_dataset_close(dataset);
}

void LanceScannerDeleter::operator()(LanceScanner* scanner) const {
    lance_scanner_close(scanner);
}

void LanceBatchDeleter::operator()(LanceBatch* batch) const {
    lance_batch_free(batch);
}

size_t lance_vector_element_width(TVectorElementType::type type) {
    switch (type) {
    case TVectorElementType::FLOAT16:
        return sizeof(uint16_t);
    case TVectorElementType::FLOAT32:
        return sizeof(float);
    case TVectorElementType::FLOAT64:
        return sizeof(double);
    case TVectorElementType::UINT8:
    case TVectorElementType::INT8:
        return sizeof(uint8_t);
    }
    return 0;
}

Status parse_fragment_ids(const TLanceFileDesc& lance_params, std::vector<uint64_t>* fragment_ids) {
    DORIS_CHECK(fragment_ids != nullptr);
    fragment_ids->clear();
    if (!lance_params.__isset.fragment_ids || lance_params.fragment_ids.empty()) {
        return Status::OK();
    }
    fragment_ids->reserve(lance_params.fragment_ids.size());
    for (const auto fragment_id : lance_params.fragment_ids) {
        if (fragment_id < 0) {
            return Status::InvalidArgument("Lance fragment id must be non-negative: {}",
                                           fragment_id);
        }
        fragment_ids->emplace_back(static_cast<uint64_t>(fragment_id));
    }
    return Status::OK();
}

Status parse_index_segment_uuids(const TLanceFileDesc& lance_params,
                                 std::vector<uint8_t>* segment_uuids, size_t* segment_count) {
    DORIS_CHECK(segment_uuids != nullptr);
    DORIS_CHECK(segment_count != nullptr);
    segment_uuids->clear();
    *segment_count = 0;
    if (!lance_params.__isset.index_segment_uuids || lance_params.index_segment_uuids.empty()) {
        return Status::OK();
    }
    constexpr size_t UUID_SIZE = 16;
    if (lance_params.index_segment_uuids.size() > std::numeric_limits<size_t>::max() / UUID_SIZE) {
        return Status::InvalidArgument("too many Lance index segment UUIDs");
    }
    segment_uuids->reserve(lance_params.index_segment_uuids.size() * UUID_SIZE);
    for (const auto& uuid : lance_params.index_segment_uuids) {
        if (uuid.size() != UUID_SIZE) {
            return Status::InvalidArgument("Lance index segment UUID must contain 16 bytes, got {}",
                                           uuid.size());
        }
        segment_uuids->insert(segment_uuids->end(), uuid.begin(), uuid.end());
    }
    *segment_count = lance_params.index_segment_uuids.size();
    return Status::OK();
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
        const auto type_status = arrow_field_to_doris_type(field, &doris_type);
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

Status build_lance_storage_options(const TFileScanRangeParams* scan_params,
                                   std::vector<std::string>* options) {
    DORIS_CHECK(options != nullptr);
    options->clear();
    // Include the host budget in dataset/cache identity as well as the SDK open options.
    // A catalog may override the SDK budget, while host dispatch still obeys its own bound.
    if (config::enable_lance_host_executor) {
        options->emplace_back("io_parallelism");
        options->emplace_back(std::to_string(config::lance_io_parallelism));
    }
    if (scan_params == nullptr || !scan_params->__isset.lance_scan_params ||
        !scan_params->lance_scan_params.__isset.lance_storage_options) {
        return Status::OK();
    }
    const auto& storage_options = scan_params->lance_scan_params.lance_storage_options;
    options->reserve(storage_options.size() * 2);
    for (const auto& [key, value] : storage_options) {
        // Both values cross a C-string boundary. Reject embedded NULs instead of silently opening
        // a different dataset configuration from the one validated and used by the FE.
        if (key.find('\0') != std::string::npos || value.find('\0') != std::string::npos) {
            return Status::InvalidArgument(
                    "Lance storage option '{}' contains a NUL and cannot reach lance-c",
                    key.substr(0, key.find('\0')));
        }
        if (config::enable_lance_host_executor && key == "io_parallelism") {
            (*options)[1] = value;
            continue;
        }
        options->emplace_back(key);
        options->emplace_back(value);
    }
    return Status::OK();
}

Status lance_error(std::string_view operation) {
    const auto code = lance_last_error_code();
    const char* raw_message = lance_last_error_message();
    std::string message = raw_message == nullptr ? "" : raw_message;
    if (raw_message != nullptr) {
        lance_free_string(raw_message);
    }
    if (message.empty()) {
        message = fmt::format("error_code={}", static_cast<int>(lance_last_error_code()));
    }
    // Preserve Doris limit categories so memory failures reach query cancellation
    // and diagnostics instead of being reported as generic reader errors.
    if (code == LANCE_ERR_MEMORY_LIMIT)
        return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>("{} failed: {}", operation, message);
    if (code == LANCE_ERR_WORKLOAD_GROUP_MEMORY_LIMIT)
        return Status::Error<ErrorCode::WORKLOAD_GROUP_MEMORY_EXCEEDED>("{} failed: {}", operation,
                                                                        message);
    if (code == LANCE_ERR_PROCESS_MEMORY_LIMIT)
        return Status::Error<ErrorCode::PROCESS_MEMORY_EXCEEDED>("{} failed: {}", operation,
                                                                 message);
    return Status::InternalError("{} failed: {}", operation, message);
}

} // namespace doris::format::lance
