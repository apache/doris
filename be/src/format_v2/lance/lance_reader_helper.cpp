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
#include <arrow/builder.h>
#include <arrow/c/bridge.h>
#include <arrow/compute/cast.h>
#include <arrow/extension_type.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <fmt/format.h>
#include <lance/lance.h>

#include <algorithm>
#include <bit>
#include <cctype>
#include <limits>
#include <optional>
#include <unordered_set>

#include "common/config.h"
#include "common/logging.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type_serde/arrow_parent_nulls.h"
#include "core/data_type_serde/arrow_validation.h"
#include "exec/common/endian.h"
#include "format_v2/column_data.h"
#include "util/url_coding.h"

namespace doris::format::lance {

RuntimeProfile::Counter* add_lance_counter(RuntimeProfile* profile, const char* name,
                                           TUnit::type unit, const char* group) {
    // These counters label sections; they do not represent time or a sum of their children.
    ADD_CHILD_COUNTER_WITH_LEVEL(profile, group, TUnit::NONE, LANCE_READER_PROFILE, 1);
    return ADD_CHILD_COUNTER_WITH_LEVEL(profile, name, unit, group, 1);
}

namespace {

constexpr std::string_view ARROW_EXTENSION_NAME = "ARROW:extension:name";
constexpr std::string_view ARROW_JSON_EXTENSION = "arrow.json";
constexpr std::string_view LANCE_JSON_EXTENSION = "lance.json";
constexpr std::string_view LANCE_BFLOAT16_EXTENSION = "lance.bfloat16";
constexpr std::string_view LANCE_BLOB_EXTENSION = "lance.blob.v2";

enum class LanceExtensionKind {
    NONE,
    JSON,
    BFLOAT16,
    UUID,
    BLOB,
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
    if (*extension_name == LANCE_BLOB_EXTENSION) {
        if ((*storage_type)->id() != arrow::Type::STRUCT) {
            return Status::NotSupported("Lance Blob v2 requires STRUCT storage for field '{}'",
                                        field->name());
        }
        *extension_kind = LanceExtensionKind::BLOB;
        return Status::OK();
    }
    return Status::NotSupported("unsupported Lance Arrow extension type '{}' for field '{}'",
                                *extension_name, field->name());
}

// Map Arrow fields recursively, preserving Null leaves in complex types.
Status arrow_field_to_doris_type(const std::shared_ptr<arrow::Field>& field,
                                 DataTypePtr* doris_type, bool top_level = false) {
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
    case LanceExtensionKind::BLOB:
        return top_level ? nullable_primitive(TYPE_FILE)
                         : Status::NotSupported(
                                   "Lance BLOB currently supports only top-level scalar columns");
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
        const auto timestamp_type =
                timestamp->timezone().empty() ? TYPE_DATETIMEV2 : TYPE_TIMESTAMPTZ;
        return nullable_primitive(timestamp_type, 0, arrow_time_precision(timestamp->unit()));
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

// Narrow a Decimal256 array whose declared precision fits Decimal128. The safe cast keeps every
// in-precision value and its scale, and rejects a value that exceeds the declared precision
// instead of truncating it: unscaled 10^18 stored in a decimal256(18, 2) field fails with
// "Decimal value does not fit in precision 18".
Status narrow_decimal256_array(std::string_view field_name,
                               const std::shared_ptr<arrow::Array>& array,
                               const std::shared_ptr<arrow::DataType>& decimal128_type,
                               arrow::MemoryPool* memory_pool,
                               std::shared_ptr<arrow::Array>* normalized) {
    DORIS_CHECK(array != nullptr);
    DORIS_CHECK(memory_pool != nullptr);
    DORIS_CHECK(normalized != nullptr);
    arrow::compute::ExecContext exec_context(memory_pool);
    auto narrowed = arrow::compute::Cast(*array, decimal128_type,
                                         arrow::compute::CastOptions::Safe(), &exec_context);
    if (!narrowed.ok()) {
        return Status::InvalidArgument("narrow Lance Decimal256 field '{}' to {} failed: {}",
                                       field_name, decimal128_type->ToString(),
                                       narrowed.status().message());
    }
    *normalized = std::move(narrowed).ValueUnsafe();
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
    // ValidateFull() checks each non-NULL value of every descendant over the descendant's whole
    // length: UTF-8 for strings, the precision of decimals, whole days for Date64 and the day
    // range for Time32/Time64, also in slots that no visible row reaches. For example, the slice
    // [1, 4) of FIXED_SIZE_LIST<STRING, 1> rows ["z"], ["a"], NULL, ["c"] may hold the child
    // strings ["z", "a", "\xff", "c"]: its rows are ["a"], NULL, ["c"], yet the hidden "\xff"
    // failed the batch with "Invalid UTF8 sequence". Masking first marks NULL every value that no
    // visible row reaches, at every level, so only visible values are checked and an invalid
    // visible value still fails; map keys stay unmasked. Subtrees that the normalizer masked
    // before narrowing are NULL in those slots already, so they get no second bitmap. The copy
    // below needs the offset and length checks of ValidateFull() all the same, and it keeps
    // every visible value: the builders copy no child slot of a NULL list, map or fixed-size
    // list row, and the masked fields of a NULL struct row are read as NULL anyway.
    std::shared_ptr<arrow::Array> masked;
    RETURN_IF_ERROR(mask_arrow_descendants_not_visible(array, memory_pool, &masked));
    const auto validation = masked->ValidateFull();
    if (!validation.ok()) {
        return Status::InvalidArgument("validate sliced Lance array failed: {}",
                                       validation.message());
    }
    auto builder_result = arrow::MakeBuilder(masked->type(), memory_pool);
    if (!builder_result.ok()) {
        return Status::InternalError("create sliced Lance array builder failed: {}",
                                     builder_result.status().message());
    }
    auto builder = std::move(builder_result).ValueUnsafe();
    auto arrow_status = builder->Reserve(masked->length());
    if (!arrow_status.ok()) {
        return Status::InternalError("reserve sliced Lance array builder failed: {}",
                                     arrow_status.message());
    }
    arrow_status = builder->AppendArraySlice(*masked->data(), 0, masked->length());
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

template <typename OffsetType>
bool lance_list_offsets_are_tight(const arrow::ArrayData& data) {
    const auto* offsets = data.GetValues<OffsetType>(1);
    return offsets[0] == 0 && offsets[data.length] == data.child_data[0]->length;
}

// Whether Doris SerDes can read this array in place: with enable_arrow_input_validation (the
// default) they reject a non-zero offset at any depth ("non-zero array offset is not supported"),
// and the nested SerDes expect each child to hold exactly the elements its parent references. The
// array's own offset and offsets are not enough. Lance's legacy (v1) plain decoder returns the
// Boolean range [start, end) as a bitmap with bit offset start % 8, and its struct and list readers
// wrap that child unchanged: with batch_size 3, rows 3..5 of STRUCT<b: BOOLEAN> arrive as a
// zero-offset struct whose child has offset 3, and a LIST<BOOLEAN> batch whose first value is
// value k of the writer batch has values at offset k % 8.
bool lance_array_layout_is_compact(const arrow::ArrayData& data) {
    if (data.offset != 0) {
        return false;
    }
    switch (data.type->id()) {
    case arrow::Type::LIST:
    case arrow::Type::MAP:
        return lance_list_offsets_are_tight<int32_t>(data) &&
               lance_array_layout_is_compact(*data.child_data[0]);
    case arrow::Type::LARGE_LIST:
        return lance_list_offsets_are_tight<int64_t>(data) &&
               lance_array_layout_is_compact(*data.child_data[0]);
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto list_size = static_cast<const arrow::FixedSizeListType&>(*data.type).list_size();
        return data.child_data[0]->length == data.length * list_size &&
               lance_array_layout_is_compact(*data.child_data[0]);
    }
    case arrow::Type::STRUCT:
        for (const auto& child : data.child_data) {
            if (child->length != data.length || !lance_array_layout_is_compact(*child)) {
                return false;
            }
        }
        return true;
    default:
        return true;
    }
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
    if (lance_array_layout_is_compact(*array->data())) {
        *compacted = array;
        return Status::OK();
    }
    return compact_lance_array(array, memory_pool, compacted);
}

// Compact sliced arrays and nested children only when Doris cannot consume their current layout.
// A nested array is passed through only when its whole subtree is compact, because a tight struct
// or list can still hold an offset child (see lance_array_layout_is_compact()).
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
        if (lance_array_layout_is_compact(*array->data())) {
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
        if (lance_array_layout_is_compact(*array->data())) {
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

} // namespace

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
    // Lance keeps the 256-bit carrier of pa.decimal256(18, 2), while the FE and
    // arrow_field_to_doris_type() type the column DECIMAL64 by precision. The DECIMAL32/64/128I
    // SerDes read only Decimal128Array, so a Decimal256Array reaching them made their dynamic_cast
    // return null and the BE crash on the first value, also for nested leaves. Precision 39..76
    // stays Decimal256 and maps to DECIMAL256.
    if (result._storage_type->id() == arrow::Type::DECIMAL256) {
        const auto& decimal = static_cast<const arrow::Decimal256Type&>(*result._storage_type);
        if (decimal.precision() <= arrow::Decimal128Type::kMaxPrecision) {
            result._decimal128_type = arrow::decimal128(decimal.precision(), decimal.scale());
        }
    }
    result._narrows_decimal = result._decimal128_type != nullptr;
    result._requires_special_handling = result._unwrap_registered_extension ||
                                        result._convert_bfloat16 || result._narrows_decimal;
    result._child_normalizers.reserve(result._storage_type->num_fields());
    for (const auto& child_field : result._storage_type->fields()) {
        LanceArrowArrayNormalizer child_normalizer;
        RETURN_IF_ERROR(create(child_field, &child_normalizer));
        result._narrows_decimal |= child_normalizer._narrows_decimal;
        result._requires_special_handling |= child_normalizer._requires_special_handling;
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
    // Extension and BFloat16 arrays are first converted to their physical storage representation.
    if (storage_array->type_id() != _storage_type->id()) {
        return Status::InvalidArgument(
                "Lance field '{}' storage type {} does not match array type {}", _field_name,
                _storage_type->ToString(), storage_array->type()->ToString());
    }
    if (_convert_bfloat16) {
        return convert_bfloat16_array(storage_array, memory_pool, normalized);
    }
    if (_decimal128_type != nullptr) {
        // The cast reads only the visible slice and returns an offset-zero array, so no
        // compaction follows. For a nested leaf, the parent's call swaps in this array in the
        // child loop below and rebuilds its own type through set_lance_nested_type().
        return narrow_decimal256_array(_field_name, storage_array, _decimal128_type, memory_pool,
                                       normalized);
    }

    // Normalize extension children before compacting the parent. Arrow cannot create a builder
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
        if (!child_normalizer._requires_special_handling) {
            continue;
        }
        std::shared_ptr<arrow::Array> child_array;
        RETURN_IF_ERROR(child_normalizer._child_array_to_normalize(*storage_array, child_idx,
                                                                   memory_pool, &child_array));
        std::shared_ptr<arrow::Array> normalized_child;
        RETURN_IF_ERROR(
                child_normalizer.normalize_for_doris(child_array, memory_pool, &normalized_child));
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
    return compact_lance_array_if_needed(storage_array, memory_pool, normalized);
}

Status LanceArrowArrayNormalizer::_child_array_to_normalize(
        const arrow::Array& parent, size_t child_idx, arrow::MemoryPool* memory_pool,
        std::shared_ptr<arrow::Array>* child) const {
    // The narrowing cast checks every non-NULL slot of the array it gets, and a child array holds
    // the slots of every parent row: those under a NULL row, whose values Arrow leaves
    // unspecified, and for a sliced parent those of the rows outside the slice. For example,
    // FIXED_SIZE_LIST<decimal256(18, 2), 1> with validity [1, 0, 1] may hold the unscaled
    // children [1, 10^18, 2]: its rows are [0.01], NULL, [0.02], yet the hidden 10^18 does not fit
    // precision 18 and failed the whole batch. The mask marks NULL only the slots that no visible
    // row references, so a visible value outside the precision still fails. Every level down to
    // the leaf is masked this way, so the children of a slot that an ancestor hides are hidden
    // too. A map key cannot be NULL and stays unmasked: a Decimal256 key under a NULL map row is
    // still checked. Children that narrow nothing skip the mask and its bitmap.
    if (_narrows_decimal) {
        return mask_arrow_child_slots_not_visible(parent, static_cast<int>(child_idx), memory_pool,
                                                  child);
    }
    *child = arrow::MakeArray(parent.data()->child_data[child_idx]);
    return Status::OK();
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

Status parse_fragment_ids(const TLanceFileDesc& split_params, std::vector<uint64_t>* fragment_ids) {
    DORIS_CHECK(fragment_ids != nullptr);
    fragment_ids->clear();
    if (!split_params.__isset.fragment_ids || split_params.fragment_ids.empty()) {
        return Status::OK();
    }
    fragment_ids->reserve(split_params.fragment_ids.size());
    for (const auto fragment_id : split_params.fragment_ids) {
        if (fragment_id < 0) {
            return Status::InvalidArgument("Lance fragment id must be non-negative: {}",
                                           fragment_id);
        }
        fragment_ids->emplace_back(static_cast<uint64_t>(fragment_id));
    }
    return Status::OK();
}

Status parse_index_segment_uuids(const TLanceFileDesc& split_params,
                                 std::vector<uint8_t>* segment_uuids, size_t* segment_count) {
    DORIS_CHECK(segment_uuids != nullptr);
    DORIS_CHECK(segment_count != nullptr);
    segment_uuids->clear();
    *segment_count = 0;
    if (!split_params.__isset.index_segment_uuids || split_params.index_segment_uuids.empty()) {
        return Status::OK();
    }
    constexpr size_t UUID_SIZE = 16;
    if (split_params.index_segment_uuids.size() > std::numeric_limits<size_t>::max() / UUID_SIZE) {
        return Status::InvalidArgument("too many Lance index segment UUIDs");
    }
    segment_uuids->reserve(split_params.index_segment_uuids.size() * UUID_SIZE);
    for (const auto& uuid : split_params.index_segment_uuids) {
        if (uuid.size() != UUID_SIZE) {
            return Status::InvalidArgument("Lance index segment UUID must contain 16 bytes, got {}",
                                           uuid.size());
        }
        segment_uuids->insert(segment_uuids->end(), uuid.begin(), uuid.end());
    }
    *segment_count = split_params.index_segment_uuids.size();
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

Status build_lance_storage_options(const TFileScanRangeParams* scan_params,
                                   std::vector<std::string>* options) {
    DORIS_CHECK(options != nullptr);
    options->clear();
    if (scan_params == nullptr || !scan_params->__isset.lance_scan_params ||
        !scan_params->lance_scan_params.__isset.lance_storage_options) {
        return Status::OK();
    }
    return build_lance_storage_options(scan_params->lance_scan_params.lance_storage_options,
                                       options);
}

Status build_lance_storage_options(const std::map<std::string, std::string>& storage_options,
                                   std::vector<std::string>* options) {
    DORIS_CHECK(options != nullptr);
    options->clear();
    options->reserve(storage_options.size() * 2);
    for (const auto& [key, value] : storage_options) {
        // Both values cross a C-string boundary. Reject embedded NULs instead of silently opening
        // a different dataset configuration from the one validated and used by the FE.
        if (key.find('\0') != std::string::npos || value.find('\0') != std::string::npos) {
            return Status::InvalidArgument(
                    "Lance storage option '{}' contains a NUL and cannot reach lance-c",
                    key.substr(0, key.find('\0')));
        }
        options->emplace_back(key);
        options->emplace_back(value);
    }
    return Status::OK();
}

Status lance_error(std::string_view operation) {
    const char* raw_message = lance_last_error_message();
    std::string message = raw_message == nullptr ? "" : raw_message;
    if (raw_message != nullptr) {
        lance_free_string(raw_message);
    }
    if (message.empty()) {
        message = fmt::format("error_code={}", static_cast<int>(lance_last_error_code()));
    }
    return Status::InternalError("{} failed: {}", operation, message);
}

bool has_dataset_identity(const TFileScanRangeParams& scan_params) {
    return scan_params.__isset.lance_scan_params &&
           (scan_params.lance_scan_params.__isset.dataset_uri ||
            scan_params.lance_scan_params.__isset.version);
}

Status set_legacy_dataset_identity(const TFileRangeDesc& range, TFileScanRangeParams* scan_params) {
    if (!range.__isset.table_format_params || !range.table_format_params.__isset.lance_params ||
        !range.table_format_params.lance_params.__isset.dataset_uri ||
        !range.table_format_params.lance_params.__isset.version) {
        return Status::InvalidArgument("Old FE Lance split has no dataset URI or version");
    }
    const auto& legacy = range.table_format_params.lance_params;
    scan_params->__isset.lance_scan_params = true;
    scan_params->lance_scan_params.__set_dataset_uri(legacy.dataset_uri);
    scan_params->lance_scan_params.__set_version(legacy.version);
    return Status::OK();
}

Status validate_dataset_params(const TFileScanRangeParams& scan_params) {
    const auto& lance = scan_params.lance_scan_params;
    if (!scan_params.__isset.lance_scan_params || !lance.__isset.dataset_uri ||
        lance.dataset_uri.empty() || lance.dataset_uri.find('\0') != std::string::npos ||
        !lance.__isset.version || lance.version < 0) {
        return Status::InvalidArgument(
                "Lance scans require a dataset URI and a non-negative version in TLanceScanParams");
    }
    return Status::OK();
}
// A Lance version of 0 opens the latest version, which would silently leave the snapshot FE
// planned. Searches and row-id fetches require FE's pinned version in the scan parameters.
Status require_fixed_version(const TLanceScanParams& params, std::string_view what) {
    if (!params.__isset.version || params.version <= 0) {
        return Status::InvalidArgument(
                "Lance {} requires a fixed positive dataset version, but got {}", what,
                params.__isset.version ? std::to_string(params.version) : std::string("none"));
    }
    return Status::OK();
}
bool lance_blob_storage_is_local(std::string_view uri) {
    const auto end = uri.find("://");
    if (end == std::string_view::npos || end == 0) {
        return true;
    }
    std::string scheme(uri.substr(0, end));
    std::ranges::transform(scheme, scheme.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return scheme == "file" || scheme == "memory";
}

Status convert_lance_blob_descriptors_to_file_column(
        const std::shared_ptr<arrow::Array>& descriptors, const std::vector<uint64_t>& row_ids,
        const ColumnDefinition& column, uint32_t source_id, MutableColumnPtr* output) {
    if (source_id == 0) {
        return Status::InvalidArgument("Lance BLOB source ID was not assigned by FE");
    }
    const auto values = std::dynamic_pointer_cast<arrow::StructArray>(descriptors);
    if (!values || values->length() != row_ids.size()) {
        return Status::Corruption("Missing or misaligned Lance BLOB descriptors for '{}'",
                                  column.name);
    }
    const auto kinds = std::dynamic_pointer_cast<arrow::UInt8Array>(values->GetFieldByName("kind"));
    const auto sizes =
            std::dynamic_pointer_cast<arrow::UInt64Array>(values->GetFieldByName("size"));
    const auto base_ids =
            std::dynamic_pointer_cast<arrow::UInt32Array>(values->GetFieldByName("blob_id"));
    const auto uris =
            std::dynamic_pointer_cast<arrow::StringArray>(values->GetFieldByName("blob_uri"));
    if (!kinds || !sizes || !base_ids || !uris) {
        return Status::Corruption("Invalid Lance Blob v2 descriptor schema for '{}'", column.name);
    }
    auto result = column.type->create_column();
    result->reserve(row_ids.size());
    for (size_t row = 0; row < row_ids.size(); ++row) {
        // Native Blob v2 treats either the struct or its kind child being NULL as a NULL Blob.
        if (values->IsNull(row) || kinds->IsNull(row)) {
            if (!column.type->is_nullable()) {
                return Status::Corruption("NULL in required Lance BLOB column '{}'", column.name);
            }
            result->insert_default();
            continue;
        }
        const auto kind = kinds->Value(row);
        if (kind > 3 || sizes->IsNull(row)) {
            return Status::Corruption("Invalid Lance BLOB descriptor for '{}'", column.name);
        }
        const bool external = kind == 3;
        if (external) {
            if (base_ids->IsNull(row) || uris->IsNull(row)) {
                return Status::Corruption("Invalid external Lance BLOB descriptor");
            }
            // Registered bases were inspected by FE in the pinned snapshot. An absolute external
            // reference (base ID 0) can additionally point to a BE-local object.
            if (base_ids->Value(row) == 0 && lance_blob_storage_is_local(uris->GetView(row))) {
                return Status::NotSupported("Local external Lance BLOB objects are not supported");
            }
        }
        File file(DataTypeFile::FIELD_COUNT);
        auto uri = fmt::format("lance-blob://{}", row_ids[row]);
        if (!uris->IsNull(row) && uris->value_length(row) > 0) {
            std::string encoded_blob_uri;
            url_encode(uris->GetView(row), &encoded_blob_uri);
            uri.append("?blob_uri=").append(encoded_blob_uri);
        }
        file[DataTypeFile::URI_FIELD_INDEX] = Field::create_field<TYPE_STRING>(std::move(uri));
        const auto size = sizes->Value(row);
        // External size=0 is a native "resolve object length" marker, not necessarily empty.
        // The physical position is deliberately not exposed as FILE.offset.
        if (!external || size != 0) {
            if (size > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                return Status::Corruption("Lance BLOB size exceeds BIGINT");
            }
            file[DataTypeFile::SIZE_FIELD_INDEX] =
                    Field::create_field<TYPE_BIGINT>(static_cast<int64_t>(size));
        }
        file.blob_source_id = source_id;
        file.blob_row_id = row_ids[row];
        result->insert(Field::create_field<TYPE_FILE>(std::move(file)));
    }
    *output = std::move(result);
    return Status::OK();
}

Status build_lance_blob_descriptor_columns(
        const std::shared_ptr<arrow::RecordBatch>& batch,
        const std::vector<ColumnDefinition>& projected_columns,
        const std::map<std::string, int32_t>& source_ids,
        std::unordered_map<std::string, MutableColumnPtr>* blob_columns) {
    if (batch->num_rows() != 0) {
        auto row_ids = std::dynamic_pointer_cast<arrow::UInt64Array>(
                batch->GetColumnByName(std::string(LANCE_ROW_ID_COLUMN)));
        if (row_ids == nullptr || row_ids->null_count() != 0 ||
            row_ids->length() != batch->num_rows()) {
            return Status::InternalError(
                    "Lance BLOB materialization requires aligned non-NULL row IDs");
        }
        std::vector<uint64_t> ids;
        ids.reserve(row_ids->length());
        for (int64_t row = 0; row < row_ids->length(); ++row) {
            ids.push_back(row_ids->Value(row));
        }
        // Row-ID fetch RPCs use a temporary RuntimeState without a QueryContext. FE already
        // froze the source IDs in these scan parameters; payload consumption uses the receiving
        // query's resource map later, independently of this reader's lifetime.
        for (const auto& column : projected_columns) {
            if (remove_nullable(column.type)->get_primitive_type() != TYPE_FILE) {
                continue;
            }
            const auto id = source_ids.find(column.name);
            if (id == source_ids.end() || id->second <= 0) {
                return Status::InvalidArgument("Lance BLOB column '{}' has no FE source ID",
                                               column.name);
            }
            const auto source_id = static_cast<uint32_t>(id->second);
            MutableColumnPtr data;
            RETURN_IF_ERROR(convert_lance_blob_descriptors_to_file_column(
                    batch->GetColumnByName(column.name), ids, column, source_id, &data));
            blob_columns->emplace(column.name, std::move(data));
        }
    } else {
        for (const auto& column : projected_columns) {
            if (remove_nullable(column.type)->get_primitive_type() == TYPE_FILE) {
                auto data = column.type->create_column();
                blob_columns->emplace(column.name, std::move(data));
            }
        }
    }
    return Status::OK();
}

} // namespace doris::format::lance
