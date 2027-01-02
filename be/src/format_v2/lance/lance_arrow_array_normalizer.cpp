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

#include "format_v2/lance/lance_arrow_array_normalizer.h"

#include <arrow/array.h>
#include <arrow/builder.h>
#include <arrow/compute/cast.h>
#include <arrow/extension_type.h>
#include <arrow/type.h>

#include <bit>
#include <cstdint>
#include <string_view>
#include <utility>

#include "common/config.h"
#include "common/logging.h"
#include "core/data_type_serde/arrow_parent_nulls.h"
#include "core/data_type_serde/arrow_validation.h"
#include "exec/common/endian.h"
#include "format_v2/lance/lance_arrow_helper.h"

namespace doris::format::lance {

namespace {

// Widen little-endian Lance BFloat16 values to Arrow Float32 without precision loss.
Status convert_bfloat16_to_float32(const std::shared_ptr<arrow::Array>& array,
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
    std::shared_ptr<arrow::FloatArray> float_array;
    arrow_status = builder.Finish(&float_array);
    if (!arrow_status.ok()) {
        return Status::InternalError("finish Lance BFloat16 conversion failed: {}",
                                     arrow_status.message());
    }
    *normalized = std::move(float_array);
    return Status::OK();
}

// A safe cast preserves scale and rejects values outside the declared precision.
Status convert_decimal256_to_decimal128(std::string_view field_name,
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

Status rebuild_nested_array_type(std::string_view field_name,
                                 const arrow::FieldVector& child_fields,
                                 arrow::ArrayData* array_data) {
    switch (array_data->type->id()) {
    case arrow::Type::LIST:
        array_data->type = arrow::list(child_fields[0]);
        break;
    case arrow::Type::LARGE_LIST:
        array_data->type = arrow::large_list(child_fields[0]);
        break;
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto list_size =
                static_cast<const arrow::FixedSizeListType&>(*array_data->type).list_size();
        array_data->type = arrow::fixed_size_list(child_fields[0], list_size);
        break;
    }
    case arrow::Type::STRUCT:
        array_data->type = arrow::struct_(child_fields);
        break;
    case arrow::Type::MAP: {
        const auto& map_type = static_cast<const arrow::MapType&>(*array_data->type);
        auto normalized_type = arrow::MapType::Make(child_fields[0], map_type.keys_sorted());
        if (!normalized_type.ok()) {
            return Status::InvalidArgument("normalize Lance map field '{}' failed: {}", field_name,
                                           normalized_type.status().message());
        }
        array_data->type = std::move(normalized_type).ValueUnsafe();
        break;
    }
    default:
        return Status::InvalidArgument("Lance field '{}' has unexpected child-bearing type {}",
                                       field_name, array_data->type->ToString());
    }
    return Status::OK();
}

// Materialize the visible range into an offset-zero Arrow array for Doris SerDes.
Status compact_array(const std::shared_ptr<arrow::Array>& array, arrow::MemoryPool* memory_pool,
                     std::shared_ptr<arrow::Array>* compacted) {
    DORIS_CHECK(memory_pool != nullptr);
    // ValidateFull() checks all child values, including bytes hidden by NULL parents or a
    // slice. Mask those slots first so hidden invalid UTF-8 is ignored while visible values
    // and the offsets used by AppendArraySlice are still validated. Map keys stay non-null.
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
bool list_offsets_cover_all_values(const arrow::ArrayData& data) {
    const auto* offsets = data.GetValues<OffsetType>(1);
    return offsets[0] == 0 && offsets[data.length] == data.child_data[0]->length;
}

// Doris SerDes require zero offsets and exactly the referenced children at every level.
// For example, a Lance v1 struct starting at offset zero can contain a Boolean child
// whose bitmap starts at bit 3.
bool is_compact_array_layout(const arrow::ArrayData& data) {
    if (data.offset != 0) {
        return false;
    }
    switch (data.type->id()) {
    case arrow::Type::LIST:
    case arrow::Type::MAP:
        return list_offsets_cover_all_values<int32_t>(data) &&
               is_compact_array_layout(*data.child_data[0]);
    case arrow::Type::LARGE_LIST:
        return list_offsets_cover_all_values<int64_t>(data) &&
               is_compact_array_layout(*data.child_data[0]);
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto list_size = static_cast<const arrow::FixedSizeListType&>(*data.type).list_size();
        return data.child_data[0]->length == data.length * list_size &&
               is_compact_array_layout(*data.child_data[0]);
    }
    case arrow::Type::STRUCT:
        for (const auto& child : data.child_data) {
            if (child->length != data.length || !is_compact_array_layout(*child)) {
                return false;
            }
        }
        return true;
    default:
        return true;
    }
}

template <typename ListArray>
Status validate_list_offsets(const arrow::Array& array) {
    const auto* list = dynamic_cast<const ListArray*>(&array);
    if (list == nullptr) {
        return Status::InvalidArgument("invalid sliced Lance offset array: {}",
                                       array.type()->ToString());
    }
    const auto child_begin = static_cast<int64_t>(list->value_offset(0));
    const auto child_end = static_cast<int64_t>(list->value_offset(list->length()));
    const auto& values = list->values();
    if (child_begin < 0 || child_end < child_begin || child_end > values->length()) {
        return Status::InvalidArgument("invalid sliced Lance offsets [{}, {}) for child length {}",
                                       child_begin, child_end, values->length());
    }
    return Status::OK();
}

Status validate_array_slice_bounds(const arrow::Array& array) {
    switch (array.type_id()) {
    case arrow::Type::LIST:
        return validate_list_offsets<arrow::ListArray>(array);
    case arrow::Type::LARGE_LIST:
        return validate_list_offsets<arrow::LargeListArray>(array);
    case arrow::Type::MAP:
        return validate_list_offsets<arrow::MapArray>(array);
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto* list = dynamic_cast<const arrow::FixedSizeListArray*>(&array);
        if (list == nullptr) {
            return Status::InvalidArgument("invalid sliced Lance fixed-size list array: {}",
                                           array.type()->ToString());
        }
        const auto child_begin = list->value_offset(0);
        const auto child_length = list->length() * list->value_length();
        const auto& values = list->values();
        if (child_begin < 0 || child_length < 0 || child_begin > values->length() - child_length) {
            return Status::InvalidArgument(
                    "invalid sliced Lance fixed-size list range [{}, {}) for child length {}",
                    child_begin, child_begin + child_length, values->length());
        }
        return Status::OK();
    }
    case arrow::Type::STRUCT:
        if (dynamic_cast<const arrow::StructArray*>(&array) == nullptr) {
            return Status::InvalidArgument("invalid sliced Lance struct array: {}",
                                           array.type()->ToString());
        }
        return Status::OK();
    default:
        return Status::OK();
    }
}

Status compact_array_if_needed(const std::shared_ptr<arrow::Array>& array,
                               arrow::MemoryPool* memory_pool,
                               std::shared_ptr<arrow::Array>* compacted) {
    RETURN_IF_ERROR(validate_array_slice_bounds(*array));
    if (is_compact_array_layout(*array->data())) {
        *compacted = array;
        return Status::OK();
    }
    return compact_array(array, memory_pool, compacted);
}

} // namespace

Status LanceArrowArrayNormalizer::create_from_field(const std::shared_ptr<arrow::Field>& field,
                                                    LanceArrowArrayNormalizer* normalizer) {
    DORIS_CHECK(field != nullptr);
    DORIS_CHECK(normalizer != nullptr);

    LanceArrowArrayNormalizer field_normalizer;
    LanceExtensionKind extension_kind;
    RETURN_IF_ERROR(
            resolve_arrow_extension(field, &extension_kind, &field_normalizer._storage_type));
    const auto& storage_type = *field_normalizer._storage_type;
    field_normalizer._field_name = field->name();
    field_normalizer._unwrap_registered_extension = field->type()->id() == arrow::Type::EXTENSION;
    field_normalizer._convert_bfloat16 = extension_kind == LanceExtensionKind::BFLOAT16;

    // Doris selects its decimal type by precision. For example, decimal256(18, 2) maps to
    // DECIMAL64, whose SerDe expects a Decimal128Array. Precisions above 38 stay Decimal256.
    if (storage_type.id() == arrow::Type::DECIMAL256) {
        const auto& decimal = static_cast<const arrow::Decimal256Type&>(storage_type);
        if (decimal.precision() <= arrow::Decimal128Type::kMaxPrecision) {
            field_normalizer._decimal128_type =
                    arrow::decimal128(decimal.precision(), decimal.scale());
        }
    }
    field_normalizer._needs_decimal_narrowing = field_normalizer._decimal128_type != nullptr;
    field_normalizer._needs_type_conversion = field_normalizer._unwrap_registered_extension ||
                                              field_normalizer._convert_bfloat16 ||
                                              field_normalizer._needs_decimal_narrowing;

    field_normalizer._child_normalizers.reserve(storage_type.num_fields());
    for (const auto& child_field : storage_type.fields()) {
        LanceArrowArrayNormalizer child_normalizer;
        RETURN_IF_ERROR(create_from_field(child_field, &child_normalizer));
        field_normalizer._needs_decimal_narrowing |= child_normalizer._needs_decimal_narrowing;
        field_normalizer._needs_type_conversion |= child_normalizer._needs_type_conversion;
        field_normalizer._child_normalizers.emplace_back(std::move(child_normalizer));
    }
    *normalizer = std::move(field_normalizer);
    return Status::OK();
}

Status LanceArrowArrayNormalizer::normalize_for_doris(
        const std::shared_ptr<arrow::Array>& array, arrow::MemoryPool* memory_pool,
        std::shared_ptr<arrow::Array>* normalized) const {
    DORIS_CHECK(array != nullptr);
    DORIS_CHECK(memory_pool != nullptr);
    DORIS_CHECK(normalized != nullptr);

    if (!_needs_type_conversion) {
        return compact_array_if_needed(array, memory_pool, normalized);
    }

    std::shared_ptr<arrow::Array> storage_array;
    RETURN_IF_ERROR(_get_storage_array(array, &storage_array));
    if (_convert_bfloat16) {
        return convert_bfloat16_to_float32(storage_array, memory_pool, normalized);
    }
    if (_decimal128_type != nullptr) {
        return convert_decimal256_to_decimal128(_field_name, storage_array, _decimal128_type,
                                                memory_pool, normalized);
    }

    // Arrow cannot build a compact parent while its children still have extension types.
    RETURN_IF_ERROR(_normalize_child_arrays(&storage_array, memory_pool));
    return compact_array_if_needed(storage_array, memory_pool, normalized);
}

Status LanceArrowArrayNormalizer::_get_storage_array(
        const std::shared_ptr<arrow::Array>& array,
        std::shared_ptr<arrow::Array>* storage_array) const {
    // Lance can also supply the physical array directly for a registered extension.
    if (_unwrap_registered_extension && array->type_id() == arrow::Type::EXTENSION) {
        const auto extension_array = std::dynamic_pointer_cast<arrow::ExtensionArray>(array);
        if (extension_array == nullptr) {
            return Status::InvalidArgument("invalid Arrow extension array: {}",
                                           array->type()->ToString());
        }
        *storage_array = extension_array->storage();
    } else {
        *storage_array = array;
    }
    if ((*storage_array)->type_id() != _storage_type->id()) {
        return Status::InvalidArgument(
                "Lance field '{}' storage type {} does not match array type {}", _field_name,
                _storage_type->ToString(), (*storage_array)->type()->ToString());
    }
    return Status::OK();
}

Status LanceArrowArrayNormalizer::_normalize_child_arrays(
        std::shared_ptr<arrow::Array>* storage_array, arrow::MemoryPool* memory_pool) const {
    const auto& parent = **storage_array;
    const auto& child_data = parent.data()->child_data;
    if (_child_normalizers.size() != child_data.size()) {
        return Status::InvalidArgument(
                "Lance field '{}' has {} child fields but its Arrow array has {} children",
                _field_name, _child_normalizers.size(), child_data.size());
    }

    arrow::FieldVector normalized_fields;
    std::shared_ptr<arrow::ArrayData> normalized_array_data;
    for (size_t child_index = 0; child_index < _child_normalizers.size(); ++child_index) {
        const auto& child_normalizer = _child_normalizers[child_index];
        if (!child_normalizer._needs_type_conversion) {
            continue;
        }
        std::shared_ptr<arrow::Array> child_array;
        RETURN_IF_ERROR(child_normalizer._prepare_child_array(parent, child_index, memory_pool,
                                                              &child_array));
        std::shared_ptr<arrow::Array> normalized_child;
        RETURN_IF_ERROR(
                child_normalizer.normalize_for_doris(child_array, memory_pool, &normalized_child));
        if (normalized_child == child_array) {
            continue;
        }

        // Copy parent metadata lazily. Unchanged children still share their buffers.
        if (normalized_array_data == nullptr) {
            normalized_array_data = parent.data()->Copy();
            normalized_fields = parent.type()->fields();
        }
        normalized_array_data->child_data[child_index] = normalized_child->data();
        normalized_fields[child_index] =
                normalized_fields[child_index]->WithType(normalized_child->type());
    }
    if (normalized_array_data != nullptr) {
        RETURN_IF_ERROR(rebuild_nested_array_type(_field_name, normalized_fields,
                                                  normalized_array_data.get()));
        *storage_array = arrow::MakeArray(normalized_array_data);
    }
    return Status::OK();
}

Status LanceArrowArrayNormalizer::_prepare_child_array(const arrow::Array& parent,
                                                       size_t child_index,
                                                       arrow::MemoryPool* memory_pool,
                                                       std::shared_ptr<arrow::Array>* child) const {
    // A safe cast checks every non-null slot. A NULL fixed-size list row may hide an
    // unscaled 10^18 in decimal256(18, 2). Mask unreachable slots at each level before
    // narrowing so only visible values can fail the cast. Map keys must remain non-null
    // and are always checked.
    if (_needs_decimal_narrowing) {
        return mask_arrow_child_slots_not_visible(parent, static_cast<int>(child_index),
                                                  memory_pool, child);
    }
    *child = arrow::MakeArray(parent.data()->child_data[child_index]);
    return Status::OK();
}

#ifdef BE_TEST
// Expose Lance Arrow normalization for allocation-sensitive unit tests.
Status normalize_lance_arrow_array_for_test(const std::shared_ptr<arrow::Field>& field,
                                            const std::shared_ptr<arrow::Array>& array,
                                            std::shared_ptr<arrow::Array>* normalized,
                                            arrow::MemoryPool* memory_pool) {
    LanceArrowArrayNormalizer normalizer;
    RETURN_IF_ERROR(LanceArrowArrayNormalizer::create_from_field(field, &normalizer));
    return normalizer.normalize_for_doris(
            array, memory_pool != nullptr ? memory_pool : arrow::default_memory_pool(), normalized);
}
#endif

} // namespace doris::format::lance
