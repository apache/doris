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

#include <utility>

#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/value/variant/variant_batch_builder.h"
#include "exprs/function/cast/variant_v2/cast_variant_v2_internal.h"

namespace doris::CastWrapper::variant_v2_internal {
namespace {

const DataTypePtr& array_element_type(const IDataType& type) {
    const auto& array = assert_cast<const DataTypeArray&>(type);
    return assert_cast<const DataTypeNullable&>(*array.get_nested_type()).get_nested_type();
}

bool array_dimensions_match(VariantRef value, const IDataType& target) {
    if (value.is_null()) {
        // A null literal can adapt to a deeper target dimension.
        return true;
    }
    const auto primitive = target.get_primitive_type();
    if (primitive != TYPE_ARRAY) {
        return primitive == TYPE_VARIANT || value.basic_type() != VariantBasicType::ARRAY;
    }
    if (value.basic_type() != VariantBasicType::ARRAY) {
        return false;
    }
    const auto& element_type = array_element_type(target);
    const uint32_t count = value.num_elements();
    for (uint32_t element = 0; element < count; ++element) {
        if (!array_dimensions_match(value.array_at(element), *element_type)) {
            return false;
        }
    }
    return true;
}

Status cast_array_leaf(FunctionContext* context, std::span<const VariantRef> values,
                       const DataTypePtr& type, ColumnPtr* output) {
    switch (type->get_primitive_type()) {
    case TYPE_VARIANT: {
        if (dynamic_cast<const DataTypeVariantV2*>(type.get()) == nullptr) {
            return Status::InvalidArgument(
                    "Variant V2 ARRAY CAST does not support legacy Variant targets");
        }
        VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = values.size()});
        for (const auto value : values) {
            auto row = builder.begin_row();
            row.add_value(value);
            row.finish();
        }
        auto result = ColumnVariantV2::create();
        result->insert_encoded_batch(builder.finish_batch());
        *output = make_nullable(std::move(result));
        return Status::OK();
    }
    case TYPE_JSONB:
        return cast_variant_refs_to_jsonb(context, values, {}, output);
    case TYPE_STRING:
    case TYPE_CHAR:
    case TYPE_VARCHAR:
        return cast_variant_refs_to_string(context, values, {}, output);
    default:
        if (is_supported_scalar_target(type)) {
            return cast_variant_refs_to_scalar(context, values, type, {}, output);
        }
        *output = make_all_null_column(type, values.size());
        return Status::OK();
    }
}

Status cast_text_array(FunctionContext* context, std::span<const VariantRef> values,
                       const DataTypePtr& type, ColumnPtr* output) {
    return cast_variant_refs_to_scalar(context, values, type, {}, output);
}

auto read_refs(std::span<const VariantRef> values) {
    return [values](size_t row) { return values[row]; };
}

template <bool SqlRoot = false, typename ValueAt>
Status cast_array_rows(FunctionContext* context, ValueAt value_at, size_t rows,
                       const DataTypePtr& type, ForcedNulls forced_nulls,
                       VariantArrayScalarCast cast_leaf, VariantArrayScalarCast cast_text,
                       ColumnPtr* output) {
    const auto& element_type = array_element_type(*type);
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->reserve(rows);
    auto nulls = ColumnUInt8::create(rows, 0);
    DorisVector<VariantRef> elements;
    DorisVector<size_t> string_rows;
    DorisVector<VariantRef> strings;
    for (size_t row = 0; row < rows; ++row) {
        if constexpr (SqlRoot) {
            if (!forced_nulls.empty() && forced_nulls[row] != 0) {
                nulls->get_data()[row] = 1;
                offsets->get_data().push_back(elements.size());
                continue;
            }
        }
        const auto value = value_at(row);
        const auto basic = value.basic_type();
        if (basic == VariantBasicType::ARRAY) {
            if constexpr (SqlRoot) {
                if (!array_dimensions_match(value, *type)) {
                    nulls->get_data()[row] = 1;
                    offsets->get_data().push_back(elements.size());
                    continue;
                }
            }
            const auto count = value.num_elements();
            for (uint32_t element = 0; element < count; ++element) {
                elements.push_back(value.array_at(element));
            }
        } else {
            nulls->get_data()[row] = 1;
            if (cast_text != nullptr && (basic == VariantBasicType::SHORT_STRING ||
                                         (basic == VariantBasicType::PRIMITIVE &&
                                          value.primitive_id() == VariantPrimitiveId::STRING))) {
                string_rows.push_back(row);
                strings.push_back(value);
            }
        }
        offsets->get_data().push_back(elements.size());
    }

    ColumnPtr converted;
    if (element_type->get_primitive_type() == TYPE_ARRAY) {
        RETURN_IF_ERROR(cast_array_rows(context, read_refs(elements), elements.size(), element_type,
                                        {}, cast_leaf, nullptr, &converted));
    } else {
        RETURN_IF_ERROR(cast_leaf(context, elements, element_type, &converted));
    }
    auto array = ColumnArray::create(IColumn::mutate(std::move(converted)), std::move(offsets));
    auto direct = ColumnNullable::create(std::move(array), std::move(nulls));
    if (strings.empty()) {
        *output = std::move(direct);
        return Status::OK();
    }

    ColumnPtr parsed;
    RETURN_IF_ERROR(cast_text(context, strings, type, &parsed));
    auto merged = make_nullable(type)->create_column();
    merged->reserve(rows);
    size_t string_index = 0;
    for (size_t row = 0; row < rows; ++row) {
        if (string_index < string_rows.size() && string_rows[string_index] == row) {
            merged->insert_from(*parsed, string_index++);
        } else {
            merged->insert_from(*direct, row);
        }
    }
    DCHECK_EQ(string_index, string_rows.size());
    *output = std::move(merged);
    return Status::OK();
}

} // namespace

Status cast_variant_array_refs(FunctionContext* context, std::span<const VariantRef> values,
                               const DataTypePtr& type, VariantArrayScalarCast cast_scalar,
                               ColumnPtr* output) {
    return cast_array_rows(context, read_refs(values), values.size(), type, {}, cast_scalar,
                           cast_scalar, output);
}

Status cast_variant_to_array(FunctionContext* context, const ColumnVariantV2& source,
                             const DataTypePtr& target_type, size_t rows, ForcedNulls forced_nulls,
                             ColumnPtr* output) {
    if (source.size() != rows || target_type->get_primitive_type() != TYPE_ARRAY ||
        (!forced_nulls.empty() && forced_nulls.size() != rows)) {
        return Status::InternalError("Invalid Variant V2 input shape for ARRAY CAST");
    }
    if (source.is_typed()) {
        if (context == nullptr) {
            // vexplode_v2 requests only already-encoded arrays. A typed Variant has no array
            // representation to expose on that internal path.
            *output = make_all_null_column(target_type, rows);
            return Status::OK();
        }
        // The typed state already owns a concrete Doris column. Reuse the same non-strict CAST
        // executor as scalar targets so typed strings such as "[]" retain the V1 String->Array
        // behavior.
        return cast_typed_variant_to_scalar(context, source, target_type, rows, forced_nulls,
                                            output);
    }
    return cast_array_rows<true>(
            context, [&](size_t row) { return source.get_value_ref(row); }, rows, target_type,
            forced_nulls, cast_array_leaf, context == nullptr ? nullptr : cast_text_array, output);
}

} // namespace doris::CastWrapper::variant_v2_internal
