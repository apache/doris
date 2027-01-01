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

#include "core/data_type_serde/data_type_number_serde.h"

#include <arrow/builder.h>
#include <arrow/util/float16.h>
#include <gen_cpp/types.pb.h>

#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <type_traits>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/column/column_execute_util.h"
#include "core/column/column_nullable.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/data_type/storage_field_type.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/bson_value_view.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/parquet_decode_source.h"
#include "core/packed_int128.h"
#include "core/types.h"
#include "core/value/timestamptz_value.h"
#include "core/value/uuid_value.h"
#include "exprs/function/cast/cast_to_basic_number_common.h"
#include "exprs/function/cast/cast_to_boolean.h"
#include "exprs/function/cast/cast_to_string.h"
#include "util/jsonb_document.h"
#include "util/jsonb_document_cast.h"
#include "util/jsonb_writer.h"
#include "util/mysql_global.h"
#include "util/to_string.h"
#include "util/unaligned.h"

namespace doris {
namespace {

template <typename SourceType>
void fill_selected_values(const SourceType* source_values, size_t rows,
                          const std::vector<size_t>* selected_rows,
                          std::vector<SourceType>* selected_values) {
    DORIS_CHECK(source_values != nullptr);
    DORIS_CHECK(selected_values != nullptr);
    const auto output_rows = orc_serde_utils::orc_decode_row_count(rows, selected_rows);
    selected_values->resize(output_rows);
    for (size_t row = 0; row < output_rows; ++row) {
        (*selected_values)[row] =
                source_values[orc_serde_utils::orc_source_row_at(row, selected_rows)];
    }
}

template <typename OrcBatchType, typename SourceType>
Status decode_fixed_orc_values(const DataTypeSerDe& serde, IColumn& column,
                               const OrcDecodedColumnView& orc_view, DecodedValueKind value_kind) {
    const auto* orc_batch = dynamic_cast<const OrcBatchType*>(orc_view.batch);
    if (orc_batch == nullptr) {
        return Status::InternalError("Unexpected ORC scalar batch type {}",
                                     orc_view.batch->toString());
    }
    auto view = orc_serde_utils::make_orc_decoded_view(orc_view, value_kind);
    NullMap null_map;
    orc_serde_utils::fill_orc_decoded_null_map(*orc_view.batch, orc_view.rows,
                                               orc_view.selected_rows, &null_map);
    view.null_map = null_map.empty() ? nullptr : null_map.data();
    std::vector<SourceType> selected_values;
    if (orc_view.selected_rows == nullptr) {
        view.values = reinterpret_cast<const uint8_t*>(orc_batch->data.data());
    } else {
        fill_selected_values(orc_batch->data.data(), orc_view.rows, orc_view.selected_rows,
                             &selected_values);
        view.values = reinterpret_cast<const uint8_t*>(selected_values.data());
    }
    RETURN_IF_ERROR(orc_serde_utils::read_decoded_values(serde, column, &view));
    return Status::OK();
}

Status decode_float_orc_values(const DataTypeSerDe& serde, IColumn& column,
                               const OrcDecodedColumnView& orc_view) {
    const auto* orc_batch = dynamic_cast<const ::orc::DoubleVectorBatch*>(orc_view.batch);
    if (orc_batch == nullptr) {
        return Status::InternalError("Unexpected ORC float batch type {}",
                                     orc_view.batch->toString());
    }
    auto view = orc_serde_utils::make_orc_decoded_view(orc_view, DecodedValueKind::FLOAT);
    NullMap null_map;
    orc_serde_utils::fill_orc_decoded_null_map(*orc_view.batch, orc_view.rows,
                                               orc_view.selected_rows, &null_map);
    view.null_map = null_map.empty() ? nullptr : null_map.data();
    const auto output_rows =
            orc_serde_utils::orc_decode_row_count(orc_view.rows, orc_view.selected_rows);
    std::vector<float> float_values;
    float_values.resize(output_rows);
    for (size_t row = 0; row < output_rows; ++row) {
        float_values[row] = static_cast<float>(
                orc_batch->data[orc_serde_utils::orc_source_row_at(row, orc_view.selected_rows)]);
    }
    view.values = reinterpret_cast<const uint8_t*>(float_values.data());
    RETURN_IF_ERROR(orc_serde_utils::read_decoded_values(serde, column, &view));
    return Status::OK();
}

Status decode_boolean_orc_values(const DataTypeSerDe& serde, IColumn& column,
                                 const OrcDecodedColumnView& orc_view) {
    const auto* orc_batch = dynamic_cast<const ::orc::LongVectorBatch*>(orc_view.batch);
    if (orc_batch == nullptr) {
        return Status::InternalError("Unexpected ORC boolean batch type {}",
                                     orc_view.batch->toString());
    }
    auto view = orc_serde_utils::make_orc_decoded_view(orc_view, DecodedValueKind::BOOL);
    NullMap null_map;
    orc_serde_utils::fill_orc_decoded_null_map(*orc_view.batch, orc_view.rows,
                                               orc_view.selected_rows, &null_map);
    view.null_map = null_map.empty() ? nullptr : null_map.data();
    const auto output_rows =
            orc_serde_utils::orc_decode_row_count(orc_view.rows, orc_view.selected_rows);
    std::unique_ptr<bool[]> bool_values = std::make_unique<bool[]>(output_rows);
    for (size_t row = 0; row < output_rows; ++row) {
        bool_values[row] =
                orc_batch->data[orc_serde_utils::orc_source_row_at(row, orc_view.selected_rows)] !=
                0;
    }
    view.values = reinterpret_cast<const uint8_t*>(bool_values.get());
    RETURN_IF_ERROR(orc_serde_utils::read_decoded_values(serde, column, &view));
    return Status::OK();
}

float parquet_half_to_float(uint16_t half) {
    const uint32_t sign = (half & 0x8000U) << 16;
    const uint32_t exponent = (half & 0x7C00U) >> 10;
    const uint32_t mantissa = half & 0x03FFU;
    if (exponent == 0) {
        if (mantissa == 0) {
            return std::bit_cast<float>(sign);
        }
        const float value = std::ldexp(static_cast<float>(mantissa), -24);
        return sign == 0 ? value : -value;
    }
    if (exponent == 0x1FU) {
        return std::bit_cast<float>(sign | 0x7F800000U | (mantissa << 13));
    }
    return std::bit_cast<float>(sign | ((exponent + 112U) << 23) | (mantissa << 13));
}

template <typename NativeType>
const NativeType* decoded_values_as(const DecodedColumnView& view) {
    return reinterpret_cast<const NativeType*>(view.values);
}

template <typename DorisCppType, typename SourceType>
bool decoded_number_value_fits(SourceType value) {
    if constexpr (std::is_floating_point_v<DorisCppType>) {
        return true;
    } else if constexpr (std::is_same_v<DorisCppType, UInt8>) {
        return value == SourceType(0) || value == SourceType(1);
    } else if constexpr (std::is_signed_v<SourceType>) {
        const auto int128_value = static_cast<Int128>(value);
        return int128_value >= static_cast<Int128>(std::numeric_limits<DorisCppType>::lowest()) &&
               int128_value <= static_cast<Int128>(std::numeric_limits<DorisCppType>::max());
    } else {
        const auto uint128_value = static_cast<unsigned __int128>(value);
        if constexpr (std::is_signed_v<DorisCppType>) {
            return uint128_value <=
                   static_cast<unsigned __int128>(std::numeric_limits<DorisCppType>::max());
        } else {
            return uint128_value <=
                   static_cast<unsigned __int128>(std::numeric_limits<DorisCppType>::max());
        }
    }
}

template <typename DorisCppType, typename SourceType>
constexpr bool parquet_number_conversion_always_fits() {
    if constexpr (std::is_floating_point_v<DorisCppType>) {
        return true;
    } else if constexpr (!std::is_integral_v<DorisCppType> || !std::is_integral_v<SourceType> ||
                         std::is_same_v<DorisCppType, UInt8>) {
        return false;
    } else if constexpr (std::is_signed_v<DorisCppType> == std::is_signed_v<SourceType>) {
        return sizeof(DorisCppType) >= sizeof(SourceType);
    } else if constexpr (std::is_signed_v<DorisCppType>) {
        return sizeof(DorisCppType) > sizeof(SourceType);
    } else {
        return false;
    }
}

template <typename SourceType, typename LogicalType>
bool parquet_logical_integer_carrier_fits(SourceType value) {
    if constexpr (sizeof(LogicalType) < sizeof(SourceType)) {
        // Parquet INT(bitWidth) annotations constrain the physical INT32/INT64 carrier. Validate
        // before narrowing so malformed values cannot wrap into an apparently valid logical value.
        if constexpr (std::is_signed_v<SourceType>) {
            const auto widened = static_cast<Int128>(value);
            if constexpr (std::is_signed_v<LogicalType>) {
                return widened >= static_cast<Int128>(std::numeric_limits<LogicalType>::lowest()) &&
                       widened <= static_cast<Int128>(std::numeric_limits<LogicalType>::max());
            }
            return widened >= 0 &&
                   static_cast<unsigned __int128>(widened) <=
                           static_cast<unsigned __int128>(std::numeric_limits<LogicalType>::max());
        }
        const auto widened = static_cast<unsigned __int128>(value);
        return widened <= static_cast<unsigned __int128>(std::numeric_limits<LogicalType>::max());
    }
    return true;
}

template <PrimitiveType DorisType, typename SourceType>
Status read_number_decoded_values(IColumn& column, const DecodedColumnView& view) {
    if (view.values == nullptr && decoded_column_view_has_non_null_value(view)) {
        return Status::Corruption("Decoded value buffer is null for {}", column.get_name());
    }
    auto& data =
            assert_cast<typename PrimitiveTypeTraits<DorisType>::ColumnType&>(column).get_data();
    const auto old_size = data.size();
    const auto* values = decoded_values_as<SourceType>(view);
    for (int64_t row = 0; row < view.row_count; ++row) {
        using DorisCppType = typename PrimitiveTypeTraits<DorisType>::CppType;
        if (decoded_column_view_row_is_null(view, row)) {
            data.push_back(DorisCppType());
            continue;
        }
        if (!decoded_number_value_fits<DorisCppType>(values[row])) {
            if (decoded_column_view_can_null_on_conversion_failure(view)) {
                decoded_column_view_insert_null_on_conversion_failure(column, view, row);
                continue;
            }
            data.resize(old_size);
            return Status::DataQualityError("Decoded value is out of range for {} at row {}",
                                            column.get_name(), row);
        }
        data.push_back(static_cast<DorisCppType>(values[row]));
    }
    return Status::OK();
}

template <PrimitiveType DorisType, typename SourceType, typename LogicalType>
Status read_logical_integer_decoded_values_as(IColumn& column, const DecodedColumnView& view) {
    if (view.values == nullptr && decoded_column_view_has_non_null_value(view)) {
        return Status::Corruption("Decoded value buffer is null for {}", column.get_name());
    }
    auto& data =
            assert_cast<typename PrimitiveTypeTraits<DorisType>::ColumnType&>(column).get_data();
    const auto old_size = data.size();
    const auto* values = decoded_values_as<SourceType>(view);
    for (int64_t row = 0; row < view.row_count; ++row) {
        using DorisCppType = typename PrimitiveTypeTraits<DorisType>::CppType;
        if (decoded_column_view_row_is_null(view, row)) {
            data.push_back(DorisCppType());
            continue;
        }
        const auto physical_value = values[row];
        // Predicate decoding must match permissive materialization: annotated narrow integers use
        // their declared bit width unless strict metadata validation explicitly requests rejection.
        if (view.enable_strict_mode &&
            !parquet_logical_integer_carrier_fits<SourceType, LogicalType>(physical_value)) {
            if (decoded_column_view_can_null_on_conversion_failure(view)) {
                decoded_column_view_insert_null_on_conversion_failure(column, view, row);
                continue;
            }
            data.resize(old_size);
            return Status::DataQualityError(
                    "Decoded logical integer carrier is out of range for {} at row {}",
                    column.get_name(), row);
        }
        const auto logical_value = static_cast<LogicalType>(physical_value);
        if (!decoded_number_value_fits<DorisCppType>(logical_value)) {
            if (decoded_column_view_can_null_on_conversion_failure(view)) {
                decoded_column_view_insert_null_on_conversion_failure(column, view, row);
                continue;
            }
            data.resize(old_size);
            return Status::DataQualityError(
                    "Decoded logical integer value is out of range for {} at row {}",
                    column.get_name(), row);
        }
        data.push_back(static_cast<DorisCppType>(logical_value));
    }
    return Status::OK();
}

template <PrimitiveType DorisType, typename SourceType>
Status read_integer_decoded_values(IColumn& column, const DecodedColumnView& view) {
    if (view.logical_integer_bit_width <= 0) {
        return read_number_decoded_values<DorisType, SourceType>(column, view);
    }

    if (view.logical_integer_is_signed) {
        switch (view.logical_integer_bit_width) {
        case 8:
            return read_logical_integer_decoded_values_as<DorisType, SourceType, Int8>(column,
                                                                                       view);
        case 16:
            return read_logical_integer_decoded_values_as<DorisType, SourceType, Int16>(column,
                                                                                        view);
        case 32:
            return read_logical_integer_decoded_values_as<DorisType, SourceType, Int32>(column,
                                                                                        view);
        case 64:
            return read_logical_integer_decoded_values_as<DorisType, SourceType, Int64>(column,
                                                                                        view);
        default:
            return Status::NotSupported("Unsupported decoded logical integer bit width {} for {}",
                                        view.logical_integer_bit_width, column.get_name());
        }
    }

    switch (view.logical_integer_bit_width) {
    case 8:
        return read_logical_integer_decoded_values_as<DorisType, SourceType, UInt8>(column, view);
    case 16:
        return read_logical_integer_decoded_values_as<DorisType, SourceType, UInt16>(column, view);
    case 32:
        return read_logical_integer_decoded_values_as<DorisType, SourceType, UInt32>(column, view);
    case 64:
        return read_logical_integer_decoded_values_as<DorisType, SourceType, UInt64>(column, view);
    default:
        return Status::NotSupported("Unsupported decoded logical integer bit width {} for {}",
                                    view.logical_integer_bit_width, column.get_name());
    }
}

template <PrimitiveType DorisType, typename ArrowArrayType>
Status read_widened_arrow_integer_values(IColumn& column, const arrow::Array* arrow_array,
                                         int64_t start, int64_t end) {
    const auto* source = dynamic_cast<const ArrowArrayType*>(arrow_array);
    if (source == nullptr) {
        return Status::InvalidArgument("Expected a compatible Arrow numeric array for {}, got {}",
                                       column.get_name(), arrow_array->type()->name());
    }
    if (config::enable_arrow_input_validation) {
        check_arrow_fixed_width_buffer(*source, sizeof(typename ArrowArrayType::value_type));
    }

    auto& data =
            assert_cast<typename PrimitiveTypeTraits<DorisType>::ColumnType&>(column).get_data();
    for (int64_t row = start; row < end; ++row) {
        using DorisCppType = typename PrimitiveTypeTraits<DorisType>::CppType;
        data.push_back(source->IsNull(row) ? DorisCppType()
                                           : static_cast<DorisCppType>(source->Value(row)));
    }
    return Status::OK();
}

template <typename DorisCppType, typename SourceType>
Status append_parquet_number(PaddedPODArray<DorisCppType>& data, const uint8_t* values,
                             size_t num_values, const ParquetDecodeContext& context,
                             ParquetMaterializationState* state) {
    const size_t old_size = data.size();
    data.resize(old_size + num_values);
    if constexpr (std::is_same_v<DorisCppType, SourceType>) {
        // Identical fixed-width physical/logical types need no validation or conversion. Parquet
        // PLAIN values and Doris POD columns share the byte representation on supported targets,
        // so preserve one dense vector-at-a-time memcpy instead of converting value by value.
        memcpy(data.data() + old_size, values, num_values * sizeof(SourceType));
        return Status::OK();
    }
    if constexpr (parquet_number_conversion_always_fits<DorisCppType, SourceType>()) {
        // A widening conversion cannot fail, so keeping range checks in the row loop only blocks
        // auto-vectorization. Input can be unaligned at a Parquet page boundary; load explicitly.
        for (size_t row = 0; row < num_values; ++row) {
            data[old_size + row] = static_cast<DorisCppType>(
                    unaligned_load<SourceType>(values + row * sizeof(SourceType)));
        }
        return Status::OK();
    }
    for (size_t row = 0; row < num_values; ++row) {
        const auto value = unaligned_load<SourceType>(values + row * sizeof(SourceType));
        if (!decoded_number_value_fits<DorisCppType>(value)) {
            if (state != nullptr && state->can_insert_null_on_conversion_failure()) {
                data[old_size + row] = DorisCppType();
                DORIS_CHECK(state->mark_conversion_failure(old_size + row));
                continue;
            }
            data.resize(old_size);
            return Status::DataQualityError("Parquet value is out of range at row {}", row);
        }
        data[old_size + row] = static_cast<DorisCppType>(value);
    }
    return Status::OK();
}

template <typename DorisCppType, typename SourceType, typename LogicalType>
Status append_parquet_logical_integers(PaddedPODArray<DorisCppType>& data, const uint8_t* values,
                                       size_t num_values, ParquetMaterializationState* state) {
    const size_t old_size = data.size();
    data.resize(old_size + num_values);
    if constexpr (parquet_number_conversion_always_fits<DorisCppType, LogicalType>() &&
                  sizeof(LogicalType) >= sizeof(SourceType)) {
        for (size_t row = 0; row < num_values; ++row) {
            const auto physical_value =
                    unaligned_load<SourceType>(values + row * sizeof(SourceType));
            data[old_size + row] =
                    static_cast<DorisCppType>(static_cast<LogicalType>(physical_value));
        }
        return Status::OK();
    }
    for (size_t row = 0; row < num_values; ++row) {
        const auto physical_value = unaligned_load<SourceType>(values + row * sizeof(SourceType));
        // Permissive scans preserve the long-standing bit-width interpretation of annotated
        // carriers; strict scans still reject malformed physical values before narrowing.
        if ((state == nullptr || state->enable_strict_mode) &&
            !parquet_logical_integer_carrier_fits<SourceType, LogicalType>(physical_value)) {
            if (state != nullptr && state->can_insert_null_on_conversion_failure()) {
                data[old_size + row] = DorisCppType();
                DORIS_CHECK(state->mark_conversion_failure(old_size + row));
                continue;
            }
            data.resize(old_size);
            return Status::DataQualityError(
                    "Parquet logical integer carrier is out of range at row {}", row);
        }
        const auto logical_value = static_cast<LogicalType>(physical_value);
        if (!decoded_number_value_fits<DorisCppType>(logical_value)) {
            if (state != nullptr && state->can_insert_null_on_conversion_failure()) {
                data[old_size + row] = DorisCppType();
                DORIS_CHECK(state->mark_conversion_failure(old_size + row));
                continue;
            }
            data.resize(old_size);
            return Status::DataQualityError("Parquet logical integer is out of range at row {}",
                                            row);
        }
        data[old_size + row] = static_cast<DorisCppType>(logical_value);
    }
    return Status::OK();
}

template <typename DorisCppType, typename SourceType>
Status append_parquet_integers(PaddedPODArray<DorisCppType>& data, const uint8_t* values,
                               size_t num_values, const ParquetDecodeContext& context,
                               ParquetMaterializationState* state) {
    if (context.logical_integer_bit_width <= 0) {
        return append_parquet_number<DorisCppType, SourceType>(data, values, num_values, context,
                                                               state);
    }
    if (context.logical_integer_is_signed) {
        switch (context.logical_integer_bit_width) {
        case 8:
            return append_parquet_logical_integers<DorisCppType, SourceType, Int8>(
                    data, values, num_values, state);
        case 16:
            return append_parquet_logical_integers<DorisCppType, SourceType, Int16>(
                    data, values, num_values, state);
        case 32:
            return append_parquet_logical_integers<DorisCppType, SourceType, Int32>(
                    data, values, num_values, state);
        case 64:
            return append_parquet_logical_integers<DorisCppType, SourceType, Int64>(
                    data, values, num_values, state);
        default:
            return Status::NotSupported("Unsupported Parquet integer bit width {}",
                                        context.logical_integer_bit_width);
        }
    }
    switch (context.logical_integer_bit_width) {
    case 8:
        return append_parquet_logical_integers<DorisCppType, SourceType, UInt8>(data, values,
                                                                                num_values, state);
    case 16:
        return append_parquet_logical_integers<DorisCppType, SourceType, UInt16>(data, values,
                                                                                 num_values, state);
    case 32:
        return append_parquet_logical_integers<DorisCppType, SourceType, UInt32>(data, values,
                                                                                 num_values, state);
    case 64:
        return append_parquet_logical_integers<DorisCppType, SourceType, UInt64>(data, values,
                                                                                 num_values, state);
    default:
        return Status::NotSupported("Unsupported Parquet integer bit width {}",
                                    context.logical_integer_bit_width);
    }
}

template <PrimitiveType DorisType>
class NumberParquetConsumer final : public ParquetFixedValueConsumer {
public:
    using DorisCppType = typename PrimitiveTypeTraits<DorisType>::CppType;
    using ColumnType = typename PrimitiveTypeTraits<DorisType>::ColumnType;

    NumberParquetConsumer(IColumn& column, const ParquetDecodeContext& context,
                          ParquetMaterializationState* state = nullptr)
            : NumberParquetConsumer(assert_cast<ColumnType&>(column).get_data(), context, state) {}

    NumberParquetConsumer(PaddedPODArray<DorisCppType>& data, const ParquetDecodeContext& context,
                          ParquetMaterializationState* state = nullptr)
            : _data(data), _context(context), _state(state) {}

    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        return consume_impl(values, num_values, value_width);
    }

    Status consume_selected(const uint8_t* values, size_t value_width,
                            const std::vector<ParquetSelectionRange>& ranges) override {
        // Each selected PLAIN range is already contiguous in the encoded page. Append those spans
        // directly so sparse reads never build an intermediate selected-values array.
        for (const auto& range : ranges) {
            RETURN_IF_ERROR(
                    consume_impl(values + range.first * value_width, range.count, value_width));
        }
        return Status::OK();
    }

private:
    Status consume_impl(const uint8_t* values, size_t num_values, size_t value_width) {
        if (_context.logical_float16) {
            DORIS_CHECK(_context.physical_type == ParquetPhysicalType::FIXED_LEN_BYTE_ARRAY);
            DORIS_CHECK_EQ(value_width, sizeof(uint16_t));
            const size_t old_size = _data.size();
            _data.resize(old_size + num_values);
            for (size_t row = 0; row < num_values; ++row) {
                const float value = parquet_half_to_float(
                        unaligned_load<uint16_t>(values + row * sizeof(uint16_t)));
                if (!decoded_number_value_fits<DorisCppType>(value)) {
                    if (_state != nullptr && _state->can_insert_null_on_conversion_failure()) {
                        _data[old_size + row] = DorisCppType();
                        DORIS_CHECK(_state->mark_conversion_failure(old_size + row));
                        continue;
                    }
                    _data.resize(old_size);
                    return Status::DataQualityError(
                            "Parquet FLOAT16 value is out of range at row {}", row);
                }
                _data[old_size + row] = static_cast<DorisCppType>(value);
            }
            return Status::OK();
        }
        switch (_context.physical_type) {
        case ParquetPhysicalType::BOOLEAN:
            DORIS_CHECK_EQ(value_width, sizeof(uint8_t));
            return append_parquet_number<DorisCppType, uint8_t>(_data, values, num_values, _context,
                                                                _state);
        case ParquetPhysicalType::INT32:
            DORIS_CHECK_EQ(value_width, sizeof(int32_t));
            return append_parquet_integers<DorisCppType, int32_t>(_data, values, num_values,
                                                                  _context, _state);
        case ParquetPhysicalType::INT64:
            DORIS_CHECK_EQ(value_width, sizeof(int64_t));
            return append_parquet_integers<DorisCppType, int64_t>(_data, values, num_values,
                                                                  _context, _state);
        case ParquetPhysicalType::FLOAT:
            DORIS_CHECK_EQ(value_width, sizeof(float));
            return append_parquet_number<DorisCppType, float>(_data, values, num_values, _context,
                                                              _state);
        case ParquetPhysicalType::DOUBLE:
            DORIS_CHECK_EQ(value_width, sizeof(double));
            return append_parquet_number<DorisCppType, double>(_data, values, num_values, _context,
                                                               _state);
        default:
            return Status::NotSupported("Unsupported Parquet physical type {} for numeric SerDe",
                                        static_cast<int>(_context.physical_type));
        }
    }

    PaddedPODArray<DorisCppType>& _data;
    const ParquetDecodeContext& _context;
    ParquetMaterializationState* _state;
};

class RejectParquetBinaryConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef* values, size_t num_values) override {
        return Status::NotSupported("Binary Parquet values cannot be materialized as a number");
    }
};

template <PrimitiveType DorisType>
class NumberPredicateParquetConsumer final : public ParquetFixedValueConsumer {
public:
    using DorisCppType = typename PrimitiveTypeTraits<DorisType>::CppType;

    NumberPredicateParquetConsumer(const ParquetDecodeContext& context, bool enable_strict_mode,
                                   ParquetLogicalValueConsumer& consumer,
                                   PaddedPODArray<DorisCppType>& logical_values,
                                   IColumn::Filter& conversion_nulls)
            : _context(context),
              _enable_strict_mode(enable_strict_mode),
              _consumer(consumer),
              _logical_values(logical_values),
              _conversion_nulls(conversion_nulls) {}

    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        _logical_values.clear();
        _conversion_nulls.clear();
        if (can_forward_plain_values()) {
            // The decoder has already expanded bit-packed PLAIN booleans. All supported
            // matching carriers reach the predicate in the Doris value representation.
            DORIS_CHECK_EQ(value_width, sizeof(DorisCppType));
            return _consumer.consume(values, num_values, value_width, nullptr);
        }
        _conversion_nulls.resize_fill(num_values, 0);
        ParquetMaterializationState state;
        state.enable_strict_mode = _enable_strict_mode;
        state.conversion_failure_null_map = &_conversion_nulls;
        NumberParquetConsumer<DorisType> converter(_logical_values, _context, &state);
        RETURN_IF_ERROR(converter.consume(values, num_values, value_width));
        DORIS_CHECK_EQ(_logical_values.size(), num_values);
        return _consumer.consume(reinterpret_cast<const uint8_t*>(_logical_values.data()),
                                 num_values, sizeof(DorisCppType), _conversion_nulls.data());
    }

private:
    bool can_forward_plain_values() const {
        if (_context.encoding != ParquetValueEncoding::PLAIN) {
            return false;
        }
        if constexpr (DorisType == TYPE_INT || DorisType == TYPE_BIGINT) {
            constexpr auto physical_type =
                    DorisType == TYPE_INT ? ParquetPhysicalType::INT32 : ParquetPhysicalType::INT64;
            constexpr int32_t bit_width = sizeof(DorisCppType) * 8;
            return _context.physical_type == physical_type &&
                   (_context.logical_type == ParquetLogicalType::NONE ||
                    _context.logical_type == ParquetLogicalType::INTEGER) &&
                   (_context.logical_integer_bit_width <= 0 ||
                    (_context.logical_integer_is_signed &&
                     _context.logical_integer_bit_width == bit_width));
        } else if constexpr (DorisType == TYPE_BOOLEAN || DorisType == TYPE_FLOAT ||
                             DorisType == TYPE_DOUBLE) {
            constexpr auto physical_type = DorisType == TYPE_BOOLEAN ? ParquetPhysicalType::BOOLEAN
                                           : DorisType == TYPE_FLOAT ? ParquetPhysicalType::FLOAT
                                                                     : ParquetPhysicalType::DOUBLE;
            return _context.physical_type == physical_type &&
                   _context.logical_type == ParquetLogicalType::NONE && !_context.logical_float16;
        }
        return false;
    }

    const ParquetDecodeContext& _context;
    bool _enable_strict_mode;
    ParquetLogicalValueConsumer& _consumer;
    PaddedPODArray<DorisCppType>& _logical_values;
    IColumn::Filter& _conversion_nulls;
};

} // namespace
// Basic structure of the type map.
template <typename Key, typename Value, typename... Rest>
struct TypeMap {
    using KeyType = Key;
    using ValueType = Value;
    using Next = TypeMap<Rest...>;
};

// End marker of the type map.
template <>
struct TypeMap<void, void> {};

// Forward declaration of TypeMapLookup.
template <typename Key, typename Map>
struct TypeMapLookup;

// Type map lookup when the key matches.
template <typename Key, typename Value, typename... Rest>
struct TypeMapLookup<Key, TypeMap<Key, Value, Rest...>> {
    using ValueType = Value;
};

// Type map lookup by recursive search.
template <typename Key, typename K, typename V, typename... Rest>
struct TypeMapLookup<Key, TypeMap<K, V, Rest...>> {
    using ValueType = typename TypeMapLookup<Key, TypeMap<Rest...>>::ValueType;
};

using DORIS_NUMERIC_ARROW_BUILDER =
        TypeMap<UInt8, arrow::BooleanBuilder, Int8, arrow::Int8Builder, UInt16,
                arrow::UInt16Builder, Int16, arrow::Int16Builder, UInt32, arrow::UInt32Builder,
                Int32, arrow::Int32Builder, UInt64, arrow::UInt64Builder, Int64,
                arrow::Int64Builder, UInt128, arrow::FixedSizeBinaryBuilder, Int128,
                arrow::FixedSizeBinaryBuilder, IPv6, arrow::FixedSizeBinaryBuilder, Float32,
                arrow::FloatBuilder, Float64, arrow::DoubleBuilder, void,
                void // Add this line to represent the end of the TypeMap
                >;

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                                     arrow::ArrayBuilder* array_builder,
                                                     int64_t start, int64_t end,
                                                     const cctz::time_zone& ctz) const {
    auto& col_data = assert_cast<const ColumnType&>(column).get_data();
    using ARROW_BUILDER_TYPE = typename TypeMapLookup<
            std::conditional_t<
                    T == TYPE_DATEV2, uint32_t,
                    std::conditional_t<
                            T == TYPE_TIMESTAMPTZ || T == TYPE_DATETIMEV2, uint64_t,
                            std::conditional_t<T == TYPE_DATE || T == TYPE_DATETIME, int64_t,
                                               typename PrimitiveTypeTraits<T>::CppType>>>,
            DORIS_NUMERIC_ARROW_BUILDER>::ValueType;
    auto arrow_null_map = revert_null_map(null_map, start, end);
    auto* arrow_null_map_data = arrow_null_map.empty() ? nullptr : arrow_null_map.data();
    if constexpr (T == TYPE_BOOLEAN) {
        auto* null_builder = dynamic_cast<arrow::NullBuilder*>(array_builder);
        if (null_builder) {
            for (size_t i = start; i < end; ++i) {
                RETURN_IF_ERROR(
                        checkArrowStatus(null_builder->AppendNull(), column, *null_builder));
            }
        } else {
            auto& builder = assert_cast<ARROW_BUILDER_TYPE&>(*array_builder);
            RETURN_IF_ERROR(checkArrowStatus(
                    builder.AppendValues(reinterpret_cast<const uint8_t*>(col_data.data() + start),
                                         end - start,
                                         reinterpret_cast<const uint8_t*>(arrow_null_map_data)),
                    column, *array_builder));
        }

    } else if constexpr (T == TYPE_LARGEINT) {
        auto& string_builder = assert_cast<arrow::StringBuilder&>(*array_builder);
        for (size_t i = start; i < end; ++i) {
            if (null_map && (*null_map)[i]) {
                RETURN_IF_ERROR(
                        checkArrowStatus(string_builder.AppendNull(), column, *array_builder));
            } else {
                const auto& data_value = col_data[i];
                std::string value_str = fmt::format("{}", data_value);
                RETURN_IF_ERROR(checkArrowStatus(
                        string_builder.Append(value_str.data(),
                                              cast_set<int, size_t, false>(value_str.length())),
                        column, *array_builder));
            }
        }
    } else if constexpr (T == TYPE_IPV6 || T == TYPE_UUID) {
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        auto& builder = assert_cast<ARROW_BUILDER_TYPE&>(*array_builder);
        RETURN_IF_ERROR(checkArrowStatus(
                builder.AppendValues((int64_t*)col_data.data() + start, end - start,
                                     reinterpret_cast<const uint8_t*>(arrow_null_map_data)),
                column, *array_builder));
    } else if constexpr (T == TYPE_DATEV2) {
        auto& builder = assert_cast<ARROW_BUILDER_TYPE&>(*array_builder);
        RETURN_IF_ERROR(checkArrowStatus(
                builder.AppendValues((uint32_t*)col_data.data() + start, end - start,
                                     reinterpret_cast<const uint8_t*>(arrow_null_map_data)),
                column, *array_builder));
    } else if constexpr (T == TYPE_DATETIMEV2 || T == TYPE_TIMESTAMPTZ) {
        auto& builder = assert_cast<ARROW_BUILDER_TYPE&>(*array_builder);
        RETURN_IF_ERROR(checkArrowStatus(
                builder.AppendValues((uint64_t*)col_data.data() + start, end - start,
                                     reinterpret_cast<const uint8_t*>(arrow_null_map_data)),
                column, *array_builder));
    } else {
        auto& builder = assert_cast<ARROW_BUILDER_TYPE&>(*array_builder);
        RETURN_IF_ERROR(checkArrowStatus(
                builder.AppendValues(col_data.data() + start, end - start,
                                     reinterpret_cast<const uint8_t*>(arrow_null_map_data)),
                column, *array_builder));
    }
    return Status::OK();
}

template <>
Status DataTypeNumberSerDe<TYPE_TIMESTAMP_NS>::write_column_to_arrow(
        const IColumn& column, const NullMap* null_map, arrow::ArrayBuilder* array_builder,
        int64_t start, int64_t end, const cctz::time_zone& ctz) const {
    return Status::NotSupported("DataTypeNumberSerDe<TYPE_TIMESTAMP_NS>::write_column_to_arrow");
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::read_column_from_decoded_values(
        IColumn& column, const DecodedColumnView& view) const {
    if constexpr (T == TYPE_BOOLEAN) {
        if (view.value_kind == DecodedValueKind::BOOL) {
            return read_number_decoded_values<TYPE_BOOLEAN, bool>(column, view);
        }
    } else if constexpr (T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                         T == TYPE_BIGINT || T == TYPE_LARGEINT) {
        if (view.value_kind == DecodedValueKind::INT32) {
            return read_integer_decoded_values<T, int32_t>(column, view);
        }
        if (view.value_kind == DecodedValueKind::UINT32) {
            return read_integer_decoded_values<T, uint32_t>(column, view);
        }
        if (view.value_kind == DecodedValueKind::INT64) {
            return read_integer_decoded_values<T, int64_t>(column, view);
        }
        if (view.value_kind == DecodedValueKind::UINT64) {
            return read_integer_decoded_values<T, uint64_t>(column, view);
        }
    } else if constexpr (T == TYPE_FLOAT) {
        if (view.value_kind == DecodedValueKind::FLOAT) {
            return read_number_decoded_values<TYPE_FLOAT, float>(column, view);
        }
    } else if constexpr (T == TYPE_DOUBLE) {
        if (view.value_kind == DecodedValueKind::DOUBLE) {
            return read_number_decoded_values<TYPE_DOUBLE, double>(column, view);
        }
    }
    return decoded_column_view_handle_conversion_failure(
            column, view,
            Status::NotSupported("Unsupported decoded values for {} from source kind {}",
                                 get_name(), static_cast<int>(view.value_kind)));
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::read_parquet_dictionary(IColumn& column, ParquetDecodeSource& source,
                                                       const ParquetDecodeContext& context) const {
    if constexpr (!(T == TYPE_BOOLEAN || T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                    T == TYPE_BIGINT || T == TYPE_LARGEINT || T == TYPE_FLOAT ||
                    T == TYPE_DOUBLE)) {
        return DataTypeSerDe::read_parquet_dictionary(column, source, context);
    } else {
        NumberParquetConsumer<T> consumer(column, context);
        RejectParquetBinaryConsumer binary_consumer;
        return source.decode_dictionary(consumer, binary_consumer);
    }
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::read_column_from_parquet(IColumn& column,
                                                        ParquetDecodeSource& source,
                                                        const ParquetDecodeContext& context,
                                                        size_t num_values,
                                                        ParquetMaterializationState& state) const {
    if constexpr (!(T == TYPE_BOOLEAN || T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                    T == TYPE_BIGINT || T == TYPE_LARGEINT || T == TYPE_FLOAT ||
                    T == TYPE_DOUBLE)) {
        return DataTypeSerDe::read_column_from_parquet(column, source, context, num_values, state);
    } else {
        NumberParquetConsumer<T> consumer(column, context, &state);
        if (context.encoding != ParquetValueEncoding::DICTIONARY) {
            return source.decode_fixed_values(num_values, consumer);
        }

        if (state.dictionary_generation != source.dictionary_generation()) {
            state.typed_dictionary = column.clone_empty();
            auto* output_null_map = state.begin_dictionary_conversion(source.dictionary_size());
            NumberParquetConsumer<T> dictionary_consumer(*state.typed_dictionary, context, &state);
            RejectParquetBinaryConsumer binary_consumer;
            const Status dictionary_status =
                    source.decode_dictionary(dictionary_consumer, binary_consumer);
            state.end_dictionary_conversion(output_null_map);
            RETURN_IF_ERROR(dictionary_status);
            DORIS_CHECK_EQ(state.typed_dictionary->size(), source.dictionary_size());
            state.dictionary_generation = source.dictionary_generation();
        }
        return state.materialize_dictionary(column, source, num_values);
    }
}

template <PrimitiveType T>
bool DataTypeNumberSerDe<T>::supports_parquet_raw_predicate(
        const ParquetDecodeContext& context) const {
    if (context.encoding == ParquetValueEncoding::DICTIONARY) {
        return false;
    }
    if constexpr (T == TYPE_BOOLEAN) {
        return context.physical_type == ParquetPhysicalType::BOOLEAN;
    } else if constexpr (T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                         T == TYPE_BIGINT || T == TYPE_LARGEINT) {
        return context.physical_type == ParquetPhysicalType::INT32 ||
               context.physical_type == ParquetPhysicalType::INT64;
    } else if constexpr (T == TYPE_FLOAT || T == TYPE_DOUBLE) {
        return context.physical_type == ParquetPhysicalType::FLOAT ||
               context.physical_type == ParquetPhysicalType::DOUBLE || context.logical_float16;
    }
    return false;
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::read_parquet_raw_predicate(
        ParquetDecodeSource& source, const ParquetDecodeContext& context, size_t num_values,
        bool enable_strict_mode, ParquetLogicalValueConsumer& consumer) const {
    if constexpr (!(T == TYPE_BOOLEAN || T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                    T == TYPE_BIGINT || T == TYPE_LARGEINT || T == TYPE_FLOAT ||
                    T == TYPE_DOUBLE)) {
        return Status::NotSupported("Unsupported Parquet raw predicate conversion for {}",
                                    get_name());
    } else {
        if (!supports_parquet_raw_predicate(context)) {
            return Status::NotSupported("Unsupported Parquet raw predicate conversion for {}",
                                        get_name());
        }
        NumberPredicateParquetConsumer<T> predicate_consumer(context, enable_strict_mode, consumer,
                                                             _parquet_predicate_values,
                                                             _parquet_predicate_nulls);
        return source.decode_fixed_values(num_values, predicate_consumer);
    }
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                              const FormatOptions& options) const {
    auto& column_data = reinterpret_cast<ColumnType&>(column);
    StringRef str_ref {slice.data, slice.size};
    if constexpr (T == TYPE_IPV6 || T == TYPE_UUID) {
        // TODO: support for Uint128
        return Status::InvalidArgument("uint128 is not support");
    } else if constexpr (is_float_or_double(T) || T == TYPE_TIMEV2) {
        typename PrimitiveTypeTraits<T>::CppType val = 0;
        CastParameters params;
        if (!CastToFloat::from_string(str_ref, val, params)) {
            return Status::InvalidArgument("parse number fail, string: '{}'", slice.to_string());
        }
        column_data.insert_value(val);
    } else if constexpr (T == TYPE_BOOLEAN) {
        // Note: here we should handle the bool type
        typename PrimitiveTypeTraits<T>::CppType val = 0;
        CastParameters params;
        if (!CastToBool::from_string(str_ref, val, params)) {
            return Status::InvalidArgument("parse boolean fail, string: '{}'", slice.to_string());
        }
        column_data.insert_value(val);
    } else if constexpr (is_int_or_bool(T)) {
        typename PrimitiveTypeTraits<T>::CppType val = 0;
        CastParameters params;
        if (!CastToInt::from_string<false>(str_ref, val, params)) {
            return Status::InvalidArgument("parse number fail, string: '{}'", slice.to_string());
        }
        column_data.insert_value(val);
    } else {
        DCHECK(false);
    }
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                        int64_t end_idx, BufferWritable& bw,
                                                        FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                          BufferWritable& bw,
                                                          FormatOptions& options) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;
    auto data = assert_cast<const ColumnType&>(*ptr).get_element(row_num);
    if constexpr (T == TYPE_UUID) {
        const auto uuid = UUIDValue::to_string(data);
        bw.write(uuid.data(), uuid.size());
    } else if constexpr (T == TYPE_IPV6) {
        std::string hex = CastToString::from_uint128(data);
        bw.write(hex.data(), hex.size());
    } else if constexpr (T == TYPE_FLOAT || T == TYPE_DOUBLE) {
        auto str = CastToString::from_number(data);
        bw.write(str.data(), str.size());
    } else if constexpr (is_int_or_bool(T) ||
                         std::numeric_limits<typename PrimitiveTypeTraits<T>::CppType>::is_iec559) {
        bw.write_number(data);
    }
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::deserialize_column_from_json_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR();
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::read_column_from_arrow(IColumn& column,
                                                      const arrow::Array* arrow_array,
                                                      int64_t start, int64_t end,
                                                      const cctz::time_zone& ctz) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_array_range(*arrow_array, start, end);
    }
    auto row_count = end - start;
    auto& col_data = static_cast<ColumnType&>(column).get_data();

    // now uint8 for bool
    if constexpr (T == TYPE_BOOLEAN) {
        const auto* concrete_array = dynamic_cast<const arrow::BooleanArray*>(arrow_array);
        // An Int32Array sent to a BOOLEAN column must fail even when buffer validation is off.
        if (concrete_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow BooleanArray, got {}",
                                           arrow_array->type()->ToString());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_boolean_buffer(*concrete_array);
        }
        for (int64_t bool_i = start; bool_i != end; ++bool_i) {
            col_data.emplace_back(concrete_array->Value(bool_i));
        }
        return Status::OK();
    }

    if constexpr (T == TYPE_FLOAT) {
        if (arrow_array->type_id() == arrow::Type::HALF_FLOAT) {
            const auto* concrete_array = dynamic_cast<const arrow::HalfFloatArray*>(arrow_array);
            if (concrete_array == nullptr) {
                return Status::InvalidArgument("Expected Arrow HalfFloatArray, got {}",
                                               arrow_array->type()->name());
            }
            if (config::enable_arrow_input_validation) {
                check_arrow_fixed_width_buffer(*concrete_array,
                                               sizeof(arrow::HalfFloatArray::value_type));
            }
            for (int64_t i = start; i < end; ++i) {
                const auto value =
                        concrete_array->IsNull(i)
                                ? 0.0F
                                : arrow::util::Float16::FromBits(concrete_array->Value(i))
                                          .ToFloat();
                col_data.emplace_back(value);
            }
            return Status::OK();
        }
    }

    if constexpr (T == TYPE_SMALLINT) {
        if (arrow_array->type_id() == arrow::Type::UINT8) {
            return read_widened_arrow_integer_values<TYPE_SMALLINT, arrow::UInt8Array>(
                    column, arrow_array, start, end);
        }
    } else if constexpr (T == TYPE_INT) {
        if (arrow_array->type_id() == arrow::Type::UINT16) {
            return read_widened_arrow_integer_values<TYPE_INT, arrow::UInt16Array>(
                    column, arrow_array, start, end);
        }
    } else if constexpr (T == TYPE_BIGINT) {
        if (arrow_array->type_id() == arrow::Type::UINT32) {
            return read_widened_arrow_integer_values<TYPE_BIGINT, arrow::UInt32Array>(
                    column, arrow_array, start, end);
        }
    } else if constexpr (T == TYPE_LARGEINT) {
        if (arrow_array->type_id() == arrow::Type::UINT64) {
            return read_widened_arrow_integer_values<TYPE_LARGEINT, arrow::UInt64Array>(
                    column, arrow_array, start, end);
        }
    }

    // only for largeint(int128) type
    if (arrow_array->type_id() == arrow::Type::STRING) {
        const auto* concrete_array = dynamic_cast<const arrow::StringArray*>(arrow_array);
        if (config::enable_arrow_input_validation) {
            check_arrow_binary_offsets_buffer(*concrete_array);
        }
        std::shared_ptr<arrow::Buffer> buffer = concrete_array->value_data();
        const size_t buffer_size = buffer ? static_cast<size_t>(buffer->size()) : 0;
        CastParameters params;

        const auto* offsets_data = concrete_array->value_offsets()->data();
        const size_t offset_size = sizeof(int32_t);
        for (size_t offset_i = start; offset_i < end; ++offset_i) {
            if (!concrete_array->IsNull(offset_i)) {
                auto start_offset = unaligned_load<int32_t>(offsets_data + offset_i * offset_size);
                auto end_offset =
                        unaligned_load<int32_t>(offsets_data + (offset_i + 1) * offset_size);

                const auto raw_data_len = end_offset - start_offset;
                if (config::enable_arrow_input_validation) {
                    check_arrow_value_range(*concrete_array, start_offset, raw_data_len,
                                            buffer_size);
                }
                if (raw_data_len == 0) {
                    col_data.emplace_back(
                            typename PrimitiveTypeTraits<T>::CppType()); // Int128() is NULL
                } else {
                    const auto* raw_data =
                            reinterpret_cast<const char*>(buffer->data() + start_offset);
                    if constexpr (T == TYPE_DATETIMEV2 || T == TYPE_TIMESTAMPTZ) {
                        StringRef str_ref(raw_data, raw_data_len);
                        UInt64 val = 0;
                        if (!CastToInt::from_string<false>(str_ref, val, params)) {
                            return Status::Error(ErrorCode::INVALID_ARGUMENT,
                                                 "parse number fail, string: '{}'",
                                                 std::string(str_ref.data, str_ref.size).c_str());
                        }
                        col_data.emplace_back(
                                binary_cast<UInt64, typename PrimitiveTypeTraits<T>::CppType>(val));
                    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
                        StringRef str_ref(raw_data, raw_data_len);
                        Int64 val = 0;
                        if (!CastToInt::from_string<false>(str_ref, val, params)) {
                            return Status::Error(ErrorCode::INVALID_ARGUMENT,
                                                 "parse number fail, string: '{}'",
                                                 std::string(str_ref.data, str_ref.size).c_str());
                        }
                        col_data.emplace_back(
                                binary_cast<Int64, typename PrimitiveTypeTraits<T>::CppType>(val));
                    } else if constexpr (T == TYPE_DATEV2) {
                        StringRef str_ref(raw_data, raw_data_len);
                        UInt32 val = 0;
                        if (!CastToInt::from_string<false>(str_ref, val, params)) {
                            return Status::Error(ErrorCode::INVALID_ARGUMENT,
                                                 "parse number fail, string: '{}'",
                                                 std::string(str_ref.data, str_ref.size).c_str());
                        }
                        col_data.emplace_back(
                                binary_cast<UInt32, typename PrimitiveTypeTraits<T>::CppType>(val));
                    } else {
                        Int128 val = 0;
                        StringRef str_ref(raw_data, raw_data_len);
                        if (!CastToInt::from_string<false>(str_ref, val, params)) {
                            return Status::Error(ErrorCode::INVALID_ARGUMENT,
                                                 "parse number fail, string: '{}'",
                                                 std::string(str_ref.data, str_ref.size).c_str());
                        }
                        col_data.emplace_back(val);
                    }
                }
            } else {
                col_data.emplace_back(
                        typename PrimitiveTypeTraits<T>::CppType()); // Int128() is NULL
            }
        }
        return Status::OK();
    }

    /// buffers[0] is a null bitmap and buffers[1] are actual values
    if (config::enable_arrow_input_validation) {
        check_arrow_fixed_width_buffer(*arrow_array,
                                       sizeof(typename PrimitiveTypeTraits<T>::CppType));
    }
    std::shared_ptr<arrow::Buffer> buffer = arrow_array->data()->buffers[1];

    // Handle empty array case: buffer can be null when row_count is 0.
    // Passing nullptr to memcpy (via col_data.insert) is undefined behavior even if size is 0.
    if (row_count == 0 || buffer == nullptr) {
        return Status::OK();
    }

    const auto* raw_data =
            reinterpret_cast<const typename PrimitiveTypeTraits<T>::CppType*>(buffer->data()) +
            start;
    col_data.insert(raw_data, raw_data + row_count);
    return Status::OK();
}
template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::deserialize_column_from_fixed_json(
        IColumn& column, Slice& slice, uint64_t rows, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    if (rows < 1) [[unlikely]] {
        return Status::OK();
    }
    Status st = deserialize_one_cell_from_json(column, slice, options);
    if (!st.ok()) {
        return st;
    }

    DataTypeNumberSerDe::insert_column_last_value_multiple_times(column, rows - 1);
    *num_deserialized = rows;
    return Status::OK();
}

template <PrimitiveType T>
constexpr bool can_write_to_jsonb_from_number() {
    return T == TYPE_BOOLEAN || T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
           T == TYPE_BIGINT || T == TYPE_LARGEINT || T == TYPE_FLOAT || T == TYPE_DOUBLE ||
           T == TYPE_DATEV2 || T == TYPE_DATETIMEV2 || T == TYPE_TIMESTAMP_NS ||
           T == TYPE_TIMESTAMPTZ || T == TYPE_IPV4 || T == TYPE_IPV6 || T == TYPE_TIMEV2 ||
           T == TYPE_UUID;
}

template <PrimitiveType T>
bool write_to_jsonb_from_number(auto& data, JsonbWriter& writer, int scale) {
    auto jsonb_writer_string = [](JsonbWriter& writer, const std::string& str) -> bool {
        if (!writer.writeStartString()) {
            return false;
        }
        if (!writer.writeString(str)) {
            return false;
        }
        if (!writer.writeEndString()) {
            return false;
        }
        return true;
    };

    if constexpr (T == TYPE_BOOLEAN) {
        return writer.writeBool(data);
    } else if constexpr (T == TYPE_TINYINT) {
        return writer.writeInt8(data);
    } else if constexpr (T == TYPE_SMALLINT) {
        return writer.writeInt16(data);
    } else if constexpr (T == TYPE_INT) {
        return writer.writeInt32(data);
    } else if constexpr (T == TYPE_BIGINT) {
        return writer.writeInt64(data);
    } else if constexpr (T == TYPE_LARGEINT) {
        return writer.writeInt128(data);
    } else if constexpr (T == TYPE_FLOAT) {
        return writer.writeFloat(data);
    } else if constexpr (T == TYPE_DOUBLE) {
        return writer.writeDouble(data);
    } else if constexpr (T == TYPE_DATEV2) {
        return jsonb_writer_string(writer, CastToString::from_datev2(data));
    } else if constexpr (T == TYPE_DATETIMEV2) {
        return jsonb_writer_string(writer, CastToString::from_datetimev2(data, scale));
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        return jsonb_writer_string(writer, CastToString::from_timestamp_ns(data));
    } else if constexpr (T == TYPE_TIMESTAMPTZ) {
        return jsonb_writer_string(writer, CastToString::from_timestamptz(data, scale));
    } else if constexpr (T == TYPE_IPV4) {
        return jsonb_writer_string(writer, CastToString::from_ip(data));
    } else if constexpr (T == TYPE_IPV6) {
        return jsonb_writer_string(writer, CastToString::from_ip(data));
    } else if constexpr (T == TYPE_UUID) {
        return jsonb_writer_string(writer, CastToString::from_uuid(data));
    } else if constexpr (T == TYPE_TIMEV2) {
        return jsonb_writer_string(writer, CastToString::from_time(data, scale));
    } else {
        return false;
    }
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::serialize_column_to_jsonb(const IColumn& from_column,
                                                         int64_t row_num, JsonbWriter& writer,
                                                         const FormatOptions& options) const {
    if constexpr (!can_write_to_jsonb_from_number<T>()) {
        return Status::NotSupported("{} does not support serialize_column_to_jsonb", get_name());
    }
    const auto& data = assert_cast<const ColumnType&>(from_column).get_element(row_num);
    if (!write_to_jsonb_from_number<T>(data, writer, get_scale())) {
        return Status::InvalidArgument("DataTypeNumberSerDe<T>::serialize_column_to_jsonb failed");
    }

    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::serialize_column_to_jsonb_vector(
        const IColumn& from_column, ColumnString& to_column, const FormatOptions& options,
        const NullMap::value_type* source_null_map) const {
    if constexpr (!can_write_to_jsonb_from_number<T>()) {
        return Status::NotSupported("{} does not support serialize_column_to_jsonb", get_name());
    }
    const auto size = from_column.size();
    JsonbWriter writer;
    const auto& data = assert_cast<const ColumnType&>(from_column).get_data();
    const auto scale = get_scale();
    for (int i = 0; i < size; i++) {
        if (source_null_map && source_null_map[i]) {
            to_column.insert_default();
            continue;
        }
        writer.reset();
        if (!write_to_jsonb_from_number<T>(data[i], writer, scale)) {
            return Status::InvalidArgument(
                    "DataTypeNumberSerDe<T>::serialize_column_to_jsonb failed for row {}", i);
        }
        to_column.insert_data(writer.getOutput()->getBuffer(), writer.getOutput()->getSize());
    }
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::deserialize_column_from_jsonb(IColumn& column,
                                                             const JsonbValue* jsonb_value,
                                                             CastParameters& castParms) const {
    if constexpr (!can_write_to_jsonb_from_number<T>()) {
        return Status::NotSupported("{} does not support serialize_column_to_jsonb", get_name());
    } else {
        typename PrimitiveTypeTraits<T>::CppType to;
        auto cast_to_basic_number = [&]() {
            if constexpr (T == TYPE_BOOLEAN) {
                return JsonbCast::cast_from_json_to_boolean(jsonb_value, to, castParms);
            } else if constexpr (is_int(T)) {
                return JsonbCast::cast_from_json_to_int(jsonb_value, to, castParms);
            } else if constexpr (is_float_or_double(T)) {
                return JsonbCast::cast_from_json_to_float(jsonb_value, to, castParms);
            } else if constexpr (T == TYPE_UUID) {
                return jsonb_value->isString() &&
                       UUIDValue::from_string(to, jsonb_value->unpack<JsonbStringVal>()->getBlob(),
                                              jsonb_value->unpack<JsonbStringVal>()->getBlobLen());
            } else {
                return false;
            }
        };
        if (!cast_to_basic_number()) {
            return JsonbCast::report_error(jsonb_value, T);
        }
        auto& data = assert_cast<ColumnType&>(column).get_data();
        data.push_back(to);
        return Status::OK();
    }
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::deserialize_column_from_jsonb_vector(
        ColumnNullable& column_to, const ColumnString& col_from_json, CastParameters& castParms,
        const NullMap::value_type* source_null_map) const {
    if constexpr (!can_write_to_jsonb_from_number<T>()) {
        return Status::NotSupported("{} does not support serialize_column_to_jsonb", get_name());
    } else {
        const size_t size = col_from_json.size();
        const bool is_strict = castParms.is_strict;

        auto& null_map = column_to.get_null_map_data();
        auto& data = assert_cast<ColumnType&>(column_to.get_nested_column()).get_data();

        null_map.resize_fill(size, false);
        data.resize(size);

        for (size_t i = 0; i < size; ++i) {
            if (source_null_map && source_null_map[i]) {
                null_map[i] = true;
                data[i] = {};
                continue;
            }
            const auto& val = col_from_json.get_data_at(i);
            auto* jsonb_value = handle_jsonb_value(val);
            if (!jsonb_value) {
                null_map[i] = true;
                data[i] = {};
                continue;
            }

            typename PrimitiveTypeTraits<T>::CppType to;
            auto cast_to_basic_number = [&]() {
                if constexpr (T == TYPE_BOOLEAN) {
                    return JsonbCast::cast_from_json_to_boolean(jsonb_value, to, castParms);
                } else if constexpr (is_int(T)) {
                    return JsonbCast::cast_from_json_to_int(jsonb_value, to, castParms);
                } else if constexpr (is_float_or_double(T)) {
                    return JsonbCast::cast_from_json_to_float(jsonb_value, to, castParms);
                } else if constexpr (T == TYPE_UUID) {
                    return jsonb_value->isString() &&
                           UUIDValue::from_string(
                                   to, jsonb_value->unpack<JsonbStringVal>()->getBlob(),
                                   jsonb_value->unpack<JsonbStringVal>()->getBlobLen());
                } else {
                    return false;
                }
            };
            if (!cast_to_basic_number()) {
                if (is_strict) {
                    return JsonbCast::report_error(jsonb_value, T);
                } else {
                    null_map[i] = true;
                    data[i] = {};
                    continue;
                }
            }
            data[i] = to;
        }
        return Status::OK();
    }
}

template <PrimitiveType T>
void DataTypeNumberSerDe<T>::insert_column_last_value_multiple_times(IColumn& column,
                                                                     uint64_t times) const {
    if (times < 1) [[unlikely]] {
        return;
    }
    auto& col = static_cast<ColumnType&>(column);
    auto sz = col.size();
    typename PrimitiveTypeTraits<T>::CppType val = col.get_element(sz - 1);
    col.insert_many_vals(val, times);
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::write_column_to_mysql_binary(const IColumn& column,
                                                            MysqlRowBinaryBuffer& result,
                                                            int64_t row_idx, bool col_const,
                                                            const FormatOptions& options) const {
    int buf_ret = 0;
    auto& data = assert_cast<const ColumnType&>(column).get_data();
    const auto col_index = index_check_const(row_idx, col_const);
    if constexpr (T == TYPE_TINYINT) {
        buf_ret = result.push_tinyint(data[col_index]);
    } else if constexpr (T == TYPE_BOOLEAN) {
        buf_ret = result.push_tinyint(data[col_index]);
    } else if constexpr (T == TYPE_SMALLINT) {
        buf_ret = result.push_smallint(data[col_index]);
    } else if constexpr (T == TYPE_INT || T == TYPE_IPV4) {
        buf_ret = result.push_int(data[col_index]);
    } else if constexpr (T == TYPE_DATEV2) {
        buf_ret = result.push_int(data[col_index].to_date_int_val());
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        buf_ret = result.push_bigint(binary_cast<VecDateTimeValue, Int64>(data[col_index]));
    } else if constexpr (T == TYPE_DATETIMEV2 || T == TYPE_TIMESTAMPTZ) {
        buf_ret = result.push_bigint(data[col_index].to_date_int_val());
    } else if constexpr (T == TYPE_BIGINT) {
        buf_ret = result.push_bigint(data[col_index]);
    } else if constexpr (T == TYPE_LARGEINT) {
        buf_ret = result.push_largeint(data[col_index]);
    } else if constexpr (T == TYPE_FLOAT) {
        buf_ret = result.push_float(data[col_index]);
    } else if constexpr (T == TYPE_DOUBLE) {
        buf_ret = result.push_double(data[col_index]);
    } else if constexpr (T == TYPE_TIMEV2) {
        if (std::isnan(data[col_index])) {
            // Handle NaN for double, we should push null value
            buf_ret = result.push_null();
        } else {
            buf_ret = result.push_double(data[col_index]);
        }
    }
    if (UNLIKELY(buf_ret != 0)) {
        return Status::InternalError("pack mysql buffer failed.");
    } else {
        return Status::OK();
    }
}

#define WRITE_INTEGRAL_COLUMN_TO_ORC(ORC_TYPE)                    \
    ORC_TYPE* cur_batch = dynamic_cast<ORC_TYPE*>(orc_col_batch); \
    for (size_t row_id = start; row_id < end; row_id++) {         \
        if (cur_batch->notNull[row_id] == 1) {                    \
            cur_batch->data[row_id] = col_data[row_id];           \
        }                                                         \
    }                                                             \
    cur_batch->numElements = end - start;

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::write_column_to_orc(const std::string& timezone,
                                                   const IColumn& column, const NullMap* null_map,
                                                   orc::ColumnVectorBatch* orc_col_batch,
                                                   int64_t start, int64_t end, Arena& arena,
                                                   const FormatOptions& options) const {
    auto& col_data = assert_cast<const ColumnType&>(column).get_data();

    if constexpr (T == TYPE_LARGEINT) { // largeint
        auto* cur_batch = dynamic_cast<orc::StringVectorBatch*>(orc_col_batch);
        // First pass: calculate total memory needed and collect serialized values
        size_t total_size = 0;
        for (size_t row_id = start; row_id < end; row_id++) {
            if (cur_batch->notNull[row_id] == 1) {
                std::string value_str = fmt::format("{}", col_data[row_id]);
                size_t len = value_str.size();
                total_size += len;
            }
        }
        // Allocate continues memory based on calculated size
        char* ptr = arena.alloc(total_size);
        if (!ptr) {
            return Status::InternalError(
                    "malloc memory {} error when write variant column data to orc file.",
                    total_size);
        }
        // Second pass: fill the data and update the batch
        size_t offset = 0;
        for (size_t row_id = start; row_id < end; row_id++) {
            if (cur_batch->notNull[row_id] == 1) {
                std::string value_str = fmt::format("{}", col_data[row_id]);
                size_t len = value_str.size();
                if (offset + len > total_size) {
                    return Status::InternalError(
                            "Buffer overflow when writing column data to ORC file. offset {} with "
                            "len {} exceed total_size {} . ",
                            offset, len, total_size);
                }
                // do not use strcpy here, because this buffer is not null-terminated
                memcpy(ptr + offset, value_str.c_str(), len);
                cur_batch->data[row_id] = ptr + offset;
                cur_batch->length[row_id] = len;
                offset += len;
            }
        }

        cur_batch->numElements = end - start;
    } else if constexpr (T == TYPE_BOOLEAN || T == TYPE_TINYINT) { // tinyint/boolean
        WRITE_INTEGRAL_COLUMN_TO_ORC(orc::ByteVectorBatch)
    } else if constexpr (T == TYPE_SMALLINT) { // smallint
        WRITE_INTEGRAL_COLUMN_TO_ORC(orc::ShortVectorBatch)
    } else if constexpr (T == TYPE_INT) { // int
        WRITE_INTEGRAL_COLUMN_TO_ORC(orc::IntVectorBatch)
    } else if constexpr (T == TYPE_BIGINT || T == TYPE_DATE || T == TYPE_DATETIME) { // bigint
        WRITE_INTEGRAL_COLUMN_TO_ORC(orc::LongVectorBatch)
    } else if constexpr (T == TYPE_FLOAT) { // float
        WRITE_INTEGRAL_COLUMN_TO_ORC(orc::FloatVectorBatch)
    } else if constexpr (T == TYPE_DOUBLE || T == TYPE_TIMEV2) { // double
        WRITE_INTEGRAL_COLUMN_TO_ORC(orc::DoubleVectorBatch)
    } else if constexpr (T == TYPE_IPV4) { // ipv4
        WRITE_INTEGRAL_COLUMN_TO_ORC(orc::IntVectorBatch)
    }
    return Status::OK();
}

template <PrimitiveType T>
void DataTypeNumberSerDe<T>::read_one_cell_from_jsonb(IColumn& column,
                                                      const JsonbValue* arg) const {
    auto& col = reinterpret_cast<ColumnType&>(column);
    auto read_int = [&]() {
        if (!arg->isInt()) {
            throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                                   "read_one_cell_from_jsonb with type '{}'", arg->typeName());
        }
        return arg->int_val();
    };
    if constexpr (T == TYPE_TINYINT || T == TYPE_BOOLEAN) {
        col.insert_value(static_cast<typename PrimitiveTypeTraits<T>::CppType>(read_int()));
    } else if constexpr (T == TYPE_SMALLINT) {
        col.insert_value(static_cast<int16_t>(read_int()));
    } else if constexpr (T == TYPE_INT) {
        col.insert_value(static_cast<int32_t>(read_int()));
    } else if constexpr (T == TYPE_IPV4) {
        col.insert_value(arg->unpack<JsonbInt32Val>()->val());
    } else if constexpr (T == TYPE_DATEV2) {
        col.insert_value(
                binary_cast<UInt32, DateV2Value<DateV2ValueType>>(static_cast<UInt32>(read_int())));
    } else if constexpr (T == TYPE_DATETIMEV2) {
        col.insert_value(binary_cast<UInt64, DateV2Value<DateTimeV2ValueType>>(
                static_cast<UInt64>(read_int())));
    } else if constexpr (T == TYPE_TIMESTAMPTZ) {
        col.insert_value(binary_cast<UInt64, TimestampTzValue>(static_cast<UInt64>(read_int())));
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        col.insert_value(binary_cast<Int64, VecDateTimeValue>(static_cast<Int64>(read_int())));
    } else if constexpr (T == TYPE_BIGINT) {
        col.insert_value(static_cast<int64_t>(read_int()));
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        col.insert_value(TimeStampNsValue(static_cast<int64_t>(read_int())));
    } else if constexpr (T == TYPE_LARGEINT) {
        col.insert_value(static_cast<__int128_t>(read_int()));
    } else if constexpr (T == TYPE_FLOAT) {
        col.insert_value(arg->unpack<JsonbFloatVal>()->val());
    } else if constexpr (T == TYPE_DOUBLE || T == TYPE_TIMEV2) {
        col.insert_value(arg->unpack<JsonbDoubleVal>()->val());
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "read_one_cell_from_jsonb with type '{}'", arg->typeName());
    }
}
template <PrimitiveType T>
void DataTypeNumberSerDe<T>::write_one_cell_to_jsonb(const IColumn& column,
                                                     JsonbWriterT<JsonbOutStream>& result,
                                                     Arena& mem_pool, int32_t col_id,
                                                     int64_t row_num,
                                                     const FormatOptions& options) const {
    result.writeKey(cast_set<JsonbKeyValue::keyid_type>(col_id));
    StringRef data_ref = column.get_data_at(row_num);
    // TODO: Casting unsigned integers to signed integers may result in loss of data precision.
    // However, as Doris currently does not support unsigned integers, only the boolean type uses
    // uint8_t for representation, making the cast acceptable. In the future, we should add support for
    // both unsigned integers in Doris types and the JSONB types.
    if constexpr (T == TYPE_TINYINT || T == TYPE_BOOLEAN) {
        int8_t val = *reinterpret_cast<const int8_t*>(data_ref.data);
        result.writeInt8(val);
    } else if constexpr (T == TYPE_SMALLINT) {
        int16_t val = *reinterpret_cast<const int16_t*>(data_ref.data);
        if (options.enable_row_store_compact_jsonb) {
            result.writeInt(val);
        } else {
            result.writeInt16(val);
        }
    } else if constexpr (T == TYPE_INT || T == TYPE_DATEV2) {
        int32_t val = *reinterpret_cast<const int32_t*>(data_ref.data);
        if (options.enable_row_store_compact_jsonb) {
            result.writeInt(val);
        } else {
            result.writeInt32(val);
        }
    } else if constexpr (T == TYPE_IPV4) {
        int32_t val = *reinterpret_cast<const int32_t*>(data_ref.data);
        result.writeInt32(val);
    } else if constexpr (T == TYPE_BIGINT || T == TYPE_DATE || T == TYPE_DATETIME ||
                         T == TYPE_DATETIMEV2 || T == TYPE_TIMESTAMP_NS || T == TYPE_TIMESTAMPTZ) {
        int64_t val = *reinterpret_cast<const int64_t*>(data_ref.data);
        if (options.enable_row_store_compact_jsonb) {
            result.writeInt(val);
        } else {
            result.writeInt64(val);
        }
    } else if constexpr (T == TYPE_LARGEINT) {
        // data_ref.data may not be 16-byte aligned; dereferencing __int128*
        // directly is UB and may SIGBUS on alignment-strict platforms.
        __int128_t val = unaligned_load<__int128_t>(data_ref.data);
        if (options.enable_row_store_compact_jsonb && val >= std::numeric_limits<int64_t>::min() &&
            val <= std::numeric_limits<int64_t>::max()) {
            result.writeInt(static_cast<int64_t>(val));
        } else {
            result.writeInt128(val);
        }
    } else if constexpr (T == TYPE_FLOAT) {
        float val = *reinterpret_cast<const float*>(data_ref.data);
        result.writeFloat(val);
    } else if constexpr (T == TYPE_DOUBLE || T == TYPE_TIMEV2) {
        double val = *reinterpret_cast<const double*>(data_ref.data);
        result.writeDouble(val);
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "write_one_cell_to_jsonb with type " + column.get_name());
    }
}

template <PrimitiveType PT, bool is_strict_mode>
bool try_parse_impl(typename PrimitiveTypeTraits<PT>::CppType& x, const StringRef& str_ref,
                    CastParameters& params) {
    if constexpr (is_float_or_double(PT)) {
        return CastToFloat::from_string(str_ref, x, params);
    } else if constexpr (PT == TYPE_BOOLEAN) {
        return CastToBool::from_string(str_ref, x, params);
    } else if constexpr (is_int(PT)) {
        return CastToInt::from_string<is_strict_mode>(str_ref, x, params);
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "try_parse_impl not implemented for type: {}", type_to_string(PT));
    }
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::from_string(StringRef& str, IColumn& column,
                                           const FormatOptions& options) const {
    auto& column_data = assert_cast<ColumnType&, TypeCheckOnRelease::DISABLE>(column);
    typename PrimitiveTypeTraits<T>::CppType val;
    CastParameters params;
    params.is_strict = false;
    if (!try_parse_impl<T, false>(val, str, params)) {
        return Status::InvalidArgument("parse number fail, string: '{}'", str.to_string());
    }
    column_data.insert_value(val);
    return Status::OK();
}

// Serializes a numeric value to its OLAP string representation for ZoneMap index storage.
// This is the inverse of from_olap_string().
//
// Format by type:
//   - BOOLEAN:  "0" or "1" (via snprintf "%d")
//   - TINYINT/SMALLINT/INT/BIGINT: standard integer string, e.g. "42", "-100"
//   - FLOAT:    fmt::format("{}", value) for finite values, e.g. "3.14"
//   - DOUBLE:   fmt::format("{}", value) for finite values, e.g. "3.141592653589793"
//   - LARGEINT: fmt::format("{}", value), e.g. "170141183460469231731687303715884105727"
//
// Examples:
//   to_olap_string(Field(Int32(12345)))    => "12345"
//   to_olap_string(Field(Float32(3.14f)))  => "3.14"
//   to_olap_string(Field(Float64(1e300)))  => "1e+300"
template <PrimitiveType T>
std::string DataTypeNumberSerDe<T>::to_olap_string(const Field& field) const {
    if constexpr (T == TYPE_BOOLEAN) {
        char buf[8] = {'\0'};
        snprintf(buf, sizeof(buf), "%d", field.get<T>());
        return std::string(buf);
    } else if constexpr (T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                         T == TYPE_BIGINT || T == TYPE_FLOAT || T == TYPE_DOUBLE) {
        // Floating number to string is now handled correctly by CastToString::from_number
        // in PR https://github.com/apache/doris/pull/65609, special handing here is not necessary now.
        return CastToString::from_number(field.get<T>());
    } else if constexpr (T == TYPE_LARGEINT) {
        auto value = field.get<T>();
        fmt::memory_buffer buffer;
        fmt::format_to(buffer, "{}", value);
        return std::string(buffer.data(), buffer.size());
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "to_olap_string not implemented for type: {}", type_to_string(T));
    }
}

// Deserializes a numeric value from its OLAP string representation (e.g. from ZoneMap protobuf).
// This is the inverse of to_olap_string(). Uses try_parse_impl with non-strict mode.
//
// FormatOptions is unused for numeric types — the string format is always a standard number literal.
//
// Examples:
//   from_olap_string("12345", field, ...)  => field = Int32(12345)
//   from_olap_string("3.14", field, ...)   => field = Float32(3.14)
//   from_olap_string("NaN", field, ...)     => returns InvalidArgument (NaN/Inf are rejected)
template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::from_olap_string(const std::string& str, Field& field,
                                                const FormatOptions& options) const {
    typename PrimitiveTypeTraits<T>::CppType val;
    CastParameters params;
    params.is_strict = false;
    if (!try_parse_impl<T, false>(val, StringRef(str), params)) {
        return Status::InvalidArgument("parse number fail, string: '{}'", str);
    }
    // In zonemap or some float values passed from FE(column's default value or
    // schema change like operations), Nan and inf is not allowed.
    if constexpr (is_float_or_double(T)) {
        if (std::isnan(val) || std::isinf(val)) {
            return Status::InvalidArgument(
                    "parse number fail: NaN/Infinity not allowed in olap string: '{}'", str);
        }
    }
    field = Field::create_field<T>(std::move(val));
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::from_string_strict_mode(StringRef& str, IColumn& column,
                                                       const FormatOptions& options) const {
    auto& column_data = assert_cast<ColumnType&, TypeCheckOnRelease::DISABLE>(column);
    typename PrimitiveTypeTraits<T>::CppType val;
    CastParameters params;
    params.is_strict = true;
    if (!try_parse_impl<T, true>(val, str, params)) {
        return Status::InvalidArgument("parse number fail, string: '{}'", str.to_string());
    }
    column_data.insert_value(val);
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::from_string_batch(const ColumnPtr& str, ColumnNullable& column,
                                                 const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(str);
    const auto size = str_view.size();
    column.resize(size);

    auto& column_to = assert_cast<ColumnType&>(column.get_nested_column());
    auto& vec_to = column_to.get_data();
    auto& null_map = column.get_null_map_data();

    CastParameters params;
    params.is_strict = false;
    for (size_t i = 0; i < size; ++i) {
        if (str_view.is_null_at(i)) {
            vec_to[i] = ColumnType::default_value();
            null_map[i] = 1;
            continue;
        }
        auto val = ColumnType::default_value();
        const bool ok = try_parse_impl<T, false>(val, str_view.value_at(i), params);
        vec_to[i] = ok ? val : ColumnType::default_value();
        null_map[i] = !ok;
    }
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::from_string_strict_mode_batch(const ColumnPtr& str, IColumn& column,
                                                             const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(str);
    const auto size = str_view.size();
    column.resize(size);

    auto& column_to = assert_cast<ColumnType&>(column);
    auto& vec_to = column_to.get_data();
    CastParameters params;
    params.is_strict = true;
    for (size_t i = 0; i < size; ++i) {
        if (str_view.is_null_at(i)) {
            vec_to[i] = ColumnType::default_value();
            continue;
        }
        const auto str_ref = str_view.value_at(i);
        if (!try_parse_impl<T, true>(vec_to[i], str_ref, params)) {
            return Status::InvalidArgument("parse number fail, string: '{}'", str_ref.to_string());
        }
    }
    return Status::OK();
}

template <PrimitiveType T>
void DataTypeNumberSerDe<T>::write_one_cell_to_binary(const IColumn& src_column,
                                                      ColumnString::Chars& chars,
                                                      int64_t row_num) const {
    const uint8_t type = static_cast<uint8_t>(primitive_type_to_storage_field_type(T));
    const auto& data_ref = assert_cast<const ColumnType&>(src_column).get_data_at(row_num);

    const size_t old_size = chars.size();
    const size_t new_size = old_size + sizeof(uint8_t) + data_ref.size;
    chars.resize(new_size);

    memcpy(chars.data() + old_size, reinterpret_cast<const char*>(&type), sizeof(uint8_t));
    memcpy(chars.data() + old_size + sizeof(uint8_t), data_ref.data, data_ref.size);
}

template <PrimitiveType T>
const uint8_t* DataTypeNumberSerDe<T>::deserialize_binary_to_column(const uint8_t* data,
                                                                    IColumn& column) {
    auto& col = assert_cast<ColumnType&, TypeCheckOnRelease::DISABLE>(column);
    if constexpr (T == TYPE_BOOLEAN) {
        col.insert_value(unaligned_load<UInt8>(data));
        data += sizeof(UInt8);
    } else if constexpr (T == TYPE_TINYINT) {
        col.insert_value(unaligned_load<Int8>(data));
        data += sizeof(Int8);
    } else if constexpr (T == TYPE_SMALLINT) {
        col.insert_value(unaligned_load<Int16>(data));
        data += sizeof(Int16);
    } else if constexpr (T == TYPE_INT) {
        col.insert_value(unaligned_load<Int32>(data));
        data += sizeof(Int32);
    } else if constexpr (T == TYPE_BIGINT) {
        col.insert_value(unaligned_load<Int64>(data));
        data += sizeof(Int64);
    } else if constexpr (T == TYPE_LARGEINT) {
        col.insert_value(unaligned_load<Int128>(data));
        data += sizeof(Int128);
    } else if constexpr (T == TYPE_FLOAT) {
        col.insert_value(unaligned_load<Float32>(data));
        data += sizeof(Float32);
    } else if constexpr (T == TYPE_DOUBLE) {
        col.insert_value(unaligned_load<Float64>(data));
        data += sizeof(Float64);
    } else if constexpr (T == TYPE_IPV4) {
        col.insert_value(unaligned_load<UInt32>(data));
        data += sizeof(UInt32);
    } else if constexpr (T == TYPE_IPV6) {
        col.insert_value(unaligned_load<Int128>(data));
        data += sizeof(Int128);
    } else if constexpr (T == TYPE_UUID) {
        col.insert_value(unaligned_load<UUIDValueType>(data));
        data += sizeof(UUIDValueType);
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        col.insert_value(unaligned_load<VecDateTimeValue>(data));
        data += sizeof(VecDateTimeValue);
    } else if constexpr (T == TYPE_DATEV2) {
        col.insert_value(unaligned_load<UInt32>(data));
        data += sizeof(UInt32);
    } else if constexpr (T == TYPE_TIMESTAMPTZ) {
        data += sizeof(uint8_t);
        col.insert_value(binary_cast<UInt64, TimestampTzValue>(unaligned_load<UInt64>(data)));
        data += sizeof(UInt64);
    } else if constexpr (T == TYPE_DATETIMEV2) {
        data += sizeof(uint8_t);
        col.insert_value(binary_cast<UInt64, DateV2Value<DateTimeV2ValueType>>(
                unaligned_load<UInt64>(data)));
        data += sizeof(UInt64);
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        data += sizeof(uint8_t);
        col.insert_value(TimeStampNsValue(unaligned_load<Int64>(data)));
        data += sizeof(Int64);
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "deserialize_binary_to_column with type '{}'", type_to_string(T));
    }
    return data;
}

template <PrimitiveType T>
const uint8_t* DataTypeNumberSerDe<T>::deserialize_binary_to_field(const uint8_t* data,
                                                                   Field& field, FieldInfo& info) {
    if constexpr (T == TYPE_BOOLEAN) {
        field = Field::create_field<TYPE_BOOLEAN>(unaligned_load<UInt8>(data));
        data += sizeof(UInt8);
    } else if constexpr (T == TYPE_TINYINT) {
        Int8 v = unaligned_load<Int8>(data);
        field = Field::create_field<TYPE_TINYINT>(v);
        data += sizeof(Int8);
    } else if constexpr (T == TYPE_SMALLINT) {
        Int16 v = unaligned_load<Int16>(data);
        field = Field::create_field<TYPE_SMALLINT>(v);
        data += sizeof(Int16);
    } else if constexpr (T == TYPE_INT) {
        Int32 v = unaligned_load<Int32>(data);
        field = Field::create_field<TYPE_INT>(v);
        data += sizeof(Int32);
    } else if constexpr (T == TYPE_BIGINT) {
        Int64 v = unaligned_load<Int64>(data);
        field = Field::create_field<TYPE_BIGINT>(v);
        data += sizeof(Int64);
    } else if constexpr (T == TYPE_LARGEINT) {
        auto pack = unaligned_load<PackedInt128>(data);
        field = Field::create_field<TYPE_LARGEINT>(Int128(pack.value));
        data += sizeof(PackedInt128);
    } else if constexpr (T == TYPE_FLOAT) {
        Float32 v = unaligned_load<Float32>(data);
        field = Field::create_field<TYPE_FLOAT>(v);
        data += sizeof(Float32);
    } else if constexpr (T == TYPE_DOUBLE) {
        Float64 v = unaligned_load<Float64>(data);
        field = Field::create_field<TYPE_DOUBLE>(v);
        data += sizeof(Float64);
    } else if constexpr (T == TYPE_IPV4) {
        IPv4 v = unaligned_load<IPv4>(data);
        field = Field::create_field<TYPE_IPV4>(v);
        data += sizeof(IPv4);
    } else if constexpr (T == TYPE_IPV6) {
        auto pack = unaligned_load<PackedUInt128>(data);
        auto v = pack.value;
        field = Field::create_field<TYPE_IPV6>(v);
        data += sizeof(PackedUInt128);
    } else if constexpr (T == TYPE_UUID) {
        const auto value = unaligned_load<UUIDValueType>(data);
        field = Field::create_field<TYPE_UUID>(value);
        data += sizeof(UUIDValueType);
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        const auto value = unaligned_load<VecDateTimeValue>(data);
        field = Field::create_field<T>(value);
        data += sizeof(VecDateTimeValue);
    } else if constexpr (T == TYPE_DATEV2) {
        UInt32 v = unaligned_load<UInt32>(data);
        field = Field::create_field<TYPE_DATEV2>(v);
        data += sizeof(UInt32);
    } else if constexpr (T == TYPE_DATETIMEV2 || T == TYPE_TIMESTAMPTZ) {
        const uint8_t scale = *data;
        data += sizeof(uint8_t);
        UInt64 v = unaligned_load<UInt64>(data);
        info.precision = -1;
        info.scale = static_cast<int>(scale);
        field = Field::create_field<T>(*(typename PrimitiveTypeTraits<T>::CppType*)&v);
        data += sizeof(UInt64);
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        const uint8_t scale = *data;
        data += sizeof(uint8_t);
        info.precision = -1;
        info.scale = static_cast<int>(scale);
        field = Field::create_field<TYPE_TIMESTAMP_NS>(
                TimeStampNsValue(unaligned_load<Int64>(data)));
        data += sizeof(Int64);
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "deserialize_binary_to_column with type '{}'", type_to_string(T));
    }
    return data;
}
template <PrimitiveType T>
void value_to_string(const typename PrimitiveTypeTraits<T>::CppType value, BufferWritable& bw,
                     int scale, const DataTypeSerDe::FormatOptions& options) {
    if constexpr (T == TYPE_BOOLEAN || T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                  T == TYPE_BIGINT || T == TYPE_LARGEINT || T == TYPE_FLOAT || T == TYPE_DOUBLE) {
        CastToString::push_number(value, bw);
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        CastToString::push_date_or_datetime(value, bw);
    } else if constexpr (T == TYPE_DATEV2) {
        CastToString::push_datev2(value, bw);
    } else if constexpr (T == TYPE_DATETIMEV2) {
        CastToString::push_datetimev2(value, scale, bw);
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        CastToString::push_timestamp_ns(value, bw);
    } else if constexpr (T == TYPE_TIMESTAMPTZ) {
        CastToString::push_timestamptz(value, scale, bw, options);
    } else if constexpr (T == TYPE_TIMEV2) {
        CastToString::push_time(value, scale, bw);
    } else if constexpr (T == TYPE_IPV4 || T == TYPE_IPV6) {
        CastToString::push_ip(value, bw);
    } else if constexpr (T == TYPE_UUID) {
        CastToString::push_uuid(value, bw);
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "value_to_string not implemented for type: {}", type_to_string(T));
    }
}

template <PrimitiveType T>
void append_value_to_chars(const typename PrimitiveTypeTraits<T>::CppType value,
                           ColumnString::Chars& chars, int scale,
                           const DataTypeSerDe::FormatOptions& options) {
    if constexpr (T == TYPE_BOOLEAN || T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                  T == TYPE_BIGINT || T == TYPE_LARGEINT || T == TYPE_FLOAT || T == TYPE_DOUBLE) {
        CastToString::push_number(value, chars);
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        CastToString::push_date_or_datetime(value, chars);
    } else if constexpr (T == TYPE_DATEV2) {
        CastToString::push_datev2(value, chars);
    } else if constexpr (T == TYPE_DATETIMEV2) {
        CastToString::push_datetimev2(value, scale, chars);
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        CastToString::push_timestamp_ns(value, chars);
    } else if constexpr (T == TYPE_TIMESTAMPTZ) {
        CastToString::push_timestamptz(value, scale, chars, options);
    } else if constexpr (T == TYPE_TIMEV2) {
        CastToString::push_time(value, scale, chars);
    } else if constexpr (T == TYPE_IPV4 || T == TYPE_IPV6) {
        CastToString::push_ip(value, chars);
    } else if constexpr (T == TYPE_UUID) {
        CastToString::push_uuid(value, chars);
    } else {
        throw doris::Exception(ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "append_value_to_chars not implemented for type: {}",
                               type_to_string(T));
    }
}

template <PrimitiveType T>
void DataTypeNumberSerDe<T>::to_string(const IColumn& column, size_t row_num, BufferWritable& bw,
                                       const FormatOptions& options) const {
    auto& data = assert_cast<const ColumnType&, TypeCheckOnRelease::DISABLE>(column).get_data();
    if constexpr (is_timestamptz_type(T) || is_date_type(T) || is_timestamp_ns_type(T) ||
                  is_time_type(T) || is_ip(T) || T == TYPE_UUID) {
        if (_nesting_level > 1) {
            bw.write('"');
        }
        value_to_string<T>(data[row_num], bw, get_scale(), options);
        if (_nesting_level > 1) {
            bw.write('"');
        }
    } else {
        value_to_string<T>(data[row_num], bw, get_scale(), options);
    }
}

template <PrimitiveType T>
bool DataTypeNumberSerDe<T>::write_column_to_presto_text(const IColumn& column, BufferWritable& bw,
                                                         int64_t row_idx,
                                                         const FormatOptions& options) const {
    auto& data = assert_cast<const ColumnType&, TypeCheckOnRelease::DISABLE>(column).get_data();
    value_to_string<T>(data[row_idx], bw, get_scale(), options);
    return true;
}

template <PrimitiveType T>
bool DataTypeNumberSerDe<T>::write_column_to_hive_text(const IColumn& column, BufferWritable& bw,
                                                       int64_t row_idx,
                                                       const FormatOptions& options) const {
    auto& data = assert_cast<const ColumnType&, TypeCheckOnRelease::DISABLE>(column).get_data();
    if constexpr (is_date_type(T) || is_timestamptz_type(T) || is_timestamp_ns_type(T) ||
                  is_time_type(T) || is_ip(T) || T == TYPE_UUID) {
        if (_nesting_level > 1) {
            bw.write('"');
        }
        value_to_string<T>(data[row_idx], bw, get_scale(), options);
        if (_nesting_level > 1) {
            bw.write('"');
        }
    } else if constexpr (T == TYPE_BOOLEAN) {
        // In Hive, boolean values are represented as 'true' and 'false' strings.
        std::string bool_value = data[row_idx] ? "true" : "false";
        bw.write(bool_value.data(), bool_value.size());
    } else {
        value_to_string<T>(data[row_idx], bw, get_scale(), options);
    }
    return true;
}

template <PrimitiveType T>
void DataTypeNumberSerDe<T>::to_string_batch(const IColumn& column, ColumnString& column_to,
                                             const FormatOptions& options) const {
    auto& data = assert_cast<const ColumnType&>(column).get_data();
    const size_t size = column.size();
    auto& chars = column_to.get_chars();
    auto& offsets = column_to.get_offsets();
    const size_t old_size = offsets.size();
    const auto scale = get_scale();
    chars.reserve(chars.size() + size * CastToString::string_length<T>);
    offsets.resize(old_size + size);
    for (size_t i = 0; i < size; ++i) {
        append_value_to_chars<T>(data[i], chars, scale, options);
        offsets[old_size + i] = static_cast<UInt32>(chars.size());
    }
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::read_column_from_orc(IColumn& column,
                                                    const OrcDecodedColumnView& view) const {
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.batch != nullptr);
    if (orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows) == 0) {
        return Status::OK();
    }

    if constexpr (T == TYPE_BOOLEAN) {
        DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::BOOLEAN);
        return decode_boolean_orc_values(*this, column, view);
    } else if constexpr (T == TYPE_TINYINT || T == TYPE_SMALLINT || T == TYPE_INT ||
                         T == TYPE_BIGINT) {
        if constexpr (T == TYPE_TINYINT) {
            DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::BYTE);
        } else if constexpr (T == TYPE_SMALLINT) {
            DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::SHORT);
        } else if constexpr (T == TYPE_INT) {
            DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::INT);
        } else {
            DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::LONG);
        }
        return decode_fixed_orc_values<::orc::LongVectorBatch, int64_t>(*this, column, view,
                                                                        DecodedValueKind::INT64);
    } else if constexpr (T == TYPE_FLOAT) {
        DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::FLOAT);
        return decode_float_orc_values(*this, column, view);
    } else if constexpr (T == TYPE_DOUBLE) {
        DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::DOUBLE);
        return decode_fixed_orc_values<::orc::DoubleVectorBatch, double>(*this, column, view,
                                                                         DecodedValueKind::DOUBLE);
    }
    return DataTypeSerDe::read_column_from_orc(column, view);
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::read_column_from_pb(IColumn& column, const PValues& arg) const {
    auto old_column_size = column.size();
    if constexpr (T == TYPE_BOOLEAN) {
        column.resize(old_column_size + arg.uint32_value_size());
        auto& data = assert_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.uint32_value_size(); ++i) {
            data[old_column_size + i] =
                    cast_set<typename PrimitiveTypeTraits<T>::CppType, uint32_t, false>(
                            arg.uint32_value(i));
        }
    } else if constexpr (T == TYPE_DATEV2 || T == TYPE_IPV4) {
        column.resize(old_column_size + arg.uint32_value_size());
        auto& data = assert_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.uint32_value_size(); ++i) {
            data[old_column_size + i] = arg.uint32_value(i);
        }
    } else if constexpr (T == TYPE_TINYINT || T == TYPE_SMALLINT) {
        column.resize(old_column_size + arg.int32_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.int32_value_size(); ++i) {
            data[old_column_size + i] =
                    cast_set<typename PrimitiveTypeTraits<T>::CppType, int32_t, false>(
                            arg.int32_value(i));
        }
    } else if constexpr (T == TYPE_INT) {
        column.resize(old_column_size + arg.int32_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.int32_value_size(); ++i) {
            data[old_column_size + i] = arg.int32_value(i);
        }
    } else if constexpr (T == TYPE_DATETIMEV2) {
        column.resize(old_column_size + arg.uint64_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.uint64_value_size(); ++i) {
            data[old_column_size + i] =
                    binary_cast<UInt64, DateV2Value<DateTimeV2ValueType>>(arg.uint64_value(i));
        }
    } else if constexpr (T == TYPE_TIMESTAMPTZ) {
        column.resize(old_column_size + arg.uint64_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.uint64_value_size(); ++i) {
            data[old_column_size + i] = binary_cast<UInt64, TimestampTzValue>(arg.uint64_value(i));
        }
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        column.resize(old_column_size + arg.int64_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.int64_value_size(); ++i) {
            data[old_column_size + i] = binary_cast<Int64, VecDateTimeValue>(arg.int64_value(i));
        }
    } else if constexpr (T == TYPE_BIGINT) {
        column.resize(old_column_size + arg.int64_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.int64_value_size(); ++i) {
            data[old_column_size + i] = arg.int64_value(i);
        }
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        column.resize(old_column_size + arg.int64_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.int64_value_size(); ++i) {
            data[old_column_size + i] = TimeStampNsValue(arg.int64_value(i));
        }
    } else if constexpr (T == TYPE_FLOAT) {
        column.resize(old_column_size + arg.float_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.float_value_size(); ++i) {
            data[old_column_size + i] = arg.float_value(i);
        }
    } else if constexpr (T == TYPE_DOUBLE || T == TYPE_TIMEV2) {
        column.resize(old_column_size + arg.double_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.double_value_size(); ++i) {
            data[old_column_size + i] = arg.double_value(i);
        }
    } else if constexpr (T == TYPE_LARGEINT) {
        column.resize(old_column_size + arg.bytes_value_size());
        auto& data = reinterpret_cast<ColumnType&>(column).get_data();
        for (int i = 0; i < arg.bytes_value_size(); ++i) {
            data[old_column_size + i] = *(int128_t*)(arg.bytes_value(i).c_str());
        }
    } else {
        return Status::NotSupported("unknown ColumnType for reading from pb");
    }
    return Status::OK();
}

template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::write_column_to_pb(const IColumn& column, PValues& result,
                                                  int64_t start, int64_t end) const {
    auto row_count = cast_set<int>(end - start);
    auto* ptype = result.mutable_type();
    const auto* col = assert_cast<const ColumnType*>(&column);
    if constexpr (T == TYPE_LARGEINT) {
        ptype->set_id(PGenericType::INT128);
        result.mutable_bytes_value()->Reserve(row_count);
        for (size_t row_num = start; row_num < end; ++row_num) {
            StringRef single_data = col->get_data_at(row_num);
            result.add_bytes_value(single_data.data, single_data.size);
        }
        return Status::OK();
    }
    auto& data = col->get_data();
    if constexpr (T == TYPE_BOOLEAN) {
        ptype->set_id(PGenericType::UINT8);
        auto* values = result.mutable_uint32_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else if constexpr (T == TYPE_DATEV2) {
        ptype->set_id(PGenericType::UINT32);
        auto* values = result.mutable_uint32_value();
        values->Reserve(row_count);
        values->Add((uint32_t*)data.begin() + start, (uint32_t*)data.begin() + end);
    } else if constexpr (T == TYPE_IPV4) {
        ptype->set_id(PGenericType::UINT32);
        auto* values = result.mutable_uint32_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else if constexpr (T == TYPE_DATETIMEV2 || T == TYPE_TIMESTAMPTZ) {
        ptype->set_id(PGenericType::UINT64);
        auto* values = result.mutable_uint64_value();
        values->Reserve(row_count);
        values->Add((uint64_t*)data.begin() + start, (uint64_t*)data.begin() + end);
    } else if constexpr (T == TYPE_TINYINT) {
        ptype->set_id(PGenericType::INT8);
        auto* values = result.mutable_int32_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else if constexpr (T == TYPE_SMALLINT) {
        ptype->set_id(PGenericType::INT16);
        auto* values = result.mutable_int32_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else if constexpr (T == TYPE_INT) {
        ptype->set_id(PGenericType::INT32);
        auto* values = result.mutable_int32_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else if constexpr (T == TYPE_DATE || T == TYPE_DATETIME) {
        ptype->set_id(PGenericType::INT64);
        auto* values = result.mutable_int64_value();
        values->Reserve(row_count);
        values->Add((int64_t*)data.begin() + start, (int64_t*)data.begin() + end);
    } else if constexpr (T == TYPE_BIGINT) {
        ptype->set_id(PGenericType::INT64);
        auto* values = result.mutable_int64_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else if constexpr (T == TYPE_TIMESTAMP_NS) {
        ptype->set_id(PGenericType::INT64);
        auto* values = result.mutable_int64_value();
        values->Reserve(row_count);
        values->Add(reinterpret_cast<const int64_t*>(data.begin()) + start,
                    reinterpret_cast<const int64_t*>(data.begin()) + end);
    } else if constexpr (T == TYPE_FLOAT) {
        ptype->set_id(PGenericType::FLOAT);
        auto* values = result.mutable_float_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else if constexpr (T == TYPE_DOUBLE || T == TYPE_TIMEV2) {
        ptype->set_id(PGenericType::DOUBLE);
        auto* values = result.mutable_double_value();
        values->Reserve(row_count);
        values->Add(data.begin() + start, data.begin() + end);
    } else {
        return Status::NotSupported("unknown ColumnType for writing to pb");
    }
    return Status::OK();
}

/// Explicit template instantiations - to avoid code bloat in headers.
template <PrimitiveType T>
Status DataTypeNumberSerDe<T>::decode_bson_value(IColumn& column, const BsonValueView& value,
                                                 const BsonDecodeContext& context) const {
    RETURN_IF_ERROR(context.validate(value));
    const auto& v = value.value;
    if (value.missing) {
        return Status::InvalidArgument("Missing BSON value requires a nullable target");
    }
    if constexpr (T == TYPE_BOOLEAN) {
        if (v.value_type != BSON_TYPE_BOOL) {
            return Status::InvalidArgument("BSON boolean requires a boolean source");
        }
        assert_cast<ColumnType&>(column).insert_value(v.value.v_bool);
    } else if constexpr (is_int(T)) {
        if constexpr (T == TYPE_BIGINT) {
            if (v.value_type == BSON_TYPE_DATE_TIME) {
                assert_cast<ColumnType&>(column).insert_value(v.value.v_datetime);
                return Status::OK();
            }
        }
        if (v.value_type != BSON_TYPE_INT32 && v.value_type != BSON_TYPE_INT64) {
            return Status::InvalidArgument("BSON integer requires an integer source");
        }
        int64_t n = v.value_type == BSON_TYPE_INT32 ? v.value.v_int32 : v.value.v_int64;
        using Native = typename PrimitiveTypeTraits<T>::CppType;
        if (n < std::numeric_limits<Native>::lowest() || n > std::numeric_limits<Native>::max()) {
            return Status::InvalidArgument("BSON integer exceeds the target range");
        }
        assert_cast<ColumnType&>(column).insert_value(static_cast<Native>(n));
    } else if constexpr (T == TYPE_DOUBLE || T == TYPE_FLOAT) {
        if (v.value_type != BSON_TYPE_DOUBLE) {
            return Status::InvalidArgument("BSON floating point requires a double source");
        }
        double n = v.value.v_double;
        if constexpr (T == TYPE_FLOAT) {
            if (std::isfinite(n) && static_cast<double>(static_cast<float>(n)) != n) {
                return Status::InvalidArgument(
                        "BSON double cannot be represented exactly as FLOAT");
            }
        }
        assert_cast<ColumnType&>(column).insert_value(n);
    } else {
        return Status::NotSupported("BSON decoding is not supported for this numeric type");
    }
    return Status::OK();
}

template class DataTypeNumberSerDe<TYPE_BOOLEAN>;
template class DataTypeNumberSerDe<TYPE_TINYINT>;
template class DataTypeNumberSerDe<TYPE_SMALLINT>;
template class DataTypeNumberSerDe<TYPE_INT>;
template class DataTypeNumberSerDe<TYPE_BIGINT>;
template class DataTypeNumberSerDe<TYPE_LARGEINT>;
template class DataTypeNumberSerDe<TYPE_FLOAT>;
template class DataTypeNumberSerDe<TYPE_DOUBLE>;
template class DataTypeNumberSerDe<TYPE_DATE>;
template class DataTypeNumberSerDe<TYPE_DATEV2>;
template class DataTypeNumberSerDe<TYPE_DATETIME>;
template class DataTypeNumberSerDe<TYPE_DATETIMEV2>;
template class DataTypeNumberSerDe<TYPE_TIMESTAMP_NS>;
template class DataTypeNumberSerDe<TYPE_IPV4>;
template class DataTypeNumberSerDe<TYPE_IPV6>;
template class DataTypeNumberSerDe<TYPE_UUID>;
template class DataTypeNumberSerDe<TYPE_TIMEV2>;
template class DataTypeNumberSerDe<TYPE_TIMESTAMPTZ>;
} // namespace doris
