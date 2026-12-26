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

#include "core/data_type_serde/data_type_timestamp_ns_serde.h"

#include <arrow/builder.h>
#include <cctz/time_zone.h>

#include <string>

#include "common/config.h"
#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/column/column_execute_util.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/orc_timestamp_decode_context.h"
#include "core/data_type_serde/parquet_timestamp.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/cast/cast_to_timestamp_ns.h"
#include "util/mysql_row_buffer.h"
#include "util/unaligned.h"

namespace doris {

namespace {

class TimestampNsParquetConsumer final : public ParquetFixedValueConsumer {
public:
    TimestampNsParquetConsumer(IColumn& column, const ParquetDecodeContext& context,
                               ParquetMaterializationState* state = nullptr)
            : _data(assert_cast<ColumnTimeStampNs&>(column).get_data()),
              _context(context),
              _state(state) {}

    Status consume(const uint8_t* values, size_t count, size_t width) override {
        const auto old_size = _data.size();
        for (size_t i = 0; i < count; ++i) {
            int64_t nanos;
            Status status;
            if (_context.physical_type == ParquetPhysicalType::INT96) {
                DORIS_CHECK_EQ(width, sizeof(ParquetInt96Timestamp));
                status = parquet_int96_timestamp_nanos(
                        unaligned_load<ParquetInt96Timestamp>(values + i * width), &nanos);
            } else if (_context.physical_type == ParquetPhysicalType::INT64) {
                DORIS_CHECK_EQ(width, sizeof(int64_t));
                status = parquet_timestamp_nanos(
                        _context.time_unit, unaligned_load<int64_t>(values + i * width), &nanos);
            } else {
                return Status::NotSupported("TIMESTAMP_NS expects Parquet INT64 or INT96");
            }
            if (!status.ok()) {
                if (_state != nullptr && _state->mark_conversion_failure(_data.size())) {
                    _data.emplace_back();
                    continue;
                }
                _data.resize(old_size);
                return status;
            }
            _data.emplace_back(nanos);
        }
        return Status::OK();
    }

private:
    ColumnTimeStampNs::Container& _data;
    const ParquetDecodeContext& _context;
    ParquetMaterializationState* _state;
};

class RejectTimestampNsBinaryConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef*, size_t) override {
        return Status::NotSupported("Binary Parquet values cannot be materialized as TIMESTAMP_NS");
    }
};

Status get_nanos_per_arrow_timestamp_unit(arrow::TimeUnit::type unit, int64_t* nanos_per_unit) {
    switch (unit) {
    case arrow::TimeUnit::SECOND:
        *nanos_per_unit = TimeStampNsValue::NANOS_PER_SECOND;
        break;
    case arrow::TimeUnit::MILLI:
        *nanos_per_unit = TimeStampNsValue::NANOS_PER_MILLISECOND;
        break;
    case arrow::TimeUnit::MICRO:
        *nanos_per_unit = TimeStampNsValue::NANOS_PER_MICROSECOND;
        break;
    case arrow::TimeUnit::NANO:
        *nanos_per_unit = 1;
        break;
    default:
        return Status::InvalidArgument("Unsupported Arrow timestamp unit: {}",
                                       static_cast<int>(unit));
    }
    return Status::OK();
}

template <DatelikeParseMode ParseMode>
Status parse_timestamp_ns_impl(StringRef str, TimeStampNsValue& value,
                               const cctz::time_zone* local_time_zone) {
    constexpr bool IsStrict = is_datelike_parse_strict(ParseMode);
    CastParameters params {.status = Status::OK(), .is_strict = IsStrict};
    bool parsed = false;
    if constexpr (IsStrict) {
        parsed = CastToTimestampNs::from_string_strict_mode<ParseMode>(
                str, value, local_time_zone, TimeStampNsValue::FRACTIONAL_DIGITS, params);
    } else {
        parsed = CastToTimestampNs::from_string_non_strict_mode(
                str, value, local_time_zone, TimeStampNsValue::FRACTIONAL_DIGITS, params);
    }
    if (!parsed) {
        if (!params.status.ok()) {
            return Status::InvalidArgument("Invalid TIMESTAMP_NS value '{}': {}",
                                           std::string(str.data, str.size),
                                           params.status.to_string());
        }
        return Status::InvalidArgument("Invalid TIMESTAMP_NS value '{}'",
                                       std::string(str.data, str.size));
    }

    return Status::OK();
}

Status parse_timestamp_ns_non_strict(StringRef str, TimeStampNsValue& value,
                                     const cctz::time_zone* local_time_zone) {
    return parse_timestamp_ns_impl<DatelikeParseMode::NON_STRICT>(str, value, local_time_zone);
}

} // namespace

Status parse_timestamp_ns(StringRef str, TimeStampNsValue* value,
                          const cctz::time_zone* local_time_zone) {
    return parse_timestamp_ns_impl<DatelikeParseMode::STRICT>(str, *value, local_time_zone);
}

Status DataTypeTimeStampNsSerDe::from_string_batch(const ColumnPtr& strings, ColumnNullable& result,
                                                   const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(strings);
    const size_t size = str_view.size();
    auto& data = assert_cast<ColumnTimeStampNs&>(result.get_nested_column()).get_data();
    auto& null_map = result.get_null_map_column().get_data();
    result.resize(size);
    for (size_t i = 0; i < size; ++i) {
        if (str_view.is_null_at(i)) {
            data[i] = ColumnTimeStampNs::default_value();
            null_map[i] = 1;
            continue;
        }
        auto value = ColumnTimeStampNs::default_value();
        const bool ok =
                parse_timestamp_ns_non_strict(str_view.value_at(i), value, options.timezone).ok();
        data[i] = ok ? value : ColumnTimeStampNs::default_value();
        null_map[i] = !ok;
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::from_string_strict_mode_batch(const ColumnPtr& strings,
                                                               IColumn& result,
                                                               const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(strings);
    const size_t size = str_view.size();
    auto& data = assert_cast<ColumnTimeStampNs&>(result).get_data();
    result.resize(size);
    for (size_t i = 0; i < size; ++i) {
        if (str_view.is_null_at(i)) {
            data[i] = ColumnTimeStampNs::default_value();
            continue;
        }
        TimeStampNsValue value;
        RETURN_IF_ERROR(parse_timestamp_ns(str_view.value_at(i), &value, options.timezone));
        data[i] = value;
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::from_string(StringRef& str, IColumn& column,
                                             const FormatOptions& options) const {
    TimeStampNsValue value;
    RETURN_IF_ERROR(parse_timestamp_ns_non_strict(str, value, options.timezone));
    assert_cast<ColumnTimeStampNs&>(column).insert_value(value);
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                         const FormatOptions& options) const {
    TimeStampNsValue value;
    RETURN_IF_ERROR(parse_timestamp_ns(str, &value, options.timezone));
    assert_cast<ColumnTimeStampNs&>(column).insert_value(value);
    return Status::OK();
}

template <typename IntDataType>
Status DataTypeTimeStampNsSerDe::from_int_batch(const ColumnPtr& int_col,
                                                ColumnNullable& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnTimeStampNs&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = int_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            col_nullmap.get_data()[i] = true;
            continue;
        }
        TimeStampNsValue value;
        if (CastToTimestampNs::from_integer<DatelikeParseMode::NON_STRICT>(
                    int_view.value_at(i), value, params)) [[likely]] {
            col_data.get_data()[i] = value;
            col_nullmap.get_data()[i] = false;
        } else {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            col_nullmap.get_data()[i] = true;
        }
    }
    return Status::OK();
}

template <typename IntDataType>
Status DataTypeTimeStampNsSerDe::from_int_strict_mode_batch(const ColumnPtr& int_col,
                                                            IColumn& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnTimeStampNs&>(target_col);
    const size_t rows = int_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            continue;
        }
        const auto elem = int_view.value_at(i);
        TimeStampNsValue value;
        CastToTimestampNs::from_integer<DatelikeParseMode::STRICT>(elem, value, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to timestamp_ns failed: ", elem));
            return params.status;
        }
        col_data.get_data()[i] = value;
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeTimeStampNsSerDe::from_float_batch(const ColumnPtr& float_col,
                                                  ColumnNullable& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnTimeStampNs&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = float_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            col_nullmap.get_data()[i] = true;
            continue;
        }
        TimeStampNsValue value;
        if (CastToTimestampNs::from_float<DatelikeParseMode::NON_STRICT>(
                    float_view.value_at(i), value, params)) [[likely]] {
            col_data.get_data()[i] = value;
            col_nullmap.get_data()[i] = false;
        } else {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            col_nullmap.get_data()[i] = true;
        }
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeTimeStampNsSerDe::from_float_strict_mode_batch(const ColumnPtr& float_col,
                                                              IColumn& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnTimeStampNs&>(target_col);
    const size_t rows = float_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            continue;
        }
        const auto elem = float_view.value_at(i);
        TimeStampNsValue value;
        CastToTimestampNs::from_float<DatelikeParseMode::STRICT>(elem, value, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to timestamp_ns failed: ", elem));
            return params.status;
        }
        col_data.get_data()[i] = value;
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeTimeStampNsSerDe::from_decimal_batch(const ColumnPtr& decimal_col,
                                                    ColumnNullable& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnTimeStampNs&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = decimal_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            col_nullmap.get_data()[i] = true;
            continue;
        }
        const auto elem = decimal_view.value_at(i);
        const auto raw = [&]() {
            if constexpr (DecimalDataType::PType == TYPE_DECIMALV2) {
                return elem.value();
            } else {
                return elem.value;
            }
        }();
        TimeStampNsValue value;
        if (CastToTimestampNs::from_decimal<DatelikeParseMode::NON_STRICT>(
                    raw / scale_multiplier, raw % scale_multiplier, scale, value, params))
                [[likely]] {
            col_data.get_data()[i] = value;
            col_nullmap.get_data()[i] = false;
        } else {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            col_nullmap.get_data()[i] = true;
        }
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeTimeStampNsSerDe::from_decimal_strict_mode_batch(const ColumnPtr& decimal_col,
                                                                IColumn& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnTimeStampNs&>(target_col);
    const size_t rows = decimal_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeStampNs::default_value();
            continue;
        }
        const auto elem = decimal_view.value_at(i);
        const auto raw = [&]() {
            if constexpr (DecimalDataType::PType == TYPE_DECIMALV2) {
                return elem.value();
            } else {
                return elem.value;
            }
        }();
        const auto int_part = raw / scale_multiplier;
        const auto frac_part = raw % scale_multiplier;
        TimeStampNsValue value;
        CastToTimestampNs::from_decimal<DatelikeParseMode::STRICT>(int_part, frac_part, scale,
                                                                   value, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(
                    fmt::format("parse {}.{} to timestamp_ns failed: ", int_part, frac_part));
            return params.status;
        }
        col_data.get_data()[i] = value;
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                          int64_t end_idx, BufferWritable& bw,
                                                          FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

Status DataTypeTimeStampNsSerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                            BufferWritable& bw,
                                                            FormatOptions& options) const {
    auto [column_ptr, index] = check_column_const_set_readability(column, row_num);
    if (_nesting_level > 1) {
        bw.write('"');
    }
    const auto value =
            assert_cast<const ColumnTimeStampNs&, TypeCheckOnRelease::DISABLE>(*column_ptr)
                    .get_element(index);
    const std::string result = value.to_string();
    bw.write(result.data(), result.size());
    if (_nesting_level > 1) {
        bw.write('"');
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::deserialize_column_from_json_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR();
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::deserialize_one_cell_from_json(
        IColumn& column, Slice& slice, const FormatOptions& options) const {
    if (_nesting_level > 1) {
        slice.trim_quote();
    }
    StringRef str(slice.data, slice.size);
    return from_string(str, column, options);
}

Status DataTypeTimeStampNsSerDe::deserialize_column_from_jsonb(IColumn& column,
                                                               const JsonbValue* jsonb_value,
                                                               CastParameters& cast_params) const {
    DORIS_CHECK(jsonb_value->isString());
    return parse_column_from_jsonb_string(column, jsonb_value, cast_params);
}

Status DataTypeTimeStampNsSerDe::deserialize_column_from_jsonb_vector(
        ColumnNullable& column_to, const ColumnString& column_from, CastParameters& cast_params,
        const NullMap::value_type* source_null_map) const {
    return DataTypeSerDe::deserialize_column_from_jsonb_vector(column_to, column_from, cast_params,
                                                               source_null_map);
}

Status DataTypeTimeStampNsSerDe::read_parquet_dictionary(
        IColumn& column, ParquetDecodeSource& source, const ParquetDecodeContext& context) const {
    TimestampNsParquetConsumer consumer(column, context);
    RejectTimestampNsBinaryConsumer binary;
    return source.decode_dictionary(consumer, binary);
}

Status DataTypeTimeStampNsSerDe::read_column_from_parquet(
        IColumn& column, ParquetDecodeSource& source, const ParquetDecodeContext& context,
        size_t num_values, ParquetMaterializationState& state) const {
    TimestampNsParquetConsumer consumer(column, context, &state);
    if (context.encoding != ParquetValueEncoding::DICTIONARY) {
        return source.decode_fixed_values(num_values, consumer);
    }
    if (state.dictionary_generation != source.dictionary_generation()) {
        state.typed_dictionary = column.clone_empty();
        auto* null_map = state.begin_dictionary_conversion(source.dictionary_size());
        TimestampNsParquetConsumer dictionary(*state.typed_dictionary, context, &state);
        RejectTimestampNsBinaryConsumer binary;
        auto status = source.decode_dictionary(dictionary, binary);
        state.end_dictionary_conversion(null_map);
        RETURN_IF_ERROR(status);
        DORIS_CHECK_EQ(state.typed_dictionary->size(), source.dictionary_size());
        state.dictionary_generation = source.dictionary_generation();
    }
    return state.materialize_dictionary(column, source, num_values);
}

Status DataTypeTimeStampNsSerDe::read_column_from_decoded_values(
        IColumn& column, const DecodedColumnView& view) const {
    if (view.value_kind != DecodedValueKind::INT64 && view.value_kind != DecodedValueKind::INT96) {
        return Status::NotSupported("TIMESTAMP_NS expects decoded INT64 or INT96 values");
    }
    if (view.values == nullptr && decoded_column_view_has_non_null_value(view)) {
        return Status::Corruption("Decoded TIMESTAMP_NS value buffer is null");
    }
    auto unit = ParquetTimeUnit::MICROS;
    if (view.time_unit == DecodedTimeUnit::MILLIS) {
        unit = ParquetTimeUnit::MILLIS;
    } else if (view.time_unit == DecodedTimeUnit::NANOS) {
        unit = ParquetTimeUnit::NANOS;
    }
    auto& data = assert_cast<ColumnTimeStampNs&>(column).get_data();
    const auto old_size = data.size();
    for (int64_t row = 0; row < view.row_count; ++row) {
        if (decoded_column_view_row_is_null(view, row)) {
            data.emplace_back();
            continue;
        }
        int64_t nanos;
        auto status =
                view.value_kind == DecodedValueKind::INT96
                        ? parquet_int96_timestamp_nanos(
                                  unaligned_load<ParquetInt96Timestamp>(
                                          view.values + row * sizeof(ParquetInt96Timestamp)),
                                  &nanos)
                        : parquet_timestamp_nanos(
                                  unit,
                                  unaligned_load<int64_t>(view.values + row * sizeof(int64_t)),
                                  &nanos);
        if (!status.ok()) {
            if (decoded_column_view_can_null_on_conversion_failure(view)) {
                decoded_column_view_insert_null_on_conversion_failure(column, view, row);
                continue;
            }
            data.resize(old_size);
            return status;
        }
        data.emplace_back(nanos);
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::read_column_from_orc(IColumn& column,
                                                      const OrcDecodedColumnView& view) const {
    const auto& batch = assert_cast<const orc::TimestampVectorBatch&>(*view.batch);
    auto& data = assert_cast<ColumnTimeStampNs&>(column).get_data();
    const auto old_size = data.size();
    const auto rows = orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows);
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.timestamp_context != nullptr);
    for (size_t row = 0; row < rows; ++row) {
        const auto source = orc_serde_utils::orc_source_row_at(row, view.selected_rows);
        if (orc_serde_utils::orc_row_is_null(batch, source)) {
            data.emplace_back();
            continue;
        }
        const auto nanos = batch.nanoseconds[source];
        if (nanos < 0 || nanos >= TimeStampNsValue::NANOS_PER_SECOND) {
            data.resize(old_size);
            return Status::DataQualityError("Invalid ORC timestamp nanoseconds: {}", nanos);
        }
        DateV2Value<DateTimeV2ValueType> civil;
        const int64_t seconds = batch.data[source];
        const auto timezone = view.timestamp_context->timezone_for(*view.file_type, seconds);
        auto status = orc_serde_utils::orc_timestamp_to_datetime(seconds, nanos / 1000, timezone,
                                                                 false, &civil);
        TimeStampNsValue value;
        if (!status.ok() || !value.from_datetime(civil, nanos % 1000)) {
            data.resize(old_size);
            return Status::DataQualityError("ORC timestamp is outside the TIMESTAMP_NS range");
        }
        data.push_back(value);
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::write_column_to_arrow(const IColumn& column,
                                                       const NullMap* null_map,
                                                       arrow::ArrayBuilder* array_builder,
                                                       int64_t start, int64_t end,
                                                       const cctz::time_zone&) const {
    const auto& data = assert_cast<const ColumnTimeStampNs&>(column).get_data();
    auto& builder = assert_cast<arrow::TimestampBuilder&>(*array_builder);
    const auto timestamp_type =
            std::static_pointer_cast<arrow::TimestampType>(array_builder->type());
    int64_t nanos_per_unit = 0;
    RETURN_IF_ERROR(get_nanos_per_arrow_timestamp_unit(timestamp_type->unit(), &nanos_per_unit));

    for (int64_t i = start; i < end; ++i) {
        if (null_map != nullptr && (*null_map)[i]) {
            RETURN_IF_ERROR(checkArrowStatus(builder.AppendNull(), column, builder));
            continue;
        }

        const int64_t epoch_nanos = data[i].epoch_nanos();
        // The default Arrow schema uses NANO. If a caller supplies a coarser timestamp schema,
        // accept it only when conversion is exact instead of silently discarding nanoseconds.
        if (epoch_nanos % nanos_per_unit != 0) {
            return Status::InvalidArgument(
                    "TIMESTAMP_NS value {} cannot be represented exactly as Arrow timestamp unit "
                    "{}",
                    epoch_nanos, static_cast<int>(timestamp_type->unit()));
        }
        RETURN_IF_ERROR(
                checkArrowStatus(builder.Append(epoch_nanos / nanos_per_unit), column, builder));
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::read_column_from_arrow(IColumn& column,
                                                        const arrow::Array* arrow_array,
                                                        int64_t start, int64_t end,
                                                        const cctz::time_zone&) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_array_range(*arrow_array, start, end);
    }
    if (arrow_array->type_id() != arrow::Type::TIMESTAMP) {
        return Status::InvalidArgument("Cannot convert Arrow type {} to TIMESTAMP_NS",
                                       arrow_array->type()->name());
    }

    const auto* timestamp_array = assert_cast<const arrow::TimestampArray*>(arrow_array);
    if (config::enable_arrow_input_validation) {
        check_arrow_fixed_width_buffer(*timestamp_array, sizeof(arrow::TimestampArray::value_type));
    }
    const auto timestamp_type = std::static_pointer_cast<arrow::TimestampType>(arrow_array->type());
    int64_t nanos_per_unit = 0;
    RETURN_IF_ERROR(get_nanos_per_arrow_timestamp_unit(timestamp_type->unit(), &nanos_per_unit));

    auto& data = assert_cast<ColumnTimeStampNs&>(column).get_data();
    const auto* raw_values = reinterpret_cast<const uint8_t*>(timestamp_array->raw_values());
    for (int64_t i = start; i < end; ++i) {
        // Nullable SerDe has already copied the validity bitmap. Avoid converting the unspecified
        // payload of a null Arrow slot, which could otherwise produce a spurious overflow error.
        if (timestamp_array->IsNull(i)) {
            data.emplace_back();
            continue;
        }

        const int64_t value = unaligned_load<int64_t>(raw_values + i * sizeof(int64_t));
        int64_t epoch_nanos = 0;
        if (__builtin_mul_overflow(value, nanos_per_unit, &epoch_nanos)) {
            return Status::DataQualityError(
                    "Arrow timestamp {} in unit {} is outside the TIMESTAMP_NS range", value,
                    static_cast<int>(timestamp_type->unit()));
        }
        data.emplace_back(epoch_nanos);
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::write_column_to_mysql_binary(const IColumn& column,
                                                              MysqlRowBinaryBuffer& row_buffer,
                                                              int64_t row_idx, bool col_const,
                                                              const FormatOptions& options) const {
    const auto& data = assert_cast<const ColumnTimeStampNs&>(column).get_data();
    const auto index = index_check_const(row_idx, col_const);
    const auto value = TimeStampNsValue(data[index]).to_string();
    if (row_buffer.push_string(value.data(), value.size()) != 0) {
        return Status::InternalError("pack MySQL TIMESTAMP_NS buffer failed");
    }
    return Status::OK();
}

Status DataTypeTimeStampNsSerDe::write_column_to_orc(const std::string& timezone,
                                                     const IColumn& column, const NullMap* null_map,
                                                     orc::ColumnVectorBatch* orc_col_batch,
                                                     int64_t start, int64_t end, Arena& arena,
                                                     const FormatOptions& options) const {
    const auto& data = assert_cast<const ColumnTimeStampNs&>(column).get_data();
    auto& batch = assert_cast<orc::TimestampVectorBatch&>(*orc_col_batch);
    for (int64_t row = start; row < end; ++row) {
        if (batch.notNull[row] == 0) {
            continue;
        }
        int64_t seconds;
        auto civil = data[row].to_datetime();
        if (!civil.unix_timestamp(&seconds, timezone)) {
            return Status::DataQualityError("Cannot convert TIMESTAMP_NS to ORC timestamp");
        }
        const auto nanos = data[row].nanosecond();
        // Match the other timestamp writers: ORC-645 aliases these fractions across the epoch.
        if (seconds == -1 && nanos >= 1000000) {
            return Status::NotSupported(
                    "ORC cannot represent pre-epoch timestamp fractions in [-0.999, 0) "
                    "seconds without data loss; use Parquet for these values");
        }
        batch.data[row] = seconds;
        batch.nanoseconds[row] = nanos;
    }
    batch.numElements = end - start;
    return Status::OK();
}

void DataTypeTimeStampNsSerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                        ColumnString::Chars& chars,
                                                        int64_t row_num) const {
    const auto type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS);
    constexpr auto scale = static_cast<uint8_t>(9);
    const auto value = assert_cast<const ColumnTimeStampNs&>(src_column).get_element(row_num);
    const size_t old_size = chars.size();
    chars.resize(old_size + sizeof(type) + sizeof(scale) + sizeof(value));
    memcpy(chars.data() + old_size, &type, sizeof(type));
    memcpy(chars.data() + old_size + sizeof(type), &scale, sizeof(scale));
    memcpy(chars.data() + old_size + sizeof(type) + sizeof(scale), &value, sizeof(value));
}

std::string DataTypeTimeStampNsSerDe::to_olap_string(const Field& field) const {
    return field.get<TYPE_TIMESTAMP_NS>().to_string();
}

Status DataTypeTimeStampNsSerDe::from_olap_string(const std::string& str, Field& field,
                                                  const FormatOptions& options) const {
    TimeStampNsValue value;
    RETURN_IF_ERROR(parse_timestamp_ns(StringRef(str.data(), str.size()), &value));
    field = Field::create_field<TYPE_TIMESTAMP_NS>(value);
    return Status::OK();
}

template Status DataTypeTimeStampNsSerDe::from_int_batch<DataTypeInt8>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_batch<DataTypeInt16>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_batch<DataTypeInt32>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_batch<DataTypeInt64>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_batch<DataTypeInt128>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_strict_mode_batch<DataTypeInt8>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_strict_mode_batch<DataTypeInt16>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_strict_mode_batch<DataTypeInt32>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_strict_mode_batch<DataTypeInt64>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_int_strict_mode_batch<DataTypeInt128>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_float_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_float_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_float_strict_mode_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_float_strict_mode_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_strict_mode_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_strict_mode_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_strict_mode_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_strict_mode_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeStampNsSerDe::from_decimal_strict_mode_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;

} // namespace doris
