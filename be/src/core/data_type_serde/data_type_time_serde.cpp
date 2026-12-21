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

#include "core/data_type_serde/data_type_time_serde.h"

#include <arrow/array.h>
#include <arrow/type.h>

#include <cmath>
#include <limits>

#include "common/config.h"
#include "core/column/column_execute_util.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/data_type_serde/parquet_decode_source.h"
#include "core/value/time_value.h"
#include "exprs/function/cast/cast_base.h"
#include "exprs/function/cast/cast_to_time_impl.hpp"
#include "util/unaligned.h"

namespace doris {
namespace {

TimeValue::TimeType read_time_decoded_value(const DecodedColumnView& view, int64_t row) {
    int64_t micros = 0;
    if (view.value_kind == DecodedValueKind::INT32) {
        const auto* values = reinterpret_cast<const int32_t*>(view.values);
        micros = static_cast<int64_t>(values[row]) * 1000;
    } else {
        const auto* values = reinterpret_cast<const int64_t*>(view.values);
        micros = values[row];
        if (view.time_unit == DecodedTimeUnit::MILLIS) {
            micros *= 1000;
        } else if (view.time_unit == DecodedTimeUnit::NANOS) {
            micros /= 1000;
        }
    }
    const bool negative = micros < 0;
    const int64_t abs_micros = std::abs(micros);
    return TimeValue::make_time(
            abs_micros / TimeValue::ONE_HOUR_MICROSECONDS,
            (abs_micros % TimeValue::ONE_HOUR_MICROSECONDS) / TimeValue::ONE_MINUTE_MICROSECONDS,
            (abs_micros % TimeValue::ONE_MINUTE_MICROSECONDS) / TimeValue::ONE_SECOND_MICROSECONDS,
            abs_micros % TimeValue::ONE_SECOND_MICROSECONDS, negative);
}

class TimeV2ParquetConsumer final : public ParquetFixedValueConsumer {
public:
    TimeV2ParquetConsumer(IColumn& column, const ParquetDecodeContext& context,
                          ParquetMaterializationState* state = nullptr)
            : _data(assert_cast<ColumnTimeV2&>(column).get_data()),
              _context(context),
              _state(state) {}

    TimeV2ParquetConsumer(ColumnTimeV2::Container& data, const ParquetDecodeContext& context,
                          ParquetMaterializationState* state = nullptr)
            : _data(data), _context(context), _state(state) {}

    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        const size_t old_size = _data.size();
        _data.resize(old_size + num_values);
        for (size_t row = 0; row < num_values; ++row) {
            int64_t raw_value;
            if (_context.physical_type == ParquetPhysicalType::INT32) {
                DORIS_CHECK_EQ(value_width, sizeof(int32_t));
                raw_value = unaligned_load<int32_t>(values + row * sizeof(int32_t));
            } else {
                DORIS_CHECK(_context.physical_type == ParquetPhysicalType::INT64);
                DORIS_CHECK_EQ(value_width, sizeof(int64_t));
                raw_value = unaligned_load<int64_t>(values + row * sizeof(int64_t));
            }

            int64_t units_per_day;
            if (_context.time_unit == ParquetTimeUnit::MILLIS) {
                units_per_day = 86400000;
            } else if (_context.time_unit == ParquetTimeUnit::MICROS) {
                units_per_day = 86400000000;
            } else {
                DORIS_CHECK(_context.time_unit == ParquetTimeUnit::NANOS);
                units_per_day = 86400000000000;
            }
            // Validate the declared carrier before rescaling: truncating nanoseconds first could
            // turn a value at or beyond 24:00:00 into an apparently valid TIMEV2 value.
            if (raw_value < 0 || raw_value >= units_per_day) {
                if (_state != nullptr && _state->mark_conversion_failure(old_size + row)) {
                    _data[old_size + row] = TimeValue::TimeType();
                    continue;
                }
                _data.resize(old_size);
                return Status::DataQualityError(
                        "Parquet TIME value {} is outside the one-day domain", raw_value);
            }
            int64_t micros = raw_value;
            if (_context.time_unit == ParquetTimeUnit::MILLIS) {
                micros *= 1000;
            } else if (_context.time_unit == ParquetTimeUnit::NANOS) {
                micros /= 1000;
            }
            // Doris TIMEV2 stores signed microseconds in a double. Splitting into calendar fields
            // and immediately recombining them is an identity operation with several divisions.
            _data[old_size + row] = static_cast<TimeValue::TimeType>(micros);
        }
        return Status::OK();
    }

private:
    ColumnTimeV2::Container& _data;
    const ParquetDecodeContext& _context;
    ParquetMaterializationState* _state;
};

class RejectTimeV2BinaryConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef* values, size_t num_values) override {
        return Status::NotSupported("Binary Parquet values cannot be materialized as TIMEV2");
    }
};

class TimeV2PredicateParquetConsumer final : public ParquetFixedValueConsumer {
public:
    TimeV2PredicateParquetConsumer(const ParquetDecodeContext& context, bool enable_strict_mode,
                                   ParquetLogicalValueConsumer& consumer,
                                   ColumnTimeV2::Container& logical_values,
                                   IColumn::Filter& conversion_nulls)
            : _context(context),
              _enable_strict_mode(enable_strict_mode),
              _consumer(consumer),
              _logical_values(logical_values),
              _conversion_nulls(conversion_nulls) {}

    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        _logical_values.clear();
        _conversion_nulls.clear();
        _conversion_nulls.resize_fill(num_values, 0);
        ParquetMaterializationState state;
        state.enable_strict_mode = _enable_strict_mode;
        state.conversion_failure_null_map = &_conversion_nulls;
        TimeV2ParquetConsumer converter(_logical_values, _context, &state);
        RETURN_IF_ERROR(converter.consume(values, num_values, value_width));
        return _consumer.consume(reinterpret_cast<const uint8_t*>(_logical_values.data()),
                                 num_values, sizeof(TimeValue::TimeType), _conversion_nulls.data());
    }

private:
    const ParquetDecodeContext& _context;
    bool _enable_strict_mode;
    ParquetLogicalValueConsumer& _consumer;
    ColumnTimeV2::Container& _logical_values;
    IColumn::Filter& _conversion_nulls;
};

} // namespace

Status DataTypeTimeV2SerDe::write_column_to_mysql_binary(const IColumn& column,
                                                         MysqlRowBinaryBuffer& result,
                                                         int64_t row_idx, bool col_const,
                                                         const FormatOptions& options) const {
    const auto& data = assert_cast<const ColumnTimeV2&>(column).get_data();
    const auto col_index = index_check_const(row_idx, col_const);
    if (UNLIKELY(0 != result.push_timev2(data[col_index], _scale))) {
        return Status::InternalError("pack mysql buffer failed.");
    }
    return Status::OK();
}

// NOLINTBEGIN(readability-function-size)
// NOLINTBEGIN(readability-function-cognitive-complexity)
Status DataTypeTimeV2SerDe::from_string_batch(const ColumnPtr& col_str, ColumnNullable& col_res,
                                              const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    auto& col_data = assert_cast<ColumnTimeV2&>(col_res.get_nested_column());
    auto& col_nullmap = col_res.get_null_map_column();
    size_t row = str_view.size();
    col_res.resize(row);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnTimeV2::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        TimeValue::TimeType res;
        // set false to `is_strict`, it will not set error code cuz we dont need then speed up the process.
        // then we rely on return value to check success.
        // return value only represent OK or InvalidArgument for other error(like InternalError) in parser, MUST throw
        // Exception!
        if (!CastToTimeV2::from_string_non_strict_mode(str, res, options.timezone, _scale, params))
                [[unlikely]] {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = 0;
        } else {
            col_nullmap.get_data()[i] = false;
            col_data.get_data()[i] = res;
        }
    }
    return Status::OK();
}

Status DataTypeTimeV2SerDe::from_string_strict_mode_batch(const ColumnPtr& col_str,
                                                          IColumn& col_res,
                                                          const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    size_t row = str_view.size();
    col_res.resize(row);
    auto& col_data = assert_cast<ColumnTimeV2&>(col_res);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeV2::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        TimeValue::TimeType res;
        CastToTimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(str, res, options.timezone,
                                                                         _scale, params);
        // only after we called something with `IS_STRICT = true`, params.status will be set
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to time failed: ", str.to_string_view()));
            return params.status;
        }

        col_data.get_data()[i] = res;
    }
    return Status::OK();
}

Status DataTypeTimeV2SerDe::from_string(StringRef& str, IColumn& column,
                                        const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnTimeV2&>(column);
    CastParameters params {.status = Status::OK(), .is_strict = false};
    // set false to `is_strict`, it will not set error code cuz we dont need then speed up the process.
    // then we rely on return value to check success.
    // return value only represent OK or InvalidArgument for other error(like InternalError) in parser, MUST throw
    // Exception!
    TimeValue::TimeType res;
    if (!CastToTimeV2::from_string_non_strict_mode(str, res, options.timezone, _scale, params))
            [[unlikely]] {
        return Status::InvalidArgument("parse timev2 fail, string: '{}'", str.to_string());
    }
    col_data.insert_value(res);
    return Status::OK();
}

Status DataTypeTimeV2SerDe::from_olap_string(const std::string& str, Field& field,
                                             const FormatOptions& options) const {
    CastParameters params {.status = Status::OK(), .is_strict = false};
    // set false to `is_strict`, it will not set error code cuz we dont need then speed up the process.
    // then we rely on return value to check success.
    // return value only represent OK or InvalidArgument for other error(like InternalError) in parser, MUST throw
    // Exception!
    TimeValue::TimeType res;
    if (!CastToTimeV2::from_string_non_strict_mode(StringRef(str), res, options.timezone, _scale,
                                                   params)) [[unlikely]] {
        return Status::InvalidArgument("parse timev2 fail, string: '{}'", str);
    }
    field = Field::create_field<TYPE_TIMEV2>(std::move(res));
    return Status::OK();
}

Status DataTypeTimeV2SerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                    const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnTimeV2&>(column);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    TimeValue::TimeType res;
    CastToTimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(str, res, options.timezone,
                                                                     _scale, params);
    // only after we called something with `IS_STRICT = true`, params.status will be set
    if (!params.status.ok()) [[unlikely]] {
        params.status.prepend(fmt::format("parse {} to time failed: ", str.to_string_view()));
        return params.status;
    }

    col_data.insert_value(res);
    return Status::OK();
}

Status DataTypeTimeV2SerDe::read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array,
                                                   int64_t start, int64_t end,
                                                   const cctz::time_zone&) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_array_range(*arrow_array, start, end);
    }
    auto& data = assert_cast<ColumnTimeV2&>(column).get_data();
    if (arrow_array->type_id() == arrow::Type::DOUBLE) {
        constexpr int64_t max_micros = TimeValue::MAX_TIME + TimeValue::ONE_SECOND_MICROSECONDS - 1;
        const auto* time_array = dynamic_cast<const arrow::DoubleArray*>(arrow_array);
        if (time_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow DoubleArray, got {}",
                                           arrow_array->type()->name());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_fixed_width_buffer(*time_array, sizeof(arrow::DoubleArray::value_type));
        }
        for (int64_t row = start; row < end; ++row) {
            if (time_array->IsNull(row)) {
                data.emplace_back(0);
                continue;
            }
            const double micros = time_array->Value(row);
            if (!std::isfinite(micros) || std::abs(micros) > max_micros) {
                return Status::InvalidArgument(
                        "Arrow TIMEV2 microseconds must be finite and within the Doris TIME range: "
                        "row={}, value={}",
                        row, micros);
            }
            if (std::trunc(micros) != micros) {
                return Status::InvalidArgument(
                        "Arrow TIMEV2 value must contain whole microseconds: row={}, value={}", row,
                        micros);
            }
            const int64_t rounded = TimeValue::round_time(micros, _scale);
            if (std::abs(rounded) > max_micros) {
                return Status::InvalidArgument(
                        "Arrow TIMEV2 value exceeds the Doris TIME range after rounding: "
                        "row={}, value={}, scale={}",
                        row, micros, _scale);
            }
            data.emplace_back(rounded);
        }
        return Status::OK();
    }
    if (arrow_array->type_id() == arrow::Type::TIME32) {
        const auto* time_array = dynamic_cast<const arrow::Time32Array*>(arrow_array);
        if (time_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow Time32Array, got {}",
                                           arrow_array->type()->name());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_fixed_width_buffer(*time_array, sizeof(arrow::Time32Array::value_type));
        }
        const auto type = std::static_pointer_cast<arrow::Time32Type>(arrow_array->type());
        int64_t micros_per_unit = 0;
        int64_t units_per_day = 0;
        switch (type->unit()) {
        case arrow::TimeUnit::SECOND:
            micros_per_unit = TimeValue::ONE_SECOND_MICROSECONDS;
            units_per_day = 24 * 60 * 60;
            break;
        case arrow::TimeUnit::MILLI:
            micros_per_unit = 1000;
            units_per_day = 24 * 60 * 60 * 1000;
            break;
        default:
            return Status::InvalidArgument("Unsupported Arrow Time32 unit: {}", type->unit());
        }
        for (int64_t row = start; row < end; ++row) {
            if (time_array->IsNull(row)) {
                data.emplace_back(0);
                continue;
            }
            const int64_t value = time_array->Value(row);
            if (value < 0 || value >= units_per_day) {
                return Status::InvalidArgument(
                        "Arrow Time32 value is outside the time-of-day range: row={}, value={}",
                        row, value);
            }
            data.emplace_back(static_cast<TimeValue::TimeType>(value * micros_per_unit));
        }
        return Status::OK();
    }

    if (arrow_array->type_id() == arrow::Type::TIME64) {
        const auto* time_array = dynamic_cast<const arrow::Time64Array*>(arrow_array);
        if (time_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow Time64Array, got {}",
                                           arrow_array->type()->name());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_fixed_width_buffer(*time_array, sizeof(arrow::Time64Array::value_type));
        }
        const auto type = std::static_pointer_cast<arrow::Time64Type>(arrow_array->type());
        int64_t units_per_day = 0;
        switch (type->unit()) {
        case arrow::TimeUnit::MICRO:
            units_per_day = 24LL * 60 * 60 * TimeValue::ONE_SECOND_MICROSECONDS;
            break;
        case arrow::TimeUnit::NANO:
            units_per_day = 24LL * 60 * 60 * 1000 * TimeValue::ONE_SECOND_MICROSECONDS;
            break;
        default:
            return Status::InvalidArgument("Unsupported Arrow Time64 unit: {}", type->unit());
        }
        for (int64_t row = start; row < end; ++row) {
            if (time_array->IsNull(row)) {
                data.emplace_back(0);
                continue;
            }
            const int64_t value = time_array->Value(row);
            if (value < 0 || value >= units_per_day) {
                return Status::InvalidArgument(
                        "Arrow Time64 value is outside the time-of-day range: row={}, value={}",
                        row, value);
            }
            const int64_t micros = type->unit() == arrow::TimeUnit::NANO ? value / 1000 : value;
            data.emplace_back(static_cast<TimeValue::TimeType>(micros));
        }
        return Status::OK();
    }

    return Status::InvalidArgument("Expected Arrow DoubleArray, Time32Array or Time64Array, got {}",
                                   arrow_array->type()->name());
}

Status DataTypeTimeV2SerDe::read_column_from_decoded_values(IColumn& column,
                                                            const DecodedColumnView& view) const {
    if (view.value_kind != DecodedValueKind::INT32 && view.value_kind != DecodedValueKind::INT64) {
        return decoded_column_view_handle_conversion_failure(
                column, view,
                Status::NotSupported("TIMEV2 decoded reader expects INT32 or INT64 source"));
    }
    if (view.values == nullptr && decoded_column_view_has_non_null_value(view)) {
        return Status::Corruption("Decoded value buffer is null for {}", column.get_name());
    }
    auto& data = assert_cast<ColumnTimeV2&>(column).get_data();
    for (int64_t row = 0; row < view.row_count; ++row) {
        if (decoded_column_view_row_is_null(view, row)) {
            data.push_back(TimeValue::TimeType());
            continue;
        }
        data.push_back(read_time_decoded_value(view, row));
    }
    return Status::OK();
}

Status DataTypeTimeV2SerDe::read_parquet_dictionary(IColumn& column, ParquetDecodeSource& source,
                                                    const ParquetDecodeContext& context) const {
    TimeV2ParquetConsumer consumer(column, context);
    RejectTimeV2BinaryConsumer binary_consumer;
    return source.decode_dictionary(consumer, binary_consumer);
}

Status DataTypeTimeV2SerDe::read_column_from_parquet(IColumn& column, ParquetDecodeSource& source,
                                                     const ParquetDecodeContext& context,
                                                     size_t num_values,
                                                     ParquetMaterializationState& state) const {
    if ((context.physical_type != ParquetPhysicalType::INT32 &&
         context.physical_type != ParquetPhysicalType::INT64) ||
        context.logical_type != ParquetLogicalType::TIME) {
        return Status::NotSupported("TIMEV2 expects Parquet TIME stored as INT32 or INT64");
    }
    TimeV2ParquetConsumer consumer(column, context, &state);
    if (context.encoding != ParquetValueEncoding::DICTIONARY) {
        return source.decode_fixed_values(num_values, consumer);
    }
    if (state.dictionary_generation != source.dictionary_generation()) {
        state.typed_dictionary = column.clone_empty();
        auto* output_null_map = state.begin_dictionary_conversion(source.dictionary_size());
        TimeV2ParquetConsumer dictionary_consumer(*state.typed_dictionary, context, &state);
        RejectTimeV2BinaryConsumer binary_consumer;
        const Status dictionary_status =
                source.decode_dictionary(dictionary_consumer, binary_consumer);
        state.end_dictionary_conversion(output_null_map);
        RETURN_IF_ERROR(dictionary_status);
        DORIS_CHECK_EQ(state.typed_dictionary->size(), source.dictionary_size());
        state.dictionary_generation = source.dictionary_generation();
    }
    return state.materialize_dictionary(column, source, num_values);
}

bool DataTypeTimeV2SerDe::supports_parquet_raw_predicate(
        const ParquetDecodeContext& context) const {
    return context.encoding != ParquetValueEncoding::DICTIONARY &&
           (context.physical_type == ParquetPhysicalType::INT32 ||
            context.physical_type == ParquetPhysicalType::INT64) &&
           context.logical_type == ParquetLogicalType::TIME;
}

Status DataTypeTimeV2SerDe::read_parquet_raw_predicate(
        ParquetDecodeSource& source, const ParquetDecodeContext& context, size_t num_values,
        bool enable_strict_mode, ParquetLogicalValueConsumer& consumer) const {
    if (!supports_parquet_raw_predicate(context)) {
        return Status::NotSupported("Unsupported Parquet raw predicate conversion for TIMEV2");
    }
    TimeV2PredicateParquetConsumer predicate_consumer(context, enable_strict_mode, consumer,
                                                      _parquet_predicate_values,
                                                      _parquet_predicate_nulls);
    return source.decode_fixed_values(num_values, predicate_consumer);
}

template <typename IntDataType>
Status DataTypeTimeV2SerDe::from_int_batch(const ColumnPtr& int_col,
                                           ColumnNullable& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnTimeV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = int_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnTimeV2::default_value();
            continue;
        }
        TimeValue::TimeType val = 0;
        if (CastToTimeV2::from_integer<DatelikeParseMode::NON_STRICT>(int_view.value_at(i), val,
                                                                      params)) [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = 0;
        }
    }
    return Status::OK();
}

template <typename IntDataType>
Status DataTypeTimeV2SerDe::from_int_strict_mode_batch(const ColumnPtr& int_col,
                                                       IColumn& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnTimeV2&>(target_col);
    const size_t rows = int_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeV2::default_value();
            continue;
        }
        const auto elem = int_view.value_at(i);
        TimeValue::TimeType val = 0;
        CastToTimeV2::from_integer<DatelikeParseMode::STRICT>(elem, val, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to time failed: ", elem));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeTimeV2SerDe::from_float_batch(const ColumnPtr& float_col,
                                             ColumnNullable& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnTimeV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = float_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnTimeV2::default_value();
            continue;
        }
        TimeValue::TimeType val = 0;
        if (CastToTimeV2::from_float<DatelikeParseMode::NON_STRICT>(float_view.value_at(i), val,
                                                                    _scale, params)) [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = 0;
        }
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeTimeV2SerDe::from_float_strict_mode_batch(const ColumnPtr& float_col,
                                                         IColumn& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnTimeV2&>(target_col);
    const size_t rows = float_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeV2::default_value();
            continue;
        }
        const auto elem = float_view.value_at(i);
        TimeValue::TimeType val = 0;
        CastToTimeV2::from_float<DatelikeParseMode::STRICT>(elem, val, _scale, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to time failed: ", elem));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeTimeV2SerDe::from_decimal_batch(const ColumnPtr& decimal_col,
                                               ColumnNullable& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnTimeV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = decimal_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnTimeV2::default_value();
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
        TimeValue::TimeType val = 0;
        if (CastToTimeV2::from_decimal<DatelikeParseMode::NON_STRICT>(
                    raw / scale_multiplier, raw % scale_multiplier, scale, val, _scale, params))
                [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = 0;
        }
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeTimeV2SerDe::from_decimal_strict_mode_batch(const ColumnPtr& decimal_col,
                                                           IColumn& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnTimeV2&>(target_col);
    const size_t rows = decimal_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeV2::default_value();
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
        TimeValue::TimeType val = 0;
        CastToTimeV2::from_decimal<DatelikeParseMode::STRICT>(int_part, frac_part, scale, val,
                                                              _scale, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {}.{} to time failed: ", int_part, frac_part));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}
// NOLINTEND(readability-function-cognitive-complexity)
// NOLINTEND(readability-function-size)

// instantiation of template functions
template Status DataTypeTimeV2SerDe::from_int_batch<DataTypeInt8>(const ColumnPtr& int_col,
                                                                  ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_batch<DataTypeInt16>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_batch<DataTypeInt32>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_batch<DataTypeInt64>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_batch<DataTypeInt128>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt8>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt16>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt32>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt64>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt128>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_float_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_float_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_float_strict_mode_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_float_strict_mode_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;

} // namespace doris
