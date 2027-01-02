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

#include "core/data_type_serde/data_type_datetimev2_serde.h"

#include <arrow/builder.h>
#include <cctz/time_zone.h>

#include <chrono> // IWYU pragma: keep
#include <cstdint>

#include "common/config.h"
#include "common/status.h"
#include "core/column/column_const.h"
#include "core/column/column_execute_util.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/bson_value_view.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/orc_timestamp_decode_context.h"
#include "core/data_type_serde/parquet_decode_source.h"
#include "core/data_type_serde/parquet_timestamp.h"
#include "core/types.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/cast/cast_to_datetimev2_impl.hpp"
#include "exprs/function/cast/cast_to_string.h"
#include "util/unaligned.h"

enum {
    DIVISOR_FOR_SECOND = 1,
    DIVISOR_FOR_MILLI = 1000,
    DIVISOR_FOR_MICRO = 1000000,
    DIVISOR_FOR_NANO = 1000000000
};

namespace doris {
static const int64_t micro_to_nano_second = 1000;

namespace {

Status decode_timestamp_orc_values(IColumn& nested_column, const OrcDecodedColumnView& orc_view) {
    const auto* orc_batch = dynamic_cast<const ::orc::TimestampVectorBatch*>(orc_view.batch);
    if (orc_batch == nullptr) {
        return Status::InternalError("Unexpected ORC timestamp batch type {}",
                                     orc_view.batch->toString());
    }
    auto& data = assert_cast<ColumnDateTimeV2&>(nested_column).get_data();
    const size_t old_data_size = data.size();
    const auto output_rows =
            orc_serde_utils::orc_decode_row_count(orc_view.rows, orc_view.selected_rows);
    data.resize(old_data_size + output_rows);
    for (size_t row = 0; row < output_rows; ++row) {
        const auto source_row = orc_serde_utils::orc_source_row_at(row, orc_view.selected_rows);
        if (orc_serde_utils::orc_row_is_null(*orc_view.batch, source_row)) {
            data[old_data_size + row] = DateV2Value<DateTimeV2ValueType> {};
            continue;
        }
        auto& value =
                reinterpret_cast<DateV2Value<DateTimeV2ValueType>&>(data[old_data_size + row]);
        const int64_t seconds = orc_batch->data[source_row];
        orc_serde_utils::RoundedOrcTimestamp timestamp;
        auto status = orc_serde_utils::round_orc_timestamp_to_microseconds(
                seconds, orc_batch->nanoseconds[source_row], &timestamp);
        if (!status.ok()) {
            data.resize(old_data_size);
            return status;
        }
        const bool is_timestamp_instant =
                orc_view.file_type->getKind() == ::orc::TypeKind::TIMESTAMP_INSTANT;
        // Instant carry precedes timezone conversion; plain TIMESTAMP carry stays in civil time
        // so rounding cannot jump across a daylight-saving gap or fold.
        status = orc_serde_utils::orc_timestamp_to_datetime(
                is_timestamp_instant ? timestamp.seconds : seconds, timestamp.microseconds,
                orc_view.timestamp_context->timezone_for(*orc_view.file_type, seconds),
                !is_timestamp_instant && timestamp.carry, &value);
        if (!status.ok()) {
            data.resize(old_data_size);
            return status;
        }
    }
    return Status::OK();
}

Status append_datetimev2_from_epoch_micros(ColumnDateTimeV2::Container& data,
                                           int64_t timestamp_micros) {
    static constexpr int64_t MICROS_PER_SECOND = 1000000;
    static constexpr int64_t MICROS_PER_MINUTE = MICROS_PER_SECOND * 60;
    static constexpr int64_t MICROS_PER_HOUR = MICROS_PER_MINUTE * 60;
    static constexpr int64_t MICROS_PER_DAY = MICROS_PER_HOUR * 24;

    int64_t days_since_epoch = timestamp_micros / MICROS_PER_DAY;
    int64_t micros_of_day = timestamp_micros % MICROS_PER_DAY;
    if (micros_of_day < 0) {
        micros_of_day += MICROS_PER_DAY;
        --days_since_epoch;
    }

    // Parquet uses Gregorian epoch days, including 0000-02-29, which Doris cannot represent.
    const int64_t daynr = epoch_days_to_daynr(days_since_epoch);
    if (daynr == 0) {
        return Status::DataQualityError(
                "Decoded DATETIMEV2 timestamp is out of range: micros={}, daynr={}",
                timestamp_micros, daynr);
    }

    DateV2Value<DateTimeV2ValueType> datetime_value;
    if (!datetime_value.get_date_from_daynr(static_cast<uint64_t>(daynr))) {
        return Status::DataQualityError(
                "Decoded DATETIMEV2 timestamp is out of range: micros={}, daynr={}",
                timestamp_micros, daynr);
    }

    const auto hour = static_cast<uint8_t>(micros_of_day / MICROS_PER_HOUR);
    micros_of_day %= MICROS_PER_HOUR;
    const auto minute = static_cast<uint8_t>(micros_of_day / MICROS_PER_MINUTE);
    micros_of_day %= MICROS_PER_MINUTE;
    const auto second = static_cast<uint16_t>(micros_of_day / MICROS_PER_SECOND);
    const auto microsecond = static_cast<uint32_t>(micros_of_day % MICROS_PER_SECOND);
    datetime_value.unchecked_set_time(datetime_value.year(), datetime_value.month(),
                                      datetime_value.day(), hour, minute, second, microsecond);
    data.push_back(datetime_value);
    return Status::OK();
}

Status append_datetimev2_from_utc_epoch_micros(ColumnDateTimeV2::Container& data,
                                               int64_t timestamp_micros,
                                               const cctz::time_zone& timezone) {
    static constexpr int64_t MICROS_PER_SECOND = 1000000;

    int64_t epoch_seconds = timestamp_micros / MICROS_PER_SECOND;
    int64_t micros_of_second = timestamp_micros % MICROS_PER_SECOND;
    if (micros_of_second < 0) {
        micros_of_second += MICROS_PER_SECOND;
        --epoch_seconds;
    }

    DateV2Value<DateTimeV2ValueType> datetime_value;
    datetime_value.from_unixtime(epoch_seconds, timezone);
    datetime_value.set_microsecond(static_cast<uint32_t>(micros_of_second));
    if (!datetime_value.is_valid_date()) {
        return Status::DataQualityError(
                "Decoded DATETIMEV2 timestamp is outside the target timezone range: micros={}",
                timestamp_micros);
    }
    data.push_back(datetime_value);
    return Status::OK();
}

ParquetTimeUnit decoded_parquet_time_unit(const DecodedColumnView& view) {
    if (view.time_unit == DecodedTimeUnit::MILLIS) {
        return ParquetTimeUnit::MILLIS;
    }
    if (view.time_unit == DecodedTimeUnit::NANOS) {
        return ParquetTimeUnit::NANOS;
    }
    return ParquetTimeUnit::MICROS;
}

class DateTimeV2ParquetConsumer final : public ParquetFixedValueConsumer {
public:
    DateTimeV2ParquetConsumer(IColumn& column, const ParquetDecodeContext& context,
                              ParquetMaterializationState* state = nullptr)
            : DateTimeV2ParquetConsumer(assert_cast<ColumnDateTimeV2&>(column).get_data(), context,
                                        state) {}

    DateTimeV2ParquetConsumer(ColumnDateTimeV2::Container& data,
                              const ParquetDecodeContext& context,
                              ParquetMaterializationState* state = nullptr)
            : _data(data), _context(context), _state(state) {}

    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        const size_t old_size = _data.size();
        static const auto utc_timezone = cctz::utc_time_zone();
        const auto& timezone = _context.timezone == nullptr ? utc_timezone : *_context.timezone;
        for (size_t row = 0; row < num_values; ++row) {
            int64_t timestamp_micros;
            Status status;
            if (_context.physical_type == ParquetPhysicalType::INT96) {
                DORIS_CHECK_EQ(value_width, sizeof(ParquetInt96Timestamp));
                status = parquet_int96_timestamp_micros(
                        unaligned_load<ParquetInt96Timestamp>(values +
                                                              row * sizeof(ParquetInt96Timestamp)),
                        &timestamp_micros);
            } else {
                DORIS_CHECK(_context.physical_type == ParquetPhysicalType::INT64);
                DORIS_CHECK_EQ(value_width, sizeof(int64_t));
                status = parquet_timestamp_micros(
                        _context.time_unit, unaligned_load<int64_t>(values + row * sizeof(int64_t)),
                        &timestamp_micros);
            }
            if (!status.ok()) {
                if (_state != nullptr && _state->mark_conversion_failure(_data.size())) {
                    _data.emplace_back();
                    continue;
                }
                _data.resize(old_size);
                return status;
            }
            status = _context.physical_type == ParquetPhysicalType::INT96 ||
                                     _context.timestamp_is_adjusted_to_utc
                             ? append_datetimev2_from_utc_epoch_micros(_data, timestamp_micros,
                                                                       timezone)
                             : append_datetimev2_from_epoch_micros(_data, timestamp_micros);
            if (!status.ok()) {
                if (_state != nullptr && _state->mark_conversion_failure(_data.size())) {
                    _data.emplace_back();
                    continue;
                }
                _data.resize(old_size);
                return status;
            }
        }
        return Status::OK();
    }

private:
    ColumnDateTimeV2::Container& _data;
    const ParquetDecodeContext& _context;
    ParquetMaterializationState* _state;
};

class RejectDateTimeV2BinaryConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef* values, size_t num_values) override {
        return Status::NotSupported("Binary Parquet values cannot be materialized as DATETIMEV2");
    }
};

class DateTimeV2PredicateParquetConsumer final : public ParquetFixedValueConsumer {
public:
    DateTimeV2PredicateParquetConsumer(const ParquetDecodeContext& context, bool enable_strict_mode,
                                       ParquetLogicalValueConsumer& consumer,
                                       ColumnDateTimeV2::Container& logical_values,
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
        DateTimeV2ParquetConsumer converter(_logical_values, _context, &state);
        RETURN_IF_ERROR(converter.consume(values, num_values, value_width));
        return _consumer.consume(
                reinterpret_cast<const uint8_t*>(_logical_values.data()), num_values,
                sizeof(DateV2Value<DateTimeV2ValueType>),
                _context.conversion_failure_is_null ? _conversion_nulls.data() : nullptr);
    }

private:
    const ParquetDecodeContext& _context;
    bool _enable_strict_mode;
    ParquetLogicalValueConsumer& _consumer;
    ColumnDateTimeV2::Container& _logical_values;
    IColumn::Filter& _conversion_nulls;
};

} // namespace

// NOLINTBEGIN(readability-function-size)
// NOLINTBEGIN(readability-function-cognitive-complexity)
Status DataTypeDateTimeV2SerDe::from_string_batch(const ColumnPtr& col_str, ColumnNullable& col_res,
                                                  const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(col_res.get_nested_column());
    auto& col_nullmap = col_res.get_null_map_column();
    size_t row = str_view.size();
    col_res.resize(row);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        DateV2Value<DateTimeV2ValueType> res;
        // set false to `is_strict`, it will not set error code cuz we dont need then speed up the process.
        // then we rely on return value to check success.
        // return value only represent OK or InvalidArgument for other error(like InternalError) in parser, MUST throw
        // Exception!
        if (!CastToDatetimeV2::from_string_non_strict_mode(str, res, options.timezone, _scale,
                                                           params)) [[unlikely]] {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATETIME_V2;
        } else {
            col_nullmap.get_data()[i] = false;
            col_data.get_data()[i] = res;
        }
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::from_string_strict_mode_batch(const ColumnPtr& col_str,
                                                              IColumn& col_res,
                                                              const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    size_t row = str_view.size();
    col_res.resize(row);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(col_res);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        DateV2Value<DateTimeV2ValueType> res;
        CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                str, res, options.timezone, _scale, params);
        // only after we called something with `IS_STRICT = true`, params.status will be set
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(
                    fmt::format("parse {} to datetime failed: ", str.to_string_view()));
            return params.status;
        }

        col_data.get_data()[i] = res;
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::from_string(StringRef& str, IColumn& column,
                                            const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnDateTimeV2&>(column);

    CastParameters params {.status = Status::OK(), .is_strict = false};

    DateV2Value<DateTimeV2ValueType> res;
    // set false to `is_strict`, it will not set error code cuz we dont need then speed up the process.
    // then we rely on return value to check success.
    // return value only represent OK or InvalidArgument for other error(like InternalError) in parser, MUST throw
    // Exception!
    if (!CastToDatetimeV2::from_string_non_strict_mode(str, res, options.timezone, _scale, params))
            [[unlikely]] {
        return Status::InvalidArgument("parse datetimev2 fail, string: '{}'", str.to_string());
    }
    col_data.insert_value(binary_cast<DateV2Value<DateTimeV2ValueType>, UInt64>(res));
    return Status::OK();
}

// Deserializes a DateTimeV2 value from its OLAP string representation (e.g. from ZoneMap protobuf).
// This is the inverse of to_olap_string().
//
// Uses from_date_format_str("%Y-%m-%d %H:%i:%s.%f") to parse.
// DateTimeV2 supports microsecond precision (scale 0-6) via a 20-bit microsecond_ field.
//
// Expected input format: "YYYY-MM-DD HH:MM:SS[.ffffff]"
// Examples:
//   "2023-10-15 14:30:00"         => scale 0, microsecond = 0
//   "2023-10-15 14:30:00.123000"  => scale 6, microsecond = 123000
//   "2023-10-15 14:30:00.123"     => scale 3, microsecond = 123000
//
// On parse failure, falls back to MIN_DATETIME_V2, the packed lower-bound
// DateTimeV2 value. This is MIN_DATE_V2 shifted into the DateTimeV2 date part,
// not VecDateTimeValue::FIRST_DAY, which belongs to the V1 representation.
Status DataTypeDateTimeV2SerDe::from_olap_string(const std::string& str, Field& field,
                                                 const FormatOptions& options) const {
    CastParameters params {.status = Status::OK(), .is_strict = false};

    DateV2Value<DateTimeV2ValueType> res;
    std::string date_format = "%Y-%m-%d %H:%i:%s.%f";

    // In paths like partial update, we may fill default values into zonemap, while the default values for date-related
    // types are filled with the default value 0 of the number base, corresponding to the date 0000-00-00, which is not always valid.
    // so for the parse path of zonemap strings, we swallow the failure and return a default value. the value itself does not matter,
    // after compaction it will be replaced.
    if (!res.from_date_format_str(date_format.data(), date_format.size(), str.data(), str.size())) {
        res = DateV2Value<DateTimeV2ValueType>(MIN_DATETIME_V2);
    }
    field = Field::create_field<TYPE_DATETIMEV2>(std::move(res));
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                        const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnDateTimeV2&>(column);

    CastParameters params {.status = Status::OK(), .is_strict = true};

    DateV2Value<DateTimeV2ValueType> res;
    CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(str, res, options.timezone,
                                                                         _scale, params);
    // only after we called something with `IS_STRICT = true`, params.status will be set
    if (!params.status.ok()) [[unlikely]] {
        params.status.prepend(fmt::format("parse {} to datetime failed: ", str.to_string_view()));
        return params.status;
    }
    col_data.insert_value(binary_cast<DateV2Value<DateTimeV2ValueType>, UInt64>(res));
    return Status::OK();
}

template <typename IntDataType>
Status DataTypeDateTimeV2SerDe::from_int_batch(const ColumnPtr& int_col,
                                               ColumnNullable& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = int_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
            continue;
        }
        DateV2Value<DateTimeV2ValueType> val;
        if (CastToDatetimeV2::from_integer<DatelikeParseMode::NON_STRICT>(int_view.value_at(i), val,
                                                                          params)) [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATETIME_V2;
        }
    }
    return Status::OK();
}

template <typename IntDataType>
Status DataTypeDateTimeV2SerDe::from_int_strict_mode_batch(const ColumnPtr& int_col,
                                                           IColumn& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(target_col);
    const size_t rows = int_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
            continue;
        }
        const auto elem = int_view.value_at(i);
        DateV2Value<DateTimeV2ValueType> val;
        CastToDatetimeV2::from_integer<DatelikeParseMode::STRICT>(elem, val, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to datetime failed: ", elem));
            return params.status;
        }

        col_data.get_data()[i] = binary_cast<DateV2Value<DateTimeV2ValueType>, UInt64>(val);
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeDateTimeV2SerDe::from_float_batch(const ColumnPtr& float_col,
                                                 ColumnNullable& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = float_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
            continue;
        }
        DateV2Value<DateTimeV2ValueType> val;
        if (CastToDatetimeV2::from_float<DatelikeParseMode::NON_STRICT>(
                    float_view.value_at(i), val, _scale, params)) [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATETIME_V2;
        }
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeDateTimeV2SerDe::from_float_strict_mode_batch(const ColumnPtr& float_col,
                                                             IColumn& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(target_col);
    const size_t rows = float_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
            continue;
        }
        const auto elem = float_view.value_at(i);
        DateV2Value<DateTimeV2ValueType> val;
        CastToDatetimeV2::from_float<DatelikeParseMode::STRICT>(elem, val, _scale, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to datetime failed: ", elem));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeDateTimeV2SerDe::from_decimal_batch(const ColumnPtr& decimal_col,
                                                   ColumnNullable& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = decimal_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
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
        DateV2Value<DateTimeV2ValueType> val;
        if (CastToDatetimeV2::from_decimal<DatelikeParseMode::NON_STRICT>(
                    raw / scale_multiplier, raw % scale_multiplier, scale, val, _scale, params))
                [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATETIME_V2;
        }
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeDateTimeV2SerDe::from_decimal_strict_mode_batch(const ColumnPtr& decimal_col,
                                                               IColumn& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnDateTimeV2&>(target_col);
    const size_t rows = decimal_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateTimeV2::default_value();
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
        DateV2Value<DateTimeV2ValueType> val;
        CastToDatetimeV2::from_decimal<DatelikeParseMode::STRICT>(int_part, frac_part, scale, val,
                                                                  _scale, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(
                    fmt::format("parse {}.{} to datetime failed: ", int_part, frac_part));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                         int64_t end_idx, BufferWritable& bw,
                                                         FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

Status DataTypeDateTimeV2SerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                           BufferWritable& bw,
                                                           FormatOptions& options) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;
    if (_nesting_level > 1) {
        bw.write('"');
    }
    auto val = assert_cast<const ColumnDateTimeV2&, TypeCheckOnRelease::DISABLE>(*ptr).get_element(
            row_num);
    char buf[64];
    char* pos = val.to_string(buf, _scale);
    bw.write(buf, pos - buf - 1);

    if (_nesting_level > 1) {
        bw.write('"');
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::deserialize_column_from_json_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR();
    return Status::OK();
}
Status DataTypeDateTimeV2SerDe::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                               const FormatOptions& options) const {
    auto& column_data = assert_cast<ColumnDateTimeV2&, TypeCheckOnRelease::DISABLE>(column);
    if (_nesting_level > 1) {
        slice.trim_quote();
    }
    DateV2Value<DateTimeV2ValueType> val;
    StringRef str(slice.data, slice.size);
    CastParameters params;
    if (!CastToDatetimeV2::from_string_non_strict_mode(str, val, nullptr, _scale, params)) {
        return Status::InvalidArgument("parse date fail, string: '{}'", str.to_string());
    }
    column_data.insert_value(val);
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::write_column_to_arrow(const IColumn& column,
                                                      const NullMap* null_map,
                                                      arrow::ArrayBuilder* array_builder,
                                                      int64_t start, int64_t end,
                                                      const cctz::time_zone& ctz) const {
    const auto& col_data = static_cast<const ColumnDateTimeV2&>(column).get_data();
    auto& timestamp_builder = assert_cast<arrow::TimestampBuilder&>(*array_builder);
    std::shared_ptr<arrow::TimestampType> timestamp_type =
            std::static_pointer_cast<arrow::TimestampType>(array_builder->type());
    const std::string& timezone = timestamp_type->timezone();
    const cctz::time_zone& real_ctz = timezone.empty() ? cctz::utc_time_zone() : ctz;
    for (size_t i = start; i < end; ++i) {
        if (null_map && (*null_map)[i]) {
            RETURN_IF_ERROR(
                    checkArrowStatus(timestamp_builder.AppendNull(), column, *array_builder));
        } else {
            int64_t timestamp = 0;
            DateV2Value<DateTimeV2ValueType> datetime_val = col_data[i];
            datetime_val.unix_timestamp(&timestamp, real_ctz);

            if (_scale > 3) {
                uint32_t microsecond = datetime_val.microsecond();
                timestamp = (timestamp * 1000000) + microsecond;
            } else if (_scale > 0) {
                uint32_t millisecond = datetime_val.microsecond() / 1000;
                timestamp = (timestamp * 1000) + millisecond;
            }
            RETURN_IF_ERROR(
                    checkArrowStatus(timestamp_builder.Append(timestamp), column, *array_builder));
        }
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::write_column_to_paimon_arrow(
        const std::shared_ptr<const IDataType>& type, const IColumn& column,
        const NullMap* null_map, const std::shared_ptr<arrow::Field>& field,
        arrow::ArrayBuilder* array_builder, int64_t start, int64_t end,
        const cctz::time_zone& ctz) const {
    if (field->type()->id() != arrow::Type::TIMESTAMP) {
        return Status::InvalidArgument(
                "Paimon timestamp writer has no binding for Doris type {} and Arrow field {}",
                type->get_name(), field->ToString());
    }
    // The pinned Paimon schema must agree with the declared precision; do not silently rescale.
    const auto& timestamp = assert_cast<const arrow::TimestampType&>(*field->type());
    const arrow::TimeUnit::type expected_unit = type->get_scale() > 3   ? arrow::TimeUnit::MICRO
                                                : type->get_scale() > 0 ? arrow::TimeUnit::MILLI
                                                                        : arrow::TimeUnit::SECOND;
    if (timestamp.unit() != expected_unit) {
        return Status::InvalidArgument(
                "Paimon timestamp writer has no binding for Doris type {} and Arrow field {}",
                type->get_name(), field->ToString());
    }
    return write_column_to_arrow(column, null_map, array_builder, start, end, ctz);
}

// The UTC date and time of an epoch second, as DateV2Value::from_unixtime gives it for the UTC zone, without
// a time zone lookup: proleptic Gregorian days from the epoch (H. Hinnant's civil_from_days).
static bool utc_from_unixtime(DateV2Value<DateTimeV2ValueType>& value, int64_t seconds) {
    int64_t days = seconds / 86400;
    int64_t second_of_day = seconds % 86400;
    if (second_of_day < 0) {
        second_of_day += 86400;
        --days;
    }
    days += 719468;
    const int64_t era = (days >= 0 ? days : days - 146096) / 146097;
    const int64_t day_of_era = days - era * 146097;
    const int64_t year_of_era =
            (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    const int64_t day_of_year =
            day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    const int64_t shifted_month = (5 * day_of_year + 2) / 153;
    const int64_t day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    const int64_t month = shifted_month < 10 ? shifted_month + 3 : shifted_month - 9;
    const int64_t year = year_of_era + era * 400 + (month <= 2);
    // Check before narrowing: an Arrow timestamp in year 65537 must not wrap to year 1.
    if (year < 0 || year > 9999) {
        return false;
    }
    value.unchecked_set_time(static_cast<uint16_t>(year), static_cast<uint8_t>(month),
                             static_cast<uint8_t>(day), static_cast<uint8_t>(second_of_day / 3600),
                             static_cast<uint8_t>(second_of_day / 60 % 60),
                             static_cast<uint16_t>(second_of_day % 60), 0);
    return true;
}

Status DataTypeDateTimeV2SerDe::read_column_from_arrow(IColumn& column,
                                                       const arrow::Array* arrow_array,
                                                       int64_t start, int64_t end,
                                                       const cctz::time_zone& ctz) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_no_offset(*arrow_array);
    }
    auto& col_data = static_cast<ColumnDateTimeV2&>(column).get_data();
    int64_t divisor = 1;
    if (arrow_array->type()->id() == arrow::Type::TIMESTAMP) {
        const auto* concrete_array = dynamic_cast<const arrow::TimestampArray*>(arrow_array);
        const auto type = std::static_pointer_cast<arrow::TimestampType>(arrow_array->type());
        switch (type->unit()) {
        case arrow::TimeUnit::type::SECOND: {
            divisor = DIVISOR_FOR_SECOND;
            break;
        }
        case arrow::TimeUnit::type::MILLI: {
            divisor = DIVISOR_FOR_MILLI;
            break;
        }
        case arrow::TimeUnit::type::MICRO: {
            divisor = DIVISOR_FOR_MICRO;
            break;
        }
        case arrow::TimeUnit::type::NANO: {
            divisor = DIVISOR_FOR_NANO;
            break;
        }
        default: {
            LOG(WARNING) << "not support convert to datetimev2 from time_unit:" << type->unit();
            return Status::InvalidArgument("not support convert to datetimev2 from time_unit: {}",
                                           type->unit());
        }
        }
        // A timezone-naive Arrow timestamp is a wall-clock value. Decode its epoch-based
        // representation in UTC so the session timezone does not shift its date/time fields.
        const cctz::time_zone& real_ctz = type->timezone().empty() ? cctz::utc_time_zone() : ctz;
        const bool utc = real_ctz == cctz::utc_time_zone();
        const auto* base_ptr = reinterpret_cast<const uint8_t*>(concrete_array->raw_values());
        const size_t element_size = sizeof(int64_t);
        for (auto value_i = start; value_i < end; ++value_i) {
            // Nullable SerDe has already copied the validity bitmap. The payload of a null Arrow
            // slot is unspecified, so keep only a default value in the nested column.
            if (concrete_array->IsNull(value_i)) {
                col_data.emplace_back();
                continue;
            }
            const uint8_t* raw_byte_ptr = base_ptr + value_i * element_size;
            auto date_value = unaligned_load<int64_t>(raw_byte_ptr);

            DateV2Value<DateTimeV2ValueType> v;
            // C++ integer division truncates toward zero. Normalize the remainder so a negative
            // timestamp still has a non-negative fractional part, e.g. -876544us becomes
            // -1 second and 123456us.
            int64_t seconds = date_value / divisor;
            int64_t remainder = date_value % divisor;
            if (remainder < 0) {
                --seconds;
                remainder += divisor;
            }
            if (utc) {
                if (!utc_from_unixtime(v, seconds)) {
                    return Status::DataQualityError(
                            "Arrow timestamp {} of type {} is outside the DATETIMEV2 range",
                            date_value, type->ToString());
                }
            } else {
                // from_unixtime() narrows the cctz year to uint16_t without a check, so an instant
                // whose civil year in real_ctz is outside 0000..9999 would read as another value:
                // timestamp(us) 2005980768000000000 (65537-01-01) as 0001-01-01, and the years
                // 10000..65535 as dates DATETIMEV2 cannot hold. Check the civil year before packing,
                // as orc_timestamp_to_datetime() does for ORC.
                const auto civil = cctz::convert(
                        cctz::time_point<cctz::seconds>(cctz::seconds(seconds)), real_ctz);
                if (civil.year() < 0 || civil.year() > 9999) {
                    return Status::DataQualityError(
                            "Arrow timestamp {} of type {} is outside the DATETIMEV2 range",
                            date_value, type->ToString());
                }
                v.unchecked_set_time(
                        static_cast<uint16_t>(civil.year()), static_cast<uint8_t>(civil.month()),
                        static_cast<uint8_t>(civil.day()), static_cast<uint8_t>(civil.hour()),
                        static_cast<uint8_t>(civil.minute()), static_cast<uint16_t>(civil.second()),
                        0);
            }
            // cctz counts year 0 as a leap year and Doris does not (is_leap(0) is false), so the
            // civil date 0000-02-29 passes the year check but is not a DATETIMEV2 value.
            if (!v.is_valid_date()) {
                return Status::DataQualityError(
                        "Arrow timestamp {} of type {} is not a valid DATETIMEV2 value", date_value,
                        type->ToString());
            }
            // Get the fractional part.
            // add 0 on the right to make it 6 digits. DateTimeV2Value microsecond is 6 digits,
            // the scale decides to keep the first few digits, so the valid digits should be kept at the front.
            // "2022-01-01 11:11:11.111", timestamp = 1641035471111, divisor = 1000,
            // set_microsecond(111000)
            v.set_microsecond(remainder * DIVISOR_FOR_MICRO / divisor);
            DateV2Value<DateTimeV2ValueType> scaled_v;
            if (!transform_date_scale(_scale, 6, scaled_v, v)) {
                return Status::DataQualityError(
                        "Arrow timestamp exceeds DATETIMEV2 range after rounding to scale {}",
                        _scale);
            }
            col_data.emplace_back(scaled_v);
        }
    } else {
        LOG(WARNING) << "not support convert to datetimev2 from arrow type:"
                     << arrow_array->type()->id();
        return Status::InternalError("not support convert to datetimev2 from arrow type: {}",
                                     arrow_array->type()->id());
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::read_column_from_decoded_values(
        IColumn& column, const DecodedColumnView& view) const {
    if (view.value_kind != DecodedValueKind::INT64 && view.value_kind != DecodedValueKind::INT96) {
        return decoded_column_view_handle_conversion_failure(
                column, view,
                Status::NotSupported("DATETIMEV2 decoded reader expects INT64 or INT96 source"));
    }
    if (view.values == nullptr && decoded_column_view_has_non_null_value(view)) {
        return Status::Corruption("Decoded value buffer is null for {}", column.get_name());
    }
    auto& data = assert_cast<ColumnDateTimeV2&>(column).get_data();
    const auto old_size = data.size();
    if (view.value_kind == DecodedValueKind::INT96) {
        const auto* values = reinterpret_cast<const ParquetInt96Timestamp*>(view.values);
        static const auto utc_timezone = cctz::utc_time_zone();
        const auto& timezone = view.timezone == nullptr ? utc_timezone : *view.timezone;
        for (int64_t row = 0; row < view.row_count; ++row) {
            if (decoded_column_view_row_is_null(view, row)) {
                data.push_back(DateV2Value<DateTimeV2ValueType>());
                continue;
            }
            int64_t timestamp_micros;
            auto status = parquet_int96_timestamp_micros(values[row], &timestamp_micros);
            if (status.ok()) {
                status = append_datetimev2_from_utc_epoch_micros(data, timestamp_micros, timezone);
            }
            if (!status.ok()) {
                if (decoded_column_view_can_null_on_conversion_failure(view)) {
                    decoded_column_view_insert_null_on_conversion_failure(column, view, row);
                    continue;
                }
                data.resize(old_size);
                return status;
            }
        }
        return Status::OK();
    }

    const auto* values = reinterpret_cast<const int64_t*>(view.values);
    static const auto utc_timezone = cctz::utc_time_zone();
    const auto& timezone = view.timezone == nullptr ? utc_timezone : *view.timezone;
    for (int64_t row = 0; row < view.row_count; ++row) {
        if (decoded_column_view_row_is_null(view, row)) {
            data.push_back(DateV2Value<DateTimeV2ValueType>());
            continue;
        }
        int64_t timestamp_micros;
        auto status = parquet_timestamp_micros(decoded_parquet_time_unit(view), values[row],
                                               &timestamp_micros);
        if (status.ok()) {
            status = view.timestamp_is_adjusted_to_utc
                             ? append_datetimev2_from_utc_epoch_micros(data, timestamp_micros,
                                                                       timezone)
                             : append_datetimev2_from_epoch_micros(data, timestamp_micros);
        }
        if (!status.ok()) {
            if (decoded_column_view_can_null_on_conversion_failure(view)) {
                decoded_column_view_insert_null_on_conversion_failure(column, view, row);
                continue;
            }
            data.resize(old_size);
            return status;
        }
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::read_parquet_dictionary(IColumn& column,
                                                        ParquetDecodeSource& source,
                                                        const ParquetDecodeContext& context) const {
    DateTimeV2ParquetConsumer consumer(column, context);
    RejectDateTimeV2BinaryConsumer binary_consumer;
    return source.decode_dictionary(consumer, binary_consumer);
}

Status DataTypeDateTimeV2SerDe::read_column_from_parquet(IColumn& column,
                                                         ParquetDecodeSource& source,
                                                         const ParquetDecodeContext& context,
                                                         size_t num_values,
                                                         ParquetMaterializationState& state) const {
    if (context.physical_type != ParquetPhysicalType::INT64 &&
        context.physical_type != ParquetPhysicalType::INT96) {
        return Status::NotSupported("DATETIMEV2 expects Parquet INT64 or INT96");
    }
    DateTimeV2ParquetConsumer consumer(column, context, &state);
    if (context.encoding != ParquetValueEncoding::DICTIONARY) {
        return source.decode_fixed_values(num_values, consumer);
    }
    if (state.dictionary_generation != source.dictionary_generation()) {
        state.typed_dictionary = column.clone_empty();
        auto* output_null_map = state.begin_dictionary_conversion(source.dictionary_size());
        DateTimeV2ParquetConsumer dictionary_consumer(*state.typed_dictionary, context, &state);
        RejectDateTimeV2BinaryConsumer binary_consumer;
        const Status dictionary_status =
                source.decode_dictionary(dictionary_consumer, binary_consumer);
        state.end_dictionary_conversion(output_null_map);
        RETURN_IF_ERROR(dictionary_status);
        DORIS_CHECK_EQ(state.typed_dictionary->size(), source.dictionary_size());
        state.dictionary_generation = source.dictionary_generation();
    }
    return state.materialize_dictionary(column, source, num_values);
}

bool DataTypeDateTimeV2SerDe::supports_parquet_raw_predicate(
        const ParquetDecodeContext& context) const {
    return context.encoding != ParquetValueEncoding::DICTIONARY &&
           (context.physical_type == ParquetPhysicalType::INT64 ||
            context.physical_type == ParquetPhysicalType::INT96) &&
           context.logical_type == ParquetLogicalType::TIMESTAMP;
}

Status DataTypeDateTimeV2SerDe::read_parquet_raw_predicate(
        ParquetDecodeSource& source, const ParquetDecodeContext& context, size_t num_values,
        bool enable_strict_mode, ParquetLogicalValueConsumer& consumer) const {
    if (!supports_parquet_raw_predicate(context)) {
        return Status::NotSupported("Unsupported Parquet raw predicate conversion for DATETIMEV2");
    }
    DateTimeV2PredicateParquetConsumer predicate_consumer(context, enable_strict_mode, consumer,
                                                          _parquet_predicate_values,
                                                          _parquet_predicate_nulls);
    return source.decode_fixed_values(num_values, predicate_consumer);
}

Status DataTypeDateTimeV2SerDe::write_column_to_mysql_binary(const IColumn& column,
                                                             MysqlRowBinaryBuffer& result,
                                                             int64_t row_idx, bool col_const,
                                                             const FormatOptions& options) const {
    const auto& data = assert_cast<const ColumnDateTimeV2&>(column).get_data();
    const auto col_index = index_check_const(row_idx, col_const);
    DateV2Value<DateTimeV2ValueType> date_val = data[col_index];
    if (UNLIKELY(0 != result.push_vec_datetime(date_val, _scale))) {
        return Status::InternalError("pack mysql buffer failed.");
    }
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::write_column_to_orc(const std::string& timezone,
                                                    const IColumn& column, const NullMap* null_map,
                                                    orc::ColumnVectorBatch* orc_col_batch,
                                                    int64_t start, int64_t end, Arena& arena,
                                                    const FormatOptions& options) const {
    const auto& col_data = assert_cast<const ColumnDateTimeV2&>(column).get_data();
    auto* cur_batch = dynamic_cast<orc::TimestampVectorBatch*>(orc_col_batch);

    for (size_t row_id = start; row_id < end; row_id++) {
        if (cur_batch->notNull[row_id] == 0) {
            continue;
        }

        int64_t timestamp = 0;
        auto datetime_val = col_data[row_id];
        if (!datetime_val.unix_timestamp(&timestamp, timezone)) {
            return Status::InternalError("get unix timestamp error.");
        }

        // ORC-645 aliases this pre-epoch fraction to a positive timestamp on disk.
        // Keep the same fail-fast contract as TIMESTAMPTZ instead of writing a wrong value.
        if (timestamp == -1 && datetime_val.microsecond() >= 1000) {
            return Status::NotSupported(
                    "ORC cannot represent pre-epoch timestamp fractions in [-0.999, 0) seconds "
                    "without data loss; use Parquet for these values");
        }
        cur_batch->data[row_id] = timestamp;
        cur_batch->nanoseconds[row_id] = datetime_val.microsecond() * micro_to_nano_second;
    }
    cur_batch->numElements = end - start;
    return Status::OK();
}

Status DataTypeDateTimeV2SerDe::deserialize_column_from_fixed_json(
        IColumn& column, Slice& slice, uint64_t rows, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    if (rows < 1) [[unlikely]] {
        return Status::OK();
    }
    Status st = deserialize_one_cell_from_json(column, slice, options);
    if (!st.ok()) {
        return st;
    }

    DataTypeDateTimeV2SerDe::insert_column_last_value_multiple_times(column, rows - 1);
    *num_deserialized = rows;
    return Status::OK();
}

void DataTypeDateTimeV2SerDe::insert_column_last_value_multiple_times(IColumn& column,
                                                                      uint64_t times) const {
    if (times < 1) [[unlikely]] {
        return;
    }
    auto& col = assert_cast<ColumnDateTimeV2&>(column);
    auto sz = col.size();
    auto val = col.get_element(sz - 1);
    col.insert_many_vals(val, times);
}

void DataTypeDateTimeV2SerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                       ColumnString::Chars& chars,
                                                       int64_t row_num) const {
    const auto type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_DATETIMEV2);
    const auto& data_ref =
            assert_cast<const ColumnVector<TYPE_DATETIMEV2>&>(src_column).get_data_at(row_num);
    const auto sc = static_cast<uint8_t>(_scale);

    const size_t old_size = chars.size();
    const size_t new_size = old_size + sizeof(uint8_t) + sizeof(uint8_t) + data_ref.size;
    chars.resize(new_size);
    memcpy(chars.data() + old_size, reinterpret_cast<const char*>(&type), sizeof(uint8_t));
    memcpy(chars.data() + old_size + sizeof(uint8_t), reinterpret_cast<const char*>(&sc),
           sizeof(uint8_t));
    memcpy(chars.data() + old_size + sizeof(uint8_t) + sizeof(uint8_t), data_ref.data,
           data_ref.size);
}

// Serializes a DateTimeV2 value to its OLAP string representation for ZoneMap storage.
// This is the inverse of from_olap_string().
//
// Always passes scale=6 to CastToString::from_datetimev2 because historically the Field
// type for DateTimeV2 always stores values with 6-digit (microsecond) precision.
// With scale=6, the fractional part is ALWAYS written, even when microsecond=0.
//
// Output format: "YYYY-MM-DD HH:MM:SS.ffffff"
// Examples:
//   value with microsecond=0       => "2023-10-15 14:30:00.000000"
//   value with microsecond=123000  => "2023-10-15 14:30:00.123000"
std::string DataTypeDateTimeV2SerDe::to_olap_string(const Field& field) const {
    return CastToString::from_datetimev2(field.get<TYPE_DATETIMEV2>(), 6);
}

// NOLINTEND(readability-function-cognitive-complexity)
// NOLINTEND(readability-function-size)

// instantiation of template functions
template Status DataTypeDateTimeV2SerDe::from_int_batch<DataTypeInt8>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_batch<DataTypeInt16>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_batch<DataTypeInt32>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_batch<DataTypeInt64>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_batch<DataTypeInt128>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt8>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt16>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt32>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt64>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_int_strict_mode_batch<DataTypeInt128>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_float_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_float_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_float_strict_mode_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_float_strict_mode_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateTimeV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;

Status DataTypeDateTimeV2SerDe::read_column_from_orc(IColumn& column,
                                                     const OrcDecodedColumnView& view) const {
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.batch != nullptr);
    const auto kind = view.file_type->getKind();
    DORIS_CHECK(kind == ::orc::TypeKind::TIMESTAMP || kind == ::orc::TypeKind::TIMESTAMP_INSTANT);
    DORIS_CHECK(view.timestamp_context != nullptr);
    if (orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows) == 0) {
        return Status::OK();
    }
    return decode_timestamp_orc_values(column, view);
}

Status DataTypeDateTimeV2SerDe::decode_bson_value(IColumn& column, const BsonValueView& value,
                                                  const BsonDecodeContext& context) const {
    RETURN_IF_ERROR(context.validate(value));
    if (value.missing || value.value.value_type != BSON_TYPE_DATE_TIME) {
        return Status::InvalidArgument("BSON DATETIME requires a date source");
    }
    int64_t millis = value.value.value.v_datetime;
    int64_t seconds = millis / 1000;
    int64_t remainder = millis % 1000;
    if (remainder < 0) {
        --seconds;
        remainder += 1000;
    }
    int64_t quantum = 1;
    for (int i = _scale; i < 3; ++i) {
        quantum *= 10;
    }
    if (remainder % quantum != 0) {
        return Status::InvalidArgument("BSON date requires rounding at the target datetime scale");
    }
    const auto civil = cctz::convert(cctz::time_point<cctz::seconds>(cctz::seconds(seconds)),
                                     cctz::utc_time_zone());
    if (civil.year() < 0 || civil.year() > 9999) {
        return Status::InvalidArgument("BSON date is outside the DATETIMEV2 range");
    }
    DateV2Value<DateTimeV2ValueType> result;
    result.unchecked_set_time(
            static_cast<uint16_t>(civil.year()), static_cast<uint8_t>(civil.month()),
            static_cast<uint8_t>(civil.day()), static_cast<uint8_t>(civil.hour()),
            static_cast<uint8_t>(civil.minute()), static_cast<uint16_t>(civil.second()),
            static_cast<uint32_t>(remainder * 1000));
    if (!result.is_valid_date()) {
        return Status::InvalidArgument("BSON date is not representable as DATETIMEV2");
    }
    assert_cast<ColumnDateTimeV2&>(column).insert_value(
            binary_cast<decltype(result), UInt64>(result));
    return Status::OK();
}

} // namespace doris
