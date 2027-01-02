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

#include "core/data_type_serde/data_type_timestamptz_serde.h"

#include <arrow/builder.h>
#include <cctz/time_zone.h>

#include "common/config.h"
#include "core/column/column_execute_util.h"
#include "core/data_type/primitive_type.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/parquet_decode_source.h"
#include "core/data_type_serde/parquet_timestamp.h"
#include "core/value/timestamptz_value.h"
#include "exprs/function/cast/cast_parameters.h"
#include "exprs/function/cast/cast_to_string.h"
#include "exprs/function/cast/cast_to_timestamptz.h"
#include "util/unaligned.h"
namespace doris {

namespace {

Status decode_timestamp_tz_orc_values(IColumn& nested_column,
                                      const OrcDecodedColumnView& orc_view) {
    const auto* orc_batch = dynamic_cast<const ::orc::TimestampVectorBatch*>(orc_view.batch);
    if (orc_batch == nullptr) {
        return Status::InternalError("Unexpected ORC timestamp batch type {}",
                                     orc_view.batch->toString());
    }
    auto& data = assert_cast<ColumnTimeStampTz&>(nested_column).get_data();
    const size_t old_data_size = data.size();
    const auto output_rows =
            orc_serde_utils::orc_decode_row_count(orc_view.rows, orc_view.selected_rows);
    data.resize(old_data_size + output_rows);
    static const auto utc_time_zone = cctz::utc_time_zone();
    for (size_t row = 0; row < output_rows; ++row) {
        const auto source_row = orc_serde_utils::orc_source_row_at(row, orc_view.selected_rows);
        if (orc_serde_utils::orc_row_is_null(*orc_view.batch, source_row)) {
            data[old_data_size + row] = TimestampTzValue {};
            continue;
        }
        auto& value = data[old_data_size + row];
        orc_serde_utils::RoundedOrcTimestamp timestamp;
        auto status = orc_serde_utils::round_orc_timestamp_to_microseconds(
                orc_batch->data[source_row], orc_batch->nanoseconds[source_row], &timestamp);
        if (!status.ok()) {
            data.resize(old_data_size);
            return status;
        }
        DateV2Value<DateTimeV2ValueType> datetime;
        status = orc_serde_utils::orc_timestamp_to_datetime(
                timestamp.seconds, timestamp.microseconds, utc_time_zone, false, &datetime);
        if (!status.ok()) {
            data.resize(old_data_size);
            return status;
        }
        value = TimestampTzValue(datetime);
    }
    return Status::OK();
}

Status append_timestamptz_from_utc_epoch_micros(ColumnTimeStampTz::Container& data,
                                                int64_t timestamp_micros) {
    static constexpr int64_t MICROS_PER_SECOND = 1000000;
    // 0000-01-01 00:00:00 UTC and 9999-12-31 23:59:59.999999 UTC, the TIMESTAMPTZ range.
    static constexpr int64_t MIN_TIMESTAMPTZ_MICROS = -62167219200000000LL;
    static constexpr int64_t MAX_TIMESTAMPTZ_MICROS = 253402300799999999LL;
    static const auto UTC = cctz::utc_time_zone();

    // from_unixtime() narrows the cctz year to uint16_t without a check, so an instant past year
    // 65535 wraps back into 0000..9999 and would still pass is_valid_date() after packing:
    // timestamp(us) 2005980768000000000 (65537-01-01) read as 0001-01-01. The Arrow reader passes
    // any int64 here, so check the range before converting; Parquet values arrive inside it.
    if (timestamp_micros < MIN_TIMESTAMPTZ_MICROS || timestamp_micros > MAX_TIMESTAMPTZ_MICROS) {
        return Status::DataQualityError(
                "Decoded TIMESTAMPTZ is outside the Doris 0000-9999 range: micros={}",
                timestamp_micros);
    }

    int64_t epoch_seconds = timestamp_micros / MICROS_PER_SECOND;
    int64_t micros_of_second = timestamp_micros % MICROS_PER_SECOND;
    if (micros_of_second < 0) {
        micros_of_second += MICROS_PER_SECOND;
        --epoch_seconds;
    }

    TimestampTzValue timestamp_tz;
    timestamp_tz.from_unixtime(epoch_seconds, UTC);
    timestamp_tz.set_microsecond(static_cast<uint32_t>(micros_of_second));
    // The range check does not make every instant inside it a Doris date: cctz counts year 0 as a
    // leap year and Doris does not (is_leap(0) is false), so 0000-02-29 UTC, timestamp(us)
    // -62162121600000000, passes the range and packs into an invalid value.
    if (!timestamp_tz.is_valid_date()) {
        return Status::DataQualityError("Decoded TIMESTAMPTZ is not a valid Doris date: micros={}",
                                        timestamp_micros);
    }
    data.push_back(timestamp_tz);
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

class TimestampTzParquetConsumer final : public ParquetFixedValueConsumer {
public:
    TimestampTzParquetConsumer(IColumn& column, const ParquetDecodeContext& context,
                               ParquetMaterializationState* state = nullptr)
            : TimestampTzParquetConsumer(assert_cast<ColumnTimeStampTz&>(column).get_data(),
                                         context, state) {}

    TimestampTzParquetConsumer(ColumnTimeStampTz::Container& data,
                               const ParquetDecodeContext& context,
                               ParquetMaterializationState* state = nullptr)
            : _data(data), _context(context), _state(state) {}

    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        const size_t old_size = _data.size();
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
            if (status.ok()) {
                status = append_timestamptz_from_utc_epoch_micros(_data, timestamp_micros);
            }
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
    ColumnTimeStampTz::Container& _data;
    const ParquetDecodeContext& _context;
    ParquetMaterializationState* _state;
};

class RejectTimestampTzBinaryConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef* values, size_t num_values) override {
        return Status::NotSupported("Binary Parquet values cannot be materialized as TIMESTAMPTZ");
    }
};

class TimestampTzPredicateParquetConsumer final : public ParquetFixedValueConsumer {
public:
    TimestampTzPredicateParquetConsumer(const ParquetDecodeContext& context,
                                        bool enable_strict_mode,
                                        ParquetLogicalValueConsumer& consumer,
                                        ColumnTimeStampTz::Container& logical_values,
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
        TimestampTzParquetConsumer converter(_logical_values, _context, &state);
        RETURN_IF_ERROR(converter.consume(values, num_values, value_width));
        return _consumer.consume(reinterpret_cast<const uint8_t*>(_logical_values.data()),
                                 num_values, sizeof(TimestampTzValue), _conversion_nulls.data());
    }

private:
    const ParquetDecodeContext& _context;
    bool _enable_strict_mode;
    ParquetLogicalValueConsumer& _consumer;
    ColumnTimeStampTz::Container& _logical_values;
    IColumn::Filter& _conversion_nulls;
};

} // namespace

// The implementation of these functions mainly refers to data_type_datetimev2_serde.cpp

Status DataTypeTimeStampTzSerDe::from_string(StringRef& str, IColumn& column,
                                             const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnTimeStampTz&>(column);

    CastParameters params {.status = Status::OK(), .is_strict = false};

    TimestampTzValue res;

    if (!CastToTimestampTz::from_string(str, res, params, options.timezone, _scale)) [[unlikely]] {
        return Status::InvalidArgument("parse timestamptz fail, string: '{}'", str.to_string());
    }
    col_data.insert_value(res);
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::from_olap_string(const std::string& str, Field& field,
                                                  const FormatOptions& options) const {
    CastParameters params {.status = Status::OK(), .is_strict = false};

    TimestampTzValue res;

    if (!CastToTimestampTz::from_string(StringRef(str), res, params, options.timezone, _scale))
            [[unlikely]] {
        return Status::InvalidArgument("parse timestamptz fail, string: '{}'", str);
    }
    field = Field::create_field<TYPE_TIMESTAMPTZ>(std::move(res));
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::from_string_batch(const ColumnPtr& col_str,
                                                   ColumnNullable& col_res,
                                                   const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    auto& col_data = assert_cast<ColumnTimeStampTz&>(col_res.get_nested_column());
    auto& col_nullmap = col_res.get_null_map_column();
    size_t row = str_view.size();
    col_res.resize(row);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnTimeStampTz::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        TimestampTzValue res;
        if (!CastToTimestampTz::from_string(str, res, params, options.timezone, _scale))
                [[unlikely]] {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = TimestampTzValue(TimestampTzValue::default_column_value());
        } else {
            col_nullmap.get_data()[i] = false;
            col_data.get_data()[i] = res;
        }
    }
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                         const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnTimeStampTz&>(column);

    CastParameters params {.status = Status::OK(), .is_strict = true};

    TimestampTzValue res;
    CastToTimestampTz::from_string(str, res, params, options.timezone, _scale);

    if (!params.status.ok()) [[unlikely]] {
        params.status.prepend(
                fmt::format("parse {} to timestamptz failed: ", str.to_string_view()));
        return params.status;
    }
    col_data.insert_value(res);
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::from_string_strict_mode_batch(const ColumnPtr& col_str,
                                                               IColumn& col_res,
                                                               const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    size_t row = str_view.size();
    col_res.resize(row);
    auto& col_data = assert_cast<ColumnTimeStampTz&>(col_res);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnTimeStampTz::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        TimestampTzValue res;
        CastToTimestampTz::from_string(str, res, params, options.timezone, _scale);
        // only after we called something with `IS_STRICT = true`, params.status will be set
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(
                    fmt::format("parse {} to timestamptz failed: ", str.to_string_view()));
            return params.status;
        }

        col_data.get_data()[i] = res;
    }
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                          int64_t end_idx, BufferWritable& bw,
                                                          FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

Status DataTypeTimeStampTzSerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                            BufferWritable& bw,
                                                            FormatOptions& options) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;
    if (_nesting_level > 1) {
        bw.write('"');
    }
    auto val = assert_cast<const ColumnTimeStampTz&, TypeCheckOnRelease::DISABLE>(*ptr).get_element(
            row_num);

    auto str = val.to_string(*options.timezone, _scale);
    bw.write(str.data(), str.size());

    if (_nesting_level > 1) {
        bw.write('"');
    }
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::deserialize_column_from_json_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR();
    return Status::OK();
}
Status DataTypeTimeStampTzSerDe::deserialize_one_cell_from_json(
        IColumn& column, Slice& slice, const FormatOptions& options) const {
    auto& column_data = assert_cast<ColumnTimeStampTz&, TypeCheckOnRelease::DISABLE>(column);
    if (_nesting_level > 1) {
        slice.trim_quote();
    }
    CastParameters params {.status = Status::OK(), .is_strict = false};
    TimestampTzValue res;

    if (StringRef str(slice.data, slice.size);
        !CastToTimestampTz::from_string(str, res, params, options.timezone, _scale)) {
        return Status::InvalidArgument("parse timestamptz fail, string: '{}'", str.to_string());
    }
    column_data.insert_value(res);
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::write_column_to_mysql_binary(const IColumn& column,
                                                              MysqlRowBinaryBuffer& result,
                                                              int64_t row_idx, bool col_const,
                                                              const FormatOptions& options) const {
    const auto& data = assert_cast<const ColumnTimeStampTz&>(column).get_data();
    const auto col_index = index_check_const(row_idx, col_const);
    auto val = data[col_index];
    if (UNLIKELY(0 != result.push_timestamptz(val, *options.timezone, _scale))) {
        return Status::InternalError("pack mysql buffer failed.");
    }
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::write_column_to_arrow(const IColumn& column,
                                                       const NullMap* null_map,
                                                       arrow::ArrayBuilder* array_builder,
                                                       int64_t start, int64_t end,
                                                       const cctz::time_zone& ctz) const {
    const auto& col_data = assert_cast<const ColumnTimeStampTz&>(column).get_data();
    auto& timestamp_builder = assert_cast<arrow::TimestampBuilder&>(*array_builder);
    std::shared_ptr<arrow::TimestampType> timestamp_type =
            std::static_pointer_cast<arrow::TimestampType>(array_builder->type());
    static const auto& UTC = cctz::utc_time_zone();
    for (size_t i = start; i < end; ++i) {
        if (null_map && (*null_map)[i]) {
            RETURN_IF_ERROR(
                    checkArrowStatus(timestamp_builder.AppendNull(), column, *array_builder));
        } else {
            int64_t timestamp = 0;
            const auto& tz = col_data[i];
            tz.unix_timestamp(&timestamp, UTC);

            if (_scale > 3) {
                uint32_t microsecond = tz.microsecond();
                timestamp = (timestamp * 1000000) + microsecond;
            } else if (_scale > 0) {
                uint32_t millisecond = tz.microsecond() / 1000;
                timestamp = (timestamp * 1000) + millisecond;
            }
            RETURN_IF_ERROR(
                    checkArrowStatus(timestamp_builder.Append(timestamp), column, *array_builder));
        }
    }
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::write_column_to_paimon_arrow(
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

/**
 * Reads an Arrow timestamp array into a TIMESTAMPTZ column.
 *
 * <p>Without this the base DataTypeNumberSerDe<TYPE_TIMESTAMPTZ> reader runs instead, and its
 * fixed-width path memcpy's the array's int64 epoch values straight into the column -- whose element
 * is a PACKED date/time value, not an epoch. Both are 8 bytes wide, so no check catches it: the scan
 * succeeds and every row is silently wrong. That is why an unreadable Arrow type below is an error
 * rather than a fallback.
 *
 * <p>The value is read as an instant on the UTC line, which is the inverse of what
 * write_column_to_arrow emits (it converts with cctz::utc_time_zone(), not with ctz). ctz is
 * therefore unused here: an Arrow timestamp's zone -- whether it names one or not -- describes how
 * to DISPLAY the instant, and TIMESTAMPTZ stores the instant itself.
 */
Status DataTypeTimeStampTzSerDe::read_column_from_arrow(IColumn& column,
                                                        const arrow::Array* arrow_array,
                                                        int64_t start, int64_t end,
                                                        const cctz::time_zone& ctz) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_array_range(*arrow_array, start, end);
    }
    if (arrow_array->type()->id() != arrow::Type::TIMESTAMP) {
        LOG(WARNING) << "not support convert to timestamptz from arrow type:"
                     << arrow_array->type()->id();
        return Status::InternalError("not support convert to timestamptz from arrow type: {}",
                                     arrow_array->type()->id());
    }
    const auto* concrete_array = assert_cast<const arrow::TimestampArray*>(arrow_array);
    if (config::enable_arrow_input_validation) {
        check_arrow_fixed_width_buffer(*concrete_array, sizeof(arrow::TimestampArray::value_type));
    }
    const auto type = std::static_pointer_cast<arrow::TimestampType>(arrow_array->type());
    // Scale each unit to the microseconds the column stores. NANO is divided rather than refused:
    // sub-microsecond precision is beyond what any Doris datetime type keeps, and rejecting the
    // column over a digit would make whole tables unreadable.
    int64_t multiplier = 1;
    int64_t divisor = 1;
    switch (type->unit()) {
    case arrow::TimeUnit::type::SECOND:
        multiplier = 1000000;
        break;
    case arrow::TimeUnit::type::MILLI:
        multiplier = 1000;
        break;
    case arrow::TimeUnit::type::MICRO:
        break;
    case arrow::TimeUnit::type::NANO:
        divisor = 1000;
        break;
    default:
        LOG(WARNING) << "not support convert to timestamptz from time_unit:" << type->unit();
        return Status::InvalidArgument("not support convert to timestamptz from time_unit: {}",
                                       type->unit());
    }

    auto& col_data = assert_cast<ColumnTimeStampTz&>(column).get_data();
    const auto* base_ptr = reinterpret_cast<const uint8_t*>(concrete_array->raw_values());
    const size_t element_size = sizeof(int64_t);
    for (auto value_i = start; value_i < end; ++value_i) {
        // One value per row including the null ones: the caller (DataTypeNullableSerDe) has already
        // taken the validity bitmap and hands the whole range down. The value under a null slot is
        // whatever the source left there, so it must not be converted -- a garbage epoch would fail
        // the range check below and take a well-formed batch down with it.
        if (concrete_array->IsNull(value_i)) {
            col_data.push_back(TimestampTzValue());
            continue;
        }
        const uint8_t* raw_byte_ptr = base_ptr + value_i * element_size;
        auto value = unaligned_load<int64_t>(raw_byte_ptr);
        int64_t timestamp_micros = 0;
        if (__builtin_mul_overflow(value, multiplier, &timestamp_micros)) {
            return Status::DataQualityError(
                    "Arrow timestamp {} in unit {} overflows the microsecond range of TIMESTAMPTZ",
                    value, static_cast<int>(type->unit()));
        }
        if (divisor != 1) {
            // Floor, not truncate: C++ integer division rounds toward zero, which would move a
            // pre-1970 instant forward by up to one microsecond.
            int64_t remainder = timestamp_micros % divisor;
            timestamp_micros /= divisor;
            if (remainder < 0) {
                --timestamp_micros;
            }
        }
        RETURN_IF_ERROR(append_timestamptz_from_utc_epoch_micros(col_data, timestamp_micros));
    }
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::write_column_to_orc(const std::string& timezone,
                                                     const IColumn& column, const NullMap* null_map,
                                                     orc::ColumnVectorBatch* orc_col_batch,
                                                     int64_t start, int64_t end, Arena& arena,
                                                     const FormatOptions& options) const {
    const auto& col_data = assert_cast<const ColumnTimeStampTz&>(column).get_data();
    auto* cur_batch = dynamic_cast<orc::TimestampVectorBatch*>(orc_col_batch);
    static const int64_t micro_to_nano_second = 1000;
    static const auto& UTC = cctz::utc_time_zone();
    for (size_t row_id = start; row_id < end; row_id++) {
        if (cur_batch->notNull[row_id] == 0) {
            continue;
        }

        int64_t timestamp = 0;
        col_data[row_id].unix_timestamp(&timestamp, UTC);

        // ORC-645 increments this second to zero, making it indistinguishable from a
        // positive instant. Reject it before the writer can silently corrupt the value.
        if (timestamp == -1 && col_data[row_id].microsecond() >= 1000) {
            return Status::NotSupported(
                    "ORC cannot represent pre-epoch timestamp fractions in [-0.999, 0) seconds "
                    "without data loss; use Parquet for these values");
        }
        cur_batch->data[row_id] = timestamp;
        cur_batch->nanoseconds[row_id] = col_data[row_id].microsecond() * micro_to_nano_second;
    }
    cur_batch->numElements = end - start;
    return Status::OK();
}

Status DataTypeTimeStampTzSerDe::read_column_from_decoded_values(
        IColumn& column, const DecodedColumnView& view) const {
    if (view.value_kind != DecodedValueKind::INT64 && view.value_kind != DecodedValueKind::INT96) {
        return decoded_column_view_handle_conversion_failure(
                column, view,
                Status::NotSupported("TIMESTAMPTZ decoded reader expects INT64 or INT96 source"));
    }
    if (view.values == nullptr && decoded_column_view_has_non_null_value(view)) {
        return Status::Corruption("Decoded value buffer is null for {}", column.get_name());
    }

    auto& data = assert_cast<ColumnTimeStampTz&>(column).get_data();
    const auto old_size = data.size();
    if (view.value_kind == DecodedValueKind::INT96) {
        const auto* values = reinterpret_cast<const ParquetInt96Timestamp*>(view.values);
        for (int64_t row = 0; row < view.row_count; ++row) {
            if (decoded_column_view_row_is_null(view, row)) {
                data.push_back(TimestampTzValue());
                continue;
            }
            int64_t timestamp_micros;
            auto status = parquet_int96_timestamp_micros(values[row], &timestamp_micros);
            if (status.ok()) {
                status = append_timestamptz_from_utc_epoch_micros(data, timestamp_micros);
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
    for (int64_t row = 0; row < view.row_count; ++row) {
        if (decoded_column_view_row_is_null(view, row)) {
            data.push_back(TimestampTzValue());
            continue;
        }
        int64_t timestamp_micros;
        auto status = parquet_timestamp_micros(decoded_parquet_time_unit(view), values[row],
                                               &timestamp_micros);
        if (status.ok()) {
            status = append_timestamptz_from_utc_epoch_micros(data, timestamp_micros);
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

Status DataTypeTimeStampTzSerDe::read_parquet_dictionary(
        IColumn& column, ParquetDecodeSource& source, const ParquetDecodeContext& context) const {
    TimestampTzParquetConsumer consumer(column, context);
    RejectTimestampTzBinaryConsumer binary_consumer;
    return source.decode_dictionary(consumer, binary_consumer);
}

Status DataTypeTimeStampTzSerDe::read_column_from_parquet(
        IColumn& column, ParquetDecodeSource& source, const ParquetDecodeContext& context,
        size_t num_values, ParquetMaterializationState& state) const {
    if (context.physical_type != ParquetPhysicalType::INT64 &&
        context.physical_type != ParquetPhysicalType::INT96) {
        return Status::NotSupported("TIMESTAMPTZ expects Parquet INT64 or INT96");
    }
    TimestampTzParquetConsumer consumer(column, context, &state);
    if (context.encoding != ParquetValueEncoding::DICTIONARY) {
        return source.decode_fixed_values(num_values, consumer);
    }
    if (state.dictionary_generation != source.dictionary_generation()) {
        state.typed_dictionary = column.clone_empty();
        auto* output_null_map = state.begin_dictionary_conversion(source.dictionary_size());
        TimestampTzParquetConsumer dictionary_consumer(*state.typed_dictionary, context, &state);
        RejectTimestampTzBinaryConsumer binary_consumer;
        const Status dictionary_status =
                source.decode_dictionary(dictionary_consumer, binary_consumer);
        state.end_dictionary_conversion(output_null_map);
        RETURN_IF_ERROR(dictionary_status);
        DORIS_CHECK_EQ(state.typed_dictionary->size(), source.dictionary_size());
        state.dictionary_generation = source.dictionary_generation();
    }
    return state.materialize_dictionary(column, source, num_values);
}

bool DataTypeTimeStampTzSerDe::supports_parquet_raw_predicate(
        const ParquetDecodeContext& context) const {
    return context.encoding != ParquetValueEncoding::DICTIONARY &&
           (context.physical_type == ParquetPhysicalType::INT64 ||
            context.physical_type == ParquetPhysicalType::INT96) &&
           context.logical_type == ParquetLogicalType::TIMESTAMP;
}

Status DataTypeTimeStampTzSerDe::read_parquet_raw_predicate(
        ParquetDecodeSource& source, const ParquetDecodeContext& context, size_t num_values,
        bool enable_strict_mode, ParquetLogicalValueConsumer& consumer) const {
    if (!supports_parquet_raw_predicate(context)) {
        return Status::NotSupported("Unsupported Parquet raw predicate conversion for TIMESTAMPTZ");
    }
    TimestampTzPredicateParquetConsumer predicate_consumer(context, enable_strict_mode, consumer,
                                                           _parquet_predicate_values,
                                                           _parquet_predicate_nulls);
    return source.decode_fixed_values(num_values, predicate_consumer);
}

std::string DataTypeTimeStampTzSerDe::to_olap_string(const Field& field) const {
    return CastToString::from_timestamptz(field.get<TYPE_TIMESTAMPTZ>(), 6);
}

void DataTypeTimeStampTzSerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                        ColumnString::Chars& chars,
                                                        int64_t row_num) const {
    const auto type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ);
    const auto& data_ref = assert_cast<const ColumnTimeStampTz&>(src_column).get_data_at(row_num);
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

Status DataTypeTimeStampTzSerDe::read_column_from_orc(IColumn& column,
                                                      const OrcDecodedColumnView& view) const {
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.batch != nullptr);
    DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::TIMESTAMP_INSTANT);
    DORIS_CHECK(view.enable_mapping_timestamp_tz);
    if (orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows) == 0) {
        return Status::OK();
    }
    return decode_timestamp_tz_orc_values(column, view);
}

} // namespace doris
