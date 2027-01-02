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

#include "core/data_type_serde/data_type_datev2_serde.h"

#include <arrow/builder.h>
#include <cctz/time_zone.h>
#include <fmt/core.h>

#include <cstdint>
#include <limits>
#include <vector>

#include "common/config.h"
#include "core/column/column_const.h"
#include "core/column/column_execute_util.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/parquet_decode_source.h"
#include "core/types.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/cast/cast_to_datev2_impl.hpp"
#include "exprs/function/cast/cast_to_string.h"
#include "storage/olap_common.h"

namespace doris {

namespace {

Status decode_date_orc_values(const DataTypeSerDe& serde, IColumn& column,
                              const OrcDecodedColumnView& orc_view) {
    const auto* orc_batch = dynamic_cast<const ::orc::LongVectorBatch*>(orc_view.batch);
    if (orc_batch == nullptr) {
        return Status::InternalError("Unexpected ORC date batch type {}",
                                     orc_view.batch->toString());
    }
    auto view = orc_serde_utils::make_orc_decoded_view(orc_view, DecodedValueKind::INT32);
    NullMap null_map;
    orc_serde_utils::fill_orc_decoded_null_map(*orc_view.batch, orc_view.rows,
                                               orc_view.selected_rows, &null_map);
    view.null_map = null_map.empty() ? nullptr : null_map.data();
    const auto output_rows =
            orc_serde_utils::orc_decode_row_count(orc_view.rows, orc_view.selected_rows);
    std::vector<int32_t> date_values;
    date_values.resize(output_rows);
    for (size_t row = 0; row < output_rows; ++row) {
        const auto source_row = orc_serde_utils::orc_source_row_at(row, orc_view.selected_rows);
        // The payload of a null slot is undefined, so it is zeroed rather than range-checked;
        // `read_column_from_decoded_values` never decodes it.
        if (view.null_map != nullptr && view.null_map[row] != 0) {
            date_values[row] = 0;
            continue;
        }
        // ORC DATE is days since 1970-01-01 in the proleptic Gregorian calendar, the same encoding
        // `decode_epoch_days()` expects, but ORC hands it over in an int64 batch. Reject a value
        // that does not fit the int32 view here, while the real file value is still available for
        // the message, instead of narrowing it blindly.
        const int64_t file_days = orc_batch->data[source_row];
        if (file_days < std::numeric_limits<int32_t>::min() ||
            file_days > std::numeric_limits<int32_t>::max()) {
            return Status::DataQualityError(
                    "DATE value {} is outside the Doris DATE range (0000-01-01..9999-12-31, "
                    "0000-02-29 excluded)",
                    file_days);
        }
        date_values[row] = static_cast<int32_t>(file_days);
    }
    view.values = reinterpret_cast<const uint8_t*>(date_values.data());
    RETURN_IF_ERROR(orc_serde_utils::read_decoded_values(serde, column, &view));
    return Status::OK();
}

// Shared by every "days since 1970-01-01" source: Parquet, ORC and Arrow date32/date64. The
// message must therefore not name one format, and it carries the value so a broken file can be
// identified without re-reading it.
Status decode_epoch_days(int64_t encoded_date, DateV2Value<DateV2ValueType>* value) {
    DORIS_CHECK(value != nullptr);
    const int64_t day_number = epoch_days_to_daynr(encoded_date);
    if (day_number == 0 || !value->get_date_from_daynr(static_cast<uint64_t>(day_number))) {
        return Status::DataQualityError(
                "DATE value {} is outside the Doris DATE range (0000-01-01..9999-12-31, "
                "0000-02-29 excluded)",
                encoded_date);
    }
    return Status::OK();
}

class DateV2ParquetConsumer final : public ParquetFixedValueConsumer {
public:
    explicit DateV2ParquetConsumer(IColumn& column, ParquetMaterializationState* state = nullptr)
            : DateV2ParquetConsumer(assert_cast<ColumnDateV2&>(column).get_data(), state) {}

    explicit DateV2ParquetConsumer(ColumnDateV2::Container& data,
                                   ParquetMaterializationState* state = nullptr)
            : _data(data), _state(state) {}

    Status consume(const uint8_t* values, size_t num_values, size_t value_width) override {
        DORIS_CHECK_EQ(value_width, sizeof(int32_t));
        const size_t old_size = _data.size();
        _data.resize(old_size + num_values);
        for (size_t row = 0; row < num_values; ++row) {
            DateV2Value<DateV2ValueType> value;
            const auto status = decode_epoch_days(
                    unaligned_load<int32_t>(values + row * sizeof(int32_t)), &value);
            if (!status.ok()) {
                if (_state != nullptr && _state->mark_conversion_failure(old_size + row)) {
                    _data[old_size + row] = DateV2Value<DateV2ValueType>();
                    continue;
                }
                _data.resize(old_size);
                return status;
            }
            _data[old_size + row] = value;
        }
        return Status::OK();
    }

private:
    ColumnDateV2::Container& _data;
    ParquetMaterializationState* _state;
};

class RejectDateV2BinaryConsumer final : public ParquetBinaryValueConsumer {
public:
    Status consume(const StringRef* values, size_t num_values) override {
        return Status::NotSupported("Binary Parquet values cannot be materialized as DATEV2");
    }
};

class DateV2PredicateParquetConsumer final : public ParquetFixedValueConsumer {
public:
    DateV2PredicateParquetConsumer(bool enable_strict_mode, ParquetLogicalValueConsumer& consumer,
                                   ColumnDateV2::Container& logical_values,
                                   IColumn::Filter& conversion_nulls)
            : _enable_strict_mode(enable_strict_mode),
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
        DateV2ParquetConsumer converter(_logical_values, &state);
        RETURN_IF_ERROR(converter.consume(values, num_values, value_width));
        return _consumer.consume(reinterpret_cast<const uint8_t*>(_logical_values.data()),
                                 num_values, sizeof(DateV2Value<DateV2ValueType>),
                                 _conversion_nulls.data());
    }

private:
    bool _enable_strict_mode;
    ParquetLogicalValueConsumer& _consumer;
    ColumnDateV2::Container& _logical_values;
    IColumn::Filter& _conversion_nulls;
};

} // namespace

Status DataTypeDateV2SerDe::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                     int64_t end_idx, BufferWritable& bw,
                                                     FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

Status DataTypeDateV2SerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                       BufferWritable& bw,
                                                       FormatOptions& options) const {
    if (_nesting_level > 1) {
        bw.write('"');
    }
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;

    auto val = assert_cast<const ColumnDateV2&>(*ptr).get_element(row_num);

    char buf[64];
    char* pos = val.to_string(buf);
    // DateTime to_string the end is /0
    bw.write(buf, pos - buf - 1);
    if (_nesting_level > 1) {
        bw.write('"');
    }
    return Status::OK();
}

Status DataTypeDateV2SerDe::deserialize_column_from_json_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR();
    return Status::OK();
}

Status DataTypeDateV2SerDe::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                           const FormatOptions& options) const {
    if (_nesting_level > 1) {
        slice.trim_quote();
    }
    auto& column_data = assert_cast<ColumnDateV2&>(column);
    DateV2Value<DateV2ValueType> val;
    StringRef str(slice.data, slice.size);
    CastParameters params;
    if (!CastToDateV2::from_string_non_strict_mode(str, val, nullptr, params)) {
        return Status::InvalidArgument("parse date fail, string: '{}'", str.to_string());
    }
    column_data.insert_value(val);
    return Status::OK();
}

Status DataTypeDateV2SerDe::write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                                  arrow::ArrayBuilder* array_builder, int64_t start,
                                                  int64_t end, const cctz::time_zone& ctz) const {
    const auto& col_data = static_cast<const ColumnDateV2&>(column).get_data();
    auto& date32_builder = assert_cast<arrow::Date32Builder&>(*array_builder);
    for (size_t i = start; i < end; ++i) {
        if (null_map && (*null_map)[i]) {
            RETURN_IF_ERROR(checkArrowStatus(date32_builder.AppendNull(), column, *array_builder));
        } else {
            RETURN_IF_ERROR(checkArrowStatus(
                    date32_builder.Append(daynr_to_epoch_days(col_data[i].daynr())), column,
                    *array_builder));
        }
    }
    return Status::OK();
}

Status DataTypeDateV2SerDe::read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array,
                                                   int64_t start, int64_t end,
                                                   const cctz::time_zone& ctz) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_no_offset(*arrow_array);
    }
    auto& col_data = static_cast<ColumnDateV2&>(column).get_data();
    if (arrow_array->type_id() == arrow::Type::DATE64) {
        static constexpr int64_t MILLISECONDS_PER_DAY = 24 * 60 * 60 * 1000;
        const auto* concrete_array = dynamic_cast<const arrow::Date64Array*>(arrow_array);
        if (concrete_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow Date64Array, got {}",
                                           arrow_array->type()->name());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_array_range(*concrete_array, start, end);
            check_arrow_fixed_width_buffer(*concrete_array, sizeof(arrow::Date64Array::value_type));
        }
        for (int64_t value_i = start; value_i < end; ++value_i) {
            if (concrete_array->IsNull(value_i)) {
                col_data.emplace_back(DateV2Value<DateV2ValueType>());
                continue;
            }
            const int64_t milliseconds = concrete_array->Value(value_i);
            if (milliseconds % MILLISECONDS_PER_DAY != 0) {
                return Status::InvalidArgument(
                        "Arrow Date64 value must contain whole days: row={}, milliseconds={}",
                        value_i, milliseconds);
            }
            DateV2Value<DateV2ValueType> value;
            if (const auto status = decode_epoch_days(milliseconds / MILLISECONDS_PER_DAY, &value);
                !status.ok()) {
                return Status::InvalidArgument(
                        "Arrow Date64 value is outside the Doris DATE range: "
                        "row={}, milliseconds={}",
                        value_i, milliseconds);
            }
            col_data.emplace_back(value);
        }
    } else if (arrow_array->type_id() == arrow::Type::DATE32) {
        const auto* concrete_array = dynamic_cast<const arrow::Date32Array*>(arrow_array);
        if (concrete_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow Date32Array, got {}",
                                           arrow_array->type()->name());
        }
        const auto* base_ptr = reinterpret_cast<const uint8_t*>(concrete_array->raw_values());
        const size_t element_size = sizeof(int32_t);
        for (auto value_i = start; value_i < end; ++value_i) {
            // A null slot has no calendar value and its payload may be outside the DATE range.
            if (concrete_array->IsNull(value_i)) {
                col_data.emplace_back(DateV2Value<DateV2ValueType>());
                continue;
            }
            const uint8_t* raw_byte_ptr = base_ptr + value_i * element_size;
            auto date_value = unaligned_load<int32_t>(raw_byte_ptr);

            DateV2Value<DateV2ValueType> v;
            // Gregorian year zero has a leap day Doris cannot represent; ordinary day-number
            // addition would also shift January and February by one day.
            if (const auto status = decode_epoch_days(date_value, &v); !status.ok()) {
                return Status::InvalidArgument(
                        "Arrow Date32 value is outside the Doris DATE range: row={}, days={}",
                        value_i, date_value);
            }
            col_data.emplace_back(v);
        }
    } else {
        return Status::InvalidArgument("Expected Arrow Date32Array or Date64Array, got {}",
                                       arrow_array->type()->name());
    }
    return Status::OK();
}

Status DataTypeDateV2SerDe::read_column_from_decoded_values(IColumn& column,
                                                            const DecodedColumnView& view) const {
    if (view.value_kind != DecodedValueKind::INT32) {
        return decoded_column_view_handle_conversion_failure(
                column, view, Status::NotSupported("DATEV2 decoded reader expects INT32 source"));
    }
    if (view.values == nullptr && decoded_column_view_has_non_null_value(view)) {
        return Status::Corruption("Decoded value buffer is null for {}", column.get_name());
    }
    auto& data = assert_cast<ColumnDateV2&>(column).get_data();
    const auto old_size = data.size();
    const auto* values = reinterpret_cast<const int32_t*>(view.values);
    for (int64_t row = 0; row < view.row_count; ++row) {
        if (decoded_column_view_row_is_null(view, row)) {
            data.push_back(DateV2Value<DateV2ValueType>());
            continue;
        }
        DateV2Value<DateV2ValueType> date_v2;
        const auto status = decode_epoch_days(values[row], &date_v2);
        if (!status.ok()) {
            // Decoded values back both metadata conversion and native materialization. Preserve
            // strict errors while allowing nullable non-strict scans to mark only the bad row.
            if (decoded_column_view_can_null_on_conversion_failure(view)) {
                decoded_column_view_insert_null_on_conversion_failure(column, view, row);
                continue;
            }
            data.resize(old_size);
            return status;
        }
        data.push_back(date_v2);
    }
    return Status::OK();
}

Status DataTypeDateV2SerDe::read_parquet_dictionary(IColumn& column, ParquetDecodeSource& source,
                                                    const ParquetDecodeContext& context) const {
    DateV2ParquetConsumer consumer(column);
    RejectDateV2BinaryConsumer binary_consumer;
    return source.decode_dictionary(consumer, binary_consumer);
}

Status DataTypeDateV2SerDe::read_column_from_parquet(IColumn& column, ParquetDecodeSource& source,
                                                     const ParquetDecodeContext& context,
                                                     size_t num_values,
                                                     ParquetMaterializationState& state) const {
    if (context.physical_type != ParquetPhysicalType::INT32 ||
        context.logical_type != ParquetLogicalType::DATE) {
        return Status::NotSupported("DATEV2 expects Parquet DATE stored as INT32");
    }
    DateV2ParquetConsumer consumer(column, &state);
    if (context.encoding != ParquetValueEncoding::DICTIONARY) {
        return source.decode_fixed_values(num_values, consumer);
    }
    if (state.dictionary_generation != source.dictionary_generation()) {
        state.typed_dictionary = column.clone_empty();
        auto* output_null_map = state.begin_dictionary_conversion(source.dictionary_size());
        DateV2ParquetConsumer dictionary_consumer(*state.typed_dictionary, &state);
        RejectDateV2BinaryConsumer binary_consumer;
        const Status dictionary_status =
                source.decode_dictionary(dictionary_consumer, binary_consumer);
        state.end_dictionary_conversion(output_null_map);
        RETURN_IF_ERROR(dictionary_status);
        DORIS_CHECK_EQ(state.typed_dictionary->size(), source.dictionary_size());
        state.dictionary_generation = source.dictionary_generation();
    }
    return state.materialize_dictionary(column, source, num_values);
}

bool DataTypeDateV2SerDe::supports_parquet_raw_predicate(
        const ParquetDecodeContext& context) const {
    return context.encoding != ParquetValueEncoding::DICTIONARY &&
           context.physical_type == ParquetPhysicalType::INT32 &&
           context.logical_type == ParquetLogicalType::DATE;
}

Status DataTypeDateV2SerDe::read_parquet_raw_predicate(
        ParquetDecodeSource& source, const ParquetDecodeContext& context, size_t num_values,
        bool enable_strict_mode, ParquetLogicalValueConsumer& consumer) const {
    if (!supports_parquet_raw_predicate(context)) {
        return Status::NotSupported("Unsupported Parquet raw predicate conversion for DATEV2");
    }
    DateV2PredicateParquetConsumer predicate_consumer(
            enable_strict_mode, consumer, _parquet_predicate_values, _parquet_predicate_nulls);
    return source.decode_fixed_values(num_values, predicate_consumer);
}

Status DataTypeDateV2SerDe::write_column_to_mysql_binary(const IColumn& column,
                                                         MysqlRowBinaryBuffer& result,
                                                         int64_t row_idx, bool col_const,
                                                         const FormatOptions& options) const {
    const auto& data = assert_cast<const ColumnDateV2&>(column).get_data();
    auto col_index = index_check_const(row_idx, col_const);
    DateV2Value<DateV2ValueType> date_val = data[col_index];
    if (UNLIKELY(0 != result.push_vec_datetime(date_val))) {
        return Status::InternalError("pack mysql buffer failed.");
    }
    return Status::OK();
}

Status DataTypeDateV2SerDe::write_column_to_orc(const std::string& timezone, const IColumn& column,
                                                const NullMap* null_map,
                                                orc::ColumnVectorBatch* orc_col_batch,
                                                int64_t start, int64_t end, Arena& arena,
                                                const FormatOptions& options) const {
    const auto& col_data = assert_cast<const ColumnDateV2&>(column).get_data();
    auto* cur_batch = dynamic_cast<orc::LongVectorBatch*>(orc_col_batch);
    for (size_t row_id = start; row_id < end; row_id++) {
        if (cur_batch->notNull[row_id] == 0) {
            continue;
        }
        cur_batch->data[row_id] = daynr_to_epoch_days(col_data[row_id].daynr());
    }
    cur_batch->numElements = end - start;
    return Status::OK();
}

Status DataTypeDateV2SerDe::deserialize_column_from_fixed_json(IColumn& column, Slice& slice,
                                                               uint64_t rows,
                                                               uint64_t* num_deserialized,
                                                               const FormatOptions& options) const {
    if (rows < 1) [[unlikely]] {
        return Status::OK();
    }
    Status st = deserialize_one_cell_from_json(column, slice, options);
    if (!st.ok()) {
        return st;
    }
    DataTypeDateV2SerDe::insert_column_last_value_multiple_times(column, rows - 1);
    *num_deserialized = rows;
    return Status::OK();
}

void DataTypeDateV2SerDe::insert_column_last_value_multiple_times(IColumn& column,
                                                                  uint64_t times) const {
    if (times < 1) [[unlikely]] {
        return;
    }
    auto& col = assert_cast<ColumnDateV2&>(column);
    auto sz = col.size();
    auto val = col.get_element(sz - 1);

    col.insert_many_vals(val, times);
}

void DataTypeDateV2SerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                   ColumnString::Chars& chars,
                                                   int64_t row_num) const {
    const uint8_t type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_DATEV2);
    const auto& data_ref =
            assert_cast<const ColumnVector<TYPE_DATEV2>&>(src_column).get_data_at(row_num);

    const size_t old_size = chars.size();
    const size_t new_size = old_size + sizeof(uint8_t) + data_ref.size;
    chars.resize(new_size);

    memcpy(chars.data() + old_size, reinterpret_cast<const char*>(&type), sizeof(uint8_t));
    memcpy(chars.data() + old_size + sizeof(uint8_t), data_ref.data, data_ref.size);
}

// NOLINTBEGIN(readability-function-size)
// NOLINTBEGIN(readability-function-cognitive-complexity)
Status DataTypeDateV2SerDe::from_string_batch(const ColumnPtr& col_str, ColumnNullable& col_res,
                                              const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    auto& col_data = assert_cast<ColumnDateV2&>(col_res.get_nested_column());
    auto& col_nullmap = col_res.get_null_map_column();
    size_t row = str_view.size();
    col_res.resize(row);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateV2::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        DateV2Value<DateV2ValueType> res;
        // set false to `is_strict`, it will not set error code cuz we dont need then speed up the process.
        // then we rely on return value to check success.
        // return value only represent OK or InvalidArgument for other error(like InternalError) in parser, MUST throw
        // Exception!
        if (!CastToDateV2::from_string_non_strict_mode(str, res, options.timezone, params))
                [[unlikely]] {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATE_V2;
        } else {
            col_nullmap.get_data()[i] = false;
            col_data.get_data()[i] = res;
        }
    }
    return Status::OK();
}

// Deserializes a DateV2 value from its OLAP string representation (e.g. from ZoneMap protobuf).
// This is the inverse of to_olap_string().
//
// Uses strptime("%Y-%m-%d") to parse, then bit-packs into DateV2 internal format:
//   uint32_t value = (year << 9) | (month << 5) | day
//
// Expected input format: "YYYY-MM-DD", e.g. "2023-10-15"
// On parse failure, falls back to MIN_DATE_V2, the packed lower-bound DateV2 value.
Status DataTypeDateV2SerDe::from_olap_string(const std::string& str, Field& field,
                                             const FormatOptions& options) const {
    CastParameters params {.status = Status::OK(), .is_strict = false};

    DateV2Value<DateV2ValueType> res;
    tm time_tm;
    char* tmp = strptime(str.c_str(), "%Y-%m-%d", &time_tm);

    // In paths like partial update, we may fill default values into zonemap, while the default values for date-related
    // types are filled with the default value 0 of the number base, corresponding to the date 0000-00-00, which is not always valid.
    // so for the parse path of zonemap strings, we swallow the failure and return a default value. the value itself does not matter,
    // after compaction it will be replaced.
    if (nullptr != tmp) {
        uint32_t value =
                ((time_tm.tm_year + 1900) << 9) | ((time_tm.tm_mon + 1) << 5) | time_tm.tm_mday;
        res = DateV2Value<DateV2ValueType>(value);
    } else {
        res = DateV2Value<DateV2ValueType>(MIN_DATE_V2);
    }
    field = Field::create_field<TYPE_DATEV2>(std::move(res));
    return Status::OK();
}

Status DataTypeDateV2SerDe::from_string_strict_mode_batch(const ColumnPtr& col_str,
                                                          IColumn& col_res,
                                                          const FormatOptions& options) const {
    const auto str_view = ColumnView<TYPE_STRING>::create(col_str);
    size_t row = str_view.size();
    col_res.resize(row);
    auto& col_data = assert_cast<ColumnDateV2&>(col_res);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < row; ++i) {
        if (str_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateV2::default_value();
            continue;
        }
        auto str = str_view.value_at(i);
        DateV2Value<DateV2ValueType> res;
        CastToDateV2::from_string_strict_mode<DatelikeParseMode::STRICT>(str, res, options.timezone,
                                                                         params);
        // only after we called something with `IS_STRICT = true`, params.status will be set
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to date failed: ", str.to_string_view()));
            return params.status;
        }

        col_data.get_data()[i] = res;
    }
    return Status::OK();
}

Status DataTypeDateV2SerDe::from_string(StringRef& str, IColumn& column,
                                        const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnDateV2&>(column);

    CastParameters params {.status = Status::OK(), .is_strict = false};

    DateV2Value<DateV2ValueType> res;
    // set false to `is_strict`, it will not set error code cuz we dont need then speed up the process.
    // then we rely on return value to check success.
    // return value only represent OK or InvalidArgument for other error(like InternalError) in parser, MUST throw
    // Exception!
    if (!CastToDateV2::from_string_non_strict_mode(str, res, options.timezone, params))
            [[unlikely]] {
        return Status::InvalidArgument("parse datev2 fail, string: '{}'", str.to_string());
    }
    col_data.insert_value(res);
    return Status::OK();
}

Status DataTypeDateV2SerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                    const FormatOptions& options) const {
    auto& col_data = assert_cast<ColumnDateV2&>(column);

    CastParameters params {.status = Status::OK(), .is_strict = true};

    DateV2Value<DateV2ValueType> res;
    CastToDateV2::from_string_strict_mode<DatelikeParseMode::STRICT>(str, res, options.timezone,
                                                                     params);
    // only after we called something with `IS_STRICT = true`, params.status will be set
    if (!params.status.ok()) [[unlikely]] {
        params.status.prepend(fmt::format("parse {} to date failed: ", str.to_string_view()));
        return params.status;
    }

    col_data.insert_value(res);
    return Status::OK();
}

template <typename IntDataType>
Status DataTypeDateV2SerDe::from_int_batch(const ColumnPtr& int_col,
                                           ColumnNullable& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnDateV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = int_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateV2::default_value();
            continue;
        }
        DateV2Value<DateV2ValueType> val;
        if (CastToDateV2::from_integer<DatelikeParseMode::NON_STRICT>(int_view.value_at(i), val,
                                                                      params)) [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATE_V2;
        }
    }
    return Status::OK();
}

template <typename IntDataType>
Status DataTypeDateV2SerDe::from_int_strict_mode_batch(const ColumnPtr& int_col,
                                                       IColumn& target_col) const {
    auto int_view = ColumnView<IntDataType::PType>::create(int_col);
    auto& col_data = assert_cast<ColumnDateV2&>(target_col);
    const size_t rows = int_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (int_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateV2::default_value();
            continue;
        }
        const auto elem = int_view.value_at(i);
        DateV2Value<DateV2ValueType> val;
        CastToDateV2::from_integer<DatelikeParseMode::STRICT>(elem, val, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to date failed: ", elem));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeDateV2SerDe::from_float_batch(const ColumnPtr& float_col,
                                             ColumnNullable& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnDateV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = float_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateV2::default_value();
            continue;
        }
        DateV2Value<DateV2ValueType> val;
        if (CastToDateV2::from_float<DatelikeParseMode::NON_STRICT>(float_view.value_at(i), val,
                                                                    params)) [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATE_V2;
        }
    }
    return Status::OK();
}

template <typename FloatDataType>
Status DataTypeDateV2SerDe::from_float_strict_mode_batch(const ColumnPtr& float_col,
                                                         IColumn& target_col) const {
    auto float_view = ColumnView<FloatDataType::PType>::create(float_col);
    auto& col_data = assert_cast<ColumnDateV2&>(target_col);
    const size_t rows = float_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (float_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateV2::default_value();
            continue;
        }
        const auto elem = float_view.value_at(i);
        DateV2Value<DateV2ValueType> val;
        CastToDateV2::from_float<DatelikeParseMode::STRICT>(elem, val, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(fmt::format("parse {} to date failed: ", elem));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeDateV2SerDe::from_decimal_batch(const ColumnPtr& decimal_col,
                                               ColumnNullable& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnDateV2&>(target_col.get_nested_column());
    auto& col_nullmap = target_col.get_null_map_column();
    const size_t rows = decimal_view.size();
    col_data.resize(rows);
    col_nullmap.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = false};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = ColumnDateV2::default_value();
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
        DateV2Value<DateV2ValueType> val;
        if (CastToDateV2::from_decimal<DatelikeParseMode::NON_STRICT>(raw / scale_multiplier, scale,
                                                                      val, params)) [[likely]] {
            col_data.get_data()[i] = val;
            col_nullmap.get_data()[i] = false;
        } else {
            col_nullmap.get_data()[i] = true;
            col_data.get_data()[i] = MIN_DATE_V2;
        }
    }
    return Status::OK();
}

template <typename DecimalDataType>
Status DataTypeDateV2SerDe::from_decimal_strict_mode_batch(const ColumnPtr& decimal_col,
                                                           IColumn& target_col) const {
    auto decimal_view = ColumnView<DecimalDataType::PType>::create(decimal_col);
    const auto unwrapped = remove_nullable(unpack_if_const(decimal_col).first);
    const UInt32 scale =
            assert_cast<const typename DecimalDataType::ColumnType&>(*unwrapped).get_scale();
    const auto scale_multiplier = DecimalDataType::get_scale_multiplier(scale);
    auto& col_data = assert_cast<ColumnDateV2&>(target_col);
    const size_t rows = decimal_view.size();
    col_data.resize(rows);

    CastParameters params {.status = Status::OK(), .is_strict = true};
    for (size_t i = 0; i < rows; ++i) {
        if (decimal_view.is_null_at(i)) {
            col_data.get_data()[i] = ColumnDateV2::default_value();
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
        DateV2Value<DateV2ValueType> val;
        CastToDateV2::from_decimal<DatelikeParseMode::STRICT>(int_part, scale, val, params);
        if (!params.status.ok()) [[unlikely]] {
            params.status.prepend(
                    fmt::format("parse {}.{} to date failed: ", int_part, raw % scale_multiplier));
            return params.status;
        }

        col_data.get_data()[i] = val;
    }
    return Status::OK();
}

// Serializes a DateV2 value to its OLAP string representation for ZoneMap storage.
// This is the inverse of from_olap_string().
//
// Delegates to CastToString::from_datev2() which calls DateV2Value::to_string(buf).
// Output format: "YYYY-MM-DD", e.g. "2023-10-15"
std::string DataTypeDateV2SerDe::to_olap_string(const Field& field) const {
    return CastToString::from_datev2(field.get<TYPE_DATEV2>());
}
// NOLINTEND(readability-function-cognitive-complexity)
// NOLINTEND(readability-function-size)

// instantiation of template functions
template Status DataTypeDateV2SerDe::from_int_batch<DataTypeInt8>(const ColumnPtr& int_col,
                                                                  ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_int_batch<DataTypeInt16>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_int_batch<DataTypeInt32>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_int_batch<DataTypeInt64>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_int_batch<DataTypeInt128>(
        const ColumnPtr& int_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_int_strict_mode_batch<DataTypeInt8>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_int_strict_mode_batch<DataTypeInt16>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_int_strict_mode_batch<DataTypeInt32>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_int_strict_mode_batch<DataTypeInt64>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_int_strict_mode_batch<DataTypeInt128>(
        const ColumnPtr& int_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_float_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_float_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_float_strict_mode_batch<DataTypeFloat32>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_float_strict_mode_batch<DataTypeFloat64>(
        const ColumnPtr& float_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, ColumnNullable& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal32>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal64>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimalV2>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal128>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;
template Status DataTypeDateV2SerDe::from_decimal_strict_mode_batch<DataTypeDecimal256>(
        const ColumnPtr& decimal_col, IColumn& target_col) const;

Status DataTypeDateV2SerDe::read_column_from_orc(IColumn& column,
                                                 const OrcDecodedColumnView& view) const {
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.batch != nullptr);
    DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::DATE);
    if (orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows) == 0) {
        return Status::OK();
    }
    return decode_date_orc_values(*this, column, view);
}

} // namespace doris
