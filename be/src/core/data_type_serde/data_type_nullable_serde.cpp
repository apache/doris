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

#include "core/data_type_serde/data_type_nullable_serde.h"

#include <arrow/array/array_base.h>
#include <gen_cpp/types.pb.h>

#include <algorithm>
#include <boost/iterator/iterator_facade.hpp>
#include <cstring>
#include <vector>

#include "common/config.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/bson_value_view.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/data_type_serde/data_type_string_serde.h"
#include "core/data_type_serde/decoded_column_view.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/simdjson_read_context.h"
#include "exprs/function/cast/cast_base.h"
#include "format/transformer/vcsv_transformer.h"
#include "util/defer_op.h"
#include "util/jsonb_document.h"
#include "util/jsonb_writer.h"
#include "util/simd/bits.h"

namespace doris {
class Arena;

namespace {

void append_orc_null_map(const ::orc::ColumnVectorBatch& batch, size_t rows,
                         const std::vector<size_t>* selected_rows, NullMap* null_map) {
    DORIS_CHECK(null_map != nullptr);
    const auto output_rows = orc_serde_utils::orc_decode_row_count(rows, selected_rows);
    const auto old_size = null_map->size();
    null_map->resize(old_size + output_rows);
    if (batch.hasNulls) {
        for (size_t row = 0; row < output_rows; ++row) {
            (*null_map)[old_size + row] =
                    !batch.notNull[orc_serde_utils::orc_source_row_at(row, selected_rows)];
        }
        return;
    }
    std::memset(null_map->data() + old_size, 0, output_rows);
}

} // namespace
Status DataTypeNullableSerDe::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                       int64_t end_idx, BufferWritable& bw,
                                                       FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

Status DataTypeNullableSerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                         BufferWritable& bw,
                                                         FormatOptions& options) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;

    const auto& col_null = assert_cast<const ColumnNullable&>(*ptr);
    if (col_null.is_null_at(row_num)) {
        /**
         * For null values in ordinary types, we use \N to represent them;
         * for null values in nested types, we use null to represent them, just like the json format.
         */
        if (_nesting_level >= 2) {
            bw.write(NULL_IN_COMPLEX_TYPE.c_str(), strlen(NULL_IN_COMPLEX_TYPE.c_str()));
        } else {
            bw.write(NULL_IN_CSV_FOR_ORDINARY_TYPE.c_str(),
                     strlen(NULL_IN_CSV_FOR_ORDINARY_TYPE.c_str()));
        }
    } else {
        RETURN_IF_ERROR(nested_serde->serialize_one_cell_to_json(col_null.get_nested_column(),
                                                                 row_num, bw, options));
    }
    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_column_from_json_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR();
    return Status::OK();
}

Status DataTypeNullableSerDe::serialize_one_cell_to_hive_text(
        const IColumn& column, int64_t row_num, BufferWritable& bw, FormatOptions& options,
        int hive_text_complex_type_delimiter_level) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;

    const auto& col_null = assert_cast<const ColumnNullable&>(*ptr);
    if (col_null.is_null_at(row_num)) {
        bw.write(options.null_format, options.null_len);
    } else {
        RETURN_IF_ERROR(nested_serde->serialize_one_cell_to_hive_text(
                col_null.get_nested_column(), row_num, bw, options,
                hive_text_complex_type_delimiter_level));
    }
    return Status::OK();
}

Status DataTypeNullableSerDe::serialize_column_to_jsonb(const IColumn& from_column, int64_t row_num,
                                                        JsonbWriter& writer,
                                                        const FormatOptions& options) const {
    const auto& col_null = assert_cast<const ColumnNullable&>(from_column);

    if (col_null.is_null_at(row_num)) {
        writer.writeNull();
    } else {
        RETURN_IF_ERROR(nested_serde->serialize_column_to_jsonb(col_null.get_nested_column(),
                                                                row_num, writer, options));
    }

    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_column_from_jsonb(IColumn& column,
                                                            const JsonbValue* jsonb_value,
                                                            CastParameters& castParms) const {
    auto& null_column = assert_cast<ColumnNullable&>(column);
    if (jsonb_value->isNull()) {
        null_column.insert_default();
        return Status::OK();
    } else {
        Status st = nested_serde->deserialize_column_from_jsonb(null_column.get_nested_column(),
                                                                jsonb_value, castParms);

        if (!st.ok()) {
            if (castParms.is_strict) {
                return st;
            } else {
                // fill null if fail
                null_column.insert_default();
                return Status::OK();
            }
        }
        // fill not null if success
        null_column.get_null_map_data().push_back(0);
    }
    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_one_cell_from_hive_text(
        IColumn& column, Slice& slice, const FormatOptions& options,
        int hive_text_complex_type_delimiter_level) const {
    auto& null_column = assert_cast<ColumnNullable&>(column);
    if (slice.compare(Slice(options.null_format, options.null_len)) == 0) {
        null_column.insert_data(nullptr, 0);
        return Status::OK();
    }

    Status st = nested_serde->deserialize_one_cell_from_hive_text(
            null_column.get_nested_column(), slice, options,
            hive_text_complex_type_delimiter_level);

    if (!st.ok()) {
        // fill null if fail
        null_column.insert_data(nullptr, 0); // 0 is meaningless here
        return Status::OK();
    }

    // fill not null if success
    null_column.get_null_map_data().push_back(0);
    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_column_from_hive_text_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options, int hive_text_complex_type_delimiter_level) const {
    DESERIALIZE_COLUMN_FROM_HIVE_TEXT_VECTOR();
    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_column_from_fixed_json(
        IColumn& column, Slice& slice, uint64_t rows, uint64_t* num_deserialized,
        const FormatOptions& options) const {
    if (rows < 1) [[unlikely]] {
        return Status::OK();
    }
    auto& col = static_cast<ColumnNullable&>(column);
    Status st = deserialize_one_cell_from_json(column, slice, options);
    if (!st.ok()) {
        return st;
    }
    if (rows > 1) {
        auto& null_map = col.get_null_map_data();
        auto& nested_column = col.get_nested_column();

        uint8_t val = null_map.back();
        size_t new_sz = null_map.size() + rows - 1;
        null_map.resize_fill(new_sz,
                             val); // data_type_nullable::insert_column_last_value_multiple_times()
        nested_serde->insert_column_last_value_multiple_times(nested_column, rows - 1);
    }
    *num_deserialized = rows;
    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                             const FormatOptions& options) const {
    auto& null_column = assert_cast<ColumnNullable&>(column);
    // TODO(Amory) make null literal configurable

    // only slice trim quote return true make sure slice is quoted and converted_from_string make
    // sure slice is from string parse , we can parse this "null" literal as string "null" to
    // nested column , otherwise we insert null to null column
    if (!(options.converted_from_string && slice.trim_quote())) {
        /*
         * For null values in ordinary types, we use \N to represent them;
         * for null values in nested types, we use null to represent them, just like the json format.
         *
         * example:
         * If you have three nullable columns
         *    a : int, b : string, c : map<string,int>
         * data:
         *      \N,hello world,\N
         *      1,\N,{"cmake":2,"null":11}
         *      9,"\N",{"\N":null,null:0}
         *      \N,"null",{null:null}
         *      null,null,null
         *
         * if you set trim_double_quotes = true
         * you will get :
         *      NULL,hello world,NULL
         *      1,NULL,{"cmake":2,"null":11}
         *      9,\N,{"\N":NULL,NULL:0}
         *      NULL,null,{NULL:NULL}
         *      NULL,null,NULL
         *
         * if you set trim_double_quotes = false
         * you will get :
         *      NULL,hello world,NULL
         *      1,\N,{"cmake":2,"null":11}
         *      9,"\N",{"\N":NULL,NULL:0}
         *      NULL,"null",{NULL:NULL}
         *      NULL,null,NULL
         *
         * in csv(text) for normal type: we only recognize \N for null , so
         * for not char family type, like int, if we put null literal ,
         * it will parse fail, and make result null，not just because it equals \N.
         * for char family type, like string, if we put null literal, it will parse success,
         * and "null" literal will be stored in doris.
         *
         */
        if (_nesting_level >= 2 && slice.size == 4 && slice[0] == 'n' && slice[1] == 'u' &&
            slice[2] == 'l' && slice[3] == 'l') {
            null_column.insert_data(nullptr, 0);
            return Status::OK();
        } else if (_nesting_level == 1 && slice.size == 2 && slice[0] == '\\' && slice[1] == 'N') {
            null_column.insert_data(nullptr, 0);
            return Status::OK();
        }
    }

    auto st = nested_serde->deserialize_one_cell_from_json(null_column.get_nested_column(), slice,
                                                           options);
    if (!st.ok()) {
        // fill null if fail
        null_column.insert_data(nullptr, 0); // 0 is meaningless here
        return Status::OK();
    }
    // fill not null if success
    null_column.get_null_map_data().push_back(0);
    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_one_cell_from_csv(IColumn& column, Slice& slice,
                                                            const FormatOptions& options) const {
    auto& null_column = assert_cast<ColumnNullable&>(column);
    if (options.null_len > 0 && !(options.converted_from_string && slice.trim_double_quotes()) &&
        slice.compare(Slice(options.null_format, options.null_len)) == 0) {
        null_column.insert_data(nullptr, 0);
        return Status::OK();
    }

    Status st = nested_serde->deserialize_one_cell_from_csv(null_column.get_nested_column(), slice,
                                                            options);
    if (!st.ok()) {
        // Nullable text deserialization converts a rejected nested value to SQL NULL.
        null_column.insert_data(nullptr, 0);
        return Status::OK();
    }
    null_column.get_null_map_data().push_back(0);
    return Status::OK();
}

Status DataTypeNullableSerDe::write_column_to_pb(const IColumn& column, PValues& result,
                                                 int64_t start, int64_t end) const {
    auto row_count = cast_set<int>(end - start);
    const auto& nullable_col = assert_cast<const ColumnNullable&>(column);
    const auto& null_col = nullable_col.get_null_map_column();
    if (nullable_col.has_null(start, end)) {
        result.set_has_null(true);
    }
    auto* null_map = result.mutable_null_map();
    null_map->Reserve(null_map->size() + row_count);
    const auto& data = null_col.get_data();
    null_map->Add(data.begin() + start, data.begin() + end);
    return nested_serde->write_column_to_pb(nullable_col.get_nested_column(), result, start, end);
}

// read from PValues to column
Status DataTypeNullableSerDe::read_column_from_pb(IColumn& column, const PValues& arg) const {
    auto& col = reinterpret_cast<ColumnNullable&>(column);
    auto& null_map_data = col.get_null_map_data();
    auto& nested = col.get_nested_column();
    auto old_size = nested.size();
    if (Status st = nested_serde->read_column_from_pb(nested, arg); !st.ok()) {
        return st;
    }
    auto new_size = nested.size();
    null_map_data.resize(new_size);
    if (arg.has_null()) {
        for (int i = 0; i < arg.null_map_size(); ++i) {
            null_map_data[old_size + i] = arg.null_map(i);
        }
    } else {
        for (int i = 0; i < new_size - old_size; ++i) {
            null_map_data[old_size + i] = false;
        }
    }
    return Status::OK();
}

void DataTypeNullableSerDe::write_one_cell_to_jsonb(const IColumn& column, JsonbWriter& result,
                                                    Arena& mem_pool, int32_t col_id,
                                                    int64_t row_num,
                                                    const FormatOptions& options) const {
    const auto& nullable_col = assert_cast<const ColumnNullable&>(column);
    result.writeKey(cast_set<JsonbKeyValue::keyid_type>(col_id));
    if (nullable_col.is_null_at(row_num)) {
        result.writeNull();
    } else {
        nested_serde->write_one_cell_to_jsonb(nullable_col.get_nested_column(), result, mem_pool,
                                              col_id, row_num, options);
    }
}

void DataTypeNullableSerDe::read_one_cell_from_jsonb(IColumn& column, const JsonbValue* arg) const {
    auto& col = reinterpret_cast<ColumnNullable&>(column);
    if (!arg || arg->isNull()) {
        col.insert_default();
        return;
    }
    nested_serde->read_one_cell_from_jsonb(col.get_nested_column(), arg);
    auto& null_map_data = col.get_null_map_data();
    null_map_data.push_back(0);
}

/**nullable serialize to arrow
   1/ convert the null_map from doris to arrow null byte map
   2/ pass the arrow null byteamp to nested column , and call AppendValues
**/
Status DataTypeNullableSerDe::write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                                    arrow::ArrayBuilder* array_builder,
                                                    int64_t start, int64_t end,
                                                    const cctz::time_zone& ctz) const {
    const auto& column_nullable = assert_cast<const ColumnNullable&>(column);
    return nested_serde->write_column_to_arrow(column_nullable.get_nested_column(),
                                               &column_nullable.get_null_map_data(), array_builder,
                                               start, end, ctz);
}

Status DataTypeNullableSerDe::write_column_to_paimon_arrow(
        const std::shared_ptr<const IDataType>& type, const IColumn& column, const NullMap*,
        const std::shared_ptr<arrow::Field>& field, arrow::ArrayBuilder* array_builder,
        int64_t start, int64_t end, const cctz::time_zone& ctz) const {
    const auto& nullable_type = assert_cast<const DataTypeNullable&>(*type);
    const auto& column_nullable = assert_cast<const ColumnNullable&>(column);
    return nested_serde->write_column_to_paimon_arrow(
            nullable_type.get_nested_type(), column_nullable.get_nested_column(),
            &column_nullable.get_null_map_data(), field, array_builder, start, end, ctz);
}

Status DataTypeNullableSerDe::write_column_to_iceberg_arrow(
        const std::shared_ptr<const IDataType>& type, const IColumn& column, const NullMap*,
        const std::shared_ptr<arrow::Field>& field, arrow::ArrayBuilder* array_builder,
        int64_t start, int64_t end, const cctz::time_zone& ctz) const {
    const auto& nullable_type = assert_cast<const DataTypeNullable&>(*type);
    const auto& column_nullable = assert_cast<const ColumnNullable&>(column);
    return nested_serde->write_column_to_iceberg_arrow(
            nullable_type.get_nested_type(), column_nullable.get_nested_column(),
            &column_nullable.get_null_map_data(), field, array_builder, start, end, ctz);
}

Status DataTypeNullableSerDe::read_column_from_arrow(IColumn& column,
                                                     const arrow::Array* arrow_array, int64_t start,
                                                     int64_t end,
                                                     const cctz::time_zone& ctz) const {
    if (arrow_array->type_id() == arrow::Type::NA) {
        // Arrow Null has neither a validity bitmap nor values, even when sliced. Avoid the
        // physical SerDe for Doris's UInt8 placeholder and keep nested values and nulls aligned.
        if (arrow_array->offset() < 0 || start < 0 || end < start || end > arrow_array->length()) {
            return Status::InvalidArgument(
                    "Invalid Arrow Null read range: start={}, end={}, "
                    "length={}, offset={}",
                    start, end, arrow_array->length(), arrow_array->offset());
        }
        column.insert_many_defaults(end - start);
        return Status::OK();
    }
    if (config::enable_arrow_input_validation) {
        check_arrow_array_range(*arrow_array, start, end);
        check_arrow_validity_bitmap(*arrow_array);
    }
    auto& col = reinterpret_cast<ColumnNullable&>(column);
    NullMap& map_data = col.get_null_map_data();
    const auto old_size = map_data.size();
    map_data.resize(old_size + (end - start));
    auto* null_flags = map_data.data() + old_size;
    if (arrow_array->null_count() == 0) {
        memset(null_flags, 0, end - start);
    } else {
        for (auto i = start; i < end; ++i) {
            null_flags[i - start] = arrow_array->IsNull(i);
        }
    }
    return nested_serde->read_column_from_arrow(col.get_nested_column(), arrow_array, start, end,
                                                ctz);
}

Status DataTypeNullableSerDe::read_column_from_decoded_values(IColumn& column,
                                                              const DecodedColumnView& view) const {
    auto& nullable_column = assert_cast<ColumnNullable&>(column);
    auto& null_map = nullable_column.get_null_map_data();
    const auto old_size = null_map.size();
    auto& nested_column = nullable_column.get_nested_column();
    const auto old_nested_size = nested_column.size();
    null_map.resize(null_map.size() + view.row_count);
    if (view.null_map == nullptr) {
        // No null value
        memset(null_map.data() + old_size, 0, view.row_count);
    } else {
        // TODO: skip if no null in map
        auto* dst = null_map.data() + old_size;
        memcpy(dst, view.null_map, view.row_count);
        // If there are all null values, we can skip reading nested column and just insert defaults.
        if (simd::count_zero_num(reinterpret_cast<const int8_t*>(view.null_map), view.row_count) ==
            0) {
            nested_column.insert_many_defaults(view.row_count);
            return Status::OK();
        }
    }
    DecodedColumnView nested_view = view;
    nested_view.conversion_failure_null_map = &null_map;
    nested_view.conversion_failure_null_map_offset = old_size;
    auto st = nested_serde->read_column_from_decoded_values(nested_column, nested_view);
    if (!st.ok()) {
        null_map.resize(old_size);
        nested_column.resize(old_nested_size);
    }
    return st;
}

bool DataTypeNullableSerDe::write_column_to_mysql_text(const IColumn& column, BufferWritable& bw,
                                                       int64_t row_idx,
                                                       const FormatOptions& options) const {
    if (column.is_null_at(row_idx)) {
        return false;
    } else {
        const auto& col = assert_cast<const ColumnNullable&>(column);
        return nested_serde->write_column_to_mysql_text(col.get_nested_column(), bw, row_idx,
                                                        options);
    }
}

bool DataTypeNullableSerDe::write_column_to_presto_text(const IColumn& column, BufferWritable& bw,
                                                        int64_t row_idx,
                                                        const FormatOptions& options) const {
    if (column.is_null_at(row_idx)) {
        if (_nesting_level > 1) {
            // if is nested type
            //  array: [abc, def, , NULL]
            //  map: {k1=NULL, k2=v3}
            bw.write("NULL", 4);
            return true;
        } else {
            // NULL
            return false;
        }
    } else {
        const auto& col = assert_cast<const ColumnNullable&>(column);
        return nested_serde->write_column_to_presto_text(col.get_nested_column(), bw, row_idx,
                                                         options);
    }
}

bool DataTypeNullableSerDe::write_column_to_hive_text(const IColumn& column, BufferWritable& bw,
                                                      int64_t row_idx,
                                                      const FormatOptions& options) const {
    if (column.is_null_at(row_idx)) {
        if (_nesting_level > 1) {
            // if is nested type
            //  array: ["abc","def","",null]
            //  map: {"k1":null,"k2":"v3"}
            bw.write("null", 4);
            return true;
        } else {
            // NULL
            return false;
        }
    } else {
        const auto& col = assert_cast<const ColumnNullable&>(column);
        return nested_serde->write_column_to_hive_text(col.get_nested_column(), bw, row_idx,
                                                       options);
    }
}

Status DataTypeNullableSerDe::write_column_to_mysql_binary(const IColumn& column,
                                                           MysqlRowBinaryBuffer& result,
                                                           int64_t row_idx, bool col_const,
                                                           const FormatOptions& options) const {
    const auto& col = assert_cast<const ColumnNullable&>(column);
    const auto col_index = index_check_const(row_idx, col_const);
    if (col.has_null() && col.is_null_at(col_index)) {
        if (UNLIKELY(0 != result.push_null())) {
            return Status::InternalError("pack mysql buffer failed.");
        }
    } else {
        const auto& nested_col = col.get_nested_column();
        RETURN_IF_ERROR(nested_serde->write_column_to_mysql_binary(nested_col, result, col_index,
                                                                   col_const, options));
    }
    return Status::OK();
}

Status DataTypeNullableSerDe::write_column_to_orc(const std::string& timezone,
                                                  const IColumn& column, const NullMap* null_map,
                                                  orc::ColumnVectorBatch* orc_col_batch,
                                                  int64_t start, int64_t end, Arena& arena,
                                                  const FormatOptions& options) const {
    const auto& column_nullable = assert_cast<const ColumnNullable&>(column);
    orc_col_batch->hasNulls = true;
    const auto& null_map_tmp = column_nullable.get_null_map_data();
    const NullMap* effective_null_map = &null_map_tmp;
    NullMap combined_null_map;
    if (null_map != nullptr && null_map != &null_map_tmp) {
        DORIS_CHECK(null_map->size() == null_map_tmp.size());
        combined_null_map.assign(null_map_tmp.begin(), null_map_tmp.end());
        for (size_t row = start; row < static_cast<size_t>(end); ++row) {
            combined_null_map[row] |= (*null_map)[row];
        }
        effective_null_map = &combined_null_map;
    }
    auto orc_null_map = revert_null_map(effective_null_map, start, end);
    // orc_col_batch->notNull.data() must add 'start' (+ start),
    // because orc_col_batch->notNull.data() begins at 0
    // orc_null_map.data() do not need add 'start' (+ start),
    // because orc_null_map begins at start and only has (end - start) elements
    memcpy(orc_col_batch->notNull.data() + start, orc_null_map.data(), end - start);

    RETURN_IF_ERROR(nested_serde->write_column_to_orc(timezone, column_nullable.get_nested_column(),
                                                      effective_null_map, orc_col_batch, start, end,
                                                      arena, options));
    return Status::OK();
}

void DataTypeNullableSerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                     ColumnString::Chars& chars,
                                                     int64_t row_num) const {
    auto& col = assert_cast<const ColumnNullable&>(src_column);
    if (col.is_null_at(row_num)) [[unlikely]] {
        const uint8_t type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_NONE);
        const size_t old_size = chars.size();
        const size_t new_size = old_size + sizeof(uint8_t);
        chars.resize(new_size);
        memcpy(chars.data() + old_size, reinterpret_cast<const char*>(&type), sizeof(uint8_t));
    } else {
        auto& nested_col = col.get_nested_column();
        nested_serde->write_one_cell_to_binary(nested_col, chars, row_num);
    }
}

void DataTypeNullableSerDe::to_string(const IColumn& column, size_t row_num, BufferWritable& bw,
                                      const FormatOptions& options) const {
    const auto& col_null = assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(column);
    if (col_null.is_null_at(row_num)) {
        // A child may reserve lowercase null for a value; use its paired SQL-null marker.
        if (_nesting_level > 1) {
            const auto null_format = nested_serde->get_nested_null_format();
            bw.write(null_format.data, null_format.size);
        } else {
            bw.write("NULL", 4);
        }
    } else {
        nested_serde->to_string(col_null.get_nested_column(), row_num, bw, options);
    }
}

std::string DataTypeNullableSerDe::to_olap_string(const Field& field) const {
    return nested_serde->to_olap_string(field);
}

Status DataTypeNullableSerDe::from_string_as_nested(StringRef& str, IColumn& column,
                                                    const FormatOptions& options,
                                                    bool is_strict_mode) const {
    auto& null_column = assert_cast<ColumnNullable&>(column);
    // Match the unquoted marker before parsing the value: for JSON, null and
    // "null" are non-SQL-null values, whereas NULL is the SQL-null marker.
    if (str == nested_serde->get_nested_null_format()) {
        null_column.insert_default();
        return Status::OK();
    }
    auto status = nested_serde->from_string_as_nested(str, null_column.get_nested_column(), options,
                                                      is_strict_mode);
    // Malformed children become SQL NULL only in non-strict mode, just as in from_string.
    if (!status.ok() && !is_strict_mode) {
        null_column.insert_default();
        return Status::OK();
    }
    RETURN_IF_ERROR(status);
    null_column.get_null_map_data().push_back(0);
    return Status::OK();
}

// In non-strict mode, from string will handle errors by inserting a null value.
Status DataTypeNullableSerDe::from_string(StringRef& str, IColumn& column,
                                          const FormatOptions& options) const {
    auto& null_column = assert_cast<ColumnNullable&>(column);
    auto st = nested_serde->from_string(str, null_column.get_nested_column(), options);
    if (!st.ok()) {
        // fill null if fail
        null_column.insert_default();
        return Status::OK();
    }
    // fill not null if success
    null_column.get_null_map_data().push_back(0);
    return Status::OK();
}

// A zone map bound is never a null Field -- nullness lives in has_null/has_not_null, not in
// min/max -- so there is no null to fall back to here: defer to the nested serde as is.
Status DataTypeNullableSerDe::from_zonemap_string(const std::string& str, Field& field) const {
    return nested_serde->from_zonemap_string(str, field);
}

Status DataTypeNullableSerDe::from_fe_string(const std::string& str, Field& field) const {
    if (!nested_serde->from_fe_string(str, field).ok()) {
        // fill null if fail
        field = Field();
        return Status::OK();
    }
    return Status::OK();
}

// In strict mode, from string will directly return an error.
Status DataTypeNullableSerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                      const FormatOptions& options) const {
    auto& null_column = assert_cast<ColumnNullable&>(column);
    RETURN_IF_ERROR(
            nested_serde->from_string_strict_mode(str, null_column.get_nested_column(), options));
    // fill not null if success
    null_column.get_null_map_data().push_back(0);
    return Status::OK();
}

Status DataTypeNullableSerDe::read_column_from_orc(IColumn& column,
                                                   const OrcDecodedColumnView& view) const {
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.selected_type != nullptr);
    DORIS_CHECK(view.batch != nullptr);
    DORIS_CHECK(view.file_type->getKind() == view.selected_type->getKind());
    auto& nullable_column = assert_cast<ColumnNullable&>(column);
    const auto output_rows = orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows);
    if (output_rows == 0) {
        return Status::OK();
    }

    auto& null_map = nullable_column.get_null_map_data();
    const auto old_null_map_size = null_map.size();
    auto& nested_column = nullable_column.get_nested_column();
    const auto old_nested_size = nested_column.size();
    append_orc_null_map(*view.batch, view.rows, view.selected_rows, &null_map);
    if (view.selected_type->getKind() == ::orc::TypeKind::STRUCT &&
        view.selected_type->getSubtypeCount() == 0) {
        // A presence-only STRUCT has no child batch. Keep the carrier aligned with PRESENT,
        // including rows selected by lazy filtering.
        nested_column.insert_many_defaults(output_rows);
        return Status::OK();
    }
    auto st = nested_serde->read_column_from_orc(nested_column, view);
    if (!st.ok()) {
        null_map.resize(old_null_map_size);
        nested_column.resize(old_nested_size);
    }
    return st;
}
Status DataTypeNullableSerDe::decode_bson_value(IColumn& column, const BsonValueView& value,
                                                const BsonDecodeContext& context) const {
    auto& target = assert_cast<ColumnNullable&>(column);
    const size_t before = target.size();
    bool committed = false;
    Defer rollback([&] {
        if (!committed) {
            auto& nested = target.get_nested_column();
            if (nested.size() > before) {
                nested.pop_back(nested.size() - before);
            }
            target.get_null_map_data().resize(before);
        }
    });
    if (value.is_null()) {
        target.insert_default();
        committed = true;
        return Status::OK();
    }
    Status status =
            nested_serde->read_one_cell_from_bson(target.get_nested_column(), value, context);
    if (!status.ok()) {
        if (context.mismatch_as_null && context.depth == 0 &&
            status.code() == ErrorCode::INVALID_ARGUMENT) {
            // Nested SerDes roll back first: [1, "bad"] must yield one NULL, not a stray array element.
            target.insert_default();
            committed = true;
            return Status::OK();
        }
        return status;
    }
    target.get_null_map_data().push_back(0);
    committed = true;
    return Status::OK();
}

Status DataTypeNullableSerDe::deserialize_one_cell_from_simdjson(
        IColumn& column, simdjson::ondemand::value& input, const FormatOptions& options,
        SimdJsonReadContext& context, const std::string& column_name) const {
    auto& target = assert_cast<ColumnNullable&>(column);
    if (input.type().value() == simdjson::ondemand::json_type::null) {
        target.insert_default();
        return Status::OK();
    }

    RETURN_IF_ERROR(nested_serde->deserialize_one_cell_from_simdjson(
            target.get_nested_column(), input, options, context, column_name));
    target.get_null_map_data().push_back(0);
    return Status::OK();
}

} // namespace doris
