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

#include "core/data_type_serde/data_type_ipv4_serde.h"

#include <arrow/builder.h>

#include "common/config.h"
#include "core/column/column_const.h"
#include "core/column/column_execute_util.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/types.h"
#include "exprs/function/cast/cast_to_ip.h"
#include "exprs/function/cast/cast_to_string.h"

namespace doris {

Status DataTypeIPv4SerDe::write_column_to_mysql_binary(const IColumn& column,
                                                       MysqlRowBinaryBuffer& result,
                                                       int64_t row_idx, bool col_const,
                                                       const FormatOptions& options) const {
    auto& data = assert_cast<const ColumnIPv4&>(column).get_data();
    auto col_index = index_check_const(row_idx, col_const);
    IPv4Value ipv4_val(data[col_index]);
    if (UNLIKELY(0 != result.push_ipv4(ipv4_val))) {
        return Status::InternalError("pack mysql buffer failed.");
    }
    return Status::OK();
}

Status DataTypeIPv4SerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                     BufferWritable& bw,
                                                     FormatOptions& options) const {
    if (_nesting_level > 1) {
        bw.write('"');
    }
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;
    IPv4 data = assert_cast<const ColumnIPv4&>(*ptr).get_element(row_num);
    IPv4Value ipv4_value(data);
    std::string ipv4_str = ipv4_value.to_string();
    bw.write(ipv4_str.c_str(), ipv4_str.length());
    if (_nesting_level > 1) {
        bw.write('"');
    }
    return Status::OK();
}

Status DataTypeIPv4SerDe::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                         const FormatOptions& options) const {
    if (_nesting_level > 1) {
        slice.trim_quote();
    }
    auto& column_data = reinterpret_cast<ColumnIPv4&>(column);
    StringRef str(slice.data, slice.size);
    IPv4 val = 0;
    CastParameters params;
    if (!CastToIPv4::from_string(str, val, params)) {
        return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str.to_string());
    }
    column_data.insert_value(val);
    return Status::OK();
}

Status DataTypeIPv4SerDe::write_column_to_pb(const IColumn& column, PValues& result, int64_t start,
                                             int64_t end) const {
    const auto& column_data = assert_cast<const ColumnIPv4&>(column).get_data();
    auto* ptype = result.mutable_type();
    ptype->set_id(PGenericType::IPV4);
    auto* values = result.mutable_uint32_value();
    values->Reserve(cast_set<int>(end - start));
    values->Add(column_data.begin() + start, column_data.begin() + end);
    return Status::OK();
}

Status DataTypeIPv4SerDe::read_column_from_pb(IColumn& column, const PValues& arg) const {
    auto& col_data = assert_cast<ColumnIPv4&>(column).get_data();
    auto old_column_size = column.size();
    column.resize(old_column_size + arg.uint32_value_size());
    for (int i = 0; i < arg.uint32_value_size(); ++i) {
        col_data[old_column_size + i] = arg.uint32_value(i);
    }
    return Status::OK();
}

Status DataTypeIPv4SerDe::write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                                arrow::ArrayBuilder* array_builder, int64_t start,
                                                int64_t end, const cctz::time_zone& ctz) const {
    const auto& col_data = assert_cast<const ColumnIPv4&>(column).get_data();
    auto& int32_builder = assert_cast<arrow::Int32Builder&>(*array_builder);
    auto arrow_null_map = revert_null_map(null_map, start, end);
    auto* arrow_null_map_data = arrow_null_map.empty() ? nullptr : arrow_null_map.data();
    RETURN_IF_ERROR(checkArrowStatus(
            int32_builder.AppendValues(reinterpret_cast<const Int32*>(col_data.data()) + start,
                                       end - start,
                                       reinterpret_cast<const uint8_t*>(arrow_null_map_data)),
            column, *array_builder));
    return Status::OK();
}

Status DataTypeIPv4SerDe::read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array,
                                                 int64_t start, int64_t end,
                                                 const cctz::time_zone& ctz) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_no_offset(*arrow_array);
    }
    auto& col_data = assert_cast<ColumnIPv4&>(column).get_data();
    int64_t row_count = end - start;
    /// buffers[0] is a null bitmap and buffers[1] are actual values
    std::shared_ptr<arrow::Buffer> buffer = arrow_array->data()->buffers[1];
    const auto* raw_data = reinterpret_cast<const UInt32*>(buffer->data()) + start;
    col_data.insert(raw_data, raw_data + row_count);
    return Status::OK();
}

Status DataTypeIPv4SerDe::from_string_batch(const ColumnPtr& str, ColumnNullable& column,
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
        const bool ok = CastToIPv4::from_string(str_view.value_at(i), val, params);
        vec_to[i] = ok ? val : ColumnType::default_value();
        null_map[i] = !ok;
    }
    return Status::OK();
}

Status DataTypeIPv4SerDe::from_string_strict_mode_batch(const ColumnPtr& str, IColumn& column,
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
        if (!CastToIPv4::from_string(str_ref, vec_to[i], params)) {
            return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str_ref.to_string());
        }
    }
    return Status::OK();
}

Status DataTypeIPv4SerDe::from_string(StringRef& str, IColumn& column,
                                      const FormatOptions& options) const {
    auto& column_to = assert_cast<ColumnType&>(column);

    CastParameters params;
    params.is_strict = false;

    IPv4 val;
    if (!CastToIPv4::from_string(str, val, params)) {
        return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str.to_string());
    }

    column_to.insert_value(val);
    return Status::OK();
}

// Deserializes an IPv4 value from its OLAP string representation (e.g. from ZoneMap protobuf).
// This is the inverse of to_olap_string().
//
// Uses CastToIPv4::from_string to parse standard dotted-decimal notation.
// Expected input format: "A.B.C.D", e.g. "192.168.1.1"
Status DataTypeIPv4SerDe::from_olap_string(const std::string& str, Field& field,
                                           const FormatOptions& options) const {
    CastParameters params;
    params.is_strict = false;

    IPv4 val;
    if (!CastToIPv4::from_string(StringRef(str), val, params)) {
        return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str);
    }

    field = Field::create_field<TYPE_IPV4>(std::move(val));
    return Status::OK();
}

Status DataTypeIPv4SerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                  const FormatOptions& options) const {
    auto& column_to = assert_cast<ColumnType&>(column);

    CastParameters params;
    params.is_strict = true;

    IPv4 val;
    if (!CastToIPv4::from_string(str, val, params)) {
        return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str.to_string());
    }

    column_to.insert_value(val);
    return Status::OK();
}

void DataTypeIPv4SerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                 ColumnString::Chars& chars,
                                                 int64_t row_num) const {
    const uint8_t type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_IPV4);
    const auto& data_ref = assert_cast<const ColumnIPv4&>(src_column).get_data_at(row_num);

    const size_t old_size = chars.size();
    const size_t new_size = old_size + sizeof(uint8_t) + data_ref.size;
    chars.resize(new_size);

    memcpy(chars.data() + old_size, reinterpret_cast<const char*>(&type), sizeof(uint8_t));
    memcpy(chars.data() + old_size + sizeof(uint8_t), data_ref.data, data_ref.size);
}

// Serializes an IPv4 value to its OLAP string representation for ZoneMap storage.
// This is the inverse of from_olap_string().
// Uses CastToString::from_ip() to produce standard dotted-decimal notation.
// Output format: "A.B.C.D", e.g. "192.168.1.1"
std::string DataTypeIPv4SerDe::to_olap_string(const Field& field) const {
    return CastToString::from_ip(field.get<TYPE_IPV4>());
}

} // namespace doris
