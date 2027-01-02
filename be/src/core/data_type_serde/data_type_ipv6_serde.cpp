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

#include "core/data_type_serde/data_type_ipv6_serde.h"

#include <arrow/builder.h>

#include <cstddef>
#include <string>

#include "common/config.h"
#include "core/column/column_const.h"
#include "core/column/column_execute_util.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/types.h"
#include "exprs/function/cast/cast_to_ip.h"
#include "exprs/function/cast/cast_to_string.h"
#include "util/jsonb_writer.h"

namespace doris {

Status DataTypeIPv6SerDe::write_column_to_mysql_binary(const IColumn& column,
                                                       MysqlRowBinaryBuffer& result,
                                                       int64_t row_idx, bool col_const,
                                                       const FormatOptions& options) const {
    auto& data = assert_cast<const ColumnIPv6&>(column).get_data();
    auto col_index = index_check_const(row_idx, col_const);
    IPv6Value ipv6_val(data[col_index]);
    if (UNLIKELY(0 != result.push_ipv6(ipv6_val))) {
        return Status::InternalError("pack mysql buffer failed.");
    }
    return Status::OK();
}

void DataTypeIPv6SerDe::read_one_cell_from_jsonb(IColumn& column, const JsonbValue* arg) const {
    const auto* str_value = arg->unpack<JsonbBinaryVal>();
    column.deserialize_and_insert_from_arena(str_value->getBlob());
}

void DataTypeIPv6SerDe::write_one_cell_to_jsonb(const IColumn& column,
                                                JsonbWriterT<JsonbOutStream>& result, Arena& arena,
                                                int col_id, int64_t row_num,
                                                const FormatOptions& options) const {
    // we make ipv6 as BinaryValue in jsonb
    result.writeKey(cast_set<JsonbKeyValue::keyid_type>(col_id));
    const char* begin = nullptr;
    // maybe serialize_value_into_arena should move to here later.
    StringRef value = column.serialize_value_into_arena(row_num, arena, begin);
    result.writeStartBinary();
    result.writeBinary(value.data, value.size);
    result.writeEndBinary();
}

Status DataTypeIPv6SerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                     BufferWritable& bw,
                                                     FormatOptions& options) const {
    if (_nesting_level > 1) {
        bw.write('"');
    }
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;
    IPv6 data = assert_cast<const ColumnIPv6&>(*ptr).get_element(row_num);
    IPv6Value ipv6_value(data);
    std::string ipv6_str = ipv6_value.to_string();
    bw.write(ipv6_str.c_str(), ipv6_str.length());
    if (_nesting_level > 1) {
        bw.write('"');
    }
    return Status::OK();
}

Status DataTypeIPv6SerDe::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                         const FormatOptions& options) const {
    if (_nesting_level > 1) {
        slice.trim_quote();
    }
    auto& column_data = reinterpret_cast<ColumnIPv6&>(column);
    StringRef str(slice.data, slice.size);
    IPv6 val = 0;
    CastParameters params;
    if (!CastToIPv6::from_string(str, val, params)) {
        return Status::InvalidArgument("parse ipv6 fail, string: '{}'", str.to_string());
    }
    column_data.insert_value(val);
    return Status::OK();
}

Status DataTypeIPv6SerDe::write_column_to_pb(const IColumn& column, PValues& result, int64_t start,
                                             int64_t end) const {
    const auto& column_data = assert_cast<const ColumnIPv6&>(column);
    result.mutable_bytes_value()->Reserve(cast_set<int>(end - start));
    auto* ptype = result.mutable_type();
    ptype->set_id(PGenericType::IPV6);
    for (auto i = start; i < end; ++i) {
        const auto& val = column_data.get_data_at(i);
        result.add_bytes_value(val.data, val.size);
    }
    return Status::OK();
}

Status DataTypeIPv6SerDe::read_column_from_pb(IColumn& column, const PValues& arg) const {
    auto& col_data = assert_cast<ColumnIPv6&>(column).get_data();
    auto old_column_size = column.size();
    col_data.resize(old_column_size + arg.bytes_value_size());
    for (int i = 0; i < arg.bytes_value_size(); ++i) {
        col_data[old_column_size + i] = *(IPv6*)(arg.bytes_value(i).c_str());
    }
    return Status::OK();
}

Status DataTypeIPv6SerDe::write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                                arrow::ArrayBuilder* array_builder, int64_t start,
                                                int64_t end, const cctz::time_zone& ctz) const {
    const auto& col_data = assert_cast<const ColumnIPv6&>(column).get_data();
    auto& string_builder = assert_cast<arrow::StringBuilder&>(*array_builder);
    for (size_t i = start; i < end; ++i) {
        if (null_map && (*null_map)[i]) {
            RETURN_IF_ERROR(checkArrowStatus(string_builder.AppendNull(), column, *array_builder));
        } else {
            std::string ipv6_str = IPv6Value::to_string(col_data[i]);
            RETURN_IF_ERROR(checkArrowStatus(
                    string_builder.Append(ipv6_str.c_str(),
                                          cast_set<int, size_t, false>(ipv6_str.size())),
                    column, *array_builder));
        }
    }
    return Status::OK();
}

Status DataTypeIPv6SerDe::read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array,
                                                 int64_t start, int64_t end,
                                                 const cctz::time_zone& ctz) const {
    if (config::enable_arrow_input_validation) {
        check_arrow_no_offset(*arrow_array);
    }
    auto& col_data = assert_cast<ColumnIPv6&>(column).get_data();
    const auto* concrete_array = assert_cast<const arrow::StringArray*>(arrow_array);
    std::shared_ptr<arrow::Buffer> buffer = concrete_array->value_data();

    for (auto offset_i = start; offset_i < end; ++offset_i) {
        if (!concrete_array->IsNull(offset_i)) {
            const char* raw_data = reinterpret_cast<const char*>(
                    buffer->data() + concrete_array->value_offset(offset_i));
            const auto raw_data_len = concrete_array->value_length(offset_i);

            if (raw_data_len == 0) {
                col_data.emplace_back(0);
            } else {
                IPv6 ipv6_val;
                if (!IPv6Value::from_string(ipv6_val, raw_data, raw_data_len)) {
                    return Status::Error(ErrorCode::INVALID_ARGUMENT,
                                         "parse number fail, string: '{}'",
                                         std::string(raw_data, raw_data_len).c_str());
                }
                col_data.emplace_back(ipv6_val);
            }
        } else {
            col_data.emplace_back(0);
        }
    }
    return Status::OK();
}

Status DataTypeIPv6SerDe::write_column_to_orc(const std::string& timezone, const IColumn& column,
                                              const NullMap* null_map,
                                              orc::ColumnVectorBatch* orc_col_batch, int64_t start,
                                              int64_t end, Arena& arena,
                                              const FormatOptions& options) const {
    const auto& col_data = assert_cast<const ColumnIPv6&>(column).get_data();
    auto* cur_batch = assert_cast<orc::StringVectorBatch*>(orc_col_batch);

    // First pass: calculate total memory needed and collect serialized values
    std::vector<std::string> serialized_values;
    std::vector<size_t> valid_row_indices;
    size_t total_size = 0;
    for (size_t row_id = start; row_id < end; row_id++) {
        if (cur_batch->notNull[row_id] == 1) {
            auto serialized_value = IPv6Value::to_string(col_data[row_id]);
            serialized_values.push_back(std::move(serialized_value));
            size_t len = serialized_values.back().length();
            total_size += len;
            valid_row_indices.push_back(row_id);
        }
    }
    // Allocate continues memory based on calculated size
    char* ptr = arena.alloc(total_size);
    if (!ptr) {
        return Status::InternalError(
                "malloc memory {} error when write variant column data to orc file.", total_size);
    }
    // Second pass: copy data to allocated memory
    size_t offset = 0;
    for (size_t i = 0; i < serialized_values.size(); i++) {
        const auto& serialized_value = serialized_values[i];
        size_t row_id = valid_row_indices[i];
        size_t len = serialized_value.length();
        if (offset + len > total_size) {
            return Status::InternalError(
                    "Buffer overflow when writing column data to ORC file. offset {} with len {} "
                    "exceed total_size {} . ",
                    offset, len, total_size);
        }
        memcpy(ptr + offset, serialized_value.data(), len);
        cur_batch->data[row_id] = ptr + offset;
        cur_batch->length[row_id] = len;
        offset += len;
    }

    cur_batch->numElements = end - start;
    return Status::OK();
}

Status DataTypeIPv6SerDe::from_string_batch(const ColumnPtr& str, ColumnNullable& column,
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
        const bool ok = CastToIPv6::from_string(str_view.value_at(i), val, params);
        vec_to[i] = ok ? val : ColumnType::default_value();
        null_map[i] = !ok;
    }
    return Status::OK();
}

Status DataTypeIPv6SerDe::from_string_strict_mode_batch(const ColumnPtr& str, IColumn& column,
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
        if (!CastToIPv6::from_string(str_ref, vec_to[i], params)) {
            return Status::InvalidArgument("parse ipv6 fail, string: '{}'", str_ref.to_string());
        }
    }
    return Status::OK();
}

Status DataTypeIPv6SerDe::from_string(StringRef& str, IColumn& column,
                                      const FormatOptions& options) const {
    auto& column_to = assert_cast<ColumnType&>(column);

    CastParameters params;
    params.is_strict = false;

    IPv6 val;
    if (!CastToIPv6::from_string(str, val, params)) {
        return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str.to_string());
    }

    column_to.insert_value(val);
    return Status::OK();
}

// Deserializes an IPv6 value from its OLAP string representation (e.g. from ZoneMap protobuf).
// This is the inverse of to_olap_string().
//
// Uses CastToIPv6::from_string to parse standard IPv6 notation.
// Expected input format: standard IPv6, e.g. "::1", "2001:db8::1", "fe80::1%25eth0"
Status DataTypeIPv6SerDe::from_olap_string(const std::string& str, Field& field,
                                           const FormatOptions& options) const {
    CastParameters params;
    params.is_strict = false;

    IPv6 val;
    if (!CastToIPv6::from_string(StringRef(str), val, params)) {
        return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str);
    }

    field = Field::create_field<TYPE_IPV6>(std::move(val));
    return Status::OK();
}

Status DataTypeIPv6SerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                  const FormatOptions& options) const {
    auto& column_to = assert_cast<ColumnType&>(column);

    CastParameters params;
    params.is_strict = true;

    IPv6 val;
    if (!CastToIPv6::from_string(str, val, params)) {
        return Status::InvalidArgument("parse ipv4 fail, string: '{}'", str.to_string());
    }

    column_to.insert_value(val);
    return Status::OK();
}

void DataTypeIPv6SerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                 ColumnString::Chars& chars,
                                                 int64_t row_num) const {
    const uint8_t type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_IPV6);
    const auto& data_ref = assert_cast<const ColumnIPv6&>(src_column).get_data_at(row_num);

    const size_t old_size = chars.size();
    const size_t new_size = old_size + sizeof(uint8_t) + data_ref.size;
    chars.resize(new_size);

    memcpy(chars.data() + old_size, reinterpret_cast<const char*>(&type), sizeof(uint8_t));
    memcpy(chars.data() + old_size + sizeof(uint8_t), data_ref.data, data_ref.size);
}

// Serializes an IPv6 value to its OLAP string representation for ZoneMap storage.
// This is the inverse of from_olap_string().
// Uses CastToString::from_ip() to produce standard IPv6 notation.
// Output format: standard IPv6, e.g. "::1", "2001:db8::1"
std::string DataTypeIPv6SerDe::to_olap_string(const Field& field) const {
    return CastToString::from_ip(field.get<TYPE_IPV6>());
}

} // namespace doris
