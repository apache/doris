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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/DataTypes/DataTypesDecimal.cpp
// and modified by Doris

#include "core/data_type/data_type_decimal.h"

#include <fmt/format.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/data.pb.h>
#include <gen_cpp/types.pb.h>
#include <streamvbyte.h>
#include <sys/types.h>

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "agent/be_exec_version_manager.h"
#include "common/cast_set.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type.h"
#include "core/string_buffer.hpp"
#include "core/typeid_cast.h"
#include "core/types.h"
#include "core/value/decimalv2_value.h"
#include "exec/common/int_exp.h"
#include "exprs/function/cast/cast_to_string.h"
#include "util/string_parser.hpp"

namespace doris {

template <PrimitiveType T>
std::string DataTypeDecimal<T>::do_get_name() const {
    std::stringstream ss;
    ss << "Decimal(" << precision << ", " << scale << ")";
    return ss.str();
}

template <PrimitiveType T>
bool DataTypeDecimal<T>::equals(const IDataType& rhs) const {
    if (auto* ptype = typeid_cast<const DataTypeDecimal<T>*>(&rhs)) {
        return precision == ptype->get_precision() && scale == ptype->get_scale();
    }
    return false;
}
template <PrimitiveType T>
std::string DataTypeDecimal<T>::to_string(const FieldType& value) const {
    if constexpr (T != TYPE_DECIMALV2) {
        return value.to_string(scale);
    } else {
        auto decemalv2_value = (DecimalV2Value)value;
        return decemalv2_value.to_string(get_format_scale());
    }
}

// binary: const flag | row num | real_saved_num | data
// data  : {val1 | val2| ...} or {encode_size | val1 | val2| ...}
template <PrimitiveType T>
int64_t DataTypeDecimal<T>::get_uncompressed_serialized_bytes(const IColumn& column,
                                                              int be_exec_version) const {
    auto size = sizeof(bool) + sizeof(size_t) + sizeof(size_t);
    auto real_need_copy_num = is_column_const(column) ? 1 : column.size();
    auto mem_size = cast_set<UInt32>(sizeof(FieldType) * real_need_copy_num);
    if (mem_size <= SERIALIZED_MEM_SIZE_LIMIT) {
        return size + mem_size;
    } else {
        return size + sizeof(size_t) +
               std::max(cast_set<size_t>(mem_size),
                        streamvbyte_max_compressedbytes(upper_int32(mem_size)));
    }
}

template <PrimitiveType T>
char* DataTypeDecimal<T>::serialize(const IColumn& column, char* buf, int be_exec_version) const {
    const auto* data_column = &column;
    size_t real_need_copy_num = 0;
    buf = serialize_const_flag_and_row_num(&data_column, buf, &real_need_copy_num);

    UInt32 mem_size = cast_set<UInt32>(real_need_copy_num * sizeof(FieldType));
    const auto* origin_data = assert_cast<const ColumnDecimal<T>&>(*data_column).get_data().data();

    // column data
    if (mem_size <= SERIALIZED_MEM_SIZE_LIMIT) {
        memcpy(buf, origin_data, mem_size);
        return buf + mem_size;
    } else {
        auto encode_size =
                streamvbyte_encode(reinterpret_cast<const uint32_t*>(origin_data),
                                   upper_int32(mem_size), (uint8_t*)(buf + sizeof(size_t)));
        unaligned_store<size_t>(buf, encode_size);
        buf += sizeof(size_t);
        return buf + encode_size;
    }
}

template <PrimitiveType T>
const char* DataTypeDecimal<T>::deserialize(const char* buf, MutableColumnPtr* column,
                                            int be_exec_version) const {
    auto* origin_column = column->get();
    size_t real_have_saved_num = 0;
    buf = deserialize_const_flag_and_row_num(buf, column, &real_have_saved_num);

    // column data
    UInt32 mem_size = cast_set<UInt32>(real_have_saved_num * sizeof(FieldType));
    auto& container = assert_cast<ColumnDecimal<T>*>(origin_column)->get_data();
    container.resize(real_have_saved_num);
    if (mem_size <= SERIALIZED_MEM_SIZE_LIMIT) {
        memcpy(container.data(), buf, mem_size);
        buf = buf + mem_size;
    } else {
        auto encode_size = unaligned_load<size_t>(buf);
        buf += sizeof(size_t);
        streamvbyte_decode((const uint8_t*)buf, (uint32_t*)(container.data()),
                           upper_int32(mem_size));
        buf = buf + encode_size;
    }
    return buf;
}

template <PrimitiveType T>
void DataTypeDecimal<T>::to_pb_column_meta(PColumnMeta* col_meta) const {
    IDataType::to_pb_column_meta(col_meta);
    if constexpr (T == TYPE_DECIMALV2) {
        const auto* real_type_t = this;
        col_meta->mutable_decimal_param()->set_precision(real_type_t->get_original_precision());
        col_meta->mutable_decimal_param()->set_scale(real_type_t->get_original_scale());
    } else {
        col_meta->mutable_decimal_param()->set_precision(precision);
        col_meta->mutable_decimal_param()->set_scale(scale);
    }
}

template <PrimitiveType T>
MutableColumnPtr DataTypeDecimal<T>::create_column() const {
    return ColumnType::create(0, scale);
}

template <PrimitiveType T>
Status DataTypeDecimal<T>::check_column(const IColumn& column) const {
    return check_column_non_nested_type<ColumnType>(column);
}

template <PrimitiveType T>
bool DataTypeDecimal<T>::parse_from_string(const std::string& str, FieldType* res) const {
    StringParser::ParseResult result = StringParser::PARSE_SUCCESS;
    if constexpr (T == TYPE_DECIMALV2) {
        *res = DecimalV2Value(
                StringParser::string_to_decimal<DataTypeDecimalSerDe<T>::get_primitive_type()>(
                        str.c_str(), cast_set<Int32>(str.size()), precision, scale, &result));
    } else {
        res->value = StringParser::string_to_decimal<DataTypeDecimalSerDe<T>::get_primitive_type()>(
                str.c_str(), cast_set<Int32>(str.size()), precision, scale, &result);
    }
    return result == StringParser::PARSE_SUCCESS || result == StringParser::PARSE_UNDERFLOW;
}

DataTypePtr create_decimal(UInt64 precision_value, UInt64 scale_value, bool use_v2) {
    auto max_precision = use_v2 ? max_decimal_precision<TYPE_DECIMALV2>()
                                : max_decimal_precision<TYPE_DECIMAL256>();
    if (precision_value < min_decimal_precision() || precision_value > max_precision) {
        throw doris::Exception(doris::ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "Wrong precision {}, min: {}, max: {}", precision_value,
                               min_decimal_precision(), max_precision);
    }

    if (scale_value > precision_value) {
        throw doris::Exception(doris::ErrorCode::NOT_IMPLEMENTED_ERROR,
                               "Negative scales and scales larger than precision are not "
                               "supported, scale_value: {}, precision_value: {}",
                               scale_value, precision_value);
    }

    if (use_v2) {
        return std::make_shared<DataTypeDecimal<TYPE_DECIMALV2>>(precision_value, scale_value);
    }

    if (precision_value <= max_decimal_precision<TYPE_DECIMAL32>()) {
        return std::make_shared<DataTypeDecimal<TYPE_DECIMAL32>>(precision_value, scale_value);
    } else if (precision_value <= max_decimal_precision<TYPE_DECIMAL64>()) {
        return std::make_shared<DataTypeDecimal<TYPE_DECIMAL64>>(precision_value, scale_value);
    } else if (precision_value <= max_decimal_precision<TYPE_DECIMAL128I>()) {
        return std::make_shared<DataTypeDecimal<TYPE_DECIMAL128I>>(precision_value, scale_value);
    }
    return std::make_shared<DataTypeDecimal<TYPE_DECIMAL256>>(precision_value, scale_value);
}

template <PrimitiveType T>
FieldWithDataType DataTypeDecimal<T>::get_field_with_data_type(const IColumn& column,
                                                               size_t row_num) const {
    const auto& decimal_column =
            assert_cast<const ColumnDecimal<T>&, TypeCheckOnRelease::DISABLE>(column);
    Field field;
    decimal_column.get(row_num, field);
    return FieldWithDataType {.field = std::move(field),
                              .base_scalar_type_id = get_primitive_type(),
                              .precision = static_cast<int>(precision),
                              .scale = static_cast<int>(scale)};
}

/// Explicit template instantiations.

template <PrimitiveType T>
void DataTypeDecimal<T>::to_protobuf(PTypeDesc* ptype, PTypeNode* node,
                                     PScalarType* scalar_type) const {
    scalar_type->set_precision(precision);
    scalar_type->set_scale(scale);
}

template <PrimitiveType T>
Field DataTypeDecimal<T>::get_field(const TExprNode& node) const {
    DCHECK_EQ(node.node_type, TExprNodeType::DECIMAL_LITERAL);
    DCHECK(node.__isset.decimal_literal);
    // decimalv2
    if constexpr (T == TYPE_DECIMALV2) {
        DecimalV2Value value;
        if (value.parse_from_str(node.decimal_literal.value.c_str(),
                                 cast_set<int>(node.decimal_literal.value.size())) == E_DEC_OK) {
            return Field::create_field<TYPE_DECIMALV2>(std::move(value));
        } else {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Invalid decimal(scale: {}) value: {}", value.scale(),
                                   node.decimal_literal.value);
        }
    } else {
        // decimal
        FieldType val;
        if (!parse_from_string(node.decimal_literal.value, &val)) {
            throw doris::Exception(doris::ErrorCode::INVALID_ARGUMENT,
                                   "Invalid value: {} for type {}", node.decimal_literal.value,
                                   do_get_name());
        };
        return Field::create_field<T>(std::move(val));
    }
}

template class DataTypeDecimal<TYPE_DECIMAL32>;
template class DataTypeDecimal<TYPE_DECIMAL64>;
template class DataTypeDecimal<TYPE_DECIMALV2>;
template class DataTypeDecimal<TYPE_DECIMAL128I>;
template class DataTypeDecimal<TYPE_DECIMAL256>;

} // namespace doris
