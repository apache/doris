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

#pragma once

#include "core/data_type/data_type_nullable.h"

namespace doris {

inline int equality_delete_integer_width(PrimitiveType type) {
    switch (type) {
    case TYPE_TINYINT:
        return 1;
    case TYPE_SMALLINT:
        return 2;
    case TYPE_INT:
        return 4;
    case TYPE_BIGINT:
        return 8;
    case TYPE_LARGEINT:
        return 16;
    default:
        return 0;
    }
}

// Whether every `from` value converts exactly to a `to` value that compares equal to the same
// Iceberg value. These are the Iceberg promotions (INT -> LONG, FLOAT -> DOUBLE, decimal
// precision, DATE -> TIMESTAMP and DATE -> TIMESTAMP_NS), a wider fractional scale of the same
// date-time kind, and STRING -> VARBINARY: an Iceberg BINARY key decodes as either one, depending
// on enable_mapping_varbinary, and both hold the same bytes. TIMESTAMP -> TIMESTAMP_NS is not an
// Iceberg promotion, but a delete can be prepared under a nanosecond schema that the table later
// abandons. Scaling microseconds by 1000 is exact, whereas rounding the tombstone
// 12:00:00.000000500 to microseconds would delete the data key 12:00:00.000000.
inline bool is_equality_delete_widening(const DataTypePtr& from, const DataTypePtr& to) {
    const auto from_type = remove_nullable(from);
    const auto to_type = remove_nullable(to);
    if (from_type->equals(*to_type)) {
        return true;
    }
    const auto from_primitive = from_type->get_primitive_type();
    const auto to_primitive = to_type->get_primitive_type();
    if (const int from_width = equality_delete_integer_width(from_primitive); from_width > 0) {
        return equality_delete_integer_width(to_primitive) >= from_width;
    }
    switch (from_primitive) {
    case TYPE_FLOAT:
        return to_primitive == TYPE_DOUBLE;
    case TYPE_DECIMAL32:
    case TYPE_DECIMAL64:
    case TYPE_DECIMAL128I:
    case TYPE_DECIMAL256:
        return is_decimalv3(to_primitive) && to_type->get_scale() == from_type->get_scale() &&
               to_type->get_precision() >= from_type->get_precision();
    case TYPE_DATEV2:
        return to_primitive == TYPE_DATETIMEV2 || to_primitive == TYPE_TIMESTAMP_NS;
    case TYPE_DATETIMEV2:
        return (to_primitive == TYPE_DATETIMEV2 &&
                to_type->get_scale() >= from_type->get_scale()) ||
               to_primitive == TYPE_TIMESTAMP_NS;
    case TYPE_TIMESTAMPTZ:
    case TYPE_TIMEV2:
        return to_primitive == from_primitive && to_type->get_scale() >= from_type->get_scale();
    case TYPE_VARCHAR:
        return to_primitive == TYPE_STRING || to_primitive == TYPE_VARBINARY;
    case TYPE_STRING:
        return to_primitive == TYPE_VARBINARY;
    default:
        return false;
    }
}

// Keep the chosen type intact. V1 needs a nullable column and V2 sets nullability per expression.
inline DataTypePtr wider_equality_delete_type(const DataTypePtr& delete_type,
                                              const DataTypePtr& data_type) {
    if (is_equality_delete_widening(delete_type, data_type)) {
        return data_type;
    }
    if (is_equality_delete_widening(data_type, delete_type)) {
        return delete_type;
    }
    // A 4.1 FE encodes UUID defaults as 16 big-endian bytes. This is a legacy
    // representation of the same key, independent of Iceberg type promotions.
    const auto deletion = delete_type->get_primitive_type();
    const auto data = data_type->get_primitive_type();
    if ((deletion == TYPE_UUID && data == TYPE_VARBINARY) ||
        (data == TYPE_UUID && deletion == TYPE_VARBINARY)) {
        return deletion == TYPE_VARBINARY ? delete_type : data_type;
    }
    return nullptr;
}

} // namespace doris
