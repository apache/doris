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

#include "storage/olap_scan_common.h"

#include <limits>

namespace doris {
template <>
const typename ColumnValueRange<TYPE_DATE>::RangeValue ColumnValueRange<TYPE_DATE>::TYPE_MIN = [] {
    auto v = VecDateTimeValue::datetime_min_value();
    v.cast_to_date();
    return ColumnValueRange<TYPE_DATE>::RangeValue(v);
}();
template <>
const typename ColumnValueRange<TYPE_FLOAT>::RangeValue ColumnValueRange<TYPE_FLOAT>::TYPE_MIN =
        -std::numeric_limits<float>::infinity();
template <>
const typename ColumnValueRange<TYPE_FLOAT>::RangeValue ColumnValueRange<TYPE_FLOAT>::TYPE_MAX =
        std::numeric_limits<float>::quiet_NaN();
template <>
const typename ColumnValueRange<TYPE_DOUBLE>::RangeValue ColumnValueRange<TYPE_DOUBLE>::TYPE_MIN =
        -std::numeric_limits<double>::infinity();
template <>
const typename ColumnValueRange<TYPE_DOUBLE>::RangeValue ColumnValueRange<TYPE_DOUBLE>::TYPE_MAX =
        std::numeric_limits<double>::quiet_NaN();

} // namespace doris

/* vim: set expandtab ts=4 sw=4 sts=4 tw=100: */
