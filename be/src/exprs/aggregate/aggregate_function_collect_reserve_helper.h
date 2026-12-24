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

#include <cstddef>

#include "common/compiler_util.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/primitive_type.h"

namespace doris {

template <PrimitiveType T, bool IsNullable>
inline void reserve_generic_collect_column_for_first_append(IColumn& column, size_t rows = 1) {
    if constexpr (T == INVALID_TYPE) {
        // The array_agg factory also uses this fallback for fixed-width types. Only
        // reserve their leaves: reserving an empty array would allocate all its children.
        if (UNLIKELY(rows != 0 && column.empty())) {
            const auto& nested =
                    IsNullable ? assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(
                                         column)
                                         .get_nested_column()
                               : column;
            if (is_column<ColumnUUID>(nested) || is_column<ColumnTimeV2>(nested) ||
                is_column<ColumnTimeStampTz>(nested) || is_column<ColumnTimeStampNs>(nested)) {
                column.reserve(rows);
            }
        }
    } else if constexpr (!is_complex_type(T) && T != TYPE_VARIANT) {
        if constexpr (T == TYPE_UUID || T == TYPE_TIMEV2 || T == TYPE_TIMESTAMPTZ) {
            using ColVecType = PrimitiveTypeTraits<T>::ColumnType;
            if constexpr (IsNullable) {
                auto& nullable_col =
                        assert_cast<ColumnNullable&, TypeCheckOnRelease::DISABLE>(column);
                auto& null_map = nullable_col.get_null_map_data();
                if (UNLIKELY(rows != 0 && null_map.capacity() == 0)) {
                    null_map.reserve(rows);
                    assert_cast<ColVecType&, TypeCheckOnRelease::DISABLE>(
                            nullable_col.get_nested_column())
                            .get_data()
                            .reserve(rows);
                }
            } else {
                auto& vec =
                        assert_cast<ColVecType&, TypeCheckOnRelease::DISABLE>(column).get_data();
                if (UNLIKELY(rows != 0 && vec.capacity() == 0)) {
                    vec.reserve(rows);
                }
            }
        } else if (rows != 0 && column.empty()) {
            column.reserve(rows);
        }
    }
}

} // namespace doris
