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

#include "core/column/column_nullable.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/primitive_type.h"
#include "exprs/function/cast/cast_base.h"

namespace doris {

struct CastToIPv4 {
    static bool from_string(const StringRef& from, IPv4& to, CastParameters&);
};

inline bool CastToIPv4::from_string(const StringRef& from, IPv4& to, CastParameters&) {
    return IPv4Value::from_string(to, from.data, from.size);
}

struct CastToIPv6 {
    static bool from_string(const StringRef& from, IPv6& to, CastParameters&);
    static bool from_ipv4(const IPv4& from, IPv6& to, CastParameters&);
};

inline bool CastToIPv6::from_string(const StringRef& from, IPv6& to, CastParameters&) {
    return IPv6Value::from_string(to, from.data, from.size);
}

inline bool CastToIPv6::from_ipv4(const IPv4& from, IPv6& to, CastParameters&) {
    map_ipv4_to_ipv6(from, reinterpret_cast<UInt8*>(&to));
    return true;
}

template <CastModeType Mode, typename IpDataType>
    requires(IsIPType<IpDataType>)
class CastToImpl<Mode, DataTypeString, IpDataType> : public CastToBase {
public:
    Status execute_impl(RuntimeState* /*state*/, const ColumnWithTypeAndName& source_column,
                        ColumnWithTypeAndName& target_column, size_t /*input_rows_count*/,
                        const NullMap::value_type* parent_null_map = nullptr) const override {
        const auto* col_from =
                assert_cast<const DataTypeString::ColumnType*>(source_column.column.get());

        auto to_type = target_column.type;
        auto nested_to_type = remove_nullable(to_type);
        auto serde = nested_to_type->get_serde();

        if constexpr (Mode == CastModeType::NonStrictMode) {
            auto nullable_col_to = create_empty_nullable_column(nested_to_type);
            // may write nulls to nullable_col_to
            RETURN_IF_ERROR(
                    serde->from_string_batch(*col_from, *nullable_col_to, {}, parent_null_map));
            target_column.column = std::move(nullable_col_to);
        } else if constexpr (Mode == CastModeType::StrictMode) {
            MutableColumnPtr column_to = nested_to_type->create_column();
            // WON'T write nulls to the result column, just raise errors. null_map is only used to skip invalid rows
            RETURN_IF_ERROR(serde->from_string_strict_mode_batch(*col_from, *column_to, {},
                                                                 parent_null_map));
            target_column.column = std::move(column_to);
        } else {
            return Status::InternalError("Unsupported cast mode");
        }

        return Status::OK();
    }
};

template <CastModeType AllMode>
class CastToImpl<AllMode, DataTypeIPv4, DataTypeIPv6> : public CastToBase {
public:
    Status execute_impl(RuntimeState* /*state*/, const ColumnWithTypeAndName& source_column,
                        ColumnWithTypeAndName& target_column, size_t /*input_rows_count*/,
                        const NullMap::value_type* parent_null_map = nullptr) const override {
        const auto* col_from =
                assert_cast<const DataTypeIPv4::ColumnType*>(source_column.column.get());
        const auto size = col_from->size();
        auto col_to = DataTypeIPv6::ColumnType::create(size);
        auto& to_data = col_to->get_data();
        const auto& from_data = col_from->get_data();
        CastParameters params;
        params.is_strict = (AllMode == CastModeType::StrictMode);

        for (size_t i = 0; i < size; ++i) {
            if (parent_null_map != nullptr && parent_null_map[i] != 0) {
                continue;
            }
            CastToIPv6::from_ipv4(from_data[i], to_data[i], params);
        }

        target_column.column = std::move(col_to);
        return Status::OK();
    }
};
} // namespace doris
