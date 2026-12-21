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

#include <type_traits>

#include "common/status.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "exprs/function/cast/cast_to_basic_number_common.h"

namespace doris {

// Types that can be cast to int: string, bool, int, float, double, decimal, date, datetime and time.
// It's not supported to cast date to tinyint and smallint, because it will definitely overflow.
// It's not supported to cast datetime to tinyint and smallint, because it will definitely overflow.
// Casting from string and decimal types are handled in `cast_to_basic_number_common.h`.

// may overflow if:
// 1. from wider int to narrower int
// 2. from float/double to int
// 3. from time to tinyint, smallint and int
template <typename FromDataType, typename ToDataType>
constexpr bool CastToIntMayOverflow =
        (IsDataTypeInt<FromDataType> &&
         sizeof(typename FromDataType::FieldType) > sizeof(typename ToDataType::FieldType)) ||
        IsDataTypeFloat<FromDataType> ||
        (std::is_same_v<FromDataType, DataTypeTimeV2> &&
         (std::is_same_v<ToDataType, DataTypeInt32> || std::is_same_v<ToDataType, DataTypeInt16> ||
          std::is_same_v<ToDataType, DataTypeInt8>));

// from number types and timev2 type to integer types which this cast may overflow -> result type is always nullable.
template <CastModeType CastMode, typename FromDataType, typename ToDataType>
    requires(IsDataTypeInt<ToDataType> &&
             (IsDataTypeNumber<FromDataType> || std::is_same_v<FromDataType, DataTypeTimeV2>) &&
             CastToIntMayOverflow<FromDataType, ToDataType>)
class CastToImpl<CastMode, FromDataType, ToDataType> : public CastToBase {
public:
    Status execute_impl(RuntimeState* /*state*/, const ColumnWithTypeAndName& source_column,
                        ColumnWithTypeAndName& target_column,
                        size_t input_rows_count) const override {
        const NullMap::value_type* null_map = nullptr;
        const IColumn& unwrapped_col = peel_nullable(*source_column.column, 0, &null_map);
        const auto* col_from =
                check_and_get_column<typename FromDataType::ColumnType>(&unwrapped_col);
        if (!col_from) {
            return Status::InternalError(fmt::format("Column type mismatch: expected {}, got {}",
                                                     type_to_string(FromDataType::PType),
                                                     unwrapped_col.get_name()));
        }
        auto col_to = ToDataType::ColumnType::create(input_rows_count);
        const auto& vec_from = col_from->get_data();
        auto& vec_to = col_to->get_data();
        CastParameters params;
        params.is_strict = (CastMode == CastModeType::StrictMode);
        const auto default_val = ToDataType::ColumnType::default_value();

        auto convert_one = [&](const auto& from_val, auto& to_val) -> bool {
            if constexpr (IsDataTypeInt<FromDataType>) {
                return CastToInt::from_int(from_val, to_val, params);
            } else if constexpr (IsDataTypeFloat<FromDataType>) {
                return CastToInt::from_float(from_val, to_val, params);
            } else if constexpr (std::is_same_v<FromDataType, DataTypeTimeV2>) {
                return CastToInt::from_time(from_val, to_val, params);
            } else {
                static_assert(std::is_same_v<FromDataType, void>, "Unsupported cast source type");
                return false;
            }
        };

        if constexpr (CastMode == CastModeType::NonStrictMode) {
            auto col_null_map_to = ColumnBool::create(input_rows_count);
            NullMap::value_type* vec_null_map_to = col_null_map_to->get_data().data();
            if (null_map == nullptr) {
                for (size_t i = 0; i < input_rows_count; ++i) {
                    auto val = default_val;
                    const bool ok = convert_one(vec_from[i], val);
                    vec_to[i] = ok ? val : default_val;
                    vec_null_map_to[i] = !ok;
                }
            } else {
                for (size_t i = 0; i < input_rows_count; ++i) {
                    auto val = default_val;
                    NullMap::value_type is_null = 1;
                    // The source value of a row marked as null by the input null map is a hidden
                    // payload and has no SQL semantics, so it must not be checked.
                    if (!null_map[i]) {
                        const bool ok = convert_one(vec_from[i], val);
                        val = ok ? val : default_val;
                        is_null = !ok;
                    }
                    vec_to[i] = val;
                    vec_null_map_to[i] = is_null;
                }
            }
            target_column.column =
                    ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
        } else {
            for (size_t i = 0; i < input_rows_count; ++i) {
                // The source value of a row marked as null by the input null map is a hidden
                // payload and has no SQL semantics, so it must not be checked.
                if (null_map && null_map[i]) {
                    vec_to[i] = default_val;
                    continue;
                }
                if (!convert_one(vec_from[i], vec_to[i])) {
                    return params.status;
                }
            }
            target_column.column = std::move(col_to);
        }

        return Status::OK();
    }
};

/// cast to int, will not overflow and no nullable output:
/// 1. from bool;
/// 2. from narrow int to wider int
/// 3. from time to bigint and largeint
template <CastModeType CastMode, typename FromDataType, typename ToDataType>
    requires(IsDataTypeInt<ToDataType> &&
             (IsDataTypeNumber<FromDataType> || std::is_same_v<FromDataType, DataTypeTimeV2>) &&
             !CastToIntMayOverflow<FromDataType, ToDataType>)
class CastToImpl<CastMode, FromDataType, ToDataType> : public CastToBase {
public:
    Status execute_impl(RuntimeState* state, const ColumnWithTypeAndName& source_column,
                        ColumnWithTypeAndName& target_column,
                        size_t input_rows_count) const override {
        return static_cast_no_overflow<FromDataType, ToDataType>(state, source_column,
                                                                 target_column, input_rows_count);
    }
};

// cast decimal to integer. always use overflow check to decide nullable
template <CastModeType CastMode, typename FromDataType, typename ToDataType>
    requires(IsDataTypeInt<ToDataType> && IsDataTypeDecimal<FromDataType>)
class CastToImpl<CastMode, FromDataType, ToDataType> : public CastToBase {
public:
    Status execute_impl(RuntimeState* /*state*/, const ColumnWithTypeAndName& source_column,
                        ColumnWithTypeAndName& target_column,
                        size_t input_rows_count) const override {
        const NullMap::value_type* null_map = nullptr;
        const IColumn& unwrapped_col = peel_nullable(*source_column.column, 0, &null_map);
        using ToFieldType = typename ToDataType::FieldType;

        const ColumnWithTypeAndName& named_from = source_column;
        const auto* col_from =
                check_and_get_column<typename FromDataType::ColumnType>(&unwrapped_col);
        if (!col_from) {
            return Status::InternalError(fmt::format("Column type mismatch: expected {}, got {}",
                                                     type_to_string(FromDataType::PType),
                                                     unwrapped_col.get_name()));
        }
        const auto from_type = remove_nullable(named_from.type);
        const auto& from_decimal_type = assert_cast<const FromDataType&>(*from_type);
        UInt32 from_precision = from_decimal_type.get_precision();
        UInt32 from_scale = from_decimal_type.get_scale();

        // may overflow if integer part of decimal is larger than to_max_digits
        // in strict mode we also decide nullable on this.
        constexpr UInt32 to_max_digits = NumberTraits::max_ascii_len<ToFieldType>();
        bool overflow_and_nullable = (from_precision - from_scale) >= to_max_digits;
        // only in non-strict mode and may overflow, we set nullable
        bool set_nullable = (CastMode == CastModeType::NonStrictMode) && overflow_and_nullable;

        auto col_to = ToDataType::ColumnType::create(input_rows_count);
        const auto& vec_from = col_from->get_data();
        const auto* vec_from_data = vec_from.data();
        auto& vec_to = col_to->get_data();
        auto* vec_to_data = vec_to.data();

        ColumnUInt8::MutablePtr col_null_map_to;
        NullMap::value_type* null_map_data = nullptr;
        if (overflow_and_nullable) {
            col_null_map_to = ColumnUInt8::create(input_rows_count, 0);
            null_map_data = col_null_map_to->get_data().data();
        }

        CastParameters params;
        params.is_strict = (CastMode == CastModeType::StrictMode);
        size_t size = vec_from.size();
        for (size_t i = 0; i < size; i++) {
            // Skip hidden payload of rows marked as null by the input null map.
            if (null_map && null_map[i]) {
                vec_to_data[i] = ToDataType::ColumnType::default_value();
                if (null_map_data) {
                    null_map_data[i] = 1;
                }
                continue;
            }
            if (!CastToInt::from_decimal<typename FromDataType::FieldType,
                                         typename ToDataType::FieldType>(
                        vec_from_data[i], from_precision, from_scale, vec_to_data[i], params)) {
                if (set_nullable) {
                    vec_to_data[i] = ToDataType::ColumnType::default_value();
                    null_map_data[i] = 1;
                } else {
                    return params.status;
                }
            }
        }

        if (overflow_and_nullable) {
            target_column.column =
                    ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
        } else {
            target_column.column = std::move(col_to);
        }
        return Status::OK();
    }
};

template <typename T>
constexpr static bool int_allow_cast_from_date =
        std::is_same_v<T, DataTypeInt32> || std::is_same_v<T, DataTypeInt64> ||
        std::is_same_v<T, DataTypeInt128>;

template <typename T>
constexpr static bool int_allow_cast_from_datetime =
        std::is_same_v<T, DataTypeInt64> || std::is_same_v<T, DataTypeInt128>;

// cast from date and datetime to int
template <CastModeType CastMode, typename FromDataType, typename ToDataType>
    requires(((IsDateType<FromDataType> ||
               IsDateV2Type<FromDataType>)&&int_allow_cast_from_date<ToDataType>) ||
             ((IsDateTimeType<FromDataType> || IsDateTimeV2Type<FromDataType> ||
               std::is_same_v<FromDataType,
                              DataTypeTimeStampNs>)&&int_allow_cast_from_datetime<ToDataType>))
class CastToImpl<CastMode, FromDataType, ToDataType> : public CastToBase {
public:
    Status execute_impl(RuntimeState* state, const ColumnWithTypeAndName& source_column,
                        ColumnWithTypeAndName& target_column,
                        size_t input_rows_count) const override {
        return static_cast_no_overflow<FromDataType, ToDataType>(state, source_column,
                                                                 target_column, input_rows_count);
    }
};
} // namespace doris
