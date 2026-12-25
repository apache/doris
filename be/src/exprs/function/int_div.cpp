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
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Functions/IntDiv.cpp
// and modified by Doris

#include <libdivide.h>

#include <limits>
#include <utility>

#include "core/block/column_with_type_and_name.h"
#include "core/column/column_const.h"
#include "core/column/column_execute_util.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "exprs/function/simple_function_factory.h"

namespace doris {

template <PrimitiveType Type>
class FunctionIntDiv : public IFunction {
    using Arg = typename PrimitiveTypeTraits<Type>::CppType;
    using ColumnType = typename PrimitiveTypeTraits<Type>::ColumnType;
    using DataType = typename PrimitiveTypeTraits<Type>::DataType;
    using View = ColumnView<Type>;

public:
    static constexpr auto name = "int_divide";

    static FunctionPtr create() { return std::make_shared<FunctionIntDiv>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override { return 2; }

    DataTypes get_variadic_argument_types_impl() const override {
        return {std::make_shared<DataType>(), std::make_shared<DataType>()};
    }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return make_nullable(std::make_shared<DataType>());
    }

    bool use_default_implementation_for_nulls() const override { return false; }

    // Keep DIV and its parents out of fragment-open evaluation in unused IF branches.
    // Handle two constants below without building a temporary block for every batch.
    bool use_default_implementation_for_constants() const override { return false; }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const auto& left = block.get_by_position(arguments[0]);
        const auto& right = block.get_by_position(arguments[1]);
        const auto lhs =
                left.type->is_nullable() ? left.get_nullable_column_info() : NullableColumnInfo {};
        const auto rhs = !lhs.only_null && right.type->is_nullable()
                                 ? right.get_nullable_column_info()
                                 : NullableColumnInfo {};
        if (lhs.only_null || rhs.only_null) {
            block.replace_by_position(result,
                                      block.get_by_position(result).type->create_column_const(
                                              input_rows_count, Field()));
            return Status::OK();
        }

        const auto a = View::create(left.column);
        const auto b = View::create(right.column);
        if (a.is_const && b.is_const) {
            // A constant is stored in one row. Guard both invalid divisions before evaluating it.
            const Arg x = a.value_at(0);
            const Arg y = b.value_at(0);
            const bool is_null = y == 0 || (y == -1 && x == std::numeric_limits<Arg>::min());
            const Arg quotient = is_null ? Arg {} : x / y;
            auto value = ColumnNullable::create(ColumnType::create(1, quotient),
                                                ColumnUInt8::create(1, is_null));
            block.replace_by_position(result,
                                      ColumnConst::create(std::move(value), input_rows_count));
        } else if (b.is_const) {
            block.replace_by_position(result,
                                      vector_constant(left, a, b.value_at(0), lhs.has_null));
        } else {
            block.replace_by_position(result, divide_by_vector(a, b, lhs.has_null || rhs.has_null));
        }
        return Status::OK();
    }

private:
    static ColumnPtr vector_constant(const ColumnWithTypeAndName& left, const View& a, Arg b,
                                     bool has_null) {
        const size_t size = a.size();
        if (b == 0) {
            return ColumnNullable::create(ColumnType::create(size, Arg {}),
                                          ColumnUInt8::create(size, 1));
        }
        if (b == 1 && !has_null) {
            return a.null_map ? left.column
                              : ColumnNullable::create(left.column, ColumnUInt8::create(size, 0));
        }

        auto result = ColumnType::create(size);
        auto& out = result->get_data();
        if (b == -1) {
            // MIN / -1 adds a NULL even for a non-NULL dividend.
            auto null_map = ColumnUInt8::create(size);
            auto& nulls = null_map->get_data();
            for (size_t i = 0; i < size; ++i) {
                nulls[i] = (has_null && a.is_null_at(i)) ||
                           a.data[i] == std::numeric_limits<Arg>::min();
                out[i] = nulls[i] ? Arg {} : -a.data[i];
            }
            return ColumnNullable::create(std::move(result), std::move(null_map));
        }

        // Other constant divisors preserve the dividend's NULL map. Substitute
        // zero in the loop so the division stays vectorizable even with NULLs.
        auto divide = [&](auto divisor) {
            if (has_null) {
                const auto& mask = *a.null_map;
                for (size_t i = 0; i < size; ++i) {
                    out[i] = (mask[i] ? Arg {} : a.data[i]) / divisor;
                }
            } else {
                for (size_t i = 0; i < size; ++i) {
                    out[i] = a.data[i] / divisor;
                }
            }
        };
        if constexpr (Type == TYPE_TINYINT || Type == TYPE_LARGEINT) {
            divide(b);
        } else {
            divide(libdivide::divider<Arg>(b));
        }
        if (a.null_map) {
            return ColumnNullable::create(std::move(result), left.get_nullable_null_map_column());
        }
        return ColumnNullable::create(std::move(result), ColumnUInt8::create(size, 0));
    }

    static ColumnPtr divide_by_vector(const View& a, const View& b, bool has_null) {
        const size_t size = b.size();
        auto result = ColumnType::create(size);
        auto& out = result->get_data();
        auto null_map = ColumnUInt8::create(size);
        auto& nulls = null_map->get_data();
        for (size_t i = 0; i < size; ++i) {
            if ((has_null && (a.is_null_at(i) || b.is_null_at(i))) || b.data[i] == 0 ||
                (b.data[i] == -1 && a.value_at(i) == std::numeric_limits<Arg>::min())) {
                nulls[i] = 1;
                out[i] = 0;
            } else {
                nulls[i] = 0;
                out[i] = a.value_at(i) / b.data[i];
            }
        }
        return ColumnNullable::create(std::move(result), std::move(null_map));
    }
};

void register_function_int_div(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionIntDiv<TYPE_TINYINT>>();
    factory.register_function<FunctionIntDiv<TYPE_SMALLINT>>();
    factory.register_function<FunctionIntDiv<TYPE_INT>>();
    factory.register_function<FunctionIntDiv<TYPE_BIGINT>>();
    factory.register_function<FunctionIntDiv<TYPE_LARGEINT>>();
}

} // namespace doris
