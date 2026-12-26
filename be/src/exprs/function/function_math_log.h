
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

#include <algorithm>
#include <cmath>
#include <type_traits>

#include "core/column/column_execute_util.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/types.h"
#include "exprs/function/function.h"

namespace doris {

struct ImplLog10 {
    static constexpr auto name = "log10";
    static double apply(double x) { return std::log10(x); }
};

struct ImplLog2 {
    static constexpr auto name = "log2";
    static double apply(double x) { return std::log2(x); }
};

struct ImplLn {
    static constexpr auto name = "ln";
    static double apply(double x) { return std::log(x); }
};

struct ImplLog {
    static constexpr auto name = "log";
    static constexpr double EPSILON = 1e-9;
    static bool invalid_base(double base) { return base <= 0 || std::fabs(base - 1.0) < EPSILON; }
};

template <typename Impl>
class FunctionMathLog : public IFunction {
    static constexpr bool has_base = std::is_same_v<Impl, ImplLog>;
    using View = ColumnView<TYPE_DOUBLE>;

public:
    using IFunction::execute;

    static constexpr auto name = Impl::name;
    static FunctionPtr create() { return std::make_shared<FunctionMathLog>(); }

private:
    String get_name() const override { return name; }
    size_t get_number_of_arguments() const override { return has_base ? 2 : 1; }
    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return make_nullable(std::make_shared<DataTypeFloat64>());
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        bool has_null = false;
        for (auto arg : arguments) {
            const auto& input = block.get_by_position(arg);
            if (input.type->is_nullable()) {
                const auto info = input.get_nullable_column_info();
                if (info.only_null) {
                    block.replace_by_position(
                            result, block.get_by_position(result).type->create_column_const(
                                            input_rows_count, Field()));
                    return Status::OK();
                }
                has_null |= info.has_null;
            }
        }
        const auto x = View::create(block.get_by_position(arguments.back()).column);
        auto dst = ColumnFloat64::create(input_rows_count);
        auto* out = dst->get_data().data();
        auto null_column = ColumnUInt8::create(input_rows_count);
        auto& nulls = null_column->get_data();

        // A constant base leaves a single vector input, just like ln/log2/log10.
        // Test <= 0 explicitly so NaN still reaches libm.
        auto evaluate_unary = [&](auto apply) {
            DCHECK(!x.is_const);
            const double* values = x.data.get_data();
            const auto* mask = has_null ? x.null_map->data() : nullptr;
            for (size_t i = 0; i < input_rows_count; ++i) {
                if ((mask && mask[i]) || values[i] <= 0) {
                    nulls[i] = 1;
                    out[i] = 0.0;
                } else {
                    nulls[i] = 0;
                    out[i] = apply(values[i]);
                }
            }
        };

        if constexpr (has_base) {
            const auto base = View::create(block.get_by_position(arguments[0]).column);
            if (base.is_const) {
                const double b = base.value_at(0);
                if (Impl::invalid_base(b)) {
                    std::ranges::fill(dst->get_data(), 0.0);
                    std::ranges::fill(nulls, 1);
                } else {
                    const double denominator = std::log(b);
                    evaluate_unary(
                            [denominator](double value) { return std::log(value) / denominator; });
                }
            } else {
                for (size_t i = 0; i < input_rows_count; ++i) {
                    const double value = has_null && x.is_null_at(i) ? 0.0 : x.value_at(i);
                    if (value <= 0 || (has_null && base.is_null_at(i)) ||
                        Impl::invalid_base(base.data[i])) {
                        nulls[i] = 1;
                        out[i] = 0.0;
                    } else {
                        nulls[i] = 0;
                        out[i] = std::log(value) / std::log(base.data[i]);
                    }
                }
            }
        } else {
            evaluate_unary(Impl::apply);
        }

        block.replace_by_position(result,
                                  ColumnNullable::create(std::move(dst), std::move(null_column)));
        return Status::OK();
    }
};

} // namespace doris
