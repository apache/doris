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

#include <fmt/format.h>
#include <glog/logging.h>

#include <boost/iterator/iterator_facade.hpp>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <random>
#include <utility>

#include "common/status.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/column/column.h"
#include "core/column/column_execute_util.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h" // IWYU pragma: keep
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "core/types.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/function/function.h"
#include "exprs/function/function_null_map.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"

namespace doris {
#include "common/compile_check_begin.h"

template <PrimitiveType PType, typename Distribution>
struct UniformImpl {
    using DataType = typename PrimitiveTypeTraits<PType>::DataType;
    using CppType = typename PrimitiveTypeTraits<PType>::CppType;
    using ColumnType = typename PrimitiveTypeTraits<PType>::ColumnType;

    static DataTypes get_variadic_argument_types() {
        return {std::make_shared<DataType>(), std::make_shared<DataType>(),
                std::make_shared<DataTypeInt64>()};
    }

    static DataTypePtr get_return_type_impl(const ColumnsWithTypeAndName& arguments) {
        auto res = std::make_shared<DataType>();
        for (const auto& arg : arguments) {
            if (arg.type->is_nullable()) {
                return make_nullable(std::move(res));
            }
        }
        return res;
    }

    static Status execute_impl(FunctionContext* context, Block& block,
                               const ColumnNumbers& arguments, uint32_t result,
                               size_t input_rows_count) {
        const auto& result_col = block.get_by_position(result);
        if (input_rows_count == 0) {
            block.replace_by_position(result, result_col.type->create_column());
            return Status::OK();
        }
        const auto nulls = FunctionNullMap::collect<3>(block, arguments);
        if (nulls.only_null) {
            block.replace_by_position(
                    result, result_col.type->create_column_const(input_rows_count, Field()));
            return Status::OK();
        }
        const auto* mask = nulls.data();

        // min and max are constants checked in FE, so the first row holds their values
        auto min_view = ColumnView<PType>::create(block.get_by_position(arguments[0]).column);
        auto max_view = ColumnView<PType>::create(block.get_by_position(arguments[1]).column);
        DORIS_CHECK(!min_view.is_null_at(0) && !max_view.is_null_at(0));
        CppType min = min_view.value_at(0);
        CppType max = max_view.value_at(0);

        if (min >= max) {
            return Status::InvalidArgument(
                    "uniform's min should be less than max, but got [{}, {})", min, max);
        }

        auto res_column = ColumnType::create(input_rows_count);
        auto& res_data = res_column->get_data();
        const bool result_nullable = result_col.type->is_nullable();

        auto gen_column =
                ColumnView<TYPE_BIGINT>::create(block.get_by_position(arguments[2]).column);

        for (size_t i = 0; i < input_rows_count; ++i) {
            // Skip NULL seed rows so masked/uninitialized integers never seed std::mt19937_64.
            if (mask && mask[i]) {
                res_data[i] = CppType {};
                continue;
            }
            // Use gen value as seed for each row
            auto seed = gen_column.value_at(i);
            std::mt19937_64 generator(seed);
            Distribution distribution(min, max);
            res_data[i] = distribution(generator);
        }

        if (result_nullable) {
            block.replace_by_position(result, nulls.wrap(std::move(res_column)));
        } else {
            block.replace_by_position(result, std::move(res_column));
        }
        return Status::OK();
    }
};

using UniformIntImpl = UniformImpl<TYPE_BIGINT, std::uniform_int_distribution<int64_t>>;
using UniformDoubleImpl = UniformImpl<TYPE_DOUBLE, std::uniform_real_distribution<double>>;

template <typename Impl>
class FunctionUniform : public IFunction {
public:
    static constexpr auto name = "uniform";

    static FunctionPtr create() { return std::make_shared<FunctionUniform<Impl>>(); }
    String get_name() const override { return name; }

    bool use_default_implementation_for_constants() const override { return false; }

    // Skip NULL seed rows directly via ColumnView instead of seeding std::mt19937_64 on masked
    // NULL payloads or copying shared seed columns.
    bool use_default_implementation_for_nulls() const override { return false; }

    size_t get_number_of_arguments() const override {
        return get_variadic_argument_types_impl().size();
    }

    DataTypePtr get_return_type_impl(const ColumnsWithTypeAndName& arguments) const override {
        return Impl::get_return_type_impl(arguments);
    }

    DataTypes get_variadic_argument_types_impl() const override {
        return Impl::get_variadic_argument_types();
    }

    ColumnNumbers get_arguments_that_are_always_constant() const override { return {0, 1}; }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override {
        // init_function_context do set_constant_cols for FRAGMENT_LOCAL scope
        if (scope == FunctionContext::FRAGMENT_LOCAL) {
            if (!context->is_col_constant(0)) {
                return Status::InvalidArgument(
                        "The first parameter (min) of uniform function must be literal");
            }
            if (!context->is_col_constant(1)) {
                return Status::InvalidArgument(
                        "The second parameter (max) of uniform function must be literal");
            }
        }
        return Status::OK();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        return Impl::execute_impl(context, block, arguments, result, input_rows_count);
    }
};

void register_function_uniform(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionUniform<UniformIntImpl>>();
    factory.register_function<FunctionUniform<UniformDoubleImpl>>();
}
#include "common/compile_check_end.h"
} // namespace doris
