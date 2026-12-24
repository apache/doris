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

#include <concepts>
#include <functional>
#include <optional>
#include <type_traits>
#include <utility>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column_builder.h"
#include "core/column/column_dispatcher.h"
#include "util/simd/bits.h"

namespace doris {

template <typename View>
concept ColumnExecutionView = requires(View& view, size_t row) {
    { view.size() } -> std::convertible_to<size_t>;
    { view.is_null_at(row) } -> std::convertible_to<bool>;
    { view.only_null() } -> std::convertible_to<bool>;
    view.value_at(row);
};

template <typename Execute, typename... Inputs>
using ColumnKernelResult = std::remove_cvref_t<
        std::invoke_result_t<Execute&, decltype(std::declval<Inputs&>().value_at(size_t {}))...>>;

template <PrimitiveType ResultPType, typename Execute, typename... Views>
concept ColumnExecutionKernel =
        (ColumnExecutionView<Views> && ...) &&
        (std::convertible_to<ColumnKernelResult<Execute, Views...>,
                             typename column_execution::ColumnBuilder<ResultPType>::ElementType> ||
         std::same_as<ColumnKernelResult<Execute, Views...>,
                      std::optional<
                              typename column_execution::ColumnBuilder<ResultPType>::ElementType>>);

// Opt-in executor for NULL-propagating functions using raw or prepared views.
// Preparation and row kernels may throw through the usual Doris path.
class ColumnExecutor {
public:
    template <PrimitiveType ResultPType, ColumnExecutionView Input, typename Execute>
        requires ColumnExecutionKernel<ResultPType, Execute, Input>
    static Status execute_unary(Block& block, uint32_t result, size_t rows, Input& input,
                                Execute execute) {
        return execute_rows<ResultPType>(block, result, rows, execute, input);
    }

    template <PrimitiveType ResultPType, ColumnExecutionView Left, ColumnExecutionView Right,
              typename Execute>
        requires ColumnExecutionKernel<ResultPType, Execute, Left, Right>
    static Status execute_binary(Block& block, uint32_t result, size_t rows, Left& left,
                                 Right& right, Execute execute) {
        return execute_rows<ResultPType>(block, result, rows, execute, left, right);
    }

    template <PrimitiveType ResultPType, ColumnExecutionView First, ColumnExecutionView Second,
              ColumnExecutionView Third, typename Execute>
        requires ColumnExecutionKernel<ResultPType, Execute, First, Second, Third>
    static Status execute_ternary(Block& block, uint32_t result, size_t rows, First& first,
                                  Second& second, Third& third, Execute execute) {
        return execute_rows<ResultPType>(block, result, rows, execute, first, second, third);
    }

private:
    template <PrimitiveType PType>
    static void write_null(column_execution::ColumnBuilder<PType>& output, size_t row) {
        if constexpr (is_string_type(PType)) {
            output.append_null();
        } else {
            output.set_null(row);
        }
    }

    template <PrimitiveType PType>
    static void write_value(column_execution::ColumnBuilder<PType>& output, size_t row,
                            typename column_execution::ColumnBuilder<PType>::ElementType value) {
        if constexpr (is_string_type(PType)) {
            output.append_value(value);
        } else {
            output.set_value(row, value);
        }
    }

    template <PrimitiveType PType, typename Value>
    static void write_result(column_execution::ColumnBuilder<PType>& output, size_t row,
                             const Value& value) {
        using Element = typename column_execution::ColumnBuilder<PType>::ElementType;
        if constexpr (std::same_as<Value, std::optional<Element>>) {
            if (value.has_value()) {
                write_value(output, row, *value);
            } else {
                write_null(output, row);
            }
        } else {
            write_value(output, row, value);
        }
    }

    template <bool Specialized, typename... Inputs>
    static bool row_is_null(size_t row, Inputs&... inputs) {
        if constexpr (Specialized) {
            if constexpr ((!Inputs::is_nullable && ...)) {
                return false;
            }
            // Both masks are safe to inspect. Only prepare values after this check.
            return (static_cast<unsigned>(inputs.is_null_at(row)) | ...) != 0;
        } else {
            return (inputs.is_null_at(row) || ...);
        }
    }

    template <bool Specialized, PrimitiveType PType, typename Execute, typename... Inputs>
    static void execute_loop(column_execution::ColumnBuilder<PType>& output, size_t rows,
                             Execute& execute, Inputs... inputs) {
        for (size_t row = 0; row < rows; ++row) {
            // Do not parse even the first constant until a complete row needs it.
            // For example, (NULL, invalid_const) must skip the parser.
            if (row_is_null<Specialized>(row, inputs...)) {
                write_null(output, row);
                continue;
            }

            // A returned StringRef may borrow a temporary prepared argument.
            // Copy it into the result before the full expression ends.
            write_result(output, row, std::invoke(execute, inputs.value_at(row)...));
        }
    }

    // Check only the requested prefix. A constant has one physical null flag.
    template <typename Input>
    static bool has_null(Input& input, size_t rows) {
        if constexpr (!ColumnDispatcher::supports<Input>) {
            for (size_t row = 0; row < rows; ++row) {
                if (input.is_null_at(row)) {
                    return true;
                }
            }
            return false;
        } else if constexpr (requires { input.raw_view(); }) {
            return has_null(input.raw_view(), rows);
        } else {
            return input.null_map != nullptr &&
                   simd::contain_one(input.null_map->data(), input.is_const ? 1 : rows);
        }
    }

    // execute_rows has already handled empty and all-NULL inputs. Exclude
    // ConstNull at compile time to keep three unary and nine binary loops.
    template <typename Input, typename Callback>
    static void dispatch_unary(Input& input, Callback&& callback) {
        ColumnDispatcher::visit<false>(input, std::forward<Callback>(callback));
    }

    template <typename Left, typename Right, typename Callback>
    static void dispatch_binary(Left& left, Right& right, Callback& callback) {
        dispatch_unary(left, [&](auto& lhs) {
            dispatch_unary(right, [&](auto& rhs) { callback(lhs, rhs); });
        });
    }

    template <PrimitiveType PType, typename Execute, typename... Inputs>
    static Status execute_rows(Block& block, uint32_t result, size_t rows, Execute& execute,
                               Inputs&... inputs) {
        DCHECK(((inputs.size() >= rows) && ...));
        const auto& type = block.get_by_position(result).type;
        // The FE can declare VARCHAR for a TYPE_STRING kernel. All three string types use ColumnString.
        const auto result_type = type->get_primitive_type();
        DORIS_CHECK(result_type == PType || (is_string_type(result_type) && is_string_type(PType)));
        using Element = typename column_execution::ColumnBuilder<PType>::ElementType;
        if constexpr (std::same_as<ColumnKernelResult<Execute, Inputs...>,
                                   std::optional<Element>>) {
            DORIS_CHECK(type->is_nullable()) << "Optional kernel requires a nullable result";
        }
        if (rows == 0) {
            block.replace_by_position(result, type->create_column());
            return Status::OK();
        }

        if (!type->is_nullable()) {
            DORIS_CHECK(!(has_null(inputs, rows) || ...))
                    << "NULL input requires a nullable result";
        } else if ((inputs.only_null() || ...)) {
            block.replace_by_position(result, type->create_column_const_with_default_value(rows));
            return Status::OK();
        }

        constexpr bool specialize =
                sizeof...(Inputs) <= 2 && (ColumnDispatcher::supports<Inputs> && ...);
        ColumnPtr column;
        auto run = [&]<typename... Views>(Views&... views) {
            auto output = column_execution::ColumnBuilder<PType>::create(type, rows);
            if constexpr (specialize) {
                // Copy only the dispatched views so their buffer addresses stay
                // loop-invariant even when the result null map is written.
                execute_loop<true>(output, rows, execute, views...);
            } else {
                // Runtime and custom views can own mutable or non-copyable state.
                execute_loop<false, PType, Execute, Views&...>(output, rows, execute, views...);
            }
            column = output.finalize();
        };

        if constexpr (specialize && sizeof...(Inputs) == 1) {
            dispatch_unary(inputs..., run);
        } else if constexpr (specialize && sizeof...(Inputs) == 2) {
            dispatch_binary(inputs..., run);
        } else {
            run(inputs...);
        }
        block.replace_by_position(result, std::move(column));
        return Status::OK();
    }
};

} // namespace doris
