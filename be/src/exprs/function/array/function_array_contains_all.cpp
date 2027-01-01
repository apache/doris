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

#include <type_traits>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/call_on_type_index.h"
#include "core/column/column_decimal.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "core/pod_array.h"
#include "exprs/function/array/function_array_utils.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"

namespace doris {

class FunctionArrayContainsAll : public IFunction {
public:
    static constexpr auto name = "array_contains_all";
    static FunctionPtr create() { return std::make_shared<FunctionArrayContainsAll>(); }

    String get_name() const override { return name; }

    bool is_variadic() const override { return false; }

    size_t get_number_of_arguments() const override { return 2; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        auto left_data_type = remove_nullable(arguments[0]);
        auto right_data_type = remove_nullable(arguments[1]);
        DCHECK(left_data_type->get_primitive_type() == TYPE_ARRAY) << arguments[0]->get_name();
        DCHECK(right_data_type->get_primitive_type() == TYPE_ARRAY) << arguments[1]->get_name();
        auto left_nested_type = remove_nullable(
                assert_cast<const DataTypeArray&>(*left_data_type).get_nested_type());
        auto right_nested_type = remove_nullable(
                assert_cast<const DataTypeArray&>(*right_data_type).get_nested_type());
        DCHECK(left_nested_type->equals_ignore_precision(*right_nested_type))
                << "data type " << arguments[0]->get_name() << " not equal with "
                << arguments[1]->get_name();
        return std::make_shared<DataTypeUInt8>();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const auto& [left_column, left_is_const] =
                unpack_if_const(block.get_by_position(arguments[0]).column);
        const auto& [right_column, right_is_const] =
                unpack_if_const(block.get_by_position(arguments[1]).column);
        ColumnArrayExecutionData left_exec_data;
        ColumnArrayExecutionData right_exec_data;

        // extract array column
        if (!extract_column_array_info(*left_column, left_exec_data) ||
            !extract_column_array_info(*right_column, right_exec_data)) {
            return Status::InvalidArgument(
                    "execute failed, unsupported types for function {}({}, {})", get_name(),
                    block.get_by_position(arguments[0]).type->get_name(),
                    block.get_by_position(arguments[1]).type->get_name());
        }
        // prepare return column
        auto dst_nested_col = ColumnUInt8::create(input_rows_count, 0);
        // execute check of contains all
        auto array_type = remove_nullable(block.get_by_position(arguments[0]).type);
        auto left_element_type = remove_nullable(
                assert_cast<const DataTypeArray*>(array_type.get())->get_nested_type());

        auto call = [&](const auto& type) -> bool {
            using DataType = std::decay_t<decltype(type)>;
            _execute_internal<typename DataType::ColumnType>(
                    left_exec_data, right_exec_data, dst_nested_col->get_data().data(),
                    input_rows_count, left_is_const, right_is_const);
            return true;
        };

        if (!dispatch_switch_all(left_element_type->get_primitive_type(), call)) {
            return Status::InternalError(
                    "execute failed, unsupported types for function {}({}, {})", get_name(),
                    block.get_by_position(arguments[0]).type->get_name(),
                    block.get_by_position(arguments[1]).type->get_name());
        }

        block.replace_by_position(result, std::move(dst_nested_col));

        return Status::OK();
    }

private:
    template <typename Equal>
    static void extend_prefix_lengths(PODArray<size_t>& prefix, size_t size, Equal equal) {
        if (prefix.empty()) {
            prefix.push_back(0);
        }
        size_t i = prefix.size();
        size_t matched = prefix[i - 1];
        prefix.resize(size);
        while (i < size) {
            if (equal(i, matched)) {
                prefix[i++] = ++matched;
            } else if (matched > 0) {
                matched = prefix[matched - 1];
            } else {
                prefix[i++] = 0;
            }
        }
    }

    template <typename T>
    static void _execute_internal(const ColumnArrayExecutionData& left_data,
                                  const ColumnArrayExecutionData& right_data, UInt8* dst_data,
                                  size_t input_rows_count, bool left_is_const,
                                  bool right_is_const) {
        const auto& left_column = assert_cast<const T&>(*left_data.nested_col);
        const auto& right_column = assert_cast<const T&>(*right_data.nested_col);
        auto equal = [&](const T& column, const UInt8* null_map, size_t pos, size_t right_pos) {
            const bool left_null = null_map[pos];
            const bool right_null = right_data.nested_nullmap_data[right_pos];
            if (left_null || right_null) {
                return left_null == right_null;
            }
            return column.compare_at(pos, right_pos, right_column, -1) == 0;
        };

        PODArray<size_t> prefix;
        for (size_t row = 0; row < input_rows_count; ++row) {
            const size_t left_index = index_check_const(row, left_is_const);
            const size_t right_index = index_check_const(row, right_is_const);
            const size_t left_start = (*left_data.offsets_ptr)[left_index - 1];
            const size_t left_end = (*left_data.offsets_ptr)[left_index];
            const size_t right_start = (*right_data.offsets_ptr)[right_index - 1];
            const size_t right_size = (*right_data.offsets_ptr)[right_index] - right_start;
            if (right_size == 0) {
                dst_data[row] = 1;
                continue;
            }
            if (!right_is_const) {
                prefix.clear();
            }
            size_t matched = 0;
            size_t pos = left_start;
            while (left_end - pos >= right_size - matched) {
                if (equal(left_column, left_data.nested_nullmap_data, pos, right_start + matched)) {
                    ++pos;
                    if (++matched == right_size) {
                        break;
                    }
                } else if (matched == 0) {
                    ++pos;
                } else if (matched == 1) {
                    matched = 0;
                } else {
                    // The last possible start failed. Any shorter prefix needs more input.
                    if (left_end - pos == right_size - matched) {
                        break;
                    }

                    // KMP fallback: after matching [a,b,a,b], keep [a,b] and retry the
                    // same input element. First-position hits never need a prefix table.
                    if (prefix.size() < matched) {
                        extend_prefix_lengths(prefix, matched, [&](size_t i, size_t j) {
                            return equal(right_column, right_data.nested_nullmap_data,
                                         right_start + i, right_start + j);
                        });
                    }
                    matched = prefix[matched - 1];
                }
            }
            dst_data[row] = matched == right_size;
        }
    }
};

void register_function_array_contains_all(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionArrayContainsAll>();
    factory.register_alias("array_contains_all", "hasSubstr");
}
} // namespace doris
