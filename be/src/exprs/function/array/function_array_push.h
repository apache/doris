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

#include <fmt/format.h>

#include <cstddef>
#include <memory>
#include <utility>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/types.h"
#include "exprs/function/array/function_array_utils.h"
#include "exprs/function/function.h"

namespace doris {
class FunctionContext;
} // namespace doris

namespace doris {

template <typename PushType>
class FunctionArrayPush : public IFunction {
public:
    static FunctionPtr create() { return std::make_shared<PushType>(); }

    String get_name() const override { return PushType::name; }

    bool is_variadic() const override { return false; }

    size_t get_number_of_arguments() const override { return 2; }

    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        // the type of arguments[0] could be Array(Nullable(xxx)) or Nullable(Array(Nullable(xxx))),
        // and we always return Nullable(Array(Nullable(xxx)))
        return std::make_shared<DataTypeNullable>(remove_nullable(arguments[0]));
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const auto& [src_column, src_const] =
                unpack_if_const(block.get_by_position(arguments[0]).column);
        const auto& [right_column, right_const] =
                unpack_if_const(block.get_by_position(arguments[1]).column);

        ColumnArrayExecutionData src_data;
        if (!extract_column_array_info(*src_column, src_data)) {
            return Status::RuntimeError(
                    fmt::format("execute failed, unsupported types for function {}({})", get_name(),
                                block.get_by_position(arguments[0]).type->get_name()));
        }
        auto& src_nested_data_col = src_data.array_col->get_data();
        auto& src_offset_col = src_data.array_col->get_offsets();
        const UInt8* array_null_map = src_data.array_nullmap_data;

        auto result_col = block.get_by_position(result).type->create_column();
        auto result_nullable_col = assert_cast<ColumnNullable*>(result_col.get());
        auto& result_null_map = result_nullable_col->get_null_map_data();
        auto result_array_col =
                assert_cast<ColumnArray*>(result_nullable_col->get_nested_column_ptr().get());

        auto& result_nested_data_col = result_array_col->get_data();
        auto& result_offset_col = result_array_col->get_offsets();

        result_null_map.resize(input_rows_count);
        result_offset_col.resize(input_rows_count);
        result_nested_data_col.reserve(src_nested_data_col.size() + input_rows_count);

        size_t off = 0;
        for (size_t i = 0; i < input_rows_count; ++i) {
            const size_t src_index = index_check_const(i, src_const);
            if (array_null_map && array_null_map[src_index]) {
                result_null_map[i] = 1;
                result_offset_col[i] = off;
                continue;
            }

            const size_t src_off = src_offset_col[src_index - 1];
            const size_t src_len = src_offset_col[src_index] - src_off;
            if constexpr (PushType::is_front) {
                result_nested_data_col.insert((*right_column)[index_check_const(i, right_const)]);
                result_nested_data_col.insert_range_from(src_nested_data_col, src_off, src_len);
            } else {
                result_nested_data_col.insert_range_from(src_nested_data_col, src_off, src_len);
                result_nested_data_col.insert((*right_column)[index_check_const(i, right_const)]);
            }
            off += src_len + 1;
            result_null_map[i] = 0;
            result_offset_col[i] = off;
        }
        block.replace_by_position(result, std::move(result_col));
        return Status::OK();
    }
};

} // namespace doris
