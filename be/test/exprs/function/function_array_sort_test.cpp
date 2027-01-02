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

#include <gtest/gtest.h>

#include <initializer_list>
#include <limits>
#include <memory>

#include "core/block/block.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_number.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"

namespace doris {

static ColumnPtr make_sort_column(const DataTypePtr& type, std::initializer_list<TestArray> rows) {
    auto column = type->create_column();
    for (const auto& row : rows) {
        EXPECT_TRUE(insert_cell(column, type, row));
    }
    return column;
}

static void check_array_sort(const DataTypePtr& type, std::initializer_list<TestArray> rows,
                             std::initializer_list<TestArray> ascending,
                             std::initializer_list<TestArray> descending) {
    const auto original = make_sort_column(type, rows);
    auto check = [&](const char* name, std::initializer_list<TestArray> sorted) {
        SCOPED_TRACE(name);
        Block block;
        block.insert({make_sort_column(type, rows), type, "input"});
        auto function = SimpleFunctionFactory::instance().get_function(
                name, block.get_columns_with_type_and_name(), type);
        ASSERT_NE(function, nullptr);
        block.insert({nullptr, type, "result"});
        FunctionUtils utils(type, {type}, false);
        ASSERT_TRUE(function->execute(utils.get_fn_ctx(), block, {0}, 1, original->size()).ok());

        const auto expected = make_sort_column(type, sorted);
        const auto& input = *block.get_by_position(0).column;
        const auto& result = *block.get_by_position(1).column;
        ASSERT_EQ(result.size(), original->size());
        for (size_t row = 0; row < original->size(); ++row) {
            EXPECT_EQ(0, result.compare_at(row, row, *expected, -1)) << row;
            EXPECT_EQ(0, input.compare_at(row, row, *original, -1)) << row;
        }
    };

    check("array_sort", ascending);
    check("array_reverse_sort", descending);
}

TEST(FunctionArraySortTest, MixedNullsAcrossSimdBoundary) {
    // The middle row starts at offset 1 and has a non-NULL value after the 64-byte NULL map scan.
    TestArray middle;
    TestArray ascending {Null()};
    for (Int32 i = 1; i <= 64; ++i) {
        if (i == 32) {
            middle.emplace_back(Null());
        }
        middle.emplace_back(65 - i);
        ascending.emplace_back(i);
    }

    const TestArray first {Int32(-1)};
    const TestArray last {Int32(99)};
    const TestArray descending(ascending.rbegin(), ascending.rend());
    auto type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    check_array_sort(type, {first, middle, last}, {first, ascending, last},
                     {first, descending, last});
}

TEST(FunctionArraySortTest, NaNOrdering) {
    constexpr double nan = std::numeric_limits<double>::quiet_NaN();
    constexpr double inf = std::numeric_limits<double>::infinity();
    auto type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat64>());
    check_array_sort(type, {{1.0, nan, Null(), -inf, inf}}, {{Null(), -inf, 1.0, inf, nan}},
                     {{nan, inf, 1.0, -inf, Null()}});
}

} // namespace doris
