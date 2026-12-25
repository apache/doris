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
#include <utility>

#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/data_type/data_type_decimal.h"
#include "core/types.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"

namespace doris {
namespace {

// DECIMAL(38,4) * DECIMAL(38,4) loses two fractional digits at result scale 6.
// Each pair holds an unscaled left operand and the expected unscaled result.
void check_decimal_multiply_rescale(Int128 factor,
                                    std::initializer_list<std::pair<Int128, Int128>> cases) {
    const auto type = std::make_shared<DataTypeDecimal128>(38, 4);
    const auto result_type = std::make_shared<DataTypeDecimal128>(38, 6);
    auto left = ColumnDecimal128V3::create(0, 4);
    for (const auto& [value, expected] : cases) {
        left->insert_value(Decimal128V3(value));
    }
    auto right = ColumnDecimal128V3::create(0, 4);
    right->insert_value(Decimal128V3(factor));
    ColumnPtr lhs = std::move(left);
    ColumnPtr rhs = ColumnConst::create(std::move(right), cases.size());

    for (bool check_overflow : {false, true}) {
        for (bool constant : {false, true}) {
            SCOPED_TRACE(testing::Message()
                         << "check_overflow=" << check_overflow << ", constant=" << constant);
            Block block {{lhs, type, "lhs"},
                         {constant ? rhs : rhs->convert_to_full_column_if_const(), type, "rhs"}};
            auto function = SimpleFunctionFactory::instance().get_function(
                    "multiply", block.get_columns_with_type_and_name(), result_type);
            ASSERT_NE(function, nullptr);
            auto context = FunctionContext::create_context(nullptr, result_type, {type, type});
            context->set_check_overflow_for_decimal(check_overflow);
            block.insert({nullptr, result_type, "result"});
            ASSERT_TRUE(function->execute(context.get(), block, {0, 1}, 2, cases.size()).ok());
            const auto& result =
                    assert_cast<const ColumnDecimal128V3&>(*block.get_by_position(2).column);
            ASSERT_EQ(result.size(), cases.size());
            size_t i = 0;
            for (const auto& [value, expected] : cases) {
                EXPECT_EQ(result.get_element(i).value, expected) << "row " << i;
                ++i;
            }
        }
    }
}

} // namespace

TEST(FunctionMultiplyTest, DecimalRescale) {
    check_decimal_multiply_rescale(1, {{0, 0},
                                       {1, 0},
                                       {-1, 0},
                                       {49, 0},
                                       {-49, 0},
                                       {50, 1},
                                       {-50, -1},
                                       {51, 1},
                                       {-51, -1},
                                       {100, 1},
                                       {-100, -1},
                                       {149, 1},
                                       {-149, -1},
                                       {150, 2},
                                       {-150, -2}});
}

TEST(FunctionMultiplyTest, DecimalRescaleNearInt128Limits) {
    // Both products fit in Int128, but adding or subtracting 50 before division would overflow.
    constexpr Int128 max = std::numeric_limits<Int128>::max();
    constexpr Int128 min = std::numeric_limits<Int128>::min();
    check_decimal_multiply_rescale(2, {{max / 2, max / 100}, {min / 2, min / 100}});
}

} // namespace doris
