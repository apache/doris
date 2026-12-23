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

#include <array>
#include <cstdint>
#include <limits>
#include <memory>

#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "exprs/raw_fixed_comparison.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format_v2/parquet/reader/native/column_chunk_reader.h"

namespace doris {
namespace {

VExprSPtr create_int32_raw_comparison(int column_id, const std::string& function_name,
                                      TExprOpcode::type opcode, int32_t literal,
                                      bool literal_on_left = false) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({create_type_desc(TYPE_INT), create_type_desc(TYPE_INT)});
    fn.__set_ret_type(create_type_desc(TYPE_BOOLEAN));
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(false);
    auto root = VectorizedFnCall::create_shared(node);
    auto slot = VSlotRef::create_shared(column_id, column_id, -1, int_type, "plain_int");
    auto value = VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(literal));
    if (literal_on_left) {
        root->add_child(value);
        root->add_child(slot);
    } else {
        root->add_child(slot);
        root->add_child(value);
    }
    return root;
}

TEST(BoundRawComparisonTest, ReusesReversedComparisonOverShortSpans) {
    const auto type = std::make_shared<DataTypeInt32>();
    auto expr = create_int32_raw_comparison(2, "lt", TExprOpcode::LT, 7, true);
    const auto bound = format::parquet::native::bind_raw_fixed_comparison(*expr, type, 2);
    ASSERT_TRUE(bound.has_value());

    const std::array<int32_t, 5> values {6, 7, 8, 9, 10};
    const auto* raw = reinterpret_cast<const uint8_t*>(values.data());
    std::array<uint8_t, 5> matches {1, 1, 1, 0, 1};
    auto expected = matches;
    ASSERT_TRUE(expr->can_execute_on_raw_fixed_values(type, 2));
    ASSERT_TRUE(expr->execute_on_raw_fixed_values(raw, values.size(), sizeof(int32_t), type, 2,
                                                  expected.data())
                        .ok());
    expr.reset();
    ASSERT_TRUE(execute_raw_fixed_comparison(*bound, raw, 2, sizeof(int32_t), matches.data()).ok());
    ASSERT_TRUE(execute_raw_fixed_comparison(*bound, raw + 2 * sizeof(int32_t), 3, sizeof(int32_t),
                                             matches.data() + 2)
                        .ok());
    EXPECT_EQ(matches, expected);
    EXPECT_EQ(matches, (std::array<uint8_t, 5> {0, 0, 1, 0, 1}));
    EXPECT_FALSE(
            execute_raw_fixed_comparison(*bound, raw, 1, sizeof(int64_t), matches.data()).ok());
    EXPECT_TRUE(execute_raw_fixed_comparison(*bound, nullptr, 0, sizeof(int32_t), nullptr).ok());
}

TEST(BoundRawComparisonTest, FunctionNameAloneDoesNotEnableRawComparison) {
    const auto type = std::make_shared<DataTypeInt32>();
    const auto expr = create_int32_raw_comparison(2, "ge", TExprOpcode::INVALID_OPCODE, 7);
    EXPECT_FALSE(expr->can_execute_on_raw_fixed_values(type, 2));
    EXPECT_FALSE(format::parquet::native::bind_raw_fixed_comparison(*expr, type, 2));
}

TEST(BoundRawComparisonTest, RuntimeFilterBindingChecksLocalColumnAndNullSemantics) {
    const auto type = std::make_shared<DataTypeInt32>();
    auto expr = create_int32_raw_comparison(2, "ge", TExprOpcode::GE, -3);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    node.__set_is_nullable(false);
    auto rf = RuntimeFilterExpr::create_shared(node, expr, 0.0, false, 1);
    auto null_aware = RuntimeFilterExpr::create_shared(node, expr, 0.0, true, 1);

    EXPECT_FALSE(format::parquet::native::bind_raw_fixed_comparison(*rf, type, 0));
    EXPECT_FALSE(format::parquet::native::bind_raw_fixed_comparison(
            *rf, std::make_shared<DataTypeInt64>(), 2));
    EXPECT_FALSE(format::parquet::native::bind_raw_fixed_comparison(*null_aware, type, 2));

    const auto bound =
            format::parquet::native::bind_raw_fixed_comparison(*rf, make_nullable(type), 2);
    ASSERT_TRUE(bound.has_value());
    const std::array<int32_t, 4> values {-4, -3, -2, std::numeric_limits<int32_t>::max()};
    const auto* raw = reinterpret_cast<const uint8_t*>(values.data());
    std::array<uint8_t, values.size()> matches {1, 1, 0, 1};
    auto expected = matches;
    ASSERT_TRUE(rf->execute_on_raw_fixed_values(raw, values.size(), sizeof(int32_t), type, 2,
                                                expected.data())
                        .ok());
    ASSERT_TRUE(execute_raw_fixed_comparison(*bound, raw, values.size(), sizeof(int32_t),
                                             matches.data())
                        .ok());
    EXPECT_EQ(matches, expected);
    EXPECT_EQ(matches, (std::array<uint8_t, 4> {0, 1, 0, 1}));
}

} // namespace
} // namespace doris
