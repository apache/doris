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

#include <stdint.h>

#include <cmath>
#include <iomanip>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/types.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "gtest/gtest_pred_impl.h"
#include "testutil/any_type.h"
#include "testutil/column_helper.h"

namespace doris {

TEST(function_arithmetic_test, add_mixed_nullable_arguments_test) {
    InputTypeSet input_types = {Nullable {PrimitiveType::TYPE_INT},
                                Notnull {PrimitiveType::TYPE_INT}};
    DataSet data_set = {{{int32_t {1}, int32_t {2}}, int32_t {3}}, {{Null(), int32_t {4}}, Null()}};

    static_cast<void>(check_function<DataTypeInt32, true>("add", input_types, data_set));
}

TEST(function_arithmetic_test, function_arithmetic_mod_test) {
    std::string func_name = "mod";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

        DataSet data_set = {{{10, 1}, 0}, {{10, -2}, 0}, {{1234, 33}, 13}, {{1234, 0}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }
}

TEST(function_arithmetic_test, pmod_signed_remainder_test) {
    const auto min = std::numeric_limits<int64_t>::min();
    const auto max = std::numeric_limits<int64_t>::max();
    InputTypeSet types = {TYPE_BIGINT, TYPE_BIGINT};
    DataSet cases = {{{int64_t {1}, max}, int64_t {1}},
                     {{int64_t {-1}, min}, int64_t {-1}},
                     {{int64_t {-7}, int64_t {3}}, int64_t {2}},
                     {{int64_t {7}, int64_t {-3}}, int64_t {-2}},
                     {{int64_t {-7}, int64_t {-3}}, int64_t {-1}},
                     {{int64_t {6}, int64_t {-3}}, int64_t {0}},
                     {{min, int64_t {3}}, int64_t {1}},
                     {{int64_t {1}, min}, min + 1},
                     {{int64_t {-1}, max}, max - 1}};
    static_cast<void>(check_function<DataTypeInt64, true>("pmod", types, cases));

    InputTypeSet constant = {TYPE_BIGINT, Consted {TYPE_BIGINT}};
    DataSet constant_cases = {{{int64_t {1}, max}, int64_t {1}}};
    static_cast<void>(check_function<DataTypeInt64, true>("pmod", constant, constant_cases));
}

TEST(function_arithmetic_test, function_arithmetic_divide_test) {
    std::string func_name = "divide";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE};
        DataSet data_set = {{{1234.1, 34.6}, 35.667630057803464}, {{1234.34, 0.0}, Null()}};
        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
    }
}

TEST(function_arithmetic_test, function_arithmetic_int_divide_min_signed_by_minus_one_test) {
    std::string func_name = "int_divide";
    const auto min_int8 = std::numeric_limits<int8_t>::min();
    const auto min_int16 = std::numeric_limits<int16_t>::min();
    const auto min_int32 = std::numeric_limits<int32_t>::min();
    const auto min_int64 = std::numeric_limits<int64_t>::min();
    const auto min_int128 = std::numeric_limits<Int128>::min();

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_TINYINT};
        DataSet data_set = {{{int8_t {1}, int8_t {-1}}, int8_t {-1}},
                            {{min_int8, int8_t {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_SMALLINT};
        DataSet data_set = {{{int16_t {1}, int16_t {-1}}, int16_t {-1}},
                            {{min_int16, int16_t {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};
        DataSet data_set = {{{int32_t {1}, int32_t {-1}}, int32_t {-1}},
                            {{min_int32, int32_t {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {Consted {PrimitiveType::TYPE_BIGINT},
                                    Consted {PrimitiveType::TYPE_BIGINT}};
        DataSet data_set = {{{min_int64, int64_t {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT,
                                    Consted {PrimitiveType::TYPE_BIGINT}};
        DataSet data_set = {{{min_int64, int64_t {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {Consted {PrimitiveType::TYPE_BIGINT},
                                    PrimitiveType::TYPE_BIGINT};
        DataSet data_set = {{{min_int64, int64_t {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT};
        DataSet data_set = {{{int64_t {1}, int64_t {-1}}, int64_t {-1}},
                            {{min_int64, int64_t {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {Consted {PrimitiveType::TYPE_LARGEINT},
                                    Consted {PrimitiveType::TYPE_LARGEINT}};
        DataSet data_set = {{{min_int128, Int128 {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_LARGEINT,
                                    Consted {PrimitiveType::TYPE_LARGEINT}};
        DataSet data_set = {{{min_int128, Int128 {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {Consted {PrimitiveType::TYPE_LARGEINT},
                                    PrimitiveType::TYPE_LARGEINT};
        DataSet data_set = {{{min_int128, Int128 {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT};
        DataSet data_set = {{{Int128 {1}, Int128 {-1}}, Int128 {-1}},
                            {{min_int128, Int128 {-1}}, Null()}};
        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
    }
}

TEST(function_arithmetic_test, bitnot_test) {
    std::string func_name = "bitnot";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT};

        DataSet data_set = {{{(int32_t)30}, ~(int32_t)30},
                            {{(int32_t)0}, ~(int32_t)0},
                            {{(int32_t)-10}, ~(int32_t)-10},
                            {{(int32_t)-10.44}, ~(int32_t)-10},
                            {{(int32_t)-999.888}, ~(int32_t)-999}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }
}

TEST(function_arithmetic_test, bitand_test) {
    std::string func_name = "bitand";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

        DataSet data_set = {{{(int32_t)30, (int32_t)12}, 30 & 12},
                            {{(int32_t)0, (int32_t)12}, 0 & 12},
                            {{(int32_t)-10, (int32_t)111}, -10 & 111},
                            {{(int32_t)-999, (int32_t)888}, -999 & 888}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }
}

TEST(function_arithmetic_test, bitor_test) {
    std::string func_name = "bitor";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

        DataSet data_set = {{{(int32_t)30, (int32_t)12}, 30 | 12},
                            {{(int32_t)0, (int32_t)12}, 0 | 12},
                            {{(int32_t)-10, (int32_t)111}, -10 | 111},
                            {{(int32_t)-999, (int32_t)888}, -999 | 888}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }
}

TEST(function_arithmetic_test, bitxor_test) {
    std::string func_name = "bitxor";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

        DataSet data_set = {{{(int32_t)30, (int32_t)12}, 30 ^ 12},
                            {{(int32_t)0, (int32_t)12}, 0 ^ 12},
                            {{(int32_t)-10, (int32_t)111}, -10 ^ 111},
                            {{(int32_t)-999, (int32_t)888}, -999 ^ 888}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }
}

TEST(function_arithmetic_test, mod_and_pmod_null_payload_and_zero_divisor_test) {
    auto int64_type = std::make_shared<DataTypeInt64>();
    auto nullable_int64_type = make_nullable(int64_type);
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nullable_double_type = make_nullable(double_type);
    const auto min_int64 = std::numeric_limits<int64_t>::min();

    auto run_binary = [](const std::string& func_name, ColumnPtr left_col, DataTypePtr left_type,
                         ColumnPtr right_col, DataTypePtr right_type, DataTypePtr return_type,
                         Block& out_block) {
        out_block.clear();
        out_block.insert({std::move(left_col), left_type, "a"});
        out_block.insert({std::move(right_col), right_type, "b"});
        FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
                func_name, out_block.get_columns_with_type_and_name(), return_type);
        EXPECT_NE(func, nullptr);
        out_block.insert({nullptr, return_type, "result"});
        FunctionUtils fn_utils(return_type, {left_type, right_type}, false);
        return func->execute(fn_utils.get_fn_ctx(), out_block, {0, 1}, 2, out_block.rows());
    };

    // Exercise FLOAT through the factory. The raw fmod kernels never see a nullable column.
    {
        auto type = std::make_shared<DataTypeFloat32>();
        auto nullable = make_nullable(type);
        auto values = ColumnHelper::create_column<DataTypeFloat32>(
                {5.5f, std::numeric_limits<float>::quiet_NaN()});
        ColumnPtr left =
                ColumnNullable::create(values, ColumnHelper::create_column<DataTypeUInt8>({0, 1}));
        ColumnPtr right =
                ColumnConst::create(ColumnHelper::create_column<DataTypeFloat32>({2.0f}), 2);
        Block block;
        ASSERT_TRUE(run_binary("fmod", left, nullable, right, type, nullable, block).ok());
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& data = assert_cast<const ColumnFloat32&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_FLOAT_EQ(data[0], 1.5f);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_FLOAT_EQ(data[1], 0.0f);
        EXPECT_TRUE(std::isnan(assert_cast<const ColumnFloat32&>(*values).get_data()[1]));

        ColumnPtr zero = ColumnConst::create(ColumnFloat32::create(1, 0.0f), 2);
        ASSERT_TRUE(run_binary("mod", left, nullable, zero, type, nullable, block).ok());
        const auto& zeros = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        EXPECT_TRUE(zeros.only_null());
        const auto& out = assert_cast<const ColumnFloat32&>(zeros.get_nested_column()).get_data();
        EXPECT_FLOAT_EQ(out[0], 0.0f);
        EXPECT_FLOAT_EQ(out[1], 0.0f);
        EXPECT_TRUE(std::isnan(assert_cast<const ColumnFloat32&>(*values).get_data()[1]));
    }

    for (const std::string func_name : {"mod", "pmod"}) {
        // Masked INT64_MIN under NULL with constant divisor -1 must not fail FPE check, and
        // shared input storage must remain untouched.
        {
            auto left_nested = ColumnHelper::create_column<DataTypeInt64>({10, min_int64, -7});
            ColumnPtr left_col = ColumnNullable::create(
                    left_nested, ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0}));
            ColumnPtr right_col =
                    ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({-1}), 3);

            Block block;
            Status st = run_binary(func_name, left_col, nullable_int64_type, right_col, int64_type,
                                   nullable_int64_type, block);
            ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();

            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& res_data =
                    assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
            EXPECT_FALSE(res.is_null_at(0));
            EXPECT_EQ(res_data[0], 0);
            EXPECT_TRUE(res.is_null_at(1));
            EXPECT_FALSE(res.is_null_at(2));
            EXPECT_EQ(res_data[2], 0);
            EXPECT_EQ(assert_cast<const ColumnInt64&>(*left_nested).get_data()[1], min_int64);
        }

        // A non-NULL nullable constant has only one mask byte. The result must share
        // the full left mask even when the divisor's type is nullable.
        {
            auto left = ColumnHelper::create_nullable_column<DataTypeInt64>({-7, 16, 7}, {0, 1, 0});
            ColumnPtr right = ColumnConst::create(
                    ColumnHelper::create_nullable_column<DataTypeInt64>({3}, {0}), 3);
            Block block;
            ASSERT_TRUE(run_binary(func_name, left, nullable_int64_type, right, nullable_int64_type,
                                   nullable_int64_type, block)
                                .ok());
            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            EXPECT_EQ(res.get_null_map_column_ptr().get(),
                      block.get_by_position(0).get_nullable_null_map_column().get());
            EXPECT_EQ(res.get_nested_column().get_int(0), func_name == "mod" ? -1 : 2);
            EXPECT_TRUE(res.is_null_at(1));
            EXPECT_EQ(res.get_nested_column().get_int(1), 0);
            EXPECT_EQ(res.get_nested_column().get_int(2), 1);
        }

        // A constant dividend must not see the -1 hidden by the divisor's mask.
        {
            ColumnPtr left =
                    ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({min_int64}), 3);
            auto right = ColumnHelper::create_nullable_column<DataTypeInt64>({-1, 0, 3}, {1, 0, 0});
            Block block;
            ASSERT_TRUE(run_binary(func_name, left, int64_type, right, nullable_int64_type,
                                   nullable_int64_type, block)
                                .ok());
            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            EXPECT_TRUE(res.is_null_at(0));
            EXPECT_TRUE(res.is_null_at(1));
            EXPECT_FALSE(res.is_null_at(2));
            EXPECT_EQ(res.get_nested_column().get_int(0), 0);
            EXPECT_EQ(res.get_nested_column().get_int(1), 0);
            EXPECT_EQ(res.get_nested_column().get_int(2), func_name == "mod" ? -2 : 1);
            EXPECT_FALSE(right->is_null_at(1));
        }

        // A zero in the divisor vector adds a NULL without modifying the input mask.
        {
            auto left = ColumnHelper::create_nullable_column<DataTypeInt64>({min_int64, 7, 7},
                                                                            {1, 0, 0});
            auto right = ColumnHelper::create_column<DataTypeInt64>({-1, 0, -3});
            Block block;
            ASSERT_TRUE(run_binary(func_name, left, nullable_int64_type, right, int64_type,
                                   nullable_int64_type, block)
                                .ok());
            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            EXPECT_TRUE(res.is_null_at(0));
            EXPECT_TRUE(res.is_null_at(1));
            EXPECT_FALSE(res.is_null_at(2));
            EXPECT_EQ(res.get_nested_column().get_int(2), func_name == "mod" ? 1 : -2);
            EXPECT_FALSE(left->is_null_at(1));
        }

        {
            auto left = ColumnHelper::create_nullable_column<DataTypeInt64>({1, 2}, {0, 1});
            ColumnPtr null_divisor = ColumnConst::create(
                    ColumnHelper::create_nullable_column<DataTypeInt64>({0}, {1}), 2);
            Block block;
            ASSERT_TRUE(run_binary(func_name, left, nullable_int64_type, null_divisor,
                                   nullable_int64_type, nullable_int64_type, block)
                                .ok());
            EXPECT_TRUE(block.get_by_position(2).column->only_null());

            auto empty = ColumnHelper::create_nullable_column<DataTypeInt64>({}, {});
            ASSERT_TRUE(run_binary(func_name, empty, nullable_int64_type, empty,
                                   nullable_int64_type, nullable_int64_type, block)
                                .ok());
            EXPECT_EQ(block.get_by_position(2).column->size(), 0);
        }

        // Vector divisor: right-NULL hiding -1 paired with non-NULL INT64_MIN must not trigger FPE.
        {
            auto left_col = ColumnHelper::create_nullable_column<DataTypeInt64>(
                    {10, min_int64, min_int64}, {0, 1, 0});
            auto right_col =
                    ColumnHelper::create_nullable_column<DataTypeInt64>({3, -1, -1}, {0, 0, 1});

            Block block;
            Status st = run_binary(func_name, left_col, nullable_int64_type, right_col,
                                   nullable_int64_type, nullable_int64_type, block);
            ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();

            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& res_data =
                    assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
            EXPECT_FALSE(res.is_null_at(0));
            EXPECT_EQ(res_data[0], 1);
            EXPECT_TRUE(res.is_null_at(1));
            EXPECT_TRUE(res.is_null_at(2));
        }

        // Constant divisor 0 must produce all-NULL with zero-initialized nested output slots.
        {
            auto left_col = ColumnHelper::create_column<DataTypeInt64>({10, 20, -7});
            ColumnPtr right_col =
                    ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({0}), 3);

            Block block;
            Status st = run_binary(func_name, left_col, int64_type, right_col, int64_type,
                                   nullable_int64_type, block);
            ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();

            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& res_data =
                    assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
            for (size_t i = 0; i < 3; ++i) {
                EXPECT_TRUE(res.is_null_at(i));
                EXPECT_EQ(res_data[i], 0);
            }
        }

        // Non-NULL INT64_MIN % -1 must preserve existing error behavior.
        {
            auto left_col = ColumnHelper::create_nullable_column<DataTypeInt64>({min_int64}, {0});
            ColumnPtr right_col =
                    ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({-1}), 1);

            Block block;
            Status st = run_binary(func_name, left_col, nullable_int64_type, right_col, int64_type,
                                   nullable_int64_type, block);
            EXPECT_FALSE(st.ok()) << func_name;
        }

        // The same batch can contain both a masked and an actual overflow.
        {
            auto left = ColumnHelper::create_nullable_column<DataTypeInt64>({min_int64, min_int64},
                                                                            {1, 0});
            auto right = ColumnHelper::create_column<DataTypeInt64>({-1, -1});
            Block block;
            auto st = run_binary(func_name, left, nullable_int64_type, right, int64_type,
                                 nullable_int64_type, block);
            EXPECT_TRUE(st.is<ErrorCode::INVALID_ARGUMENT>()) << st;

            ColumnPtr zero = ColumnConst::create(ColumnInt64::create(1, 0), 2);
            ASSERT_TRUE(run_binary(func_name, left, nullable_int64_type, zero, int64_type,
                                   nullable_int64_type, block)
                                .ok());
            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            for (size_t i = 0; i < 2; ++i) {
                EXPECT_TRUE(res.is_null_at(i));
                EXPECT_EQ(res.get_nested_column().get_int(i), 0);
            }
        }

        // A nonzero constant can reuse the dividend's map even with a hidden NaN.
        {
            auto left = ColumnHelper::create_nullable_column<DataTypeFloat64>(
                    {5.5, std::numeric_limits<double>::quiet_NaN(), -4.0}, {0, 1, 0});
            ColumnPtr right = ColumnConst::create(
                    ColumnHelper::create_nullable_column<DataTypeFloat64>({-2.0}, {0}), 3);
            Block block;
            ASSERT_TRUE(run_binary(func_name, left, nullable_double_type, right,
                                   nullable_double_type, nullable_double_type, block)
                                .ok());
            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            EXPECT_EQ(res.get_null_map_column_ptr().get(),
                      block.get_by_position(0).get_nullable_null_map_column().get());
            const auto& data =
                    assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
            EXPECT_DOUBLE_EQ(data[0], func_name == "mod" ? 1.5 : -0.5);
            EXPECT_TRUE(res.is_null_at(1));
            EXPECT_DOUBLE_EQ(data[1], 0.0);
            EXPECT_DOUBLE_EQ(data[2], 0.0);
            EXPECT_TRUE(std::signbit(data[2]));
        }

        // A masked divisor and a visible negative zero both yield NULL. The large
        // quotient distinguishes fmod from subtracting a rounded quotient product.
        {
            ColumnPtr left =
                    ColumnConst::create(ColumnHelper::create_column<DataTypeFloat64>({1e20}), 3);
            auto right = ColumnHelper::create_nullable_column<DataTypeFloat64>(
                    {3.0, std::numeric_limits<double>::quiet_NaN(), -0.0}, {0, 1, 0});
            Block block;
            ASSERT_TRUE(run_binary(func_name, left, double_type, right, nullable_double_type,
                                   nullable_double_type, block)
                                .ok());
            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& data =
                    assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
            EXPECT_FALSE(res.is_null_at(0));
            EXPECT_DOUBLE_EQ(data[0], 1.0);
            EXPECT_TRUE(res.is_null_at(1));
            EXPECT_TRUE(res.is_null_at(2));
            EXPECT_DOUBLE_EQ(data[1], 0.0);
            EXPECT_DOUBLE_EQ(data[2], 0.0);
            EXPECT_FALSE(right->is_null_at(2));
        }

        // Floating-point nullable batch with masked NaN/0 payloads and constant 0.0 divisor.
        {
            auto left_col = ColumnHelper::create_nullable_column<DataTypeFloat64>(
                    {5.5, std::numeric_limits<double>::quiet_NaN(), -3.5, 7.5, 1.0},
                    {0, 1, 0, 0, 0});
            auto right_col = ColumnHelper::create_nullable_column<DataTypeFloat64>(
                    {2.0, 2.0, 0.0, -0.0, std::numeric_limits<double>::quiet_NaN()},
                    {0, 0, 1, 0, 1});

            Block block;
            Status st = run_binary(func_name, left_col, nullable_double_type, right_col,
                                   nullable_double_type, nullable_double_type, block);
            ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();

            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& res_data =
                    assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
            EXPECT_FALSE(res.is_null_at(0));
            EXPECT_DOUBLE_EQ(res_data[0], 1.5);
            EXPECT_TRUE(res.is_null_at(1));
            // A hidden NaN must not propagate to the result payload.
            EXPECT_DOUBLE_EQ(res_data[1], 0.0);
            EXPECT_TRUE(res.is_null_at(2));
            EXPECT_DOUBLE_EQ(res_data[2], 0.0);
            EXPECT_TRUE(res.is_null_at(3));
            EXPECT_DOUBLE_EQ(res_data[3], 0.0);
            EXPECT_FALSE(left_col->is_null_at(3));
            EXPECT_FALSE(right_col->is_null_at(3));
            EXPECT_TRUE(res.is_null_at(4));
            EXPECT_DOUBLE_EQ(res_data[4], 0.0);
        }

        {
            auto left_col = ColumnHelper::create_column<DataTypeFloat64>({5.5, -3.5});
            ColumnPtr right_col =
                    ColumnConst::create(ColumnHelper::create_column<DataTypeFloat64>({0.0}), 2);

            Block block;
            Status st = run_binary(func_name, left_col, double_type, right_col, double_type,
                                   nullable_double_type, block);
            ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();

            const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
            const auto& res_data =
                    assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
            for (size_t i = 0; i < 2; ++i) {
                EXPECT_TRUE(res.is_null_at(i));
                EXPECT_DOUBLE_EQ(res_data[i], 0.0);
            }
        }
    }
}

static Status run_int_div(ColumnPtr left_col, DataTypePtr left_type, ColumnPtr right_col,
                          DataTypePtr right_type, Block& out_block) {
    const auto nullable_int64_type = make_nullable(std::make_shared<DataTypeInt64>());
    out_block.clear();
    out_block.insert({std::move(left_col), left_type, "a"});
    out_block.insert({std::move(right_col), right_type, "b"});
    FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
            "int_divide", out_block.get_columns_with_type_and_name(), nullable_int64_type);
    EXPECT_NE(func, nullptr);
    out_block.insert({nullptr, nullable_int64_type, "result"});
    FunctionUtils fn_utils(nullable_int64_type, {left_type, right_type}, false);
    return func->execute(fn_utils.get_fn_ctx(), out_block, {0, 1}, 2, out_block.rows());
}

TEST(function_arithmetic_test, int_divide_two_constants_test) {
    auto nullable = make_nullable(std::make_shared<DataTypeInt64>());
    auto constant = [](int64_t value, uint8_t is_null = 0) -> ColumnPtr {
        return ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeInt64>({value}, {is_null}), 4096);
    };
    auto check = [&](ColumnPtr a, ColumnPtr b, bool is_null, int64_t quotient) {
        Block block;
        ASSERT_TRUE(run_int_div(a, nullable, b, nullable, block).ok());
        const auto& result = block.get_by_position(2).column;
        ASSERT_TRUE(is_column_const(*result));
        EXPECT_EQ(result->size(), 4096);
        const auto& value = assert_cast<const ColumnConst&>(*result).get_data_column();
        ASSERT_EQ(value.size(), 1);
        EXPECT_EQ(value.is_null_at(0), is_null);
        EXPECT_EQ(assert_cast<const ColumnNullable&>(value).get_nested_column().get_int(0),
                  quotient);
    };
    const auto min = std::numeric_limits<int64_t>::min();
    ASSERT_NO_FATAL_FAILURE(check(constant(42), constant(7), false, 6));
    ASSERT_NO_FATAL_FAILURE(check(constant(-15), constant(7), false, -2));
    ASSERT_NO_FATAL_FAILURE(check(constant(42), constant(0), true, 0));
    ASSERT_NO_FATAL_FAILURE(check(constant(min), constant(-1), true, 0));
    ASSERT_NO_FATAL_FAILURE(check(constant(min, 1), constant(-1), true, 0));
    ASSERT_NO_FATAL_FAILURE(check(constant(42), constant(7, 1), true, 0));
}

TEST(function_arithmetic_test, int_divide_constant_divisor_test) {
    auto type = std::make_shared<DataTypeInt64>();
    auto nullable = make_nullable(type);
    const auto min = std::numeric_limits<int64_t>::min();
    auto left = ColumnHelper::create_nullable_column<DataTypeInt64>({-15, 91, min}, {0, 1, 0});
    auto constant = [](int64_t x) -> ColumnPtr {
        return ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt64>({x}, {0}),
                                   3);
    };
    Block block;
    for (int64_t b : {1, 7, -7}) {
        ASSERT_TRUE(run_int_div(left, nullable, constant(b), nullable, block).ok());
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        EXPECT_EQ(res.get_null_map_column_ptr().get(),
                  block.get_by_position(0).get_nullable_null_map_column().get());
        EXPECT_EQ(res.get_nested_column().get_int(0), -15 / b);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_EQ(res.get_nested_column().get_int(1), 0);
        EXPECT_EQ(res.get_nested_column().get_int(2), min / b);
    }

    // -1 can introduce a new NULL for MIN and must leave the input mask untouched.
    ASSERT_TRUE(run_int_div(left, nullable, constant(-1), nullable, block).ok());
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    EXPECT_EQ(result.get_nested_column().get_int(0), 15);
    EXPECT_TRUE(result.is_null_at(1));
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_EQ(result.get_nested_column().get_int(2), 0);
    EXPECT_FALSE(left->is_null_at(2));

    auto plain = ColumnHelper::create_column<DataTypeInt64>({-15, 91, min});
    ASSERT_TRUE(run_int_div(plain, type, constant(1), nullable, block).ok());
    const auto& identity = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    EXPECT_EQ(identity.get_nested_column_ptr().get(), plain.get());

    auto clean = ColumnHelper::create_nullable_column<DataTypeInt64>({-15, 91, min}, {0, 0, 0});
    ASSERT_TRUE(run_int_div(clean, nullable, constant(1), nullable, block).ok());
    EXPECT_EQ(block.get_by_position(2).column.get(), clean.get());

    ColumnPtr null_divisor =
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt64>({-1}, {1}), 3);
    ASSERT_TRUE(run_int_div(left, nullable, null_divisor, nullable, block).ok());
    EXPECT_EQ(block.get_by_position(2).column->size(), 3);
    EXPECT_TRUE(block.get_by_position(2).get_nullable_column_info().only_null);

    auto vector = ColumnHelper::create_nullable_column<DataTypeInt64>({-1, 0, 2}, {1, 0, 0});
    ASSERT_TRUE(run_int_div(constant(min), nullable, vector, nullable, block).ok());
    const auto& quot = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    EXPECT_TRUE(quot.is_null_at(0));
    EXPECT_TRUE(quot.is_null_at(1));
    EXPECT_EQ(quot.get_nested_column().get_int(2), min / 2);
}

TEST(function_arithmetic_test, int_divide_null_payload_and_zero_divisor_test) {
    auto int64_type = std::make_shared<DataTypeInt64>();
    auto nullable_int64_type = make_nullable(int64_type);
    const auto min_int64 = std::numeric_limits<int64_t>::min();

    // Mixed nullable vector-vector must preserve the shared nested column.
    {
        // Unlike the guarded INT64_MIN / -1, a masked 9 / -1 would produce -9 if evaluated.
        auto left_nested = ColumnHelper::create_column<DataTypeInt64>({10, min_int64, -7, 9});
        ColumnPtr left_col = ColumnNullable::create(
                left_nested, ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0, 1}));
        auto right_col =
                ColumnHelper::create_nullable_column<DataTypeInt64>({3, -1, 2, -1}, {0, 0, 1, 0});

        Block block;
        Status st =
                run_int_div(left_col, nullable_int64_type, right_col, nullable_int64_type, block);
        ASSERT_TRUE(st.ok()) << st.to_string();

        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& res_data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_EQ(res_data[0], 3);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_TRUE(res.is_null_at(2));
        EXPECT_EQ(res_data[2], 0);
        EXPECT_TRUE(res.is_null_at(3));
        EXPECT_EQ(res_data[3], 0);
        EXPECT_EQ(assert_cast<const ColumnInt64&>(*left_nested).get_data()[1], min_int64);
    }

    // Constant divisor 0 must produce all-NULL with zero-initialized nested output slots.
    {
        auto left_col = ColumnHelper::create_column<DataTypeInt64>({10, 20, -7});
        ColumnPtr right_col =
                ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({0}), 3);

        Block block;
        Status st = run_int_div(left_col, int64_type, right_col, int64_type, block);
        ASSERT_TRUE(st.ok()) << st.to_string();

        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& res_data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_TRUE(res.is_null_at(i));
            EXPECT_EQ(res_data[i], 0);
        }
    }

    // Vector-const and const-vector with nullable inputs.
    {
        auto left_col = ColumnHelper::create_nullable_column<DataTypeInt64>({9, min_int64}, {0, 1});
        ColumnPtr right_col =
                ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({-1}), 2);

        Block block;
        Status st = run_int_div(left_col, nullable_int64_type, right_col, int64_type, block);
        ASSERT_TRUE(st.ok()) << st.to_string();

        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& res_data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_EQ(res_data[0], -9);
        EXPECT_TRUE(res.is_null_at(1));
    }
}

} // namespace doris
