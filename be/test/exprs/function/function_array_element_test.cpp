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

#include <memory>
#include <string>
#include <utility>

#include "core/block/block.h"
#include "core/block/columns_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "core/types.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"

namespace doris {

TEST(function_array_element_test, element_at) {
    std::string func_name = "element_at";
    TestArray empty_arr;

    // element_at(Array<Int32>, Int32)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT,
                                    PrimitiveType::TYPE_INT};

        TestArray vec = {Int32(1), Int32(2), Int32(3)};
        DataSet data_set = {
                {{vec, 0}, Null()},    {{vec, 1}, Int32(1)},     {{vec, 4}, Null()},
                {{vec, -1}, Int32(3)}, {{vec, -3}, Int32(1)},    {{vec, -4}, Null()},
                {{Null(), 1}, Null()}, {{empty_arr, 0}, Null()}, {{empty_arr, 1}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }

    // element_at(Array<Int8>, Int32)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_TINYINT,
                                    PrimitiveType::TYPE_INT};

        TestArray vec = {Int8(1), Int8(2), Int8(3)};
        DataSet data_set = {
                {{vec, 0}, Null()},    {{vec, 1}, Int8(1)},      {{vec, 4}, Null()},
                {{vec, -1}, Int8(3)},  {{vec, -3}, Int8(1)},     {{vec, -4}, Null()},
                {{Null(), 1}, Null()}, {{empty_arr, 0}, Null()}, {{empty_arr, 1}, Null()}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }

    // element_at(Array<Int128>, Int64)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_LARGEINT,
                                    PrimitiveType::TYPE_BIGINT};

        TestArray vec = {Int128(1), Int128(2), Int128(3)};
        DataSet data_set = {{{vec, Int64(0)}, Null()},      {{vec, Int64(1)}, Int128(1)},
                            {{vec, Int64(4)}, Null()},      {{vec, Int64(-1)}, Int128(3)},
                            {{vec, Int64(-3)}, Int128(1)},  {{vec, Int64(-4)}, Null()},
                            {{Null(), Int64(1)}, Null()},   {{empty_arr, Int64(0)}, Null()},
                            {{empty_arr, Int64(1)}, Null()}};

        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
    }

    // element_at(Array<Float64>, Int64)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_DOUBLE,
                                    PrimitiveType::TYPE_BIGINT};

        TestArray vec = {double(1.11), double(2.22), double(3.33)};
        DataSet data_set = {{{vec, Int64(0)}, Null()},        {{vec, Int64(1)}, double(1.11)},
                            {{vec, Int64(4)}, Null()},        {{vec, Int64(-1)}, double(3.33)},
                            {{vec, Int64(-3)}, double(1.11)}, {{vec, Int64(-4)}, Null()},
                            {{Null(), Int64(1)}, Null()},     {{empty_arr, Int64(0)}, Null()},
                            {{empty_arr, Int64(1)}, Null()}};

        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
    }

    // element_at(Array<Decimal128V2>, Int64)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_DECIMALV2,
                                    PrimitiveType::TYPE_BIGINT};

        TestArray vec = {ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(0.0)};
        DataSet data_set = {{{vec, Int64(0)}, Null()},
                            {{vec, Int64(1)}, ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67)},
                            {{vec, Int64(4)}, Null()},
                            {{vec, Int64(-1)}, ut_type::DECIMALV2VALUEFROMDOUBLE(0.0)},
                            {{vec, Int64(-2)}, ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67)},
                            {{vec, Int64(-4)}, Null()},
                            {{Null(), Int64(1)}, Null()},
                            {{empty_arr, Int64(0)}, Null()},
                            {{empty_arr, Int64(1)}, Null()}};

        static_cast<void>(
                check_function<DataTypeDecimalV2, true>(func_name, input_types, data_set, 9, 27));
    }

    // element_at(Array<String>, Int32)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR,
                                    PrimitiveType::TYPE_INT};

        TestArray vec = {std::string("abc"), std::string(""), std::string("def")};
        DataSet data_set = {{{vec, 1}, std::string("abc")},
                            {{vec, 2}, std::string("")},
                            {{vec, 10}, Null()},
                            {{vec, -2}, std::string("")},
                            {{vec, 0}, Null()},
                            {{vec, -10}, Null()},
                            {{Null(), 1}, Null()},
                            {{empty_arr, 0}, Null()},
                            {{empty_arr, 1}, Null()}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
}

// Invoke element_at(arr_col, idx_col) and return the result ColumnNullable.
// arr_type must match arr_col; idx_type must match idx_col.
static ColumnPtr run_element_at(ColumnPtr arr_col, DataTypePtr arr_type, ColumnPtr idx_col,
                                DataTypePtr idx_type, DataTypePtr result_type,
                                size_t input_rows_count) {
    ColumnsWithTypeAndName args = {{arr_col, arr_type, "arr"}, {idx_col, idx_type, "idx"}};
    auto func = SimpleFunctionFactory::instance().get_function("element_at", args, result_type);
    EXPECT_NE(func, nullptr);

    Block block;
    block.insert({arr_col, arr_type, "arr"});
    block.insert({idx_col, idx_type, "idx"});
    block.insert({nullptr, result_type, "result"});

    EXPECT_TRUE(func->execute(nullptr, block, {0, 1}, 2, input_rows_count).ok());
    return block.get_by_position(2).column;
}

// element_at(NULL, idx): with constant folding skipped the FE hands the BE a bare NULL container
// typed as a null literal (TYPE_NULL). It carries no array/map type and must evaluate to NULL
// rather than being rejected as BOOL.
TEST(function_array_element_test, element_at_null_literal_container) {
    constexpr size_t N = 3;

    // Mirror the FE plan: both the container argument and the result are typed TYPE_NULL.
    auto null_literal_type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_NULL, true);
    ASSERT_TRUE(null_literal_type->is_null_literal());
    ColumnPtr const_null_container = null_literal_type->create_column_const_with_default_value(N);

    auto run_with_index = [&](ColumnPtr idx_col, DataTypePtr idx_type) {
        auto result = run_element_at(const_null_container, null_literal_type, std::move(idx_col),
                                     idx_type, null_literal_type, N);
        ASSERT_EQ(result->size(), N);
        auto full = result->convert_to_full_column_if_const();
        for (size_t i = 0; i < N; ++i) {
            EXPECT_TRUE(full->is_null_at(i)) << "row " << i;
        }
    };

    // Array-style integer index.
    auto idx_data = ColumnInt32::create();
    for (Int32 v : {1, 2, 3}) {
        idx_data->insert_value(v);
    }
    run_with_index(std::move(idx_data), std::make_shared<DataTypeInt32>());

    // Map-style string key.
    auto key_data = ColumnString::create();
    for (const auto& v : {std::string("a"), std::string("b"), std::string("c")}) {
        key_data->insert_data(v.data(), v.size());
    }
    run_with_index(std::move(key_data), std::make_shared<DataTypeString>());
}

} // namespace doris
