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

#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exprs/aggregate/agg_function_test.h"
#include "exprs/aggregate/aggregate_function_java_udaf.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"

namespace doris {

struct AggregateFunctionSumTest : public AggregateFunctiontest {};

TEST_F(AggregateFunctionSumTest, test_int64) {
    create_agg("sum", false, {std::make_shared<DataTypeInt64>()},
               std::make_shared<DataTypeInt64>());

    execute(Block({ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3})}),
            ColumnHelper::create_column_with_name<DataTypeInt64>({6}));
}

TEST_F(AggregateFunctionSumTest, test_incremental_mode_only_for_exact_sum) {
    create_agg("sum", false, {std::make_shared<DataTypeInt64>()},
               std::make_shared<DataTypeInt64>());
    EXPECT_TRUE(agg_fn->supported_incremental_mode());

    // Floating-point sums are not exactly invertible, so sliding frames must be recomputed.
    create_agg("sum", false, {std::make_shared<DataTypeFloat64>()},
               std::make_shared<DataTypeFloat64>());
    EXPECT_FALSE(agg_fn->supported_incremental_mode());
}

TEST_F(AggregateFunctionSumTest, exact_sum_opts_into_streaming_run_serialization) {
    const auto make_function = [](const char* name, const DataTypePtr& input,
                                  const DataTypePtr& result) {
        return AggregateFunctionSimpleFactory::instance().get(
                name, {input}, result, result->is_nullable(),
                BeExecVersionManager::get_newest_version());
    };

    const auto input = std::make_shared<DataTypeDecimal64>(10, 2);
    const auto result = std::make_shared<DataTypeDecimal128>(38, 2);
    const auto sum = make_function("sum", input, result);
    ASSERT_NE(sum, nullptr);
    EXPECT_TRUE(sum->supports_streaming_agg_run_serialization());

    const auto nullable_sum = make_function("sum", make_nullable(input), make_nullable(result));
    ASSERT_NE(nullable_sum, nullptr);
    EXPECT_TRUE(nullable_sum->supports_streaming_agg_run_serialization());
    ASSERT_TRUE(nullable_sum->has_legacy_nullable_state_format());
    const auto legacy_sum = nullable_sum->create_legacy_nullable_codec(nullable_sum);
    ASSERT_NE(legacy_sum, nullptr);
    EXPECT_TRUE(legacy_sum->supports_streaming_agg_run_serialization());

    const auto min = make_function("min", input, input);
    ASSERT_NE(min, nullptr);
    EXPECT_TRUE(min->supports_streaming_agg_run_serialization());

    const auto integer = std::make_shared<DataTypeInt64>();
    const auto integer_sum = make_function("sum", integer, integer);
    ASSERT_NE(integer_sum, nullptr);
    EXPECT_TRUE(integer_sum->supports_streaming_agg_run_serialization());
}

TEST_F(AggregateFunctionSumTest, floating_point_accumulation_keeps_per_row_order) {
    const auto fp = std::make_shared<DataTypeFloat64>();
    for (const auto* name : {"sum", "avg"}) {
        create_agg(name, false, {fp}, fp);
        ASSERT_NE(agg_fn, nullptr);
        EXPECT_FALSE(agg_fn->supports_streaming_agg_run_serialization());
    }
}

TEST_F(AggregateFunctionSumTest, java_sum_does_not_opt_into_streaming_run_serialization) {
    TFunctionName name;
    name.__set_function_name("sum");
    TFunction function;
    function.__set_name(name);
    function.__set_binary_type(TFunctionBinaryType::JAVA_UDF);
    const auto type = std::make_shared<DataTypeDecimal128>(38, 2);
    const auto java_sum = AggregateJavaUdaf::create(function, {type}, type);
    ASSERT_EQ(java_sum->get_name(), "sum");
    EXPECT_FALSE(java_sum->supports_streaming_agg_run_serialization());
}
} // namespace doris
