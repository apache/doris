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

#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "exprs/aggregate/agg_function_test.h"
#include "exprs/aggregate/aggregate_function_java_udaf.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"

namespace doris {

void register_aggregate_function_sum(AggregateFunctionSimpleFactory& factory);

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
    EXPECT_TRUE(agg_fn->function()->supported_incremental_mode());

    // Floating-point sums are not exactly invertible, so sliding frames must be recomputed.
    create_agg("sum", false, {std::make_shared<DataTypeFloat64>()},
               std::make_shared<DataTypeFloat64>());
    EXPECT_FALSE(agg_fn->function()->supported_incremental_mode());
}

TEST_F(AggregateFunctionSumTest, only_decimal_sum_opts_into_streaming_run_serialization) {
    const auto make_function = [](const char* name, const DataTypePtr& input,
                                  const DataTypePtr& result) {
        return AggregateFunctionSimpleFactory::instance().get(
                name, {input}, result, result->is_nullable(),
                BeExecVersionManager::get_newest_version(),
                {.enable_aggregate_function_null_v2 = true, .column_names = {}});
    };

    const auto input = std::make_shared<DataTypeDecimal64>(10, 2);
    const auto result = std::make_shared<DataTypeDecimal128>(38, 2);
    const auto sum = make_function("sum", input, result);
    ASSERT_NE(sum, nullptr);
    EXPECT_TRUE(sum->supports_streaming_agg_run_serialization());

    const auto nullable_sum = make_function("sum", make_nullable(input), make_nullable(result));
    ASSERT_NE(nullable_sum, nullptr);
    EXPECT_TRUE(nullable_sum->supports_streaming_agg_run_serialization());

    const auto min = make_function("min", input, input);
    ASSERT_NE(min, nullptr);
    EXPECT_FALSE(min->supports_streaming_agg_run_serialization());

    const auto integer = std::make_shared<DataTypeInt64>();
    const auto integer_sum = make_function("sum", integer, integer);
    ASSERT_NE(integer_sum, nullptr);
    EXPECT_FALSE(integer_sum->supports_streaming_agg_run_serialization());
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

TEST(NullableDecimalSumStreamingTest, SerializedRowsPreserveValuesAndNulls) {
    Arena arena;
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_sum(factory);
    auto input_type = make_nullable(std::make_shared<DataTypeDecimal64>(15, 2));
    auto result_type = make_nullable(std::make_shared<DataTypeDecimal128>(38, 2));
    AggregateFunctionAttr attr;
    attr.enable_aggregate_function_null_v2 = true;
    auto agg = factory.get("sum", {input_type}, result_type, true, -1, attr);
    ASSERT_NE(agg, nullptr);

    for (bool second_row_null : {false, true}) {
        auto values = ColumnDecimal64::create(0, 2);
        values->get_data().push_back(Decimal64 {999999999999999});
        values->get_data().push_back(Decimal64 {-156});
        auto null_map = ColumnUInt8::create();
        null_map->get_data().push_back(0);
        null_map->get_data().push_back(second_row_null);
        auto input = ColumnNullable::create(std::move(values), std::move(null_map));
        const IColumn* column = input.get();

        auto serialized = agg->create_serialize_column();
        agg->streaming_agg_serialize_to_column(&column, serialized, input->size(), arena);
        ASSERT_EQ(serialized->size(), input->size());

        const auto& output = assert_cast<const ColumnNullable&>(*serialized);
        EXPECT_FALSE(output.is_null_at(0));
        EXPECT_EQ(output.is_null_at(1), second_row_null);
        auto result = result_type->create_column();
        auto* place = arena.aligned_alloc(agg->size_of_data(), agg->align_of_data());
        agg->create(place);
        agg->deserialize_and_merge_from_column_range(place, *serialized, 0, 1, arena);
        agg->insert_result_into(place, *result);
        agg->destroy(place);

        const auto& result_nullable = assert_cast<const ColumnNullable&>(*result);
        ASSERT_FALSE(result_nullable.is_null_at(0));
        const auto& data =
                assert_cast<const ColumnDecimal128V3&>(result_nullable.get_nested_column())
                        .get_data();
        EXPECT_EQ(data[0].value, second_row_null ? 999999999999999 : 999999999999843);
    }
}

} // namespace doris
