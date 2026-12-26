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

#include <gen_cpp/PlanNodes_types.h>
#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/exception.h"
#include "common/object_pool.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_sort.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_agg_fn_evaluator.h"
#include "testutil/mock/mock_fn_call.h"
#include "testutil/mock/mock_literal_expr.h"

namespace doris {
namespace {

template <typename Action>
void expect_exception_message_contains(Action&& action, const std::string& expected_message) {
    try {
        action();
        FAIL() << "Expected doris::Exception";
    } catch (const Exception& e) {
        EXPECT_NE(e.to_string().find(expected_message), std::string::npos) << e.to_string();
    }
}

MutableColumnPtr create_string64_column() {
    auto column = ColumnString64::create();
    column->insert_data("a", 1);
    column->insert_data("b", 1);
    column->insert_data("c", 1);
    return column;
}

MutableColumnPtr create_nullable_string_column() {
    auto nested_column = ColumnString::create();
    nested_column->insert_data("a", 1);
    nested_column->insert_data("b", 1);
    nested_column->insert_data("c", 1);
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(0);
    null_map->insert_value(0);
    return ColumnNullable::create(std::move(nested_column), std::move(null_map));
}

MutableColumnPtr create_nullable_string64_column() {
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(0);
    null_map->insert_value(0);
    return ColumnNullable::create(create_string64_column(), std::move(null_map));
}

MutableColumnPtr create_nullable_int64_column() {
    auto nested_column = ColumnInt64::create();
    nested_column->insert_value(1);
    nested_column->insert_value(2);
    nested_column->insert_value(3);
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(0);
    null_map->insert_value(0);
    return ColumnNullable::create(std::move(nested_column), std::move(null_map));
}

MutableColumnPtr create_int64_column() {
    auto column = ColumnInt64::create();
    column->insert_value(1);
    column->insert_value(2);
    column->insert_value(3);
    return column;
}

MutableColumnPtr create_array_nullable_string64_column() {
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(3);
    return ColumnArray::create(create_nullable_string64_column(), std::move(offsets));
}

MutableColumnPtr create_map_nullable_string64_key_column(bool nullable_values) {
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(3);
    auto value_column = nullable_values ? create_nullable_int64_column() : create_int64_column();
    return ColumnMap::create(create_nullable_string64_column(), std::move(value_column),
                             std::move(offsets));
}

TExpr create_group_concat_expr(const std::string& function_name, const DataTypes& argument_types) {
    TExpr expr;
    TExprNode root;
    root.node_type = TExprNodeType::AGG_EXPR;
    root.num_children = argument_types.size();
    root.fn.name.function_name = function_name;
    root.fn.ret_type = argument_types[0]->to_thrift();
    root.__set_is_nullable(false);
    std::vector<TTypeDesc> param_types;
    for (const auto& type : argument_types) {
        auto param_type = type->to_thrift();
        param_type.__set_is_nullable(type->is_nullable());
        param_types.push_back(param_type);
    }
    root.agg_expr.__set_param_types(param_types);
    expr.nodes.push_back(root);
    for (int i = 0; i < argument_types.size(); ++i) {
        TExprNode child;
        child.node_type = TExprNodeType::SLOT_REF;
        child.num_children = 0;
        child.type = param_types[i];
        child.__set_is_nullable(argument_types[i]->is_nullable());
        child.slot_ref.slot_id = i;
        child.slot_ref.tuple_id = 0;
        expr.nodes.push_back(child);
    }
    return expr;
}

void add_group_concat_rows(const IAggregateFunction& function, AggregateDataPtr result,
                           const IColumn** columns, bool merge, Arena& arena) {
    if (!merge) {
        function.add_batch_single_place(columns[0]->size(), result, columns, arena);
        return;
    }
    for (size_t offset : {0, 2}) {
        AggregateFunctionGuard partial(&function);
        for (size_t row = offset; row < offset + 2; ++row) {
            function.add(partial.data(), columns, row, arena);
        }
        auto serialized = function.create_serialize_column();
        function.serialize_without_key_to_column(partial.data(), *serialized);
        function.deserialize_and_merge_from_column(result, *serialized, arena);
    }
}

} // namespace

TEST(AggFnEvaluatorTest, NullableStateMerge) {
    const auto version = BeExecVersionManager::get_newest_version();
    RuntimeState state;
    state._query_options.__set_be_exec_version(version);
    const auto value = std::make_shared<DataTypeInt64>();
    const auto input =
            std::make_shared<DataTypeAggState>(DataTypes {value}, true, "sum", version, value);
    TSlotDescriptor desc;
    desc.slotType = value->to_thrift();
    SlotDescriptor slot(desc);
    TExprNode node;
    node.fn.binary_type = TFunctionBinaryType::AGG_STATE;
    node.fn.name.function_name = "sum_merge";
    node.fn.ret_type = value->to_thrift();

    // An old plan expecting a non-null result cannot represent an all-missing group.
    node.__set_is_nullable(false);
    AggFnEvaluator old_plan(node, false, false);
    old_plan._real_argument_types = {make_nullable(input)};
    EXPECT_FALSE(old_plan.prepare(&state, RowDescriptor(), &slot, &slot).ok());
    node.__set_is_nullable(true);
    AggFnEvaluator evaluator(node, false, false);
    evaluator._real_argument_types = {make_nullable(input)};
    ASSERT_TRUE(evaluator.prepare(&state, RowDescriptor(), &slot, &slot).ok());

    // Give the masked row a real payload. Accidentally reading it would add 7.
    auto nested = input->get_nested_function();
    auto states = nested->create_serialize_column();
    auto values = ColumnInt64::create();
    values->insert_value(7);
    values->insert_value(0);
    const IColumn* operands[] = {values.get()};
    Arena arena;
    for (size_t i = 0; i < 2; ++i) {
        AggregateFunctionGuard source(nested.get());
        nested->add(source.data(), operands, i, arena);
        nested->serialize_without_key_to_column(source.data(), *states);
    }
    auto nulls = ColumnUInt8::create();
    nulls->insert_value(1);
    nulls->insert_value(0);
    auto column = ColumnNullable::create(std::move(states), std::move(nulls));
    const IColumn* columns[] = {column.get()};
    const auto& merge = evaluator._function;
    AggregateFunctionGuard group(merge.get());
    auto result = merge->get_return_type()->create_column();
    merge->add_batch_single_place(1, group.data(), columns, arena);
    merge->insert_result_into(group.data(), *result);
    ASSERT_TRUE(result->is_null_at(0));
    merge->add(group.data(), columns, 1, arena);
    merge->insert_result_into(group.data(), *result);
    ASSERT_FALSE(result->is_null_at(1));
    EXPECT_EQ(assert_cast<const ColumnNullable&>(*result).get_nested_column().get_int(1), 0);
}

TEST(AggFnEvaluatorTest, test_single) {
    ObjectPool pool;
    [[maybe_unused]] auto* agg_fn = create_mock_agg_fn_evaluator(pool);
    Arena arena;

    Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});

    // init place
    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));

    agg_fn->create(place);

    // execute agg fn
    auto st = agg_fn->execute_single_add(&block, place, arena);

    // get result
    ColumnInt64 result_column;
    agg_fn->insert_result_info(place, &result_column);
    EXPECT_EQ(result_column.get_element(0), 6);

    // reset place
    agg_fn->reset(place);
}

TEST(AggFnEvaluatorTest, test_batch) {
    ObjectPool pool;
    [[maybe_unused]] auto* agg_fn = create_mock_agg_fn_evaluator(pool);
    Arena arena;

    Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});

    // init place
    auto* place1 = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));

    auto* place2 = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));

    agg_fn->create(place1);
    agg_fn->create(place2);

    std::vector<AggregateDataPtr> places;
    places.push_back(place1);
    places.push_back(place2);
    places.push_back(place2);

    // execute agg fn
    auto st = agg_fn->execute_batch_add(&block, 0, places.data(), arena);

    // get result
    {
        ColumnInt64 result_column;
        agg_fn->insert_result_info(place1, &result_column);
        EXPECT_EQ(result_column.get_element(0), 1);
    }

    {
        ColumnInt64 result_column;
        agg_fn->insert_result_info(place2, &result_column);
        EXPECT_EQ(result_column.get_element(0), 5);
    }

    // reset place
    agg_fn->reset(place1);
    agg_fn->reset(place2);
}

TEST(AggFnEvaluatorTest, test_clone) {
    ObjectPool pool;
    [[maybe_unused]] auto* old_agg_fn = create_mock_agg_fn_evaluator(pool);

    auto* agg_fn = old_agg_fn->clone(nullptr, &pool);
    Arena arena;

    Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});

    // init place
    auto* place1 = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));

    auto* place2 = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));

    agg_fn->create(place1);
    agg_fn->create(place2);

    std::vector<AggregateDataPtr> places;
    places.push_back(place1);
    places.push_back(place2);
    places.push_back(place2);

    // execute agg fn
    auto st = agg_fn->execute_batch_add(&block, 0, places.data(), arena);

    // get result
    {
        ColumnInt64 result_column;
        agg_fn->insert_result_info(place1, &result_column);
        EXPECT_EQ(result_column.get_element(0), 1);
    }

    {
        ColumnInt64 result_column;
        agg_fn->insert_result_info(place2, &result_column);
        EXPECT_EQ(result_column.get_element(0), 5);
    }

    // reset place
    agg_fn->reset(place1);
    agg_fn->reset(place2);
}

TEST(AggFnEvaluatorTest, group_concat_order_by_null_placement) {
    struct TestCase {
        bool ascending;
        bool nulls_first;
        std::string expected;
        std::string distinct_expected;
    };
    const std::vector<TestCase> test_cases = {{.ascending = true,
                                               .nulls_first = true,
                                               .expected = "a|a|b|c",
                                               .distinct_expected = "a|b|c"},
                                              {.ascending = true,
                                               .nulls_first = false,
                                               .expected = "b|c|a|a",
                                               .distinct_expected = "b|c|a"},
                                              {.ascending = false,
                                               .nulls_first = true,
                                               .expected = "a|a|c|b",
                                               .distinct_expected = "a|c|b"},
                                              {.ascending = false,
                                               .nulls_first = false,
                                               .expected = "c|b|a|a",
                                               .distinct_expected = "c|b|a"}};
    const DataTypes argument_types = {std::make_shared<DataTypeString>(),
                                      std::make_shared<DataTypeString>(),
                                      make_nullable(std::make_shared<DataTypeInt32>())};
    for (const auto& test_case : test_cases) {
        for (bool distinct : {false, true}) {
            for (bool merge : {false, true}) {
                SCOPED_TRACE(testing::Message() << "ascending=" << test_case.ascending
                                                << " nulls_first=" << test_case.nulls_first
                                                << " distinct=" << distinct << " merge=" << merge);
                const std::string function_name =
                        distinct ? "multi_distinct_group_concat" : "group_concat";
                auto expr = create_group_concat_expr(function_name, argument_types);
                TSortInfo sort_info;
                sort_info.ordering_exprs.resize(1);
                sort_info.is_asc_order = {test_case.ascending};
                sort_info.nulls_first = {test_case.nulls_first};
                ObjectPool pool;
                AggFnEvaluator* evaluator = nullptr;
                ASSERT_TRUE(AggFnEvaluator::create(&pool, expr, sort_info, true, false, &evaluator)
                                    .ok());
                RuntimeState state;
                state._query_options.__set_be_exec_version(
                        BeExecVersionManager::get_newest_version());
                auto nested_function = AggregateFunctionSimpleFactory::instance().get(
                        function_name, evaluator->_real_argument_types, argument_types[0], false,
                        BeExecVersionManager::get_newest_version(), {.column_names = {}});
                ASSERT_NE(nested_function, nullptr);
                auto function = transform_to_sort_agg_function(
                        nested_function, evaluator->_argument_types_with_sort,
                        evaluator->_sort_description, &state);
                auto values = ColumnHelper::create_column<DataTypeString>({"a", "b", "c", "a"});
                auto separators = ColumnHelper::create_column<DataTypeString>({"|", "|", "|", "|"});
                auto keys = ColumnHelper::create_nullable_column<DataTypeInt32>({0, 1, 2, 0},
                                                                                {1, 0, 0, 1});
                const IColumn* columns[] = {values.get(), separators.get(), keys.get()};
                Arena arena;
                AggregateFunctionGuard result(function.get());
                add_group_concat_rows(*function, result.data(), columns, merge, arena);
                auto result_column = ColumnString::create();
                function->insert_result_into(result.data(), *result_column);
                EXPECT_EQ(result_column->get_data_at(0).to_string(),
                          distinct ? test_case.distinct_expected : test_case.expected);
            }
        }
    }
}

TEST(AggFnEvaluatorTest, check_input_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_mock_agg_fn_evaluator(pool);
    Arena arena;

    Block block = ColumnHelper::create_block<DataTypeString>({"a", "b", "c"});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                 Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, check_result_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_mock_agg_fn_evaluator(pool);
    Arena arena;

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    ColumnString result_column;
    EXPECT_THROW(agg_fn->insert_result_info(place, &result_column), Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, group_concat_check_input_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(pool, "group_concat", {std::make_shared<DataTypeString>()},
                                 nullptr, false);
    Arena arena;

    auto string64_column = ColumnString64::create();
    string64_column->insert_data("a", 1);
    string64_column->insert_data("b", 1);
    string64_column->insert_data("c", 1);
    Block block({ColumnWithTypeAndName(std::move(string64_column),
                                       std::make_shared<DataTypeString>(), "bad_string")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                 Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, group_concat_check_fixed_input_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(pool, "group_concat", {std::make_shared<DataTypeInt64>()}, nullptr,
                                 false);
    Arena arena;

    Block block({ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt64>({1, 2, 3}),
                                       std::make_shared<DataTypeInt64>(), "bad_string")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                 Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, group_concat_check_result_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(pool, "group_concat", {std::make_shared<DataTypeString>()},
                                 nullptr, false);
    Arena arena;

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    auto result_column = ColumnString64::create();
    EXPECT_THROW(agg_fn->insert_result_info(place, result_column.get()), Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, min_max_check_string_input_physical_column_type) {
    for (const auto* function_name : {"min", "max", "any"}) {
        SCOPED_TRACE(function_name);
        ObjectPool pool;
        auto* agg_fn = create_agg_fn(pool, function_name, {std::make_shared<DataTypeString>()},
                                     nullptr, false);
        Arena arena;

        auto string64_column = ColumnString64::create();
        string64_column->insert_data("a", 1);
        string64_column->insert_data("b", 1);
        string64_column->insert_data("c", 1);
        Block block({ColumnWithTypeAndName(std::move(string64_column),
                                           std::make_shared<DataTypeString>(), "bad_string")});

        auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
        agg_fn->create(place);

        EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                     Exception);

        agg_fn->destroy(place);
    }
}

TEST(AggFnEvaluatorTest, min_max_check_string_result_physical_column_type) {
    for (const auto* function_name : {"min", "max", "any"}) {
        SCOPED_TRACE(function_name);
        ObjectPool pool;
        auto* agg_fn = create_agg_fn(pool, function_name, {std::make_shared<DataTypeString>()},
                                     nullptr, false);
        Arena arena;

        auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
        agg_fn->create(place);

        auto result_column = ColumnString64::create();
        EXPECT_THROW(agg_fn->insert_result_info(place, result_column.get()), Exception);

        agg_fn->destroy(place);
    }
}

TEST(AggFnEvaluatorTest, count_not_null_check_nullable_result_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(pool, "count", {make_nullable(std::make_shared<DataTypeInt64>())},
                                 std::make_shared<DataTypeInt64>(), false);
    Arena arena;

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    auto result_column = make_nullable(std::make_shared<DataTypeInt64>())->create_column();
    EXPECT_NO_THROW(agg_fn->insert_result_info(place, result_column.get()));
    EXPECT_EQ(result_column->size(), 1);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, count_by_enum_check_input_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(pool, "count_by_enum", {std::make_shared<DataTypeString>()},
                                 nullptr, false);
    Arena arena;

    auto string64_column = ColumnString64::create();
    string64_column->insert_data("a", 1);
    string64_column->insert_data("b", 1);
    string64_column->insert_data("c", 1);
    Block block({ColumnWithTypeAndName(std::move(string64_column),
                                       std::make_shared<DataTypeString>(), "bad_string")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                 Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, count_by_enum_check_nullable_input_physical_column_type) {
    ObjectPool pool;
    auto input_type = make_nullable(std::make_shared<DataTypeString>());
    auto* agg_fn = create_agg_fn(pool, "count_by_enum", {input_type}, nullptr, false);
    Arena arena;

    auto string64_column = ColumnString64::create();
    string64_column->insert_data("a", 1);
    string64_column->insert_data("b", 1);
    string64_column->insert_data("c", 1);
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(0);
    null_map->insert_value(0);
    auto nullable_column = ColumnNullable::create(std::move(string64_column), std::move(null_map));
    Block block({ColumnWithTypeAndName(std::move(nullable_column), input_type, "bad_string")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                 Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, count_by_enum_check_result_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(pool, "count_by_enum", {std::make_shared<DataTypeString>()},
                                 nullptr, false);
    Arena arena;

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    auto result_column = ColumnString64::create();
    EXPECT_THROW(agg_fn->insert_result_info(place, result_column.get()), Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, string_result_aggregates_check_physical_column_type) {
    struct TestCase {
        std::string function_name;
        DataTypes argument_types;
    };
    std::vector<TestCase> test_cases = {
            {"ai_agg",
             {std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>(),
              std::make_shared<DataTypeString>()}},
            {"histogram", {std::make_shared<DataTypeString>()}},
            {"linear_histogram",
             {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeFloat64>()}}};

    for (const auto& test_case : test_cases) {
        SCOPED_TRACE(test_case.function_name);
        ObjectPool pool;
        auto* agg_fn = create_agg_fn(pool, test_case.function_name, test_case.argument_types,
                                     nullptr, false);
        Arena arena;

        auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
        agg_fn->create(place);

        auto result_column = ColumnString64::create();
        expect_exception_message_contains(
                [&]() { agg_fn->insert_result_info(place, result_column.get()); },
                "result type check failed");

        agg_fn->destroy(place);
    }
}

TEST(AggFnEvaluatorTest, array_agg_check_string_physical_column_type) {
    ObjectPool pool;
    auto input_type = make_nullable(std::make_shared<DataTypeString>());
    auto* agg_fn = create_agg_fn(pool, "array_agg", {input_type}, nullptr, false);
    Arena arena;

    Block bad_input_block(
            {ColumnWithTypeAndName(create_nullable_string64_column(), input_type, "bad_string")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    expect_exception_message_contains(
            [&]() {
                static_cast<void>(agg_fn->execute_single_add(&bad_input_block, place, arena));
            },
            "argument type check failed");

    auto bad_result_column = create_array_nullable_string64_column();
    expect_exception_message_contains(
            [&]() { agg_fn->insert_result_info(place, bad_result_column.get()); },
            "result type check failed");

    Block good_input_block(
            {ColumnWithTypeAndName(create_nullable_string_column(), input_type, "good_string")});
    auto bad_serialize_column = create_array_nullable_string64_column();
    expect_exception_message_contains(
            [&]() {
                static_cast<void>(agg_fn->streaming_agg_serialize_to_column(
                        &good_input_block, bad_serialize_column, good_input_block.rows(), arena));
            },
            "result type check failed");

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, collect_check_string_physical_column_type) {
    for (const auto* function_name : {"collect_list", "collect_set"}) {
        SCOPED_TRACE(function_name);
        ObjectPool pool;
        auto* agg_fn = create_agg_fn(pool, function_name, {std::make_shared<DataTypeString>()},
                                     nullptr, false);
        Arena arena;

        auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
        agg_fn->create(place);

        if (std::string_view(function_name) == "collect_list") {
            Block block({ColumnWithTypeAndName(create_string64_column(),
                                               std::make_shared<DataTypeString>(), "bad_string")});
            expect_exception_message_contains(
                    [&]() { static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                    "argument type check failed");
        }

        auto bad_result_column = create_array_nullable_string64_column();
        expect_exception_message_contains(
                [&]() { agg_fn->insert_result_info(place, bad_result_column.get()); },
                "result type check failed");

        agg_fn->destroy(place);
    }
}

TEST(AggFnEvaluatorTest, datasketches_hll_union_agg_check_string_input_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(pool, "datasketches_hll_union_agg",
                                 {std::make_shared<DataTypeString>()}, nullptr, false);
    Arena arena;

    Block block({ColumnWithTypeAndName(create_string64_column(), std::make_shared<DataTypeString>(),
                                       "bad_string")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    expect_exception_message_contains(
            [&]() { static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
            "argument type check failed");

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, map_combinator_check_string_key_physical_column_type) {
    ObjectPool pool;
    auto map_type = std::make_shared<DataTypeMap>(make_nullable(std::make_shared<DataTypeString>()),
                                                  std::make_shared<DataTypeInt64>());
    auto* agg_fn = create_agg_fn(pool, "sum_map", {map_type}, nullptr, false);
    Arena arena;

    Block block({ColumnWithTypeAndName(create_map_nullable_string64_key_column(false), map_type,
                                       "bad_map")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    expect_exception_message_contains(
            [&]() { static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
            "argument type check failed");

    auto bad_result_column = create_map_nullable_string64_key_column(true);
    expect_exception_message_contains(
            [&]() { agg_fn->insert_result_info(place, bad_result_column.get()); },
            "result type check failed");

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, topn_check_input_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(
            pool, "topn", {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()},
            nullptr, false);
    Arena arena;

    Block block({ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt64>({1, 2, 3}),
                                       std::make_shared<DataTypeInt64>(), "bad_value"),
                 ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt32>({2, 2, 2}),
                                       std::make_shared<DataTypeInt32>(), "top")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                 Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, topn_check_fixed_parameter_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(
            pool, "topn", {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt64>()},
            nullptr, false);
    Arena arena;

    Block block({ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeString>({"a", "b", "c"}),
                                       std::make_shared<DataTypeString>(), "value"),
                 ColumnWithTypeAndName(ColumnHelper::create_column<DataTypeInt64>({2, 2, 2}),
                                       std::make_shared<DataTypeInt64>(), "bad_top")});

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    EXPECT_THROW({ static_cast<void>(agg_fn->execute_single_add(&block, place, arena)); },
                 Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, topn_check_result_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(
            pool, "topn", {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()},
            nullptr, false);
    Arena arena;

    std::vector<AggregateDataPtr> places(2);
    for (auto& place : places) {
        place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
        agg_fn->create(place);
    }

    ColumnInt64 result_column;
    EXPECT_THROW(agg_fn->insert_result_info_vec(places, 0, &result_column, places.size()),
                 Exception);

    for (auto place : places) {
        agg_fn->destroy(place);
    }
}

TEST(AggFnEvaluatorTest, group_array_intersect_check_input_physical_column_type) {
    auto agg_function = AggregateFunctionSimpleFactory::instance().get(
            "group_array_intersect",
            {std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt64>())}, nullptr, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
    ASSERT_NE(agg_function, nullptr);

    auto data_column = ColumnInt64::create();
    data_column->insert_value(1);
    data_column->insert_value(2);
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(2);
    auto array_column = ColumnArray::create(std::move(data_column), std::move(offsets));

    const IColumn* columns[1] = {array_column.get()};
    EXPECT_THROW(agg_function->check_input_columns_type(columns), Exception);
}

TEST(AggFnEvaluatorTest, group_array_intersect_check_result_physical_column_type) {
    ObjectPool pool;
    auto* agg_fn = create_agg_fn(
            pool, "group_array_intersect",
            {std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt64>())}, nullptr, false);
    Arena arena;

    auto* place = reinterpret_cast<AggregateDataPtr>(arena.alloc(agg_fn->size_of_data()));
    agg_fn->create(place);

    auto result_column =
            ColumnArray::create(ColumnInt64::create(), ColumnArray::ColumnOffsets::create());
    EXPECT_THROW(agg_fn->insert_result_info(place, result_column.get()), Exception);

    agg_fn->destroy(place);
}

TEST(AggFnEvaluatorTest, test_is_simple_count) {
    ObjectPool pool;
    auto* count_fn = create_agg_fn(pool, "count", {std::make_shared<DataTypeInt64>()},
                                   std::make_shared<DataTypeInt64>(), false);
    // COUNT(slot) can use the inline count path.
    EXPECT_TRUE(count_fn->is_simple_count());

    // COUNT(*) has no argument at all.
    count_fn->_input_exprs_ctxs.clear();
    EXPECT_TRUE(count_fn->is_simple_count());

    // COUNT(literal) has nothing to evaluate either.
    count_fn->_input_exprs_ctxs = {MockLiteral::create<DataTypeInt64>(1)};
    EXPECT_TRUE(count_fn->is_simple_count());

    // COUNT(fn(...)) must evaluate its argument, e.g. assert_true() may raise an error.
    auto fn_call = MockFnCall::create("assert_true");
    fn_call->_node_type = TExprNodeType::FUNCTION_CALL;
    count_fn->_input_exprs_ctxs = {VExprContext::create_shared(fn_call)};
    EXPECT_FALSE(count_fn->is_simple_count());

    // Other aggregate functions never use the inline count path.
    auto* sum_fn = create_mock_agg_fn_evaluator(pool);
    EXPECT_FALSE(sum_fn->is_simple_count());
}

} // namespace doris
