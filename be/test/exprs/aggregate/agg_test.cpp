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

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <stdint.h>

#include <memory>
#include <random>
#include <string>

#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_topn.h"
#include "exprs/vectorized_agg_fn.h"
#include "gtest/gtest_pred_impl.h"
#include "testutil/column_helper.h"

const int agg_test_batch_size = 4096;

namespace doris {
// declare function
void register_aggregate_function_sum(AggregateFunctionSimpleFactory& factory);
void register_aggregate_function_topn(AggregateFunctionSimpleFactory& factory);
void register_aggregate_function_bit(AggregateFunctionSimpleFactory& factory);
void register_aggregate_function_minmax(AggregateFunctionSimpleFactory& factory);
void register_aggregate_function_percentile(AggregateFunctionSimpleFactory& factory);
void register_aggregate_function_replace_reader_load(AggregateFunctionSimpleFactory& factory);

TEST(AggTest, basic_test) {
    Arena arena;
    auto column_vector_int32 = ColumnInt32::create();
    for (int i = 0; i < agg_test_batch_size; i++) {
        column_vector_int32->insert(Field::create_field<TYPE_INT>(i));
    }
    // test implement interface
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_sum(factory);
    DataTypePtr data_type(std::make_shared<DataTypeInt32>());
    DataTypes data_types = {data_type};
    auto agg_function = factory.get("sum", data_types, nullptr, false, -1);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);
    const IColumn* column[1] = {column_vector_int32.get()};
    for (int i = 0; i < agg_test_batch_size; i++) {
        agg_function->add(place, column, i, arena);
    }
    int ans = 0;
    for (int i = 0; i < agg_test_batch_size; i++) {
        ans += i;
    }
    EXPECT_EQ(ans, *reinterpret_cast<int32_t*>(place));
    agg_function->destroy(place);
}

TEST(AggTest, topn_test) {
    Arena arena;
    MutableColumns datas(2);
    datas[0] = ColumnString::create();
    datas[1] = ColumnInt32::create();
    int top = 10;

    for (int i = 0; i < agg_test_batch_size; i++) {
        std::string str = std::to_string(agg_test_batch_size / (i + 1));
        datas[0]->insert_data(str.c_str(), str.length());
        datas[1]->insert_data(reinterpret_cast<char*>(&top), sizeof(top));
    }

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_topn(factory);
    DataTypes data_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()};

    auto agg_function = factory.get("topn", data_types, nullptr, false, -1);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    IColumn* columns[2] = {datas[0].get(), datas[1].get()};

    for (int i = 0; i < agg_test_batch_size; i++) {
        agg_function->add(place, const_cast<const IColumn**>(columns), i, arena);
    }

    std::string result = reinterpret_cast<AggregateFunctionTopNData<TYPE_STRING>*>(place)->get();
    std::string expect_result =
            "{\"1\":2048,\"2\":683,\"3\":341,\"4\":205,\"5\":137,\"6\":97,\"7\":73,\"8\":57,\"9\":"
            "46,\"10\":37}";
    EXPECT_EQ(result, expect_result);
    agg_function->destroy(place);
}

TEST(AggTest, topn_insert_result_into_vec_test) {
    Arena arena;
    MutableColumns datas(2);
    datas[0] = ColumnString::create();
    datas[1] = ColumnInt32::create();

    const std::vector<std::string> values = {"a", "a", "b", "c", "d", "d"};
    int top = 2;
    for (const auto& value : values) {
        datas[0]->insert_data(value.c_str(), value.length());
        datas[1]->insert_data(reinterpret_cast<const char*>(&top), sizeof(top));
    }

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_topn(factory);
    DataTypes data_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()};

    auto agg_function = factory.get("topn", data_types, nullptr, false, -1);
    ASSERT_NE(agg_function, nullptr);

    std::vector<std::unique_ptr<char[]>> memory(2);
    std::vector<AggregateDataPtr> places(2);
    for (int i = 0; i < 2; ++i) {
        memory[i].reset(new char[agg_function->size_of_data()]);
        places[i] = memory[i].get();
        agg_function->create(places[i]);
    }

    const IColumn* columns[2] = {datas[0].get(), datas[1].get()};
    std::vector<AggregateDataPtr> row_places(values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        row_places[i] = i < 3 ? places[0] : places[1];
    }
    agg_function->add_batch(values.size(), row_places.data(), 0, columns, arena, false);

    auto result_column = ColumnString::create();
    agg_function->insert_result_into_vec(places, 0, *result_column, places.size());

    const auto& result_strings = *result_column;
    ASSERT_EQ(result_strings.size(), 2);
    EXPECT_EQ(result_strings.get_data_at(0).to_string(), "{\"a\":2,\"b\":1}");
    EXPECT_EQ(result_strings.get_data_at(1).to_string(), "{\"d\":2,\"c\":1}");

    for (auto place : places) {
        agg_function->destroy(place);
    }
}

TEST(AggTest, topn_array_insert_result_into_vec_test) {
    Arena arena;
    MutableColumns datas(2);
    datas[0] = ColumnInt32::create();
    datas[1] = ColumnInt32::create();

    const std::vector<int32_t> values = {1, 1, 2, 3, 4, 4};
    int top = 2;
    for (int32_t value : values) {
        datas[0]->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
        datas[1]->insert_data(reinterpret_cast<const char*>(&top), sizeof(top));
    }

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_topn(factory);
    DataTypes data_types = {std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt32>()};

    auto agg_function = factory.get("topn_array", data_types, nullptr, false, -1);
    ASSERT_NE(agg_function, nullptr);

    std::vector<std::unique_ptr<char[]>> memory(2);
    std::vector<AggregateDataPtr> places(2);
    for (int i = 0; i < 2; ++i) {
        memory[i].reset(new char[agg_function->size_of_data()]);
        places[i] = memory[i].get();
        agg_function->create(places[i]);
    }

    const IColumn* columns[2] = {datas[0].get(), datas[1].get()};
    std::vector<AggregateDataPtr> row_places(values.size());
    for (size_t i = 0; i < values.size(); ++i) {
        row_places[i] = i < 3 ? places[0] : places[1];
    }
    agg_function->add_batch(values.size(), row_places.data(), 0, columns, arena, false);

    auto result_column = ColumnArray::create(
            ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create()));
    agg_function->insert_result_into_vec(places, 0, *result_column, places.size());

    const auto& result_array = *result_column;
    const auto& result_nullable = assert_cast<const ColumnNullable&>(result_array.get_data());
    const auto& result_values =
            assert_cast<const ColumnInt32&>(result_nullable.get_nested_column()).get_data();
    const auto& result_null_map = result_nullable.get_null_map_data();

    ASSERT_EQ(result_array.get_offsets().size(), 2);
    EXPECT_EQ(result_array.get_offsets()[0], 2);
    EXPECT_EQ(result_array.get_offsets()[1], 4);

    ASSERT_EQ(result_values.size(), 4);
    EXPECT_EQ(result_values[0], 1);
    EXPECT_EQ(result_values[1], 2);
    EXPECT_EQ(result_values[2], 4);
    EXPECT_EQ(result_values[3], 3);

    ASSERT_EQ(result_null_map.size(), 4);
    for (auto is_null : result_null_map) {
        EXPECT_EQ(is_null, 0);
    }

    for (auto place : places) {
        agg_function->destroy(place);
    }
}

TEST(AggTest, NullableSinglePlaceBatches) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_sum(factory);
    auto type = make_nullable(std::make_shared<DataTypeInt64>());
    auto fn = factory.get("sum", {type}, nullptr, true, -1);
    ASSERT_NE(fn, nullptr);
    Arena arena;
    auto* place = arena.alloc(fn->size_of_data());
    fn->create(place);
    auto result = type->create_column();
    auto add_batch = [&](const ColumnPtr& input) {
        const IColumn* columns[] = {input.get()};
        fn->add_batch_single_place(input->size(), place, columns, arena);
        fn->insert_result_into(place, *result);
    };

    auto all_null = ColumnHelper::create_nullable_column<DataTypeInt64>({10, 20}, {1, 1});
    add_batch(all_null);
    add_batch(ColumnHelper::create_nullable_column<DataTypeInt64>({7, 99, -3}, {0, 1, 0}));
    add_batch(all_null);
    fn->destroy(place);

    auto expected = ColumnHelper::create_nullable_column<DataTypeInt64>({0, 4, 4}, {1, 0, 0});
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(result), expected));
}

TEST(AggTest, NullableSinglePlaceWindowNullCount) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_sum(factory);
    auto type = make_nullable(std::make_shared<DataTypeInt64>());
    auto fn = factory.get("sum", {type}, nullptr, true, -1,
                          {.is_window_function = true, .column_names = {}});
    ASSERT_NE(fn, nullptr);
    Arena arena;
    auto* place = arena.alloc(fn->size_of_data());
    fn->create(place);
    auto input = ColumnHelper::create_nullable_column<DataTypeInt64>({7, 9, 11}, {0, 1, 1});
    const IColumn* columns[] = {input.get()};
    fn->add_batch_single_place(2, place, columns, arena);

    // Sliding [7, NULL] to [NULL, NULL] must count the NULL retained from the first frame.
    UInt8 use_null_result = false;
    UInt8 reuse = true;
    fn->execute_function_with_incremental(0, 3, 1, 3, place, columns, arena, false, true, true,
                                          &use_null_result, &reuse);
    auto result = type->create_column();
    fn->insert_result_into(place, *result);
    fn->destroy(place);
    EXPECT_TRUE(result->is_null_at(0));
}

TEST(AggTest, window_function_test) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bit(factory);
    DataTypes data_types = {make_nullable(std::make_shared<DataTypeInt8>())};
    bool is_window_function = true;
    auto agg_function = factory.get("group_bit_or", data_types, nullptr, true, -1,
                                    {.is_window_function = is_window_function, .column_names = {}});
    auto size = agg_function->size_of_data();
    EXPECT_EQ(size, 6);
    size = agg_function->align_of_data();
    EXPECT_EQ(size, 4);

    is_window_function = false;
    auto agg_function2 =
            factory.get("group_bit_or", data_types, nullptr, true, -1,
                        {.is_window_function = is_window_function, .column_names = {}});
    auto size2 = agg_function2->size_of_data();
    EXPECT_EQ(size2, 2);
    size2 = agg_function2->align_of_data();
    EXPECT_EQ(size2, 1);
}

TEST(AggTest, percentile_query_option_routes_default_names_to_v2) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_percentile(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes percentile_types = {std::make_shared<DataTypeInt64>(),
                                  std::make_shared<DataTypeFloat64>()};
    auto percentile_result_type = std::make_shared<DataTypeFloat64>();
    auto percentile_v1 =
            factory.get("percentile", percentile_types, percentile_result_type, false, be_version);
    ASSERT_NE(percentile_v1, nullptr);
    EXPECT_EQ(percentile_v1->get_name(), "percentile");

    auto percentile_v2 =
            factory.get("percentile", percentile_types, percentile_result_type, false, be_version,
                        {.new_version_percentile = true, .column_names = {}});
    ASSERT_NE(percentile_v2, nullptr);
    EXPECT_EQ(percentile_v2->get_name(), "percentile_v2");

    auto percentile_cont_v1 = factory.get("percentile_cont", percentile_types,
                                          percentile_result_type, false, be_version);
    ASSERT_NE(percentile_cont_v1, nullptr);
    EXPECT_EQ(percentile_cont_v1->get_name(), "percentile");

    auto percentile_cont_v2 =
            factory.get("percentile_cont", percentile_types, percentile_result_type, false,
                        be_version, {.new_version_percentile = true, .column_names = {}});
    ASSERT_NE(percentile_cont_v2, nullptr);
    EXPECT_EQ(percentile_cont_v2->get_name(), "percentile_v2");

    DataTypes percentile_array_types = {
            std::make_shared<DataTypeInt64>(),
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat64>()))};
    auto percentile_array_result_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat64>()));
    auto percentile_array_v1 = factory.get("percentile_array", percentile_array_types,
                                           percentile_array_result_type, false, be_version);
    ASSERT_NE(percentile_array_v1, nullptr);
    EXPECT_EQ(percentile_array_v1->get_name(), "percentile_array");

    auto percentile_array_v2 =
            factory.get("percentile_array", percentile_array_types, percentile_array_result_type,
                        false, be_version, {.new_version_percentile = true, .column_names = {}});
    ASSERT_NE(percentile_array_v2, nullptr);
    EXPECT_EQ(percentile_array_v2->get_name(), "percentile_array_v2");
}

TEST(AggTest, window_function_test2) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_sum(factory);
    register_aggregate_function_topn(factory);
    register_aggregate_function_bit(factory);

    bool is_window_function = true;
    auto agg_function_sum =
            factory.get("sum", {std::make_shared<DataTypeInt32>()}, nullptr, true, -1,
                        {.is_window_function = is_window_function, .column_names = {}});

    auto agg_function_group =
            factory.get("group_bit_or", {make_nullable(std::make_shared<DataTypeInt8>())}, nullptr,
                        true, -1, {.is_window_function = is_window_function, .column_names = {}});

    auto agg_function_topn = factory.get(
            "topn", {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()},
            nullptr, true, -1, {.is_window_function = is_window_function, .column_names = {}});
    std::vector<AggregateFunctionPtr> _agg_functions;
    _agg_functions.push_back(agg_function_sum);
    _agg_functions.push_back(agg_function_group);
    _agg_functions.push_back(agg_function_topn);

    auto lambda_function = [&]() {
        /// The offset of the n-th functions.
        std::vector<size_t> _offsets_of_aggregate_states;
        /// The total size of the row from the functions.
        size_t _total_size_of_aggregate_states = 0;
        /// The max align size for functions
        size_t _align_aggregate_states = 1;
        auto _agg_functions_size = 3;

        _offsets_of_aggregate_states.resize(_agg_functions_size);
        for (size_t i = 0; i < _agg_functions_size; ++i) {
            _offsets_of_aggregate_states[i] = _total_size_of_aggregate_states;
            // aggregate states are aligned based on maximum requirement
            _align_aggregate_states =
                    std::max(_align_aggregate_states, _agg_functions[i]->align_of_data());
            _total_size_of_aggregate_states += _agg_functions[i]->size_of_data();
            // If not the last aggregate_state, we need pad it so that next aggregate_state will be aligned.
            if (i + 1 < _agg_functions_size) {
                size_t alignment_of_next_state = _agg_functions[i + 1]->align_of_data();
                if ((alignment_of_next_state & (alignment_of_next_state - 1)) != 0) {
                    DCHECK(false) << "Logical error: align_of_data is not 2^N "
                                  << alignment_of_next_state;
                }
                /// Extend total_size to next alignment requirement
                /// Add padding by rounding up 'total_size_of_aggregate_states' to be a multiplier of alignment_of_next_state.
                _total_size_of_aggregate_states =
                        (_total_size_of_aggregate_states + alignment_of_next_state - 1) /
                        alignment_of_next_state * alignment_of_next_state;
            }
        }

        Arena _agg_arena_pool;
        AggregateDataPtr _fn_place_ptr = _agg_arena_pool.aligned_alloc(
                _total_size_of_aggregate_states, _align_aggregate_states);
        EXPECT_TRUE(_fn_place_ptr != nullptr);

        for (size_t i = 0; i < _agg_functions_size; ++i) {
            _agg_functions[i]->create(_fn_place_ptr + _offsets_of_aggregate_states[i]);
        }
    };
    std::random_device rd;
    std::mt19937 g(rd());

    for (int i = 0; i < 5; ++i) {
        std::shuffle(_agg_functions.begin(), _agg_functions.end(), g);
        lambda_function();
    }
}

TEST(AggTest, datetime_min_max_test) {
    Arena arena;
    auto column_datetime = ColumnDateTime::create();

    // Insert DateTime values (stored as Int64)
    // Format: YYYYMMDDHHmmss as Int64
    VecDateTimeValue tmp;
    std::vector<VecDateTimeValue> datetime_values;
    tmp.from_date_int64(20230101120000LL);
    datetime_values.push_back(tmp);
    tmp.from_date_int64(20230615093000LL);
    datetime_values.push_back(tmp);
    tmp.from_date_int64(20220315180000LL);
    datetime_values.push_back(tmp);
    tmp.from_date_int64(20240801220000LL);
    datetime_values.push_back(tmp);
    tmp.from_date_int64(20230301060000LL);
    datetime_values.push_back(tmp);

    for (auto val : datetime_values) {
        column_datetime->insert_data(reinterpret_cast<const char*>(&val), sizeof(int64_t));
    }

    // Test MIN
    {
        AggregateFunctionSimpleFactory factory;
        register_aggregate_function_minmax(factory);
        DataTypePtr data_type = std::make_shared<DataTypeDateTime>();
        DataTypes data_types = {data_type};
        auto agg_function = factory.get("min", data_types, data_type, false, -1);

        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);

        const IColumn* column[1] = {column_datetime.get()};
        for (size_t i = 0; i < datetime_values.size(); i++) {
            agg_function->add(place, column, i, arena);
        }

        // Get result by inserting into a column
        auto result_column = ColumnDateTime::create();
        agg_function->insert_result_into(place, *result_column);
        auto result = result_column->get_element(0).to_datetime_int64();
        EXPECT_EQ(result, 20220315180000LL); // Minimum datetime
        agg_function->destroy(place);
    }

    // Test MAX
    {
        AggregateFunctionSimpleFactory factory;
        register_aggregate_function_minmax(factory);
        DataTypePtr data_type = std::make_shared<DataTypeDateTime>();
        DataTypes data_types = {data_type};
        auto agg_function = factory.get("max", data_types, data_type, false, -1);

        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);

        const IColumn* column[1] = {column_datetime.get()};
        for (size_t i = 0; i < datetime_values.size(); i++) {
            agg_function->add(place, column, i, arena);
        }

        // Get result by inserting into a column
        auto result_column = ColumnDateTime::create();
        agg_function->insert_result_into(place, *result_column);
        auto result = result_column->get_element(0).to_datetime_int64();
        EXPECT_EQ(result, 20240801220000LL); // Maximum datetime
        agg_function->destroy(place);
    }
}

TEST(AggTest, date_replace_test) {
    Arena arena;
    auto column_date = ColumnDate::create();

    // Insert Date values (stored as Int64)
    std::vector<int64_t> date_values = {100, 200, 300, 400, 500};

    for (auto val : date_values) {
        column_date->insert_data(reinterpret_cast<const char*>(&val), sizeof(int64_t));
    }

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_replace_reader_load(factory);
    DataTypePtr data_type = std::make_shared<DataTypeDate>();
    DataTypes data_types = {data_type};
    auto agg_function = factory.get("replace_load", data_types, data_type, false, -1);

    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    const IColumn* column[1] = {column_date.get()};
    for (size_t i = 0; i < date_values.size(); i++) {
        agg_function->add(place, column, i, arena);
    }

    // REPLACE should return the last value
    auto result_column = ColumnDate::create();
    agg_function->insert_result_into(place, *result_column);
    auto result = binary_cast<VecDateTimeValue, int64_t>(result_column->get_element(0));
    EXPECT_EQ(result, 500LL);
    agg_function->destroy(place);
}

TEST(AggTest, datetime_replace_if_not_null_test) {
    Arena arena;
    auto column_datetime = ColumnDateTime::create();
    auto null_map = ColumnUInt8::create();

    // Insert DateTime values with some nulls (stored as Int64 in YYYYMMDDHHmmss format)
    std::vector<int64_t> datetime_values = {20230101120000LL, 20230615093000LL, 20220315180000LL,
                                            20240801220000LL, 20230301060000LL};

    std::vector<uint8_t> nulls = {0, 1, 0, 0, 0}; // Second value is null

    for (auto val : datetime_values) {
        column_datetime->insert_data(reinterpret_cast<const char*>(&val), sizeof(int64_t));
    }

    for (auto null : nulls) {
        null_map->insert_data(reinterpret_cast<const char*>(&null), sizeof(uint8_t));
    }

    auto nullable_column = ColumnNullable::create(std::move(column_datetime), std::move(null_map));

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_replace_reader_load(factory);
    DataTypePtr data_type = make_nullable(std::make_shared<DataTypeDateTime>());
    DataTypes data_types = {data_type};
    auto agg_function = factory.get("replace_if_not_null_load", data_types, data_type, true, -1);

    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    const IColumn* column[1] = {nullable_column.get()};
    for (size_t i = 0; i < datetime_values.size(); i++) {
        agg_function->add(place, column, i, arena);
    }

    // REPLACE_IF_NOT_NULL should return the last non-null value
    // Need to use nullable column for result since input is nullable
    auto result_nested_column = ColumnDateTime::create();
    auto result_null_map = ColumnUInt8::create();
    auto result_column =
            ColumnNullable::create(std::move(result_nested_column), std::move(result_null_map));
    agg_function->insert_result_into(place, *result_column);

    // Get the nested column and read the value
    const auto& nested_col = assert_cast<const ColumnDateTime&>(result_column->get_nested_column());
    auto result = binary_cast<VecDateTimeValue, int64_t>(nested_col.get_element(0));
    EXPECT_EQ(result, 20230301060000LL); // Last value
    agg_function->destroy(place);
}

} // namespace doris
