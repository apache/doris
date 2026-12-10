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

#include "exprs/function/array/function_array_push.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/types.h"
#include "exprs/function/function.h"

namespace doris {

namespace {

struct PushBackTraits {
    static constexpr auto name = "array_pushback";
    static constexpr bool is_front = false;
};

struct PushFrontTraits {
    static constexpr auto name = "array_pushfront";
    static constexpr bool is_front = true;
};

using PushBack = FunctionArrayPush<PushBackTraits>;
using PushFront = FunctionArrayPush<PushFrontTraits>;

struct ArrayRow {
    std::vector<std::optional<Int32>> values;
    bool is_null = false;
};

struct ExpectedRow {
    bool is_null = false;
    std::vector<std::optional<Int32>> values;
};

struct PushResult {
    DataTypePtr type;
    ColumnPtr column;
};

DataTypePtr int_type() {
    return std::make_shared<DataTypeInt32>();
}

DataTypePtr array_type(DataTypePtr nested) {
    return std::make_shared<DataTypeArray>(std::move(nested));
}

ColumnPtr make_array_column(const std::vector<ArrayRow>& rows, bool nested_nullable,
                            bool outer_nullable) {
    auto data = ColumnInt32::create();
    auto nested_null_map = ColumnUInt8::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    size_t offset = 0;
    for (const auto& row : rows) {
        for (const auto& value : row.values) {
            data->get_data().push_back(value.value_or(0));
            nested_null_map->get_data().push_back(nested_nullable && !value.has_value() ? UInt8(1)
                                                                                        : UInt8(0));
        }
        offset += row.values.size();
        offsets->get_data().push_back(static_cast<Int64>(offset));
    }
    auto nested = ColumnNullable::create(std::move(data), std::move(nested_null_map));
    auto array = ColumnArray::create(std::move(nested), std::move(offsets));
    if (!outer_nullable) {
        return array;
    }
    auto outer_null_map = ColumnUInt8::create();
    for (const auto& row : rows) {
        outer_null_map->get_data().push_back(row.is_null ? UInt8(1) : UInt8(0));
    }
    return ColumnNullable::create(std::move(array), std::move(outer_null_map));
}

ColumnPtr make_values_column(const std::vector<std::optional<Int32>>& values, bool nullable) {
    auto data = ColumnInt32::create();
    auto null_map = ColumnUInt8::create();
    for (const auto& value : values) {
        data->get_data().push_back(value.value_or(0));
        null_map->get_data().push_back(value.has_value() ? UInt8(0) : UInt8(1));
    }
    if (nullable) {
        return ColumnNullable::create(std::move(data), std::move(null_map));
    }
    return std::move(data);
}

ColumnPtr make_const_int32_column(Int32 value, size_t rows) {
    auto data = ColumnInt32::create();
    data->get_data().push_back(value);
    return ColumnConst::create(std::move(data), rows);
}

template <typename Function>
PushResult run_push(const Function& func, ColumnPtr src, DataTypePtr src_type, ColumnPtr right,
                    DataTypePtr right_type, size_t rows) {
    auto result_type = func.get_return_type_impl({src_type, right_type});
    Block block;
    block.insert({src, src_type, "src"});
    block.insert({right, right_type, "right"});
    block.insert({nullptr, result_type, "result"});
    auto status = func.execute_impl(nullptr, block, {0, 1}, 2, rows);
    EXPECT_TRUE(status.ok());
    if (!status.ok()) {
        return {result_type, nullptr};
    }
    return {result_type, block.get_by_position(2).column};
}

void assert_type(const DataTypePtr& actual, const DataTypePtr& expected) {
    ASSERT_NE(actual, nullptr);
    EXPECT_TRUE(actual->equals(*expected)) << actual->get_name() << " != " << expected->get_name();
}

void assert_result(const PushResult& result, const DataTypePtr& expected_type, size_t rows,
                   bool nested_nullable, const std::vector<ExpectedRow>& expected) {
    ASSERT_TRUE(result.column);
    assert_type(result.type, expected_type);
    ASSERT_EQ(result.column->size(), rows);
    const auto& outer = assert_cast<const ColumnNullable&>(*result.column);
    const auto& outer_null_map = outer.get_null_map_data();
    ASSERT_EQ(outer_null_map.size(), rows);
    const auto& array_col = assert_cast<const ColumnArray&>(outer.get_nested_column());
    const auto& offsets = array_col.get_offsets();
    ASSERT_EQ(offsets.size(), rows);

    const auto& nested = assert_cast<const ColumnNullable&>(array_col.get_data());
    const UInt8* nested_null_map = nested.get_null_map_data().data();
    const auto* data = &assert_cast<const ColumnInt32&>(nested.get_nested_column());

    size_t total = 0;
    for (size_t i = 0; i < rows; ++i) {
        EXPECT_EQ(outer_null_map[i], expected[i].is_null ? UInt8(1) : UInt8(0)) << "row " << i;
        const size_t begin = i == 0 ? 0 : static_cast<size_t>(offsets[i - 1]);
        const size_t len = static_cast<size_t>(offsets[i]) - begin;
        ASSERT_EQ(len, expected[i].values.size()) << "row " << i;
        for (size_t j = 0; j < len; ++j) {
            const size_t pos = begin + j;
            EXPECT_EQ(data->get_element(pos), expected[i].values[j].value_or(0))
                    << "row " << i << " element " << j;
            if (nested_null_map) {
                EXPECT_EQ(
                        nested_null_map[pos],
                        nested_nullable && !expected[i].values[j].has_value() ? UInt8(1) : UInt8(0))
                        << "row " << i << " element " << j;
            }
        }
        total += len;
    }
    EXPECT_EQ(data->size(), total);
    if (nested_null_map) {
        EXPECT_EQ(array_col.get_data().size(), total);
    }
}

} // namespace

// Same array pushed at both ends to check element order.
TEST(function_array_push_test, front_and_back_order) {
    PushBack back;
    PushFront front;
    std::vector<ArrayRow> rows = {{{Int32(10), Int32(20), Int32(30), Int32(40)}, false}};
    auto src = make_array_column(rows, false, false);
    auto src_type = array_type(int_type());
    auto right = make_values_column({Int32(99)}, false);
    auto right_type = int_type();
    auto expected_type = make_nullable(src_type);

    auto back_result = run_push(back, src, src_type, right, right_type, 1);
    assert_result(back_result, expected_type, 1, false,
                  {ExpectedRow {false, {Int32(10), Int32(20), Int32(30), Int32(40), Int32(99)}}});

    auto front_result = run_push(front, src, src_type, right, right_type, 1);
    assert_result(front_result, expected_type, 1, false,
                  {ExpectedRow {false, {Int32(99), Int32(10), Int32(20), Int32(30), Int32(40)}}});
}

// Constant array source with a non-constant right column.
TEST(function_array_push_test, const_array_source_repeated_rows) {
    constexpr size_t rows_count = 4;
    PushBack back;
    PushFront front;
    auto data = ColumnInt32::create();
    for (Int32 value : {Int32(1), Int32(2), Int32(3)}) {
        data->get_data().push_back(value);
    }
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().push_back(3);
    auto nested_null_map = ColumnUInt8::create(data->size(), 0);
    auto nested = ColumnNullable::create(std::move(data), std::move(nested_null_map));
    ColumnPtr src = ColumnConst::create(ColumnArray::create(std::move(nested), std::move(offsets)),
                                        rows_count);
    auto src_type = array_type(int_type());
    auto right = make_values_column({Int32(10), Int32(20), Int32(30), Int32(40)}, false);
    auto right_type = int_type();
    auto expected_type = make_nullable(src_type);

    std::vector<ExpectedRow> back_expected;
    std::vector<ExpectedRow> front_expected;
    for (Int32 value : {Int32(10), Int32(20), Int32(30), Int32(40)}) {
        back_expected.push_back({false, {Int32(1), Int32(2), Int32(3), value}});
        front_expected.push_back({false, {value, Int32(1), Int32(2), Int32(3)}});
    }

    assert_result(run_push(back, src, src_type, right, right_type, rows_count), expected_type,
                  rows_count, false, back_expected);
    assert_result(run_push(front, src, src_type, right, right_type, rows_count), expected_type,
                  rows_count, false, front_expected);
}

// Constant null array source stays null for all rows.
TEST(function_array_push_test, const_null_array_source_with_many_rows) {
    constexpr size_t rows_count = 16;
    PushBack back;
    PushFront front;
    auto data = ColumnInt32::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().push_back(0);
    auto nested = ColumnNullable::create(std::move(data), ColumnUInt8::create());
    auto array = ColumnArray::create(std::move(nested), std::move(offsets));
    auto null_map = ColumnUInt8::create(1, 1);
    ColumnPtr src = ColumnConst::create(
            ColumnNullable::create(std::move(array), std::move(null_map)), rows_count);
    auto src_type = make_nullable(array_type(int_type()));
    auto right = make_values_column(
            {Int32(0), Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6), Int32(7),
             Int32(8), Int32(9), Int32(10), Int32(11), Int32(12), Int32(13), Int32(14), Int32(15)},
            false);
    auto right_type = int_type();
    auto expected_type = make_nullable(array_type(int_type()));
    std::vector<ExpectedRow> expected(rows_count);
    for (auto& row : expected) {
        row.is_null = true;
    }

    assert_result(run_push(back, src, src_type, right, right_type, rows_count), expected_type,
                  rows_count, false, expected);
    assert_result(run_push(front, src, src_type, right, right_type, rows_count), expected_type,
                  rows_count, false, expected);
}

// Constant right value with arrays of different lengths, including empty arrays.
TEST(function_array_push_test, const_right_value_with_varying_arrays) {
    PushBack back;
    PushFront front;
    std::vector<ArrayRow> rows = {{{Int32(1)}, false},
                                  {{Int32(2), Int32(3)}, false},
                                  {{}, false},
                                  {{Int32(4), Int32(5), Int32(6)}, false}};
    auto src = make_array_column(rows, false, false);
    auto src_type = array_type(int_type());
    auto right = make_const_int32_column(77, rows.size());
    auto right_type = int_type();
    auto expected_type = make_nullable(src_type);

    std::vector<ExpectedRow> back_expected = {{false, {Int32(1), Int32(77)}},
                                              {false, {Int32(2), Int32(3), Int32(77)}},
                                              {false, {Int32(77)}},
                                              {false, {Int32(4), Int32(5), Int32(6), Int32(77)}}};
    std::vector<ExpectedRow> front_expected = {{false, {Int32(77), Int32(1)}},
                                               {false, {Int32(77), Int32(2), Int32(3)}},
                                               {false, {Int32(77)}},
                                               {false, {Int32(77), Int32(4), Int32(5), Int32(6)}}};

    assert_result(run_push(back, src, src_type, right, right_type, rows.size()), expected_type,
                  rows.size(), false, back_expected);
    assert_result(run_push(front, src, src_type, right, right_type, rows.size()), expected_type,
                  rows.size(), false, front_expected);
}

// Nulls inside the array are preserved along with the appended value.
TEST(function_array_push_test, nested_nullable_values_preserve_null_map) {
    PushBack back;
    std::vector<ArrayRow> rows = {{{Int32(1), std::nullopt, Int32(3)}, false},
                                  {{std::nullopt, Int32(2)}, false}};
    auto src = make_array_column(rows, true, false);
    auto src_type = array_type(make_nullable(int_type()));
    auto right = make_values_column({Int32(9), Int32(9)}, true);
    auto right_type = make_nullable(int_type());
    auto expected_type = make_nullable(src_type);

    assert_result(run_push(back, src, src_type, right, right_type, rows.size()), expected_type,
                  rows.size(), true,
                  {{false, {Int32(1), std::nullopt, Int32(3), Int32(9)}},
                   {false, {std::nullopt, Int32(2), Int32(9)}}});
}

// A null array row propagates to the result.
TEST(function_array_push_test, nullable_outer_array_propagates_null) {
    PushFront front;
    std::vector<ArrayRow> rows = {{{Int32(1), Int32(2)}, false}, {{}, true}, {{Int32(3)}, false}};
    auto src = make_array_column(rows, false, true);
    auto src_type = make_nullable(array_type(int_type()));
    auto right = make_values_column({Int32(8), Int32(8), Int32(8)}, false);
    auto right_type = int_type();
    auto expected_type = src_type;

    assert_result(
            run_push(front, src, src_type, right, right_type, rows.size()), expected_type,
            rows.size(), false,
            {{false, {Int32(8), Int32(1), Int32(2)}}, {true, {}}, {false, {Int32(8), Int32(3)}}});
}

// Both the outer array and its elements can be null.
TEST(function_array_push_test, nullable_array_of_nullable_values) {
    PushBack back;
    std::vector<ArrayRow> rows = {
            {{Int32(1), std::nullopt}, false}, {{std::nullopt}, true}, {{}, false}};
    auto src = make_array_column(rows, true, true);
    auto src_type = make_nullable(array_type(make_nullable(int_type())));
    auto right = make_values_column({Int32(5), Int32(6), Int32(7)}, true);
    auto right_type = make_nullable(int_type());

    assert_result(run_push(back, src, src_type, right, right_type, rows.size()), src_type,
                  rows.size(), true,
                  {{false, {Int32(1), std::nullopt, Int32(5)}}, {true, {}}, {false, {Int32(7)}}});
}

// Pushing into empty arrays still advances the offsets.
TEST(function_array_push_test, empty_source_arrays_start_offsets_at_one) {
    PushBack back;
    std::vector<ArrayRow> rows = {{{}, false}, {{}, false}};
    auto src = make_array_column(rows, false, false);
    auto src_type = array_type(int_type());
    auto right = make_values_column({Int32(4), Int32(5)}, false);
    auto right_type = int_type();
    auto expected_type = make_nullable(src_type);

    assert_result(run_push(back, src, src_type, right, right_type, rows.size()), expected_type,
                  rows.size(), false, {{false, {Int32(4)}}, {false, {Int32(5)}}});
}

// The result is nullable and existing nullability is not wrapped twice.
TEST(function_array_push_test, return_type_deduction) {
    PushBack back;
    auto plain = array_type(int_type());
    auto outer_nullable = make_nullable(plain);
    auto nested_nullable = array_type(make_nullable(int_type()));

    assert_type(back.get_return_type_impl({plain, int_type()}), make_nullable(plain));
    assert_type(back.get_return_type_impl({outer_nullable, int_type()}), make_nullable(plain));
    assert_type(back.get_return_type_impl({nested_nullable, make_nullable(int_type())}),
                make_nullable(nested_nullable));
}

} // namespace doris
