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

#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "testutil/function_utils.h"

namespace doris {
using namespace ut_type;

TEST(FunctionRegexpPositionTest, trino_cases_two_three_four_args) {
    const InputTypeSet two_args = {{PrimitiveType::TYPE_VARCHAR}, {PrimitiveType::TYPE_VARCHAR}};
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", two_args,
                         {{{std::string("a.b:c;d"), std::string("[.:;]")}, int32_t(2)},
                          {{std::string("a.b:c;d"), std::string("\\.")}, int32_t(2)},
                          {{std::string("a.b:c;d"), std::string(":")}, int32_t(4)},
                          {{std::string("a,b,c"), std::string(",")}, int32_t(2)},
                          {{std::string("a1b2c3d"), std::string("\\d")}, int32_t(2)},
                          {{std::string("a1b2c3d"), std::string("")}, int32_t(1)},
                          {{std::string("9102, say good bye"), std::string("\\s*[a-z]+\\s*")},
                           int32_t(6)},
                          {{std::string(""), std::string(", ")}, int32_t(-1)},
                          {{std::string("abc"), std::string("^a")}, int32_t(1)},
                          {{std::string("abc"), std::string("z")}, int32_t(-1)},
                          {{std::string("行成于思str而毁123于随"), std::string("于")}, int32_t(3)}})
                         .ok()));

    const InputTypeSet three_args = {{PrimitiveType::TYPE_VARCHAR},
                                     {PrimitiveType::TYPE_VARCHAR},
                                     {PrimitiveType::TYPE_INT}};
    EXPECT_TRUE(
            (check_function<DataTypeInt32, true>(
                     "regexp_position", three_args,
                     {{{std::string("a,b,c"), std::string(","), int32_t(3)}, int32_t(4)},
                      {{std::string("a1b2c3d"), std::string("\\d"), int32_t(5)}, int32_t(6)},
                      {{std::string("scatter cat"), std::string("\\bcat"), int32_t(2)}, int32_t(9)},
                      {{std::string("abc"), std::string("^b"), int32_t(2)}, int32_t(-1)},
                      {{std::string("a1b2c3d"), std::string(""), int32_t(2)}, int32_t(2)},
                      {{std::string("行成于思str而毁123于随"), std::string("于"), int32_t(3)},
                       int32_t(3)},
                      {{std::string(""), std::string(", "), int32_t(4)}, int32_t(-1)},
                      {{std::string("a,b,c"), std::string(","), int32_t(1000)}, int32_t(-1)},
                      {{std::string("a,b,c"), std::string(","), int32_t(8)}, int32_t(-1)},
                      {{std::string("a,b,c"), std::string(","), int32_t(2)}, int32_t(2)},
                      {{std::string("有朋$%X自9远方来"), std::string("\\d"), int32_t(7)},
                       int32_t(7)},
                      {{std::string("有朋$%X自9远方9来"), std::string("来"), int32_t(999)},
                       int32_t(-1)},
                      {{std::string("natasha, 9102, miss you"), std::string("\\s*[a-z]+\\s*"),
                        int32_t(10)},
                       int32_t(15)}})
                     .ok()));

    const InputTypeSet four_args = {{PrimitiveType::TYPE_VARCHAR},
                                    {PrimitiveType::TYPE_VARCHAR},
                                    {PrimitiveType::TYPE_INT},
                                    {PrimitiveType::TYPE_INT}};
    EXPECT_TRUE(
            (check_function<DataTypeInt32, true>(
                     "regexp_position", four_args,
                     {{{std::string("a1b2c3d4e"), std::string("\\d"), int32_t(4), int32_t(2)},
                       int32_t(6)},
                      {{std::string("a1b2c3d"), std::string("\\d"), int32_t(4), int32_t(3)},
                       int32_t(-1)},
                      {{std::string("a1b2c3d"), std::string(""), int32_t(2), int32_t(2)},
                       int32_t(3)},
                      {{std::string("a1b2c3d"), std::string(""), int32_t(2), int32_t(6)},
                       int32_t(7)},
                      {{std::string("a1b2c3d"), std::string(""), int32_t(2), int32_t(7)},
                       int32_t(8)},
                      {{std::string("a1b2c3d"), std::string(""), int32_t(2), int32_t(8)},
                       int32_t(-1)},
                      {{std::string("行成于思str而毁123于随"), std::string("于"), int32_t(3),
                        int32_t(2)},
                       int32_t(13)},
                      {{std::string("行成于思str而毁123于随"), std::string(""), int32_t(3),
                        int32_t(2)},
                       int32_t(4)},
                      {{std::string("行成于思str而毁123于随"), std::string(""), int32_t(3),
                        int32_t(1)},
                       int32_t(3)},
                      {{std::string(""), std::string(", "), int32_t(4), int32_t(2)}, int32_t(-1)},
                      {{std::string("有朋$%X自9远方9来"), std::string("\\d"), int32_t(10),
                        int32_t(1)},
                       int32_t(10)},
                      {{std::string("有朋$%X自9远方9来"), std::string("\\d"), int32_t(10),
                        int32_t(2)},
                       int32_t(-1)},
                      {{std::string("natasha, 9102, miss you"), std::string("\\s"), int32_t(10),
                        int32_t(2)},
                       int32_t(20)}})
                     .ok()));
}

TEST(FunctionRegexpPositionTest, const_and_null_arguments) {
    const InputTypeSet const_pattern = {{PrimitiveType::TYPE_VARCHAR},
                                        {Consted {PrimitiveType::TYPE_VARCHAR}}};
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", const_pattern,
                         {{{std::string("a1b2c3d"), std::string("\\d")}, int32_t(2)}})
                         .ok()));
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", const_pattern,
                         {{{std::string("a1b2c3d"), std::string("")}, int32_t(1)}})
                         .ok()));
    EXPECT_TRUE((check_function<DataTypeInt32, true>("regexp_position", const_pattern,
                                                     {{{std::string("a1b2c3d"), Null()}, Null()}})
                         .ok()));

    const InputTypeSet four_args = {{PrimitiveType::TYPE_VARCHAR},
                                    {Consted {PrimitiveType::TYPE_VARCHAR}},
                                    {PrimitiveType::TYPE_INT},
                                    {PrimitiveType::TYPE_INT}};
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", four_args,
                         {{{std::string("a1b2c3d4e"), std::string("\\d"), int32_t(4), int32_t(2)},
                           int32_t(6)}})
                         .ok()));

    // NULL source / pattern / start / occurrence rows produce NULL, non-NULL rows are unaffected.
    EXPECT_TRUE(
            (check_function<DataTypeInt32, true>(
                     "regexp_position",
                     {{PrimitiveType::TYPE_VARCHAR},
                      {PrimitiveType::TYPE_VARCHAR},
                      {PrimitiveType::TYPE_INT},
                      {PrimitiveType::TYPE_INT}},
                     {{{Null(), std::string("\\d"), int32_t(1), int32_t(1)}, Null()},
                      {{std::string("a1b2c3d"), Null(), int32_t(1), int32_t(1)}, Null()},
                      {{std::string("a1b2c3d"), std::string("\\d"), Null(), int32_t(1)}, Null()},
                      {{std::string("a1b2c3d"), std::string("\\d"), int32_t(1), Null()}, Null()},
                      {{std::string("a1b2c3d"), std::string("\\d"), int32_t(2), int32_t(2)},
                       int32_t(4)}})
                     .ok()));

    // Constant NULL source makes the whole result NULL.
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position",
                         {{Consted {PrimitiveType::TYPE_VARCHAR}}, {PrimitiveType::TYPE_VARCHAR}},
                         {{{Null(), std::string("\\d")}, Null()}})
                         .ok()));
}

TEST(FunctionRegexpPositionTest, non_nullable_arguments) {
    const InputTypeSet not_null_args = {{Notnull {PrimitiveType::TYPE_VARCHAR}},
                                        {Notnull {PrimitiveType::TYPE_VARCHAR}}};
    EXPECT_TRUE((check_function<DataTypeInt32, false>(
                         "regexp_position", not_null_args,
                         {{{std::string("abcabc"), std::string("b")}, int32_t(2)},
                          {{std::string("abc"), std::string("z")}, int32_t(-1)}})
                         .ok()));
}

TEST(FunctionRegexpPositionTest, column_pattern_compiled_per_row) {
    const InputTypeSet three_args = {{PrimitiveType::TYPE_VARCHAR},
                                     {PrimitiveType::TYPE_VARCHAR},
                                     {PrimitiveType::TYPE_INT}};
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", three_args,
                         {{{std::string("a1b2c3d"), std::string("\\d"), int32_t(1)}, int32_t(2)},
                          {{std::string("a1b2c3d"), std::string("c"), int32_t(1)}, int32_t(5)},
                          {{std::string("abc"), std::string("z"), int32_t(1)}, int32_t(-1)}})
                         .ok()));
}

TEST(FunctionRegexpPositionTest, invalid_arguments) {
    const InputTypeSet two_args = {{PrimitiveType::TYPE_VARCHAR}, {PrimitiveType::TYPE_VARCHAR}};
    const InputTypeSet three_args = {{PrimitiveType::TYPE_VARCHAR},
                                     {PrimitiveType::TYPE_VARCHAR},
                                     {PrimitiveType::TYPE_INT}};
    const InputTypeSet four_args = {{PrimitiveType::TYPE_VARCHAR},
                                    {PrimitiveType::TYPE_VARCHAR},
                                    {PrimitiveType::TYPE_INT},
                                    {PrimitiveType::TYPE_INT}};

    auto expect_error = [](const std::string& func_name, const InputTypeSet& types,
                           const DataSet& data, const std::string& expected_message) {
        Status st = check_function<DataTypeInt32, true>(func_name, types, data, -1, -1, true);
        EXPECT_FALSE(st.ok());
        EXPECT_NE(st.to_string().find(expected_message), std::string::npos) << st;
    };

    const std::string start_error = "start position cannot be smaller than 1";
    const std::string occurrence_error = "occurrence cannot be smaller than 1";

    expect_error("regexp_position", three_args,
                 {{{std::string("abc"), std::string("b"), int32_t(0)}, int32_t(0)}}, start_error);
    expect_error("regexp_position", three_args,
                 {{{std::string("abc"), std::string("b"), int32_t(-1)}, int32_t(0)}}, start_error);
    expect_error("regexp_position", three_args,
                 {{{std::string("abc"), std::string("b"), std::numeric_limits<int32_t>::min()},
                   int32_t(0)}},
                 start_error);
    expect_error("regexp_position", four_args,
                 {{{std::string("abc"), std::string("b"), int32_t(1), int32_t(0)}, int32_t(0)}},
                 occurrence_error);
    expect_error("regexp_position", four_args,
                 {{{std::string("abc"), std::string("b"), int32_t(1), int32_t(-1)}, int32_t(0)}},
                 occurrence_error);

    expect_error("regexp_position", two_args,
                 {{{std::string("abc"), std::string("(")}, int32_t(0)}},
                 "Could not compile regexp pattern");
    expect_error("regexp_position",
                 {{PrimitiveType::TYPE_VARCHAR}, {Consted {PrimitiveType::TYPE_VARCHAR}}},
                 {{{std::string("abc"), std::string("(")}, int32_t(0)}},
                 "Could not compile regexp pattern");
}

TEST(FunctionRegexpPositionTest, dot_does_not_match_newline_by_default) {
    // Trino RE2J leaves DOT_NL off: `.` skips a literal '\n' unless the pattern enables it with `(?s)`.
    const std::string source = "\na";
    const std::string dot = ".";
    const std::string dot_all = "(?s).";
    const std::string no_dot_all = "(?-s).";

    const InputTypeSet const_pattern = {{PrimitiveType::TYPE_VARCHAR},
                                        {Consted {PrimitiveType::TYPE_VARCHAR}}};
    EXPECT_TRUE((check_function<DataTypeInt32, true>("regexp_position", const_pattern,
                                                     {{{source, dot}, int32_t(2)}})
                         .ok()));
    EXPECT_TRUE((check_function<DataTypeInt32, true>("regexp_position", const_pattern,
                                                     {{{source, dot_all}, int32_t(1)}})
                         .ok()));
    EXPECT_TRUE((check_function<DataTypeInt32, true>("regexp_position", const_pattern,
                                                     {{{source, no_dot_all}, int32_t(2)}})
                         .ok()));

    const InputTypeSet const_pattern_four_args = {{PrimitiveType::TYPE_VARCHAR},
                                                  {Consted {PrimitiveType::TYPE_VARCHAR}},
                                                  {PrimitiveType::TYPE_INT},
                                                  {PrimitiveType::TYPE_INT}};
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", const_pattern_four_args,
                         {{{source, dot, int32_t(1), int32_t(2)}, int32_t(-1)}})
                         .ok()));
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", const_pattern_four_args,
                         {{{source, dot_all, int32_t(1), int32_t(2)}, int32_t(2)}})
                         .ok()));
    EXPECT_TRUE((check_function<DataTypeInt32, true>(
                         "regexp_position", const_pattern_four_args,
                         {{{source, no_dot_all, int32_t(1), int32_t(2)}, int32_t(-1)}})
                         .ok()));

    // Column pattern path: patterns come from a non-constant column and are compiled per row.
    const InputTypeSet column_pattern = {{Notnull {PrimitiveType::TYPE_VARCHAR}},
                                         {Notnull {PrimitiveType::TYPE_VARCHAR}}};
    EXPECT_TRUE((check_function<DataTypeInt32, false>("regexp_position", column_pattern,
                                                      {{{source, dot}, int32_t(2)},
                                                       {{source, dot_all}, int32_t(1)},
                                                       {{source, no_dot_all}, int32_t(2)}})
                         .ok()));

    const InputTypeSet column_pattern_four_args = {{Notnull {PrimitiveType::TYPE_VARCHAR}},
                                                   {Notnull {PrimitiveType::TYPE_VARCHAR}},
                                                   {Notnull {PrimitiveType::TYPE_INT}},
                                                   {Notnull {PrimitiveType::TYPE_INT}}};
    EXPECT_TRUE((check_function<DataTypeInt32, false>(
                         "regexp_position", column_pattern_four_args,
                         {{{source, dot, int32_t(1), int32_t(2)}, int32_t(-1)},
                          {{source, dot_all, int32_t(1), int32_t(2)}, int32_t(2)},
                          {{source, no_dot_all, int32_t(1), int32_t(2)}, int32_t(-1)}})
                         .ok()));
}

TEST(FunctionRegexpPositionTest, per_block_const_pattern_not_cached) {
    const auto type = make_nullable(std::make_shared<DataTypeString>());
    const auto ret_type = make_nullable(std::make_shared<DataTypeInt32>());

    Block resolve_block;
    resolve_block.insert(
            {type->create_column_const(1, Field::create_field<TYPE_STRING>(std::string("a"))), type,
             "source"});
    resolve_block.insert(
            {type->create_column_const(1, Field::create_field<TYPE_STRING>(std::string("b"))), type,
             "pattern"});
    ColumnNumbers arguments = {0, 1};
    DataTypes arg_types = {type, type};
    auto function = SimpleFunctionFactory::instance().get_function(
            "regexp_position", resolve_block.get_columns_with_type_and_name(), ret_type);
    ASSERT_NE(function, nullptr);

    FunctionUtils function_utils(ret_type, arg_types, false);
    auto* context = function_utils.get_fn_ctx();
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());

    auto run_block = [&](const std::string& pattern, const std::vector<std::string>& sources,
                         const std::vector<int32_t>& expected) {
        const size_t row_count = sources.size();
        auto source_column = type->create_column();
        for (const auto& source : sources) {
            ASSERT_TRUE(insert_cell(source_column, type, std::string(source)));
        }
        Block block;
        block.insert({std::move(source_column), type, "source"});
        block.insert({type->create_column_const(
                              row_count, Field::create_field<TYPE_STRING>(std::string(pattern))),
                      type, "pattern"});
        block.insert({nullptr, ret_type, "result"});
        ASSERT_TRUE(function->execute(context, block, arguments, 2, row_count).ok());
        ColumnPtr result = block.get_by_position(2).column->convert_to_full_column_if_const();
        const auto& nullable = assert_cast<const ColumnNullable&>(*result);
        const auto& data = assert_cast<const ColumnInt32&>(nullable.get_nested_column()).get_data();
        ASSERT_EQ(row_count, data.size());
        for (size_t row = 0; row < row_count; ++row) {
            EXPECT_EQ(expected[row], data[row]) << "row " << row << ", pattern " << pattern;
        }
    };

    run_block("\\d", {"a1b2c3d", "abc"}, {2, -1});
    run_block("c", {"a1b2c3d", "abc"}, {5, 3});

    static_cast<void>(function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL));
    static_cast<void>(
            function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
}

} // namespace doris
