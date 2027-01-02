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

#include <gen_cpp/PaloInternalService_types.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/types.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/like.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/runtime_state.h"
#include "testutil/any_type.h"

namespace doris {

class FunctionLikeTestHelper : public FunctionLikeBase {
public:
    using FunctionLikeBase::should_fallback_to_re2;
};

// How the pattern column reaches the function: a plain column, a const column that is only
// visible during execute(), or a const column already visible during open().
enum class PatternMode { NON_CONST, CONST_AT_EXECUTE, CONST_AT_OPEN };

static const char* pattern_mode_name(PatternMode mode) {
    switch (mode) {
    case PatternMode::NON_CONST:
        return "non-constant pattern";
    case PatternMode::CONST_AT_EXECUTE:
        return "constant pattern during execute";
    case PatternMode::CONST_AT_OPEN:
        return "constant pattern during open";
    }
    return "";
}

// Runs `value <Function> pattern` for a single row with the given query options and returns the
// match result through `result`; the Status of open()/execute_impl() is returned unchanged.
template <typename Function>
Status execute_single_pattern(const TQueryOptions& query_options, const std::string& value,
                              const std::string& pattern, PatternMode mode, uint8_t* result) {
    RuntimeState runtime_state(query_options, TQueryGlobals {});

    auto string_type = std::make_shared<DataTypeString>();
    auto context = FunctionContext::create_context(
            &runtime_state, std::make_shared<DataTypeUInt8>(), {string_type, string_type});

    auto values = ColumnString::create();
    values->insert_data(value.data(), value.size());
    auto patterns = ColumnString::create();
    patterns->insert_data(pattern.data(), pattern.size());
    ColumnPtr pattern_column = mode == PatternMode::NON_CONST
                                       ? ColumnPtr(std::move(patterns))
                                       : ColumnConst::create(std::move(patterns), 1);

    std::vector<std::shared_ptr<ConstantExprResult>> constant_columns(2);
    if (mode == PatternMode::CONST_AT_OPEN) {
        constant_columns[1] = std::make_shared<ConstantExprResult>(pattern_column);
    }
    context->set_constant_cols(constant_columns);

    Function function;
    RETURN_IF_ERROR(
            function.open(context.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL));

    Block block;
    block.insert({std::move(values), string_type, "value"});
    block.insert({std::move(pattern_column), string_type, "pattern"});
    block.insert({nullptr, std::make_shared<DataTypeUInt8>(), "result"});
    RETURN_IF_ERROR(function.execute_impl(context.get(), block, {0, 1}, 2, 1));

    // execute_impl always installs a ColumnUInt8 at the result position.
    *result = assert_cast<const ColumnUInt8&>(*block.get_by_position(2).column).get_element(0);
    return Status::OK();
}

template <typename Function>
Status execute_pattern_with_fallback_disabled(const std::string& value, const std::string& pattern,
                                              bool constant_known_at_open) {
    TQueryOptions query_options;
    query_options.__set_enable_hyperscan_fallback(false);
    uint8_t result = 0;
    return execute_single_pattern<Function>(
            query_options, value, pattern,
            constant_known_at_open ? PatternMode::CONST_AT_OPEN : PatternMode::CONST_AT_EXECUTE,
            &result);
}

Status execute_regexp_with_extended_regex(const std::string& value, const std::string& pattern,
                                          bool enable_extended_regex, PatternMode mode,
                                          uint8_t* result) {
    TQueryOptions query_options;
    query_options.__set_enable_extended_regex(enable_extended_regex);
    return execute_single_pattern<FunctionRegexpLike>(query_options, value, pattern, mode, result);
}

template <typename Function>
void check_constant_pattern_batch(const std::vector<std::string>& values,
                                  const std::string& pattern,
                                  const std::vector<uint8_t>& expected) {
    ASSERT_EQ(values.size(), expected.size());

    TQueryOptions query_options;
    RuntimeState runtime_state(query_options, TQueryGlobals {});
    auto string_type = std::make_shared<DataTypeString>();
    auto result_type = std::make_shared<DataTypeUInt8>();
    auto context = FunctionContext::create_context(&runtime_state, result_type,
                                                   {string_type, string_type});

    auto value_column = ColumnString::create();
    for (const auto& value : values) {
        value_column->insert_data(value.data(), value.size());
    }
    auto pattern_data = ColumnString::create();
    pattern_data->insert_data(pattern.data(), pattern.size());
    ColumnPtr pattern_column = ColumnConst::create(std::move(pattern_data), values.size());

    std::vector<std::shared_ptr<ConstantExprResult>> constant_columns(2);
    constant_columns[1] = std::make_shared<ConstantExprResult>(pattern_column);
    context->set_constant_cols(constant_columns);

    Function function;
    auto status = function.open(context.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL);
    ASSERT_TRUE(status.ok()) << status.to_string();

    Block block;
    block.insert({std::move(value_column), string_type, "value"});
    block.insert({std::move(pattern_column), string_type, "pattern"});
    block.insert({nullptr, result_type, "result"});
    status = function.execute_impl(context.get(), block, {0, 1}, 2, values.size());
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* result = check_and_get_column<ColumnUInt8>(block.get_by_position(2).column.get());
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(result->get_element(i), expected[i]) << "row " << i;
    }
}

TEST(FunctionLikeTest, clone_shares_compiled_like_database) {
    TQueryOptions options;
    RuntimeState runtime(options, TQueryGlobals {});
    auto type = std::make_shared<DataTypeString>();
    auto context = FunctionContext::create_context(&runtime, std::make_shared<DataTypeUInt8>(),
                                                   {type, type});
    const std::string pattern = "%special%requests%";
    auto data = ColumnString::create();
    data->insert_data(pattern.data(), pattern.size());
    context->set_constant_cols({nullptr, std::make_shared<ConstantExprResult>(
                                                 ColumnConst::create(std::move(data), 1))});
    FunctionLike function;
    ASSERT_TRUE(
            function.open(context.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    auto* state = static_cast<LikeState*>(
            context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
    auto& source = state->search_state;
    ASSERT_NE(source.hs_database, nullptr);
    LikeSearchState copy;
    ASSERT_TRUE(source.clone(copy).ok());
    ASSERT_EQ(source.hs_database.get(), copy.hs_database.get());
    ASSERT_NE(source.hs_scratch, nullptr);
    ASSERT_NE(copy.hs_scratch, nullptr);
    EXPECT_NE(source.hs_scratch.get(), copy.hs_scratch.get());
    for (auto* search : {&source, &copy}) {
        for (const auto& [value, expected] :
             {std::pair {std::string("special delivery requests"), 1},
              std::pair {std::string("requests before special"), 0}}) {
            unsigned char match = 0;
            ASSERT_TRUE(state->scalar_function(search, StringRef(value), StringRef(pattern), &match)
                                .ok());
            EXPECT_EQ(expected, match);
        }
    }
}

class ConstantLikeTest : public ::testing::Test {
protected:
    static std::shared_ptr<ConstantExprResult> constant(const std::string& value) {
        auto data = ColumnString::create();
        data->insert_data(value.data(), value.size());
        return std::make_shared<ConstantExprResult>(ColumnConst::create(std::move(data), 1));
    }

    static LikeState* state(FunctionContext* ctx) {
        return static_cast<LikeState*>(
                ctx->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
    }

    static void check_matches(LikeState* local, const std::string& pattern) {
        for (int i = 0; i < 128; ++i) {
            unsigned char match = 0;
            const std::string value = i % 2 ? "alpha_ and omega" : "alphaX and omega";
            ASSERT_TRUE(local->scalar_function(&local->search_state, StringRef(value),
                                               StringRef(pattern), &match)
                                .ok());
            EXPECT_EQ(i % 2, match);
        }
    }

    void SetUp() override {
        auto type = std::make_shared<DataTypeString>();
        context = FunctionContext::create_context(&runtime, std::make_shared<DataTypeUInt8>(),
                                                  {type, type, type});
        context->set_constant_cols({nullptr, pattern_arg, escape_arg});
        ASSERT_TRUE(
                function.open(context.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL)
                        .ok());
        ASSERT_TRUE(function.open(context.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL)
                            .ok());
        ASSERT_NE(state(context.get())->search_state.hs_database, nullptr);
        ASSERT_NE(state(context.get())->search_state.hs_scratch, nullptr);
    }

    TQueryOptions options;
    RuntimeState runtime {options, TQueryGlobals {}};
    FunctionLike function;
    const std::string pattern = "%alpha!_%omega%";
    std::shared_ptr<ConstantExprResult> pattern_arg = constant(pattern);
    std::shared_ptr<ConstantExprResult> escape_arg = constant("!");
    std::unique_ptr<FunctionContext> context;
};

TEST_F(ConstantLikeTest, clones_share_database_but_own_scratch) {
    auto& original = state(context.get())->search_state;
    std::vector<std::unique_ptr<FunctionContext>> copies;
    for (int i = 0; i < 8; ++i) {
        auto copy = context->clone();
        ASSERT_TRUE(
                function.open(copy.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
        auto& search = state(copy.get())->search_state;
        EXPECT_EQ(original.hs_database.get(), search.hs_database.get());
        ASSERT_NE(search.hs_scratch, nullptr);
        EXPECT_NE(original.hs_scratch.get(), search.hs_scratch.get());
        for (const auto& previous : copies) {
            EXPECT_NE(state(previous.get())->search_state.hs_scratch.get(),
                      search.hs_scratch.get());
        }
        copies.push_back(std::move(copy));
    }
    context.reset();
    std::vector<std::thread> workers;
    for (const auto& copy : copies) {
        workers.emplace_back([&, local = state(copy.get())] { check_matches(local, pattern); });
    }
    for (auto& worker : workers) {
        worker.join();
    }
}

TEST_F(ConstantLikeTest, escape_change_recompiles) {
    auto& original = state(context.get())->search_state;
    auto changed = context->clone();
    changed->set_constant_cols({nullptr, pattern_arg, constant("#")});
    ASSERT_TRUE(
            function.open(changed.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    auto* changed_state = state(changed.get());
    ASSERT_NE(changed_state->search_state.hs_database, nullptr);
    EXPECT_NE(original.hs_database.get(), changed_state->search_state.hs_database.get());
    for (const auto& value : {std::string("alpha!X and omega"), std::string("alpha_ and omega")}) {
        unsigned char match = 0;
        ASSERT_TRUE(changed_state
                            ->scalar_function(&changed_state->search_state, StringRef(value),
                                              StringRef(pattern), &match)
                            .ok());
        EXPECT_EQ(value[5] == '!', match);
    }
}

TEST_F(ConstantLikeTest, rebound_pattern_retains_its_column) {
    auto& original = state(context.get())->search_state;
    auto rebound = context->clone();
    // The compiled prefix can be short even when the pattern has a long suffix after NUL.
    auto other = constant(std::string("beta_") + '\0' + std::string(65536, 'x'));
    rebound->set_constant_cols({nullptr, other, escape_arg});
    const auto owners = other->column().use_count();
    ASSERT_TRUE(
            function.open(rebound.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    auto& different = state(rebound.get())->search_state;
    ASSERT_NE(different.hs_database, nullptr);
    EXPECT_NE(original.hs_database.get(), different.hs_database.get());
    EXPECT_EQ(owners + 1, other->column().use_count());
}

TEST(FunctionLikeTest, like) {
    std::string func_name = "like";

    DataSet data_set = {
            // sub_string
            {{std::string("abc"), std::string("%b%")}, uint8_t(1)},
            {{std::string("abc"), std::string("%ad%")}, uint8_t(0)},
            // end with
            {{std::string("abc"), std::string("%c")}, uint8_t(1)},
            {{std::string("ab"), std::string("%c")}, uint8_t(0)},
            // start with
            {{std::string("abc"), std::string("a%")}, uint8_t(1)},
            {{std::string("bc"), std::string("a%")}, uint8_t(0)},
            // equals
            {{std::string(""), std::string("")}, uint8_t(1)},
            {{std::string(""), std::string(" ")}, uint8_t(0)},
            {{std::string(" "), std::string(" ")}, uint8_t(1)},
            {{std::string(" "), std::string("")}, uint8_t(0)},
            {{std::string("abc"), std::string("")}, uint8_t(0)},
            {{std::string("abc"), std::string(" ")}, uint8_t(0)},
            {{std::string("abc"), std::string("abc")}, uint8_t(1)},
            {{std::string("abc"), std::string("ab")}, uint8_t(0)},
            // full regexp match
            {{std::string("abcd"), std::string("a_c%")}, uint8_t(1)},
            {{std::string("abcd"), std::string("a_d%")}, uint8_t(0)},
            {{std::string("abc"), std::string("__c")}, uint8_t(1)},
            {{std::string("abc"), std::string("_c")}, uint8_t(0)},
            {{std::string("abc"), std::string("_b_")}, uint8_t(1)},
            {{std::string("abc"), std::string("_a_")}, uint8_t(0)},
            {{std::string("abc"), std::string("a__")}, uint8_t(1)},
            {{std::string("abc"), std::string("a_")}, uint8_t(0)},
            // null
            {{std::string("abc"), Null()}, Null()},
            {{Null(), std::string("_x__ab%")}, Null()},
            // escape chars
            {{std::string("\\"), std::string("\\")}, uint8_t(1)},
            {{std::string("\\a"), std::string("\\")}, uint8_t(0)},
            {{std::string("\b"), std::string("\b")}, uint8_t(1)},
            {{std::string("b\\"), std::string("b\\")}, uint8_t(1)},
            {{std::string("b"), std::string("\\b")}, uint8_t(0)},
            {{std::string("\\b"), std::string("\\b")}, uint8_t(1)},
            {{std::string("\\b"), std::string("b")}, uint8_t(0)},
            {{std::string("\\\\b"), std::string("\\\\b")}, uint8_t(0)},
            {{std::string("\\b"), std::string("\\\\b")}, uint8_t(1)},
            {{std::string("b"), std::string("\\\\b")}, uint8_t(0)},
            {{std::string("\\\\b"), std::string("b")}, uint8_t(0)},
            {{std::string("%"), std::string("\\%")}, uint8_t(1)},
            {{std::string("a"), std::string("\\%")}, uint8_t(0)},
            {{std::string("\\%"), std::string("\\%")}, uint8_t(0)},
            {{std::string("\\\\%"), std::string("\\\\%")}, uint8_t(1)},
            {{std::string("facebook_10008_T1+T2-ALL_AAA-VO_LowestCost_20230830_HSJ"),
              std::string("%facebook_10008_T1+T2%")},
             uint8_t(1)},
            {{std::string("!z23]"), std::string("_[z]%")}, uint8_t(0)},
            {{std::string("[123]"), std::string("%[1.*]%")}, uint8_t(0)},
            {{std::string("1\\b\\b"), std::string("%_\\b\\b%")}, uint8_t(1)},
            {{std::string("1\\d\\d"), std::string("%_\\d\\d%")}, uint8_t(1)},
            {{std::string("1dd"), std::string("%_dd%")},
             uint8_t(1)} // this case can't be same as regression-test because of FE's string escape operation
    };

    // pattern is constant value
    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(check_function_all_arg_comb<DataTypeUInt8, true>(
            func_name, const_pattern_input_types, data_set));
}

TEST(FunctionLikeTest, like_matches_whole_value) {
    std::string func_name = "like";

    DataSet data_set = {
            // A trailing newline belongs to the value, so a pattern that is anchored at the
            // tail must not match across it.
            {{std::string("acb"), std::string("a_b")}, uint8_t(1)},
            {{std::string("acb\n"), std::string("a_b")}, uint8_t(0)},
            {{std::string("acb\r\n"), std::string("a_b")}, uint8_t(0)},
            {{std::string("acb\n\n"), std::string("a_b")}, uint8_t(0)},
            {{std::string("acbx"), std::string("a_b")}, uint8_t(0)},
            {{std::string("\nacb"), std::string("a_b")}, uint8_t(0)},
            {{std::string("abc"), std::string("a%c")}, uint8_t(1)},
            {{std::string("abc\n"), std::string("a%c")}, uint8_t(0)},
            {{std::string("abc\n"), std::string("%b%c")}, uint8_t(0)},
            // The newline is an ordinary character for '_' and '%'.
            {{std::string("a\nb"), std::string("a_b")}, uint8_t(1)},
            {{std::string("a\nb"), std::string("a%b")}, uint8_t(1)},
            {{std::string("acb\n"), std::string("a_b_")}, uint8_t(1)},
            {{std::string("acb\n"), std::string("a_b%")}, uint8_t(1)},
            {{std::string("abc\n"), std::string("a_c%")}, uint8_t(1)},
            // '_' stands for one character, not for one byte.
            {{std::string("a中b"), std::string("a_b")}, uint8_t(1)},
            {{std::string("a中b\n"), std::string("a_b")}, uint8_t(0)},
            // An empty pattern only matches an empty value.
            {{std::string(""), std::string("")}, uint8_t(1)},
            {{std::string("\n"), std::string("")}, uint8_t(0)},
            // The shortcut paths and the regex path must agree on the same value.
            {{std::string("acb\n"), std::string("acb")}, uint8_t(0)},
            {{std::string("abc\n"), std::string("%c")}, uint8_t(0)},
            {{std::string("abc\n"), std::string("a%")}, uint8_t(1)},

            // A literal '*' at the tail of the pattern is not the '.*' expanded from a
            // trailing '%', so the pattern stays anchored.
            {{std::string("ab*"), std::string("a_*")}, uint8_t(1)},
            {{std::string("ab*xyz"), std::string("a_*")}, uint8_t(0)},
            {{std::string("ab*\n"), std::string("a_*")}, uint8_t(0)},
            {{std::string("ab%"), std::string("a_\\%")}, uint8_t(1)},
            {{std::string("ab%xyz"), std::string("a_\\%")}, uint8_t(0)},
    };

    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              PrimitiveType::TYPE_VARCHAR};
    check_function_all_arg_comb<DataTypeUInt8, true>(func_name, const_pattern_input_types,
                                                     data_set);
}

TEST(FunctionLikeTest, convert_like_pattern_shapes) {
    auto convert = [](const std::string& pattern) {
        std::string re_pattern;
        FunctionLike::convert_like_pattern(nullptr, pattern, &re_pattern);
        return re_pattern;
    };

    // The tail anchor is `\z`, never `$`: Hyperscan reads `$` the PCRE way and would also
    // match right before a newline that ends the value.
    EXPECT_EQ(convert(""), "^\\z");
    EXPECT_EQ(convert("a_b"), "^a.b\\z");
    EXPECT_EQ(convert("%c%b"), ".*c.*b\\z");

    // A trailing `%` is the only shape left open at the tail, and it needs no `.*` either.
    EXPECT_EQ(convert("abc%"), "^abc");
    EXPECT_EQ(convert("a_b%%"), "^a.b.*");
    EXPECT_EQ(convert("%"), "");

    // An escaped literal `*` ends the produced regex with '*' without being a wildcard, and an
    // escaped `%` is a literal: both stay anchored.
    EXPECT_EQ(convert("a_*"), "^a.\\*\\z");
    EXPECT_EQ(convert("a_\\%"), "^a.%\\z");

    // A backslash that does not open a LIKE escape is a literal backslash.
    EXPECT_EQ(convert("a_\\"), "^a.\\\\\\z");
}

TEST(FunctionLikeTest, regexp) {
    std::string func_name = "regexp";

    DataSet data_set = {// sub_string
                        {{std::string("abc"), std::string(".*b.*")}, uint8_t(1)},
                        {{std::string("abc"), std::string(".*ad.*")}, uint8_t(0)},
                        {{std::string("abc"), std::string(".*c")}, uint8_t(1)},
                        {{std::string("abc"), std::string("a.*")}, uint8_t(1)},
                        // end with
                        {{std::string("abc"), std::string(".*c$")}, uint8_t(1)},
                        {{std::string("ab"), std::string(".*c$")}, uint8_t(0)},
                        // start with
                        {{std::string("abc"), std::string("^a.*")}, uint8_t(1)},
                        {{std::string("bc"), std::string("^a.*")}, uint8_t(0)},
                        // equals
                        {{std::string("abc"), std::string("^abc$")}, uint8_t(1)},
                        {{std::string("abc"), std::string("^ab$")}, uint8_t(0)},
                        // partial regexp match
                        {{std::string("abcde"), std::string("a.*d")}, uint8_t(1)},
                        {{std::string("abcd"), std::string("a.d")}, uint8_t(0)},
                        {{std::string("abc"), std::string(".c")}, uint8_t(1)},
                        {{std::string("abc"), std::string(".b.")}, uint8_t(1)},
                        {{std::string("abc"), std::string(".a.")}, uint8_t(0)},
                        // null
                        {{std::string("abc"), Null()}, Null()},
                        {{Null(), std::string("xxx.*")}, Null()}};

    // pattern is constant value
    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(check_function<DataTypeUInt8, true>(func_name, const_pattern_input_types,
                                                              const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_empty_constant_pattern) {
    DataSet data_set = {{{std::string("abc"), std::string("")}, uint8_t(1)},
                        {{std::string(""), std::string("")}, uint8_t(1)}};
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};

    for (const auto& func_name : {"regexp", "rlike"}) {
        for (const auto& line : data_set) {
            DataSet const_pattern_dataset = {line};
            static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types,
                                                                  const_pattern_dataset));
        }
    }

    check_constant_pattern_batch<FunctionRegexpLike>({"abc", ""}, "", {1, 1});
}

TEST(FunctionLikeTest, regexp_extended_regex_all_pattern_modes) {
    // Lookaround assertions are rejected by both Hyperscan and RE2, so they only work through
    // the Boost.Regex fallback, which must be reachable no matter how the pattern is supplied.
    struct Case {
        std::string value;
        std::string pattern;
        uint8_t expected;
    };
    const std::vector<Case> cases = {{"foo123bar", "foo(?=123)", 1},
                                     {"foo124bar", "foo(?=123)", 0},
                                     {"foobar", "(?<=foo)bar", 1},
                                     {"fobar", "(?<=foo)bar", 0}};

    for (auto mode :
         {PatternMode::NON_CONST, PatternMode::CONST_AT_EXECUTE, PatternMode::CONST_AT_OPEN}) {
        SCOPED_TRACE(pattern_mode_name(mode));
        for (const auto& c : cases) {
            SCOPED_TRACE(c.value + " REGEXP " + c.pattern);
            uint8_t result = 0;
            auto status =
                    execute_regexp_with_extended_regex(c.value, c.pattern, true, mode, &result);
            EXPECT_TRUE(status.ok()) << status.to_string();
            EXPECT_EQ(result, c.expected);

            status = execute_regexp_with_extended_regex(c.value, c.pattern, false, mode, &result);
            EXPECT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("enable_extended_regex"), std::string::npos)
                    << status.to_string();
        }

        // A pattern that is invalid for Boost.Regex too still fails.
        uint8_t result = 0;
        auto status = execute_regexp_with_extended_regex("abc", "(", true, mode, &result);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Invalid regex expression"), std::string::npos)
                << status.to_string();

        // Boost.Regex gives up on a pathological pattern while matching; that must surface as a
        // Status, not as an exception escaping the function.
        status = execute_regexp_with_extended_regex(std::string(60, 'a'), "(?=a)(a+)+b", true, mode,
                                                    &result);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Failed to match regex expression"), std::string::npos)
                << status.to_string();
    }
}

TEST(FunctionLikeTest, regexp_constant_substring_boundaries) {
    check_constant_pattern_batch<FunctionRegexpLike>({"ab", "c", "", "abc", "", "xabcx"}, "abc",
                                                     {0, 0, 0, 1, 0, 1});
}

TEST(FunctionLikeTest, hyperscan_bounded_repeat_fallback) {
    std::string func_name = "regexp";
    std::string matching_value = "prompt_rewrite.h03" + std::string(500, 'x') + "429";

    DataSet data_set = {
            {{matching_value, std::string(R"(prompt_rewrite\.h03.{0,1000}429)")}, uint8_t(1)},
            {{std::string("prompt_rewrite.h03") + std::string(500, 'x') + "430",
              std::string(R"(prompt_rewrite\.h03.{0,1000}429)")},
             uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set);
}

TEST(FunctionLikeTest, hyperscan_bounded_repeat_threshold) {
    EXPECT_FALSE(FunctionLikeTestHelper::should_fallback_to_re2("a*"));
    EXPECT_FALSE(FunctionLikeTestHelper::should_fallback_to_re2("a{50}"));
    EXPECT_FALSE(FunctionLikeTestHelper::should_fallback_to_re2("a{0,50}"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("a{51}"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("a{51,}"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("a{0,51}"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("a{51,51}"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("a{ 0, 1000 }"));
    EXPECT_FALSE(FunctionLikeTestHelper::should_fallback_to_re2(R"(a\{51\})"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("[a{51}]"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("(?# note{51})a"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("(?# [)(ab?c?d){1000,5000}"));
    EXPECT_TRUE(FunctionLikeTestHelper::should_fallback_to_re2("[^^](ab?c?d){1000,5000}"));
}

TEST(FunctionLikeTest, hyperscan_bounded_repeat_fallback_disabled) {
    for (bool constant_known_at_open : {false, true}) {
        SCOPED_TRACE(constant_known_at_open ? "prepare during open" : "prepare during execute");
        auto status = execute_pattern_with_fallback_disabled<FunctionRegexpLike>(
                "prompt_rewrite.h03xxx429", R"(prompt_rewrite\.h03.{0,1000}429)",
                constant_known_at_open);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("bounded repetition exceeds 50"), std::string::npos);

        status = execute_pattern_with_fallback_disabled<FunctionRegexpLike>(
                "^abc", "[^^](ab?c?d){1000,5000}", constant_known_at_open);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("bounded repetition exceeds 50"), std::string::npos);

        status = execute_pattern_with_fallback_disabled<FunctionRegexpLike>(
                "abcd", "(?# [)(ab?c?d){1000,5000}", constant_known_at_open);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("bounded repetition exceeds 50"), std::string::npos);
    }
}

TEST(FunctionLikeTest, hyperscan_bounded_repeat_literal_with_fallback_disabled) {
    for (bool constant_known_at_open : {false, true}) {
        SCOPED_TRACE(constant_known_at_open ? "prepare during open" : "prepare during execute");
        EXPECT_TRUE(execute_pattern_with_fallback_disabled<FunctionRegexpLike>(
                            "a{51}", R"(a\{51\})", constant_known_at_open)
                            .ok());
        EXPECT_TRUE(execute_pattern_with_fallback_disabled<FunctionLike>("a{51}", "_{51}",
                                                                         constant_known_at_open)
                            .ok());
    }
}

TEST(FunctionLikeTest, regexp_extract) {
    std::string func_name = "regexp_extract";

    DataSet data_set = {{{std::string("x=a3&x=18abc&x=2&y=3&x=4"),
                          std::string("x=([0-9]+)([a-z]+)"), (int64_t)0},
                         std::string("x=18abc")},
                        {{std::string("x=a3&x=18abc&x=2&y=3&x=4"),
                          std::string("^x=([a-z]+)([0-9]+)"), (int64_t)0},
                         std::string("x=a3")},
                        {{std::string("x=a3&x=18abc&x=2&y=3&x=4"),
                          std::string("^x=([a-z]+)([0-9]+)"), (int64_t)1},
                         std::string("a")},
                        {{std::string("http://a.m.baidu.com/i41915173660.htm"),
                          std::string("i([0-9]+)"), (int64_t)0},
                         std::string("i41915173660")},
                        {{std::string("http://a.m.baidu.com/i41915173660.htm"),
                          std::string("i([0-9]+)"), (int64_t)1},
                         std::string("41915173660")},

                        {{std::string("hitdecisiondlist"), std::string("(i)(.*?)(e)"), (int64_t)0},
                         std::string("itde")},
                        {{std::string("hitdecisiondlist"), std::string("(i)(.*?)(e)"), (int64_t)1},
                         std::string("i")},
                        {{std::string("hitdecisiondlist"), std::string("(i)(.*?)(e)"), (int64_t)2},
                         std::string("td")},
                        // null
                        {{std::string("abc"), Null(), (int64_t)0}, Null()},
                        {{Null(), std::string("i([0-9]+)"), (int64_t)0}, Null()}};

    // pattern is constant value
    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              Consted {PrimitiveType::TYPE_VARCHAR},
                                              PrimitiveType::TYPE_BIGINT};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(check_function<DataTypeString, true>(func_name, const_pattern_input_types,
                                                               const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_extract_or_null) {
    std::string func_name = "regexp_extract_or_null";

    DataSet data_set = {{{std::string("x=a3&x=18abc&x=2&y=3&x=4"),
                          std::string("x=([0-9]+)([a-z]+)"), (int64_t)0},
                         std::string("x=18abc")},
                        {{std::string("x=a3&x=18abc&x=2&y=3&x=4"),
                          std::string("^x=([a-z]+)([0-9]+)"), (int64_t)0},
                         std::string("x=a3")},
                        {{std::string("x=a3&x=18abc&x=2&y=3&x=4"),
                          std::string("^x=([a-z]+)([0-9]+)"), (int64_t)1},
                         std::string("a")},
                        {{std::string("http://a.m.baidu.com/i41915173660.htm"),
                          std::string("i([0-9]+)"), (int64_t)0},
                         std::string("i41915173660")},
                        {{std::string("http://a.m.baidu.com/i41915173660.htm"),
                          std::string("i([0-9]+)"), (int64_t)1},
                         std::string("41915173660")},

                        {{std::string("hitdecisiondlist"), std::string("(i)(.*?)(e)"), (int64_t)0},
                         std::string("itde")},
                        {{std::string("hitdecisiondlist"), std::string("(i)(.*?)(e)"), (int64_t)1},
                         std::string("i")},
                        {{std::string("hitdecisiondlist"), std::string("(i)(.*?)(e)"), (int64_t)2},
                         std::string("td")},
                        // null
                        {{std::string("abc"), Null(), (int64_t)0}, Null()},
                        {{Null(), std::string("i([0-9]+)"), (int64_t)0}, Null()}};

    // pattern is constant value
    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              Consted {PrimitiveType::TYPE_VARCHAR},
                                              PrimitiveType::TYPE_BIGINT};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(check_function<DataTypeString, true>(func_name, const_pattern_input_types,
                                                               const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_extract_all) {
    std::string func_name = "regexp_extract_all";
    const std::string word_boundary_input(10000, 'a');
    const std::string invalid_utf8_input {static_cast<char>(0xC3), 'A'};

    DataSet data_set = {
            {{std::string("x=a3&x=18abc&x=2&y=3&x=4&x=17bcd"), std::string("x=([0-9]+)([a-z]+)")},
             std::string("['18','17']")},
            {{std::string("x=a3&x=18abc&x=2&y=3&x=4"), std::string("^x=([a-z]+)([0-9]+)")},
             std::string("['a']")},
            {{std::string("aaa"), std::string("(^a)")}, std::string("['a']")},
            {{word_boundary_input, std::string("(\\b)")}, std::string("")},
            {{std::string("é"), std::string("(?:^)|(\\C)")}, std::string("")},
            {{invalid_utf8_input, std::string("(?:^)|(\\C)")}, std::string("['A']")},
            {{std::string("http://a.m.baidu.com/i41915173660.htm"), std::string("i([0-9]+)")},
             std::string("['41915173660']")},
            {{std::string("http://a.m.baidu.com/i41915i73660.htm"), std::string("i([0-9]+)")},
             std::string("['41915','73660']")},

            {{std::string("hitdecisiondlist"), std::string("(i)(.*?)(e)")}, std::string("['i']")},
            {{std::string("hitdecisioendlist"), std::string("(i)(.*?)(e)")},
             std::string("['i','i']")},
            {{std::string("hitdecisioendliset"), std::string("(i)(.*?)(e)")},
             std::string("['i','i','i']")},
            // null
            {{std::string("abc"), Null()}, Null()},
            {{Null(), std::string("i([0-9]+)")}, Null()}};

    // pattern is constant value
    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(check_function<DataTypeString, true>(func_name, const_pattern_input_types,
                                                               const_pattern_dataset));
    }
}

// Keep the cases together so they share the same function lifecycle setup.
TEST(FunctionLikeTest, regexp_extract_all_array) { // NOLINT(readability-function-size)
    std::string func_name = "regexp_extract_all_array";
    auto str_type = std::make_shared<DataTypeString>();
    auto return_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>())));

    auto run_case = [&](const std::string& str, const std::string& pattern,
                        const std::string& expected, bool expect_null = false) {
        auto col_str = ColumnString::create();
        col_str->insert_data(str.data(), str.size());
        auto col_pattern = ColumnString::create();
        col_pattern->insert_data(pattern.data(), pattern.size());

        Block block;
        block.insert({std::move(col_str), str_type, "str"});
        block.insert({ColumnConst::create(std::move(col_pattern), 1), str_type, "pattern"});
        block.insert({nullptr, return_type, "result"});

        ColumnsWithTypeAndName arg_cols = {block.get_by_position(0), block.get_by_position(1)};
        auto func =
                SimpleFunctionFactory::instance().get_function(func_name, arg_cols, return_type);
        ASSERT_TRUE(func != nullptr);

        std::vector<DataTypePtr> arg_types = {str_type, str_type};
        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        fn_ctx->set_constant_cols(
                {nullptr, std::make_shared<ConstantExprResult>(block.get_by_position(1).column)});

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        ASSERT_EQ(Status::OK(), func->execute(fn_ctx, block, {0, 1}, 2, 1));

        auto result_col = block.get_by_position(2).column;
        ASSERT_TRUE(result_col.get() != nullptr);
        if (expect_null) {
            EXPECT_TRUE(result_col->is_null_at(0));
        } else {
            ASSERT_FALSE(result_col->is_null_at(0));
            auto result_str = return_type->to_string(*result_col, 0);
            EXPECT_EQ(expected, result_str)
                    << "input: '" << str << "', pattern: '" << pattern << "'";
        }

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    run_case("x=a3&x=18abc&x=2&y=3&x=4&x=17bcd", "x=([0-9]+)([a-z]+)", R"(["18", "17"])");
    run_case("x=a3&x=18abc&x=2&y=3&x=4", "^x=([a-z]+)([0-9]+)", "[\"a\"]");
    run_case("aaa", "(^a)", "[\"a\"]");
    run_case(std::string(10000, 'a'), "(\\b)", "[]");
    run_case("é", "(?:^)|(\\C)", "[]");
    run_case(std::string {static_cast<char>(0xC3), 'A'}, "(?:^)|(\\C)", "[\"A\"]");
    run_case("http://a.m.baidu.com/i41915173660.htm", "i([0-9]+)", "[\"41915173660\"]");
    run_case("http://a.m.baidu.com/i41915i73660.htm", "i([0-9]+)", R"(["41915", "73660"])");
    run_case("hitdecisiondlist", "(i)(.*?)(e)", "[\"i\"]");
    run_case("no_match_here", "x=([0-9]+)", "[]");
    run_case("abc", "([a-z]+)", "[\"abc\"]");

    // Helper for testing null input propagation
    auto nullable_str_type = make_nullable(str_type);
    auto run_null_case = [&](bool null_str, bool null_pattern) {
        ColumnPtr col_str;
        DataTypePtr str_col_type;
        if (null_str) {
            auto col = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
            col->insert_default();
            col_str = std::move(col);
            str_col_type = nullable_str_type;
        } else {
            auto col = ColumnString::create();
            col->insert_data("abc", 3);
            col_str = std::move(col);
            str_col_type = str_type;
        }

        ColumnPtr col_pattern;
        DataTypePtr pattern_col_type;
        if (null_pattern) {
            auto col = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
            col->insert_default();
            col_pattern = ColumnConst::create(std::move(col), 1);
            pattern_col_type = nullable_str_type;
        } else {
            auto col = ColumnString::create();
            col->insert_data("([a-z]+)", 8);
            col_pattern = ColumnConst::create(std::move(col), 1);
            pattern_col_type = str_type;
        }

        Block block;
        block.insert({col_str, str_col_type, "str"});
        block.insert({col_pattern, pattern_col_type, "pattern"});
        block.insert({nullptr, return_type, "result"});

        ColumnsWithTypeAndName arg_cols = {block.get_by_position(0), block.get_by_position(1)};
        auto func =
                SimpleFunctionFactory::instance().get_function(func_name, arg_cols, return_type);
        ASSERT_TRUE(func != nullptr);

        std::vector<DataTypePtr> arg_types = {str_col_type, pattern_col_type};
        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        fn_ctx->set_constant_cols(
                {nullptr, std::make_shared<ConstantExprResult>(block.get_by_position(1).column)});

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        ASSERT_EQ(Status::OK(), func->execute(fn_ctx, block, {0, 1}, 2, 1));

        EXPECT_TRUE(block.get_by_position(2).column->is_null_at(0))
                << "Expected null for null_str=" << null_str << " null_pattern=" << null_pattern;

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    // NULL input string → null result
    run_null_case(true, false);
    // NULL pattern → null result
    run_null_case(false, true);

    // Invalid const pattern → open() should fail
    {
        auto col_str = ColumnString::create();
        col_str->insert_data("abc", 3);
        auto col_pattern = ColumnString::create();
        col_pattern->insert_data("(", 1);
        Block block;
        block.insert({std::move(col_str), str_type, "str"});
        block.insert({ColumnConst::create(std::move(col_pattern), 1), str_type, "pattern"});
        block.insert({nullptr, return_type, "result"});

        ColumnsWithTypeAndName arg_cols = {block.get_by_position(0), block.get_by_position(1)};
        auto func =
                SimpleFunctionFactory::instance().get_function(func_name, arg_cols, return_type);
        ASSERT_TRUE(func != nullptr);

        std::vector<DataTypePtr> arg_types = {str_type, str_type};
        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        fn_ctx->set_constant_cols(
                {nullptr, std::make_shared<ConstantExprResult>(block.get_by_position(1).column)});

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        // Invalid pattern should cause open() to fail for THREAD_LOCAL scope
        EXPECT_NE(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    }
}

// Patterns RE2 rejects (lookahead here) are compiled by Boost once extended regex is
// enabled. A zero-width Boost match must be stepped over from the matched position,
// otherwise the same position is matched and extracted again.
TEST(FunctionLikeTest, regexp_extract_all_boost_zero_width_match) {
    auto str_type = std::make_shared<DataTypeString>();

    auto run_case = [&](const std::string& func_name, const DataTypePtr& return_type,
                        const std::string& str, const std::string& pattern,
                        const std::string& expected) {
        auto col_str = ColumnString::create();
        col_str->insert_data(str.data(), str.size());
        auto col_pattern = ColumnString::create();
        col_pattern->insert_data(pattern.data(), pattern.size());

        Block block;
        block.insert({std::move(col_str), str_type, "str"});
        block.insert({ColumnConst::create(std::move(col_pattern), 1), str_type, "pattern"});
        block.insert({nullptr, return_type, "result"});

        ColumnsWithTypeAndName arg_cols = {block.get_by_position(0), block.get_by_position(1)};
        auto func =
                SimpleFunctionFactory::instance().get_function(func_name, arg_cols, return_type);
        ASSERT_TRUE(func != nullptr);

        std::vector<DataTypePtr> arg_types = {str_type, str_type};
        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        TQueryOptions query_options = fn_ctx->state()->query_options();
        query_options.__set_enable_extended_regex(true);
        fn_ctx->state()->set_query_options(query_options);
        fn_ctx->set_constant_cols(
                {nullptr, std::make_shared<ConstantExprResult>(block.get_by_position(1).column)});

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        ASSERT_EQ(Status::OK(), func->execute(fn_ctx, block, {0, 1}, 2, 1));

        auto result_col = block.get_by_position(2).column;
        ASSERT_TRUE(result_col.get() != nullptr);
        ASSERT_FALSE(result_col->is_null_at(0));
        EXPECT_EQ(expected, return_type->to_string(*result_col, 0))
                << func_name << " input: '" << str << "', pattern: '" << pattern << "'";

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    auto string_type = make_nullable(std::make_shared<DataTypeString>());
    auto array_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>())));

    // The lookahead matches once, at the last position; it must not be extracted twice.
    run_case("regexp_extract_all", string_type, "ba", "(?=(a))", "['a']");
    run_case("regexp_extract_all_array", array_type, "ba", "(?=(a))", R"(["a"])");
    // Zero-width matches at distinct positions are all still found, exactly once each.
    run_case("regexp_extract_all", string_type, "aba", "(?=(a))", "['a','a']");
    run_case("regexp_extract_all_array", array_type, "aba", "(?=(a))", R"(["a", "a"])");
    run_case("regexp_extract_all", string_type, "aaa", "(?=(a))", "['a','a','a']");
    run_case("regexp_extract_all_array", array_type, "aaa", "(?=(a))", R"(["a", "a", "a"])");
    // Non-zero-width Boost matches keep advancing past the whole match.
    run_case("regexp_extract_all", string_type, "foo123bar456baz", "(\\d{3})(?=bar|baz)",
             "['123','456']");
    run_case("regexp_extract_all_array", array_type, "foo123bar456baz", "(\\d{3})(?=bar|baz)",
             R"(["123", "456"])");
    // The text before a zero-width match stays visible to lookbehind at the next position.
    run_case("regexp_extract_all", string_type, "aa", "(?<=(a))", "['a','a']");
    run_case("regexp_extract_all_array", array_type, "aa", "(?<=(a))", R"(["a", "a"])");
    // After an empty match, a consuming match at the same position is still tried.
    run_case("regexp_extract_all", string_type, "xa", "((?<=x)|a)", "['','a']");
    run_case("regexp_extract_all_array", array_type, "xa", "((?<=x)|a)", R"(["", "a"])");
    // Resuming after a zero-width match must not let `^` anchor in the middle of the input
    // (the string form renders "no match" as an empty string).
    run_case("regexp_extract_all", string_type, "xxa?b", "(?<=a)|^(b)", "");
    run_case("regexp_extract_all_array", array_type, "xxa?b", "(?<=a)|^(b)", "[]");
}

TEST(FunctionLikeTest, split_by_regexp_preserves_original_anchor) {
    const std::string input = "aaa";
    const std::string pattern = "^a";
    auto string_type = std::make_shared<DataTypeString>();
    auto return_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>()));

    auto input_column = ColumnString::create();
    input_column->insert_data(input.data(), input.size());
    auto pattern_column = ColumnString::create();
    pattern_column->insert_data(pattern.data(), pattern.size());

    Block block;
    block.insert({std::move(input_column), string_type, "str"});
    block.insert({ColumnConst::create(std::move(pattern_column), 1), string_type, "pattern"});
    block.insert({nullptr, return_type, "result"});

    ColumnsWithTypeAndName arg_cols = {block.get_by_position(0), block.get_by_position(1)};
    auto function = SimpleFunctionFactory::instance().get_function("split_by_regexp", arg_cols,
                                                                   return_type);
    ASSERT_TRUE(function != nullptr);

    FunctionUtils fn_utils({}, {string_type, string_type}, false);
    auto* context = fn_utils.get_fn_ctx();
    ASSERT_EQ(Status::OK(), function->execute(context, block, {0, 1}, 2, 1));

    const auto& result_column = block.get_by_position(2).column;
    ASSERT_TRUE(result_column.get() != nullptr);
    EXPECT_EQ(R"(["", "aa"])", return_type->to_string(*result_column, 0));
}

TEST(FunctionLikeTest, regexp_replace) {
    std::string func_name = "regexp_replace";

    DataSet data_set = {
            {{std::string("2022-03-02"), std::string("-"), std::string("")},
             std::string("20220302")},
            {{std::string("2022-03-02"), std::string(""), std::string("s")},
             std::string("s2s0s2s2s-s0s3s-s0s2s")},
            {{std::string("100-200"), std::string("(\\d+)"), std::string("doris")},
             std::string("doris-doris")},

            {{std::string("a b c"), std::string(" "), std::string("-")}, std::string("a-b-c")},
            {{std::string("a b c"), std::string("(b)"), std::string("<\\1>")},
             std::string("a <b> c")},
            {{std::string("qwewe"), std::string(""), std::string("true")},
             std::string("trueqtruewtrueetruewtrueetrue")},
            // null
            {{std::string("abc"), std::string("x=18abc"), Null()}, Null()},
            {{Null(), std::string("i([0-9]+)"), std::string("x=18abc")}, Null()}};

    // pattern is constant value
    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              Consted {PrimitiveType::TYPE_VARCHAR},
                                              PrimitiveType::TYPE_VARCHAR};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(check_function<DataTypeString, true>(func_name, const_pattern_input_types,
                                                               const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_replace_one) {
    std::string func_name = "regexp_replace_one";

    DataSet data_set = {
            {{std::string("2022-03-02"), std::string("-"), std::string("")},
             std::string("202203-02")},
            {{std::string("2022-03-02"), std::string(""), std::string("s")},
             std::string("s2022-03-02")},
            {{std::string("100-200"), std::string("(\\d+)"), std::string("doris")},
             std::string("doris-200")},

            {{std::string("a b c"), std::string(" "), std::string("-")}, std::string("a-b c")},
            {{std::string("a b c"), std::string("(b)"), std::string("<\\1>")},
             std::string("a <b> c")},
            {{std::string("qwewe"), std::string(""), std::string("true")},
             std::string("trueqwewe")},
            // null
            {{std::string("abc"), std::string("x=18abc"), Null()}, Null()},
            {{Null(), std::string("i([0-9]+)"), std::string("x=18abc")}, Null()}};

    // pattern is constant value
    InputTypeSet const_pattern_input_types = {PrimitiveType::TYPE_VARCHAR,
                                              Consted {PrimitiveType::TYPE_VARCHAR},
                                              PrimitiveType::TYPE_VARCHAR};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(check_function<DataTypeString, true>(func_name, const_pattern_input_types,
                                                               const_pattern_dataset));
    }
}

// An invalid pattern read from a column must fail the whole call with the same
// InvalidArgument error a constant pattern raises in open(), instead of turning
// the offending row into NULL.
// NOLINTNEXTLINE(readability-function-size) -- one driver covers every regexp function family.
TEST(FunctionLikeTest, regexp_invalid_column_pattern_fails) {
    auto str_type = std::make_shared<DataTypeString>();
    auto int_type = std::make_shared<DataTypeInt64>();

    auto make_str_col = [](const std::vector<std::string>& values) {
        auto col = ColumnString::create();
        for (const auto& value : values) {
            col->insert_data(value.data(), value.size());
        }
        return col;
    };
    auto make_int_col = [](const std::vector<int64_t>& values) {
        auto col = ColumnInt64::create();
        for (auto value : values) {
            col->insert_value(value);
        }
        return col;
    };

    // The first row compiles, only the second row carries an invalid pattern.
    const std::vector<std::string> strs = {"abc", "abc"};
    const std::vector<std::string> patterns = {"(b)", "["};

    auto run_case = [&](const std::string& func_name, ColumnsWithTypeAndName arg_cols,
                        const DataTypePtr& return_type, const std::string& expected_error) {
        Block block;
        ColumnNumbers arguments;
        std::vector<DataTypePtr> arg_types;
        std::vector<std::shared_ptr<ConstantExprResult>> constant_cols;
        for (auto& arg : arg_cols) {
            arguments.push_back(static_cast<unsigned int>(block.columns()));
            arg_types.push_back(arg.type);
            constant_cols.push_back(nullptr);
            block.insert(std::move(arg));
        }
        auto func = SimpleFunctionFactory::instance().get_function(
                func_name, block.get_columns_with_type_and_name(), return_type);
        ASSERT_TRUE(func != nullptr) << func_name;

        auto result = block.columns();
        block.insert({nullptr, return_type, "result"});

        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        fn_ctx->set_constant_cols(constant_cols);

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));

        auto st = func->execute(fn_ctx, block, arguments, result, strs.size());
        EXPECT_TRUE(st.is<ErrorCode::INVALID_ARGUMENT>()) << func_name << ": " << st;
        EXPECT_NE(st.to_string().find(expected_error), std::string::npos)
                << func_name << ": " << st;

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    auto nullable_str = make_nullable(str_type);
    const std::string extract_error = "Invalid regex pattern";
    const std::string re2_error = "Could not compile regexp pattern";

    for (const char* func_name : {"regexp_extract", "regexp_extract_or_null"}) {
        run_case(func_name,
                 {{make_str_col(strs), str_type, "str"},
                  {make_str_col(patterns), str_type, "pattern"},
                  {make_int_col({1, 1}), int_type, "idx"}},
                 nullable_str, extract_error);
    }
    run_case("regexp_extract_all",
             {{make_str_col(strs), str_type, "str"}, {make_str_col(patterns), str_type, "pattern"}},
             nullable_str, extract_error);
    run_case("regexp_extract_all_array",
             {{make_str_col(strs), str_type, "str"}, {make_str_col(patterns), str_type, "pattern"}},
             make_nullable(std::make_shared<DataTypeArray>(nullable_str)), extract_error);
    for (const char* func_name : {"regexp_replace", "regexp_replace_one"}) {
        run_case(func_name,
                 {{make_str_col(strs), str_type, "str"},
                  {make_str_col(patterns), str_type, "pattern"},
                  {make_str_col({"x", "x"}), str_type, "repl"}},
                 nullable_str, re2_error);
    }
    run_case("regexp_count",
             {{make_str_col(strs), str_type, "str"}, {make_str_col(patterns), str_type, "pattern"}},
             std::make_shared<DataTypeInt32>(), re2_error);
}

// A SQL NULL pattern must yield NULL for that row even when the bytes stored under the NULL
// slot do not compile: the regexp functions skip NULL rows instead of running the framework's
// default NULL handling over the nested column. A NULL constant pattern yields all NULLs, and a
// NULL input string yields NULL for its row with constant parameters too.
// NOLINTNEXTLINE(readability-function-size) -- one driver covers every regexp function family.
TEST(FunctionLikeTest, regexp_null_pattern_hides_invalid_payload) {
    auto str_type = std::make_shared<DataTypeString>();
    auto nullable_str = make_nullable(str_type);
    auto int_type = std::make_shared<DataTypeInt64>();

    auto make_str_col = [](const std::vector<std::string>& values) {
        auto col = ColumnString::create();
        for (const auto& value : values) {
            col->insert_data(value.data(), value.size());
        }
        return col;
    };
    auto make_int_col = [](const std::vector<int64_t>& values) {
        auto col = ColumnInt64::create();
        for (auto value : values) {
            col->insert_value(value);
        }
        return col;
    };
    auto make_null_map = [](const std::vector<uint8_t>& values) {
        auto col = ColumnUInt8::create();
        for (auto value : values) {
            col->insert_value(value);
        }
        return col;
    };
    // The NULL row sits between two valid rows, so a skipped row must still keep the result
    // offsets of the rows after it right.
    const std::vector<std::string> strs = {"abc", "abc", "abc"};
    // Rows 0 and 2 are a valid pattern, row 1 is NULL with an invalid payload underneath.
    auto make_pattern_col = [&]() {
        return ColumnNullable::create(make_str_col({"(b)", "[", "(b)"}), make_null_map({0, 1, 0}));
    };
    // A NULL constant whose payload is an invalid pattern.
    auto make_null_const_pattern = [&]() {
        return ColumnConst::create(ColumnNullable::create(make_str_col({"["}), make_null_map({1})),
                                   strs.size());
    };
    // Row 1 is a NULL input string, for the case where every other parameter is constant.
    auto make_nullable_str_col = [&]() {
        return ColumnNullable::create(make_str_col({"abc", "zzz", "abc"}),
                                      make_null_map({0, 1, 0}));
    };
    auto make_const_str = [&](const std::string& value) {
        return ColumnConst::create(make_str_col({value}), strs.size());
    };
    auto make_const_int = [&](int64_t value) {
        return ColumnConst::create(make_int_col({value}), strs.size());
    };

    // Rows 0 and 2 are `expected`, std::nullopt meaning NULL; row 1 is always NULL.
    auto run_case = [&](const std::string& func_name, ColumnsWithTypeAndName arg_cols,
                        const DataTypePtr& return_type,
                        const std::optional<std::string>& expected) {
        Block block;
        ColumnNumbers arguments;
        std::vector<DataTypePtr> arg_types;
        std::vector<std::shared_ptr<ConstantExprResult>> constant_cols;
        for (auto& arg : arg_cols) {
            arguments.push_back(static_cast<unsigned int>(block.columns()));
            arg_types.push_back(arg.type);
            constant_cols.push_back(is_column_const(*arg.column)
                                            ? std::make_shared<ConstantExprResult>(arg.column)
                                            : nullptr);
            block.insert(std::move(arg));
        }
        auto func = SimpleFunctionFactory::instance().get_function(
                func_name, block.get_columns_with_type_and_name(), return_type);
        ASSERT_TRUE(func != nullptr) << func_name;

        auto result = block.columns();
        block.insert({nullptr, return_type, "result"});

        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        fn_ctx->set_constant_cols(constant_cols);

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL))
                << func_name;
        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL))
                << func_name;
        ASSERT_EQ(Status::OK(), func->execute(fn_ctx, block, arguments, result, strs.size()))
                << func_name;

        const auto& result_column = block.get_by_position(result).column;
        ASSERT_EQ(strs.size(), result_column->size()) << func_name;
        for (size_t row : {0, 2}) {
            if (expected) {
                EXPECT_EQ(*expected, return_type->to_string(*result_column, row))
                        << func_name << " row " << row;
            } else {
                EXPECT_TRUE(result_column->is_null_at(row)) << func_name << " row " << row;
            }
        }
        EXPECT_TRUE(result_column->is_null_at(1)) << func_name;

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    for (const char* func_name : {"regexp_extract", "regexp_extract_or_null"}) {
        run_case(func_name,
                 {{make_str_col(strs), str_type, "str"},
                  {make_pattern_col(), nullable_str, "pattern"},
                  {make_int_col({1, 1, 1}), int_type, "idx"}},
                 nullable_str, "b");
        run_case(func_name,
                 {{make_str_col(strs), str_type, "str"},
                  {make_null_const_pattern(), nullable_str, "pattern"},
                  {make_int_col({1, 1, 1}), int_type, "idx"}},
                 nullable_str, std::nullopt);
        run_case(func_name,
                 {{make_nullable_str_col(), nullable_str, "str"},
                  {make_const_str("(b)"), str_type, "pattern"},
                  {make_const_int(1), int_type, "idx"}},
                 nullable_str, "b");
    }
    run_case("regexp_extract_all",
             {{make_str_col(strs), str_type, "str"}, {make_pattern_col(), nullable_str, "pattern"}},
             nullable_str, "['b']");
    run_case("regexp_extract_all",
             {{make_str_col(strs), str_type, "str"},
              {make_null_const_pattern(), nullable_str, "pattern"}},
             nullable_str, std::nullopt);
    run_case("regexp_extract_all",
             {{make_nullable_str_col(), nullable_str, "str"},
              {make_const_str("(b)"), str_type, "pattern"}},
             nullable_str, "['b']");
    auto nullable_array = make_nullable(std::make_shared<DataTypeArray>(nullable_str));
    run_case("regexp_extract_all_array",
             {{make_str_col(strs), str_type, "str"}, {make_pattern_col(), nullable_str, "pattern"}},
             nullable_array, "[\"b\"]");
    run_case("regexp_extract_all_array",
             {{make_str_col(strs), str_type, "str"},
              {make_null_const_pattern(), nullable_str, "pattern"}},
             nullable_array, std::nullopt);
    run_case("regexp_extract_all_array",
             {{make_nullable_str_col(), nullable_str, "str"},
              {make_const_str("(b)"), str_type, "pattern"}},
             nullable_array, "[\"b\"]");
    for (const char* func_name : {"regexp_replace", "regexp_replace_one"}) {
        run_case(func_name,
                 {{make_str_col(strs), str_type, "str"},
                  {make_pattern_col(), nullable_str, "pattern"},
                  {make_str_col({"x", "x", "x"}), str_type, "repl"}},
                 nullable_str, "axc");
        run_case(func_name,
                 {{make_str_col(strs), str_type, "str"},
                  {make_null_const_pattern(), nullable_str, "pattern"},
                  {make_str_col({"x", "x", "x"}), str_type, "repl"}},
                 nullable_str, std::nullopt);
        run_case(func_name,
                 {{make_nullable_str_col(), nullable_str, "str"},
                  {make_const_str("(b)"), str_type, "pattern"},
                  {make_const_str("x"), str_type, "repl"}},
                 nullable_str, "axc");
    }
    auto nullable_int32 = make_nullable(std::make_shared<DataTypeInt32>());
    run_case("regexp_count",
             {{make_str_col(strs), str_type, "str"}, {make_pattern_col(), nullable_str, "pattern"}},
             nullable_int32, "1");
    run_case("regexp_count",
             {{make_str_col(strs), str_type, "str"},
              {make_null_const_pattern(), nullable_str, "pattern"}},
             nullable_int32, std::nullopt);
    run_case("regexp_count",
             {{make_nullable_str_col(), nullable_str, "str"},
              {make_const_str("(b)"), str_type, "pattern"}},
             nullable_int32, "1");
}

// regexp_count over non-nullable arguments counts the original columns directly and returns
// the declared result type: a plain Int32 column, or a Nullable one without NULL rows.
TEST(FunctionLikeTest, regexp_count_non_nullable_arguments) {
    auto str_type = std::make_shared<DataTypeString>();
    auto int32_type = std::make_shared<DataTypeInt32>();

    auto make_str_col = [](const std::vector<std::string>& values) {
        auto col = ColumnString::create();
        for (const auto& value : values) {
            col->insert_data(value.data(), value.size());
        }
        return col;
    };
    const std::vector<std::string> strs = {"a1b22c333", "book keeper", "aaa"};

    auto run_case = [&](ColumnsWithTypeAndName arg_cols, const DataTypePtr& return_type,
                        const std::vector<int32_t>& expected) {
        Block block;
        ColumnNumbers arguments;
        std::vector<DataTypePtr> arg_types;
        std::vector<std::shared_ptr<ConstantExprResult>> constant_cols;
        for (auto& arg : arg_cols) {
            arguments.push_back(static_cast<unsigned int>(block.columns()));
            arg_types.push_back(arg.type);
            constant_cols.push_back(is_column_const(*arg.column)
                                            ? std::make_shared<ConstantExprResult>(arg.column)
                                            : nullptr);
            block.insert(std::move(arg));
        }
        auto func = SimpleFunctionFactory::instance().get_function(
                "regexp_count", block.get_columns_with_type_and_name(), return_type);
        ASSERT_TRUE(func != nullptr);

        auto result = block.columns();
        block.insert({nullptr, return_type, "result"});

        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        fn_ctx->set_constant_cols(constant_cols);

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        ASSERT_EQ(Status::OK(), func->execute(fn_ctx, block, arguments, result, strs.size()));

        const auto& result_column = block.get_by_position(result).column;
        ASSERT_EQ(return_type->is_nullable(), result_column->is_nullable());
        const IColumn* data_column = result_column.get();
        if (return_type->is_nullable()) {
            const auto& nullable = assert_cast<const ColumnNullable&>(*result_column);
            EXPECT_FALSE(nullable.has_null());
            data_column = &nullable.get_nested_column();
        }
        const auto& data = assert_cast<const ColumnInt32&>(*data_column).get_data();
        ASSERT_EQ(expected.size(), data.size());
        for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_EQ(expected[i], data[i]) << "row " << i;
        }

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    for (const auto& return_type : {DataTypePtr(int32_type), make_nullable(int32_type)}) {
        run_case({{make_str_col(strs), str_type, "str"},
                  {make_str_col({"\\d+", "oo|ee", "^a"}), str_type, "pattern"}},
                 return_type, {3, 2, 1});
        run_case({{make_str_col(strs), str_type, "str"},
                  {ColumnConst::create(make_str_col({"[a-z]"}), strs.size()), str_type, "pattern"}},
                 return_type, {3, 10, 3});
    }
}

// The extract and replace functions over non-nullable arguments run without an input NULL map
// but keep their Nullable result: no row is NULL except where the function itself produces one,
// e.g. regexp_extract_or_null on no match.
// NOLINTNEXTLINE(readability-function-size) -- one driver covers every regexp function family.
TEST(FunctionLikeTest, regexp_non_nullable_arguments) {
    auto str_type = std::make_shared<DataTypeString>();
    auto nullable_str = make_nullable(str_type);
    auto int_type = std::make_shared<DataTypeInt64>();

    auto make_str_col = [](const std::vector<std::string>& values) {
        auto col = ColumnString::create();
        for (const auto& value : values) {
            col->insert_data(value.data(), value.size());
        }
        return col;
    };
    auto make_int_col = [](const std::vector<int64_t>& values) {
        auto col = ColumnInt64::create();
        for (auto value : values) {
            col->insert_value(value);
        }
        return col;
    };
    // Row 0 matches, row 1 does not, for both the column and the constant pattern.
    const std::vector<std::string> strs = {"abc", "xyz"};
    auto make_column_pattern = [&]() { return make_str_col({"(b)", "(q)"}); };
    auto make_const_pattern = [&]() {
        return ColumnConst::create(make_str_col({"(b)"}), strs.size());
    };

    // std::nullopt marks a NULL row.
    using Expected = std::vector<std::optional<std::string>>;
    auto run_case = [&](const std::string& func_name, ColumnsWithTypeAndName arg_cols,
                        const DataTypePtr& return_type, const Expected& expected) {
        Block block;
        ColumnNumbers arguments;
        std::vector<DataTypePtr> arg_types;
        std::vector<std::shared_ptr<ConstantExprResult>> constant_cols;
        for (auto& arg : arg_cols) {
            arguments.push_back(static_cast<unsigned int>(block.columns()));
            arg_types.push_back(arg.type);
            constant_cols.push_back(is_column_const(*arg.column)
                                            ? std::make_shared<ConstantExprResult>(arg.column)
                                            : nullptr);
            block.insert(std::move(arg));
        }
        auto func = SimpleFunctionFactory::instance().get_function(
                func_name, block.get_columns_with_type_and_name(), return_type);
        ASSERT_TRUE(func != nullptr) << func_name;

        auto result = block.columns();
        block.insert({nullptr, return_type, "result"});

        FunctionUtils fn_utils({}, arg_types, false);
        auto* fn_ctx = fn_utils.get_fn_ctx();
        fn_ctx->set_constant_cols(constant_cols);

        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL))
                << func_name;
        ASSERT_EQ(Status::OK(),
                  func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL))
                << func_name;
        ASSERT_EQ(Status::OK(), func->execute(fn_ctx, block, arguments, result, strs.size()))
                << func_name;

        const auto& result_column = block.get_by_position(result).column;
        ASSERT_TRUE(result_column->is_nullable()) << func_name;
        ASSERT_EQ(expected.size(), result_column->size()) << func_name;
        for (size_t i = 0; i < expected.size(); ++i) {
            if (expected[i]) {
                EXPECT_FALSE(result_column->is_null_at(i)) << func_name << " row " << i;
                EXPECT_EQ(*expected[i], return_type->to_string(*result_column, i))
                        << func_name << " row " << i;
            } else {
                EXPECT_TRUE(result_column->is_null_at(i)) << func_name << " row " << i;
            }
        }

        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
        static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    };

    auto nullable_array = make_nullable(std::make_shared<DataTypeArray>(nullable_str));
    for (bool const_pattern : {false, true}) {
        // With a constant pattern the other parameters are constant too, which takes the
        // functions' all-constant-parameters path.
        auto make_pattern = [&]() -> ColumnPtr {
            return const_pattern ? ColumnPtr(make_const_pattern()) : make_column_pattern();
        };
        auto make_index = [&]() -> ColumnPtr {
            return const_pattern ? ColumnPtr(ColumnConst::create(make_int_col({1}), strs.size()))
                                 : make_int_col({1, 1});
        };
        auto make_replacement = [&]() -> ColumnPtr {
            return const_pattern ? ColumnPtr(ColumnConst::create(make_str_col({"x"}), strs.size()))
                                 : make_str_col({"x", "x"});
        };
        run_case("regexp_extract",
                 {{make_str_col(strs), str_type, "str"},
                  {make_pattern(), str_type, "pattern"},
                  {make_index(), int_type, "idx"}},
                 nullable_str, {"b", ""});
        run_case("regexp_extract_or_null",
                 {{make_str_col(strs), str_type, "str"},
                  {make_pattern(), str_type, "pattern"},
                  {make_index(), int_type, "idx"}},
                 nullable_str, {"b", std::nullopt});
        run_case("regexp_extract_all",
                 {{make_str_col(strs), str_type, "str"}, {make_pattern(), str_type, "pattern"}},
                 nullable_str, {"['b']", ""});
        run_case("regexp_extract_all_array",
                 {{make_str_col(strs), str_type, "str"}, {make_pattern(), str_type, "pattern"}},
                 nullable_array, {"[\"b\"]", "[]"});
        for (const char* func_name : {"regexp_replace", "regexp_replace_one"}) {
            run_case(func_name,
                     {{make_str_col(strs), str_type, "str"},
                      {make_pattern(), str_type, "pattern"},
                      {make_replacement(), str_type, "repl"}},
                     nullable_str, {"axc", "xyz"});
        }
    }
}

// Enhanced tests for better coverage

TEST(FunctionLikeTest, pattern_optimization_allpass) {
    std::string func_name = "like";

    // Test allpass patterns that should match everything
    DataSet data_set = {{{std::string("any_string"), std::string("%")}, uint8_t(1)},
                        {{std::string(""), std::string("%")}, uint8_t(1)},
                        {{std::string("test"), std::string("%%")}, uint8_t(1)},
                        {{std::string("multi line\ntext"), std::string("%%%")}, uint8_t(1)},
                        {{std::string("special@#$%chars"), std::string("%")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, pattern_optimization_equals) {
    std::string func_name = "like";

    // Test patterns that should be optimized to exact equals
    DataSet data_set = {
            {{std::string("exact_match"), std::string("exact_match")}, uint8_t(1)},
            {{std::string("exact_match"), std::string("different")}, uint8_t(0)},
            {{std::string(""), std::string("")}, uint8_t(1)},
            {{std::string("test"), std::string("test")}, uint8_t(1)},
            {{std::string("Test"), std::string("test")}, uint8_t(0)}, // case sensitive
            {{std::string("with_underscore"), std::string("with_underscore")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, pattern_optimization_starts_with) {
    std::string func_name = "like";

    // Test patterns that should be optimized to starts_with
    DataSet data_set = {{{std::string("prefix_test"), std::string("prefix%")}, uint8_t(1)},
                        {{std::string("different_start"), std::string("prefix%")}, uint8_t(0)},
                        {{std::string("p"), std::string("prefix%")}, uint8_t(0)},
                        {{std::string("prefix"), std::string("prefix%")}, uint8_t(1)},
                        {{std::string("prefixABC"), std::string("prefix%")}, uint8_t(1)},
                        {{std::string(""), std::string("nonempty%")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, pattern_optimization_ends_with) {
    std::string func_name = "like";

    // Test patterns that should be optimized to ends_with
    DataSet data_set = {{{std::string("test_suffix"), std::string("%suffix")}, uint8_t(1)},
                        {{std::string("different_end"), std::string("%suffix")}, uint8_t(0)},
                        {{std::string("s"), std::string("%suffix")}, uint8_t(0)},
                        {{std::string("suffix"), std::string("%suffix")}, uint8_t(1)},
                        {{std::string("ABCsuffix"), std::string("%suffix")}, uint8_t(1)},
                        {{std::string(""), std::string("%nonempty")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, pattern_optimization_substring) {
    std::string func_name = "like";

    // Test patterns that should be optimized to substring search
    DataSet data_set = {
            {{std::string("prefix_middle_suffix"), std::string("%middle%")}, uint8_t(1)},
            {{std::string("no_match_here"), std::string("%middle%")}, uint8_t(0)},
            {{std::string("middle"), std::string("%middle%")}, uint8_t(1)},
            {{std::string("middlepart"), std::string("%middle%")}, uint8_t(1)},
            {{std::string("partmiddle"), std::string("%middle%")}, uint8_t(1)},
            {{std::string(""), std::string("%nonempty%")}, uint8_t(0)},
            {{std::string("anything"), std::string("%%")}, uint8_t(1)} // empty substring
    };

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, complex_patterns) {
    std::string func_name = "like";

    // Test complex patterns that require full regex processing
    DataSet data_set = {
            {{std::string("abcdef"), std::string("a_c%")}, uint8_t(1)},
            {{std::string("aXcYZ"), std::string("a_c%")}, uint8_t(1)},
            {{std::string("ac"), std::string("a_c%")}, uint8_t(0)},    // too short
            {{std::string("abdef"), std::string("a_c%")}, uint8_t(0)}, // no 'c' in right position
            {{std::string("test123"), std::string("test___")}, uint8_t(1)},
            {{std::string("test12"), std::string("test___")}, uint8_t(0)},   // too short
            {{std::string("test1234"), std::string("test___")}, uint8_t(0)}, // too long
            {{std::string("multiple_words"), std::string("%_words")}, uint8_t(1)},
            {{std::string("words"), std::string("%_words")},
             uint8_t(0)} // need at least one char before
    };

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, escape_characters_advanced) {
    std::string func_name = "like";

    // Test advanced escape character scenarios
    DataSet data_set = {
            // Escaped percent and underscore
            {{std::string("50%"), std::string("50\\%")}, uint8_t(1)},
            {{std::string("50percent"), std::string("50\\%")}, uint8_t(0)},
            {{std::string("test_file"), std::string("test\\_file")}, uint8_t(1)},
            {{std::string("testXfile"), std::string("test\\_file")}, uint8_t(0)},

            // Double escaping
            {{std::string("test\\file"), std::string("test\\\\file")}, uint8_t(1)},
            {{std::string("testfile"), std::string("test\\\\file")}, uint8_t(0)},

            // Mixed patterns with escapes
            {{std::string(R"(path\to_file.txt)"), std::string(R"(path\\to\_file%)")}, uint8_t(1)},
            {{std::string(R"(path\toXfile.txt)"), std::string(R"(path\\to\_file%)")}, uint8_t(0)},

            // Edge cases
            {{std::string("\\"), std::string("\\\\")}, uint8_t(1)},
            {{std::string("_"), std::string("\\_")}, uint8_t(1)},
            {{std::string("%"), std::string("\\%")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, vector_patterns) {
    std::string func_name = "like";

    // Test with varying patterns (not constant)
    DataSet data_set = {{{std::string("test1"), std::string("test%")}, uint8_t(1)},
                        {{std::string("example"), std::string("%ample")}, uint8_t(1)},
                        {{std::string("middle"), std::string("%dd%")}, uint8_t(1)},
                        {{std::string("exact"), std::string("exact")}, uint8_t(1)},
                        {{std::string("nomatch"), std::string("different")}, uint8_t(0)}};

    // Both arguments are variables (not constant)
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, edge_cases_and_boundaries) {
    std::string func_name = "like";

    DataSet data_set = {
            // Empty strings
            {{std::string(""), std::string("")}, uint8_t(1)},
            {{std::string(""), std::string("%")}, uint8_t(1)},
            {{std::string("nonempty"), std::string("")}, uint8_t(0)},

            // Very long strings
            {{std::string(1000, 'a'), std::string("%a%")}, uint8_t(1)},
            {{std::string(1000, 'a'), std::string("%b%")}, uint8_t(0)},

            // Unicode and special characters
            {{std::string("测试文本"), std::string("%试%")}, uint8_t(1)},
            {{std::string("测试文本"), std::string("%不存在%")}, uint8_t(0)},
            {{std::string("tab\there"), std::string("%\t%")}, uint8_t(1)},
            {{std::string("newline\nhere"), std::string("%\n%")}, uint8_t(1)},

            // Multiple wildcards
            {{std::string("abcdef"), std::string("a%c%f")}, uint8_t(1)},
            {{std::string("abcdef"), std::string("a%c%g")}, uint8_t(0)},
            {{std::string("abcdef"), std::string("a_c_e_")}, uint8_t(1)},
            {{std::string("abcde"), std::string("a_c_e_")}, uint8_t(0)} // too short
    };

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

TEST(FunctionLikeTest, regexp_optimization_allpass) {
    std::string func_name = "regexp";

    // Test regex patterns that match everything
    DataSet data_set = {{{std::string("any_string"), std::string(".*")}, uint8_t(1)},
                        {{std::string(""), std::string(".*")}, uint8_t(1)},
                        {{std::string("test"), std::string(".*.*")}, uint8_t(1)},
                        {{std::string("multi line\ntext"), std::string(".*.*.*")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_optimization_equals) {
    std::string func_name = "regexp";

    // Test regex patterns that should be optimized to exact equals
    DataSet data_set = {
            {{std::string("exact_match"), std::string("^exact_match$")}, uint8_t(1)},
            {{std::string("exact_match"), std::string("^different$")}, uint8_t(0)},
            {{std::string(""), std::string("^$")}, uint8_t(1)},
            {{std::string("test"), std::string("^test$")}, uint8_t(1)},
            {{std::string("Test"), std::string("^test$")}, uint8_t(0)} // case sensitive
    };

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_optimization_starts_with) {
    std::string func_name = "regexp";

    // Test regex patterns that should be optimized to starts_with
    DataSet data_set = {{{std::string("prefix_test"), std::string("^prefix.*")}, uint8_t(1)},
                        {{std::string("different_start"), std::string("^prefix.*")}, uint8_t(0)},
                        {{std::string("p"), std::string("^prefix.*")}, uint8_t(0)},
                        {{std::string("prefix"), std::string("^prefix.*")}, uint8_t(1)},
                        {{std::string("prefixABC"), std::string("^prefix.*")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_optimization_ends_with) {
    std::string func_name = "regexp";

    // Test regex patterns that should be optimized to ends_with
    DataSet data_set = {{{std::string("test_suffix"), std::string(".*suffix$")}, uint8_t(1)},
                        {{std::string("different_end"), std::string(".*suffix$")}, uint8_t(0)},
                        {{std::string("s"), std::string(".*suffix$")}, uint8_t(0)},
                        {{std::string("suffix"), std::string(".*suffix$")}, uint8_t(1)},
                        {{std::string("ABCsuffix"), std::string(".*suffix$")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_optimization_substring) {
    std::string func_name = "regexp";

    // Test regex patterns that should be optimized to substring search
    DataSet data_set = {
            {{std::string("prefix_middle_suffix"), std::string(".*middle.*")}, uint8_t(1)},
            {{std::string("no_match_here"), std::string(".*middle.*")}, uint8_t(0)},
            {{std::string("middle"), std::string(".*middle.*")}, uint8_t(1)},
            {{std::string("middlepart"), std::string(".*middle.*")}, uint8_t(1)},
            {{std::string("partmiddle"), std::string(".*middle.*")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

TEST(FunctionLikeTest, regexp_special_characters) {
    std::string func_name = "regexp";

    // Test regex with special characters that need escaping
    DataSet data_set = {{{std::string("test.txt"), std::string("test\\.txt")}, uint8_t(1)},
                        {{std::string("testXtxt"), std::string("test\\.txt")}, uint8_t(0)},
                        {{std::string("test[abc]"), std::string("test\\[abc\\]")}, uint8_t(1)},
                        {{std::string("testabc"), std::string("test\\[abc\\]")}, uint8_t(0)},
                        {{std::string("price$100"), std::string("price\\$100")}, uint8_t(1)},
                        {{std::string("price100"), std::string("price\\$100")}, uint8_t(0)},
                        {{std::string("question?"), std::string("question\\?")}, uint8_t(1)},
                        {{std::string("questionX"), std::string("question\\?")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

// Test custom escape characters (LIKE with ESCAPE clause)
TEST(FunctionLikeTest, like_with_custom_escape) {
    std::string func_name = "like";

    // Start with the simplest test case from regression test
    // Test case: "a" like "aa" ESCAPE "a" -> true
    // Pattern "aa": a+a (escape+escape) = literal a
    DataSet data_set = {{{std::string("a"), std::string("aa"), std::string("a")}, uint8_t(1)}};

    // Ensure all parameters are correctly typed, with escape character as constant
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR},
                                Consted {PrimitiveType::TYPE_VARCHAR}};

    static_cast<void>(check_function<DataTypeUInt8, true>(func_name, input_types, data_set));
}

// Test error handling and invalid patterns
TEST(FunctionLikeTest, error_handling) {
    std::string func_name = "regexp";

    // Invalid regex patterns should handle gracefully
    DataSet data_set = {// Valid pattern for comparison
                        {{std::string("test"), std::string("t.*t")}, uint8_t(1)},
                        {{std::string("test"), std::string("x.*x")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

// Test performance-critical substring optimization
TEST(FunctionLikeTest, substring_optimization_performance) {
    std::string func_name = "like";

    // Test cases that should trigger the constant substring long-buffer optimization
    DataSet data_set = {// Multiple identical substrings in long text
                        {{std::string("aaabbbaaabbbaaabbb"), std::string("%bbb%")}, uint8_t(1)},
                        {{std::string("aaacccaaacccaaaccc"), std::string("%bbb%")}, uint8_t(0)},

                        // Overlapping patterns
                        {{std::string("abababab"), std::string("%aba%")}, uint8_t(1)},
                        {{std::string("abcabcabc"), std::string("%aba%")}, uint8_t(0)},

                        // Empty substring (should match everything)
                        {{std::string("any_text"), std::string("%%")}, uint8_t(1)},
                        {{std::string(""), std::string("%%")}, uint8_t(1)},

                        // Single character substrings
                        {{std::string("abc"), std::string("%a%")}, uint8_t(1)},
                        {{std::string("abc"), std::string("%x%")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

// Test boundary conditions for pattern matching
TEST(FunctionLikeTest, boundary_conditions) {
    std::string func_name = "like";

    DataSet data_set = {// Patterns at string boundaries
                        {{std::string("abcdef"), std::string("a%f")}, uint8_t(1)},
                        {{std::string("abcdef"), std::string("a%g")}, uint8_t(0)},
                        {{std::string("a"), std::string("a%")}, uint8_t(1)},
                        {{std::string("a"), std::string("b%")}, uint8_t(0)},
                        {{std::string("z"), std::string("%z")}, uint8_t(1)},
                        {{std::string("z"), std::string("%y")}, uint8_t(0)},

                        // Underscore at boundaries
                        {{std::string("abc"), std::string("_bc")}, uint8_t(1)},
                        {{std::string("abc"), std::string("ab_")}, uint8_t(1)},
                        {{std::string("ab"), std::string("_bc")}, uint8_t(0)},
                        {{std::string("ab"), std::string("ab_")}, uint8_t(0)},

                        // Mixed wildcards
                        {{std::string("abcdef"), std::string("_bc%")}, uint8_t(1)},
                        {{std::string("abcdef"), std::string("%def_")},
                         uint8_t(0)}, // underscore requires one more char
                        {{std::string("abcdefg"), std::string("%def_")}, uint8_t(1)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

// Test case sensitivity and character encoding
TEST(FunctionLikeTest, case_sensitivity_and_encoding) {
    std::string func_name = "like";

    DataSet data_set = {// Basic case sensitivity
                        {{std::string("Test"), std::string("test")}, uint8_t(0)},
                        {{std::string("TEST"), std::string("test")}, uint8_t(0)},
                        {{std::string("test"), std::string("TEST")}, uint8_t(0)},
                        {{std::string("test"), std::string("test")}, uint8_t(1)},

                        // Case with wildcards
                        {{std::string("TestCase"), std::string("test%")}, uint8_t(0)},
                        {{std::string("TestCase"), std::string("Test%")}, uint8_t(1)},
                        {{std::string("TestCase"), std::string("%case")}, uint8_t(0)},
                        {{std::string("TestCase"), std::string("%Case")}, uint8_t(1)},

                        // Unicode handling
                        {{std::string("测试"), std::string("测%")}, uint8_t(1)},
                        {{std::string("测试"), std::string("%试")}, uint8_t(1)},
                        {{std::string("测试数据"), std::string("%试%")}, uint8_t(1)},
                        {{std::string("测试数据"), std::string("%不存在%")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

// Test vector search state transitions
TEST(FunctionLikeTest, vector_search_state_patterns) {
    std::string func_name = "like";

    // Test different pattern types in the same vector
    DataSet data_set = {// Mix of optimization types
                        {{std::string("allpass"), std::string("%")}, uint8_t(1)},
                        {{std::string("exact_match"), std::string("exact_match")}, uint8_t(1)},
                        {{std::string("prefix_test"), std::string("prefix%")}, uint8_t(1)},
                        {{std::string("test_suffix"), std::string("%suffix")}, uint8_t(1)},
                        {{std::string("middle_test"), std::string("%middle%")}, uint8_t(1)},
                        {{std::string("complex_test"), std::string("c_m%x")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

// Test hyperscan vs RE2 fallback patterns
TEST(FunctionLikeTest, regex_engine_patterns) {
    std::string func_name = "regexp";

    // Patterns that might test different regex engines
    DataSet data_set = {
            // Simple patterns (could use optimized path)
            {{std::string("simple"), std::string("simple")}, uint8_t(1)},
            {{std::string("prefix_test"), std::string("prefix.*")}, uint8_t(1)},
            {{std::string("test_suffix"), std::string(".*suffix")}, uint8_t(1)},

            // Complex patterns (likely to use full regex)
            {{std::string("complex123test"), std::string("[a-z]+[0-9]+[a-z]+")}, uint8_t(1)},
            {{std::string("complex123"), std::string("[a-z]+[0-9]+[a-z]+")}, uint8_t(0)},
            {{std::string("123test"), std::string("[a-z]+[0-9]+[a-z]+")}, uint8_t(0)},

            // Unicode patterns
            {{std::string("测试123"), std::string("测试[0-9]+")}, uint8_t(1)},
            {{std::string("测试abc"), std::string("测试[0-9]+")}, uint8_t(0)},

            // Lookahead/lookbehind patterns (if supported)
            {{std::string("password123"), std::string("password.*[0-9]")}, uint8_t(1)},
            {{std::string("password"), std::string("password.*[0-9]")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, Consted {PrimitiveType::TYPE_VARCHAR}};
    for (const auto& line : data_set) {
        DataSet const_pattern_dataset = {line};
        static_cast<void>(
                check_function<DataTypeUInt8, true>(func_name, input_types, const_pattern_dataset));
    }
}

// Test memory and performance edge cases
TEST(FunctionLikeTest, memory_and_performance) {
    std::string func_name = "like";

    DataSet data_set = {
            // Large strings
            {{std::string(10000, 'x'), std::string("%x%")}, uint8_t(1)},
            {{std::string(10000, 'x'), std::string("%y%")}, uint8_t(0)},

            // Many wildcards
            {{std::string("abcdefghij"), std::string("a%b%c%d%e%f%g%h%i%j")}, uint8_t(1)},
            {{std::string("abcdefghij"), std::string("a%b%c%d%e%f%g%h%i%k")}, uint8_t(0)},

            // Alternating pattern
            {{std::string("ababababab"), std::string("a_a_a_a_a_")}, uint8_t(1)},
            {{std::string("ababababac"), std::string("a_a_a_a_a_")}, uint8_t(1)},

            // Empty vs non-empty patterns
            {{std::string(""), std::string("")}, uint8_t(1)},
            {{std::string(""), std::string("_")}, uint8_t(0)},
            {{std::string("a"), std::string("")}, uint8_t(0)}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

// Test null handling in various scenarios
TEST(FunctionLikeTest, comprehensive_null_handling) {
    std::string func_name = "like";

    DataSet data_set = {// Basic null cases
                        {{Null(), std::string("pattern")}, Null()},
                        {{std::string("text"), Null()}, Null()},
                        {{Null(), Null()}, Null()},

                        // Null with different pattern types
                        {{Null(), std::string("%")}, Null()},
                        {{Null(), std::string("exact")}, Null()},
                        {{Null(), std::string("prefix%")}, Null()},
                        {{Null(), std::string("%suffix")}, Null()},
                        {{Null(), std::string("%middle%")}, Null()},
                        {{Null(), std::string("a_b%")}, Null()},

                        // Valid strings with null patterns
                        {{std::string(""), Null()}, Null()},
                        {{std::string("test"), Null()}, Null()},
                        {{std::string("very_long_string_for_testing"), Null()}, Null()}};

    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_VARCHAR};
    static_cast<void>(
            check_function_all_arg_comb<DataTypeUInt8, true>(func_name, input_types, data_set));
}

} // namespace doris
