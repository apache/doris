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

#include <glog/logging.h>
#include <re2/re2.h>
#include <re2/stringpiece.h>
#include <stddef.h>
#include <unicode/utf8.h>

#include <algorithm>
#include <boost/regex.hpp>
#include <initializer_list>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/check.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/column/column_execute_util.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "exec/common/stringop_substring.h"
#include "exec/common/util.hpp"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "exprs/string_functions.h"

namespace doris {
#include "common/compile_check_begin.h"

static bool advance_re2_search_position(const char* data, size_t size,
                                        const re2::StringPiece& match, size_t& pos) {
    const size_t match_pos = match.data() - data;
    if (match.empty()) {
        if (match_pos == size) {
            return false;
        }
        size_t next_pos = match_pos;
        UChar32 character;
        U8_NEXT(data, next_pos, size, character);
        // Doris strings can contain malformed UTF-8, so make byte-wise progress on decode failure.
        pos = character < 0 ? match_pos + 1 : next_pos;
    } else {
        pos = match_pos + match.size();
    }
    return true;
}

// The regexp functions below handle NULL rows themselves (use_default_implementation_for_nulls()
// returns false). The framework's default path runs a function over the nested column of a
// Nullable argument, and the bytes stored under a NULL slot are whatever the producer left there;
// compiling them as a pattern could fail and abort a query whose result for that row is simply
// NULL.
//
// Strips Nullable from every argument into `nested_block` (a ColumnConst wrapper stays, so the
// const/full handling of the functions applies unchanged) and ORs the argument null maps into
// `null_map`, which the functions skip while executing and hand back as the result null map.
// Returns false when an argument is a NULL constant: the whole result is NULL.
bool unnest_regexp_arguments(const Block& block, const ColumnNumbers& arguments,
                             Block& nested_block, ColumnNumbers& nested_arguments,
                             NullMap& null_map) {
    for (const auto argument : arguments) {
        const auto& column = block.get_by_position(argument);
        NullableColumnInfo info;
        if (column.type->is_nullable()) {
            info = column.get_nullable_column_info();
            if (info.only_null) {
                return false;
            }
            if (info.has_null) {
                // A ColumnConst holding NULL is only_null, so this is a full column.
                DCHECK(!info.is_const);
                VectorizedUtils::update_null_map(null_map,
                                                 column.get_nullable_null_map_column()->get_data());
            }
        }
        nested_arguments.push_back(nested_block.columns());
        nested_block.insert(column.unnest_nullable(info, false));
    }
    return true;
}

// Shared execute() of the regexp functions, choosing the NULL handling once per block. The
// result column is `execute(check_null, block, arguments, null_map)`:
// - no argument is Nullable: `check_null` is std::false_type, `block`/`arguments` are the
//   original ones and `null_map` is nullptr, so the functions have no input NULL row to skip;
// - otherwise a NULL constant argument makes the result a NULL constant, else `check_null` is
//   std::true_type, `block`/`arguments` are the Nullable-stripped arguments and `null_map` marks
//   the NULL rows to skip.
// Use regexp_result_null_map() to get the NULL map of a Nullable result.
template <typename Execute>
Status execute_regexp_with_nulls(Block& block, const ColumnNumbers& arguments, uint32_t result,
                                 size_t input_rows_count, Execute&& execute) {
    auto& result_column = block.get_by_position(result);
    if (!have_null_column(block, arguments)) {
        result_column.column = execute(std::false_type {}, block, arguments, nullptr);
        return Status::OK();
    }
    auto null_map = ColumnUInt8::create(input_rows_count, 0);
    Block nested_block;
    ColumnNumbers nested_arguments;
    if (!unnest_regexp_arguments(block, arguments, nested_block, nested_arguments,
                                 null_map->get_data())) {
        result_column.column = result_column.type->create_column_const(
                input_rows_count, Field::create_field<TYPE_NULL>(Null()));
        return Status::OK();
    }
    result_column.column =
            execute(std::true_type {}, nested_block, nested_arguments, std::move(null_map));
    return Status::OK();
}

// The NULL map of a regexp function's Nullable result: starts as the input NULL rows handed out
// by execute_regexp_with_nulls(), or all zeros when there is none. Functions may still mark
// further rows NULL, e.g. regexp_extract_or_null on no match.
template <bool CheckNull>
ColumnUInt8::MutablePtr regexp_result_null_map(ColumnUInt8::MutablePtr null_map,
                                               size_t input_rows_count) {
    if constexpr (CheckNull) {
        DCHECK(null_map);
        return null_map;
    } else {
        DCHECK(!null_map);
        return ColumnUInt8::create(input_rows_count, 0);
    }
}

// Collects the argument columns of a regexp function whose first argument is the input string
// and `parameters` are the pattern-side arguments: the input string is materialized, and the
// parameters stay unpacked constants when all of them are constant, which is returned.
template <size_t N>
bool prepare_regexp_argument_columns(Block& block, const ColumnNumbers& arguments,
                                     const std::initializer_list<size_t>& parameters,
                                     ColumnPtr (&argument_columns)[N]) {
    bool col_const[N];
    for (size_t i = 0; i < N; ++i) {
        col_const[i] = is_column_const(*block.get_by_position(arguments[i]).column);
    }
    argument_columns[0] =
            block.get_by_position(arguments[0]).column->convert_to_full_column_if_const();
    default_preprocess_parameter_columns(argument_columns, col_const, parameters, block, arguments);
    return std::ranges::all_of(parameters, [&](size_t i) { return col_const[i]; });
}

// Helper structure to hold either RE2 or Boost.Regex
struct RegexpExtractEngine {
    std::unique_ptr<re2::RE2> re2_regex;
    std::unique_ptr<boost::regex> boost_regex;

    bool is_boost() const { return boost_regex != nullptr; }
    bool is_re2() const { return re2_regex != nullptr; }

    // Try to compile with RE2 first, fallback to Boost.Regex if RE2 fails
    static bool compile(const StringRef& pattern, std::string* error_str,
                        RegexpExtractEngine& engine, bool enable_extended_regex) {
        re2::RE2::Options options;
        options.set_log_errors(false); // avoid RE2 printing to stderr; we handle errors ourselves
        options.set_dot_nl(true); // make '.' match '\n' by default, consistent with REGEXP/LIKE
        engine.re2_regex =
                std::make_unique<re2::RE2>(re2::StringPiece(pattern.data, pattern.size), options);

        if (engine.re2_regex->ok()) {
            return true;
        } else if (!enable_extended_regex) {
            *error_str = fmt::format(
                    "Invalid regex pattern: {}. Error: {}. If you need advanced regex features, "
                    "try setting enable_extended_regex=true",
                    std::string(pattern.data, pattern.size), engine.re2_regex->error());
            return false;
        }

        // RE2 failed, try Boost.Regex for advanced features like zero-width assertions
        engine.re2_regex.reset();
        try {
            boost::regex::flag_type flags = boost::regex::normal;
            engine.boost_regex = std::make_unique<boost::regex>(pattern.data,
                                                                pattern.data + pattern.size, flags);
            return true;
        } catch (const boost::regex_error& e) {
            if (error_str) {
                *error_str = fmt::format("Invalid regex pattern: {}. Error: {}",
                                         std::string(pattern.data, pattern.size), e.what());
            }
            return false;
        }
    }

    // Get number of capturing groups
    int number_of_capturing_groups() const {
        if (is_re2()) {
            return re2_regex->NumberOfCapturingGroups();
        } else if (is_boost()) {
            return static_cast<int>(boost_regex->mark_count());
        }
        return 0;
    }

    // Match function for extraction
    bool match_and_extract(const char* data, size_t size, int index, std::string& result) const {
        if (is_re2()) {
            int max_matches = 1 + re2_regex->NumberOfCapturingGroups();
            if (index >= max_matches) {
                return false;
            }
            std::vector<re2::StringPiece> matches(max_matches);
            bool success = re2_regex->Match(re2::StringPiece(data, size), 0, size,
                                            re2::RE2::UNANCHORED, matches.data(), max_matches);
            if (success && index < matches.size()) {
                const re2::StringPiece& match = matches[index];
                result.assign(match.data(), match.size());
                return true;
            }
            return false;
        } else if (is_boost()) {
            boost::cmatch matches;
            bool success = boost::regex_search(data, data + size, matches, *boost_regex);
            if (success && index < matches.size()) {
                result = matches[index].str();
                return true;
            }
            return false;
        }
        return false;
    }

    // Match all occurrences and extract the first capturing group
    void match_all_and_extract(const char* data, size_t size,
                               std::vector<std::string>& results) const {
        if (is_re2()) {
            int max_matches = 1 + re2_regex->NumberOfCapturingGroups();
            if (max_matches < 2) {
                return; // No capturing groups
            }

            const re2::StringPiece input(data, size);
            size_t pos = 0;
            while (pos < size) {
                std::vector<re2::StringPiece> matches(max_matches);
                bool success = re2_regex->Match(input, pos, size, re2::RE2::UNANCHORED,
                                                matches.data(), max_matches);
                if (!success) {
                    break;
                }
                const bool can_continue = advance_re2_search_position(data, size, matches[0], pos);
                if (matches[0].empty()) {
                    if (!can_continue) {
                        break;
                    }
                    continue;
                }
                // Extract first capturing group
                if (matches.size() > 1 && !matches[1].empty()) {
                    results.emplace_back(matches[1].data(), matches[1].size());
                }
            }
        } else if (is_boost()) {
            const char* search_start = data;
            const char* search_end = data + size;
            boost::match_results<const char*> matches;

            while (boost::regex_search(search_start, search_end, matches, *boost_regex)) {
                if (matches.size() > 1 && matches[1].matched) {
                    results.emplace_back(matches[1].str());
                }
                if (matches[0].length() == 0) {
                    if (search_start == search_end) {
                        break;
                    }
                    search_start += 1;
                } else {
                    search_start = matches[0].second;
                }
            }
        }
    }
};

struct RegexpCountImpl {
    using StringColumnView = ColumnView<TYPE_STRING>;

    // `null_map` holds the NULL rows to skip when CheckNull, and is nullptr otherwise.
    template <bool CheckNull>
    static void execute_impl(FunctionContext* context, ColumnPtr argument_columns[],
                             size_t input_rows_count, ColumnInt32::Container& result_data,
                             const NullMap* null_map) {
        auto str_col = StringColumnView::create(argument_columns[0]);
        auto pattern_col = StringColumnView::create(argument_columns[1]);
        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if ((*null_map)[i]) {
                    result_data[i] = 0;
                    continue;
                }
            }
            DCHECK(!str_col.is_null_at(i));
            DCHECK(!pattern_col.is_null_at(i));
            result_data[i] = _execute_inner_loop(context, str_col, pattern_col, i);
        }
    }
    static int _execute_inner_loop(FunctionContext* context, const StringColumnView& str_col,
                                   const StringColumnView& pattern_col, const size_t index_now) {
        auto* re = reinterpret_cast<re2::RE2*>(
                context->get_function_state(FunctionContext::THREAD_LOCAL));
        std::unique_ptr<re2::RE2> scoped_re;
        if (re == nullptr) {
            std::string error_str;
            const auto pattern = pattern_col.value_at(index_now);
            bool st = StringFunctions::compile_regex(pattern, &error_str, StringRef(), StringRef(),
                                                     scoped_re);
            if (!st) {
                context->add_warning(error_str.c_str());
                throw Exception(Status::InvalidArgument(error_str));
            }
            re = scoped_re.get();
        }

        const auto str = str_col.value_at(index_now);
        int count = 0;
        size_t pos = 0;
        const re2::StringPiece input(str.data, str.size);
        while (pos < str.size) {
            re2::StringPiece match;

            bool success = re->Match(input, pos, str.size, re2::RE2::UNANCHORED, &match, 1);
            if (!success) {
                break;
            }
            const bool can_continue = advance_re2_search_position(str.data, str.size, match, pos);
            if (match.empty()) {
                if (!can_continue) {
                    break;
                }
                continue;
            }
            count++;
        }

        return count;
    }
};

class FunctionRegexpCount : public IFunction {
public:
    static constexpr auto name = "regexp_count";

    static FunctionPtr create() { return std::make_shared<FunctionRegexpCount>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override { return 2; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return std::make_shared<DataTypeInt32>();
    }

    bool use_default_implementation_for_nulls() const override { return false; }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override {
        if (scope == FunctionContext::THREAD_LOCAL) {
            if (context->is_col_constant(1)) {
                DCHECK(!context->get_function_state(scope));
                const auto pattern_col = context->get_constant_col(1)->column_ptr;
                const auto& pattern = pattern_col->get_data_at(0);
                if (pattern.size == 0) {
                    return Status::OK();
                }

                std::string error_str;
                std::unique_ptr<re2::RE2> scoped_re;
                bool st = StringFunctions::compile_regex(pattern, &error_str, StringRef(),
                                                         StringRef(), scoped_re);
                if (!st) {
                    context->set_error(error_str.c_str());
                    return Status::InvalidArgument(error_str);
                }
                std::shared_ptr<re2::RE2> re(scoped_re.release());
                context->set_function_state(scope, re);
            }
        }
        return Status::OK();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        const bool result_nullable = block.get_by_position(result).type->is_nullable();
        return execute_regexp_with_nulls(
                block, arguments, result, input_rows_count,
                [&](auto check_null, const Block& args_block, const ColumnNumbers& args,
                    ColumnUInt8::MutablePtr null_map) -> ColumnPtr {
                    auto result_data_column = ColumnInt32::create(input_rows_count);
                    ColumnPtr argument_columns[2] = {args_block.get_by_position(args[0]).column,
                                                     args_block.get_by_position(args[1]).column};
                    const NullMap* input_null_map = nullptr;
                    if constexpr (check_null) {
                        input_null_map = &null_map->get_data();
                    }
                    RegexpCountImpl::execute_impl<check_null>(
                            context, argument_columns, input_rows_count,
                            result_data_column->get_data(), input_null_map);
                    if constexpr (check_null) {
                        // The result of regexp_count is nullable whenever an argument is.
                        DORIS_CHECK(result_nullable);
                    }
                    if (!result_nullable) {
                        return result_data_column;
                    }
                    return ColumnNullable::create(std::move(result_data_column),
                                                  regexp_result_null_map<check_null>(
                                                          std::move(null_map), input_rows_count));
                });
    }
};

struct ThreeParamTypes {
    static DataTypes get_variadic_argument_types() {
        return {std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>(),
                std::make_shared<DataTypeString>()};
    }
};

struct FourParamTypes {
    static DataTypes get_variadic_argument_types() {
        return {std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>(),
                std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>()};
    }
};

// template FunctionRegexpFunctionality is used for regexp_replace/regexp_replace_one
template <typename Impl, typename ParamTypes>
class FunctionRegexpReplace : public IFunction {
public:
    static constexpr auto name = Impl::name;

    static FunctionPtr create() { return std::make_shared<FunctionRegexpReplace>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override {
        return get_variadic_argument_types_impl().size();
    }

    bool is_variadic() const override { return true; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return make_nullable(std::make_shared<DataTypeString>());
    }

    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypes get_variadic_argument_types_impl() const override {
        return ParamTypes::get_variadic_argument_types();
    }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override {
        if (scope == FunctionContext::THREAD_LOCAL) {
            if (context->is_col_constant(1)) {
                DCHECK(!context->get_function_state(scope));
                const auto pattern_col = context->get_constant_col(1)->column_ptr;
                const auto& pattern = pattern_col->get_data_at(0);
                if (pattern.size == 0) {
                    return Status::OK();
                }

                std::string error_str;
                std::unique_ptr<re2::RE2> scoped_re;
                StringRef options_value;
                if constexpr (std::is_same_v<FourParamTypes, ParamTypes>) {
                    DCHECK_EQ(context->get_num_args(), 4);
                    DCHECK(context->is_col_constant(3));
                    const auto options_col = context->get_constant_col(3)->column_ptr;
                    options_value = options_col->get_data_at(0);
                }

                bool st = StringFunctions::compile_regex(pattern, &error_str, StringRef(),
                                                         options_value, scoped_re);
                if (!st) {
                    context->set_error(error_str.c_str());
                    return Status::InvalidArgument(error_str);
                }
                std::shared_ptr<re2::RE2> re(scoped_re.release());
                context->set_function_state(scope, re);
            }
        }
        return Status::OK();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        return execute_regexp_with_nulls(
                block, arguments, result, input_rows_count,
                [&](auto check_null, Block& args_block, const ColumnNumbers& args,
                    ColumnUInt8::MutablePtr null_map) -> ColumnPtr {
                    auto result_data_column = ColumnString::create();
                    auto& result_data = result_data_column->get_chars();
                    auto& result_offset = result_data_column->get_offsets();
                    result_offset.resize(input_rows_count);
                    auto result_null_map = regexp_result_null_map<check_null>(std::move(null_map),
                                                                              input_rows_count);

                    ColumnPtr argument_columns[3];
                    const bool parameters_const = prepare_regexp_argument_columns(
                            args_block, args, {1, 2}, argument_columns);

                    StringRef options_value;
                    if (parameters_const) {
                        Impl::template execute_impl_const_args<check_null>(
                                context, argument_columns, options_value, input_rows_count,
                                result_data, result_offset, result_null_map->get_data());
                    } else {
                        // the options have check in FE, so is always const, and get idx of 0
                        if (args.size() == 4) {
                            options_value =
                                    args_block.get_by_position(args[3]).column->get_data_at(0);
                        }
                        Impl::template execute_impl<check_null>(
                                context, argument_columns, options_value, input_rows_count,
                                result_data, result_offset, result_null_map->get_data());
                    }

                    return ColumnNullable::create(std::move(result_data_column),
                                                  std::move(result_null_map));
                });
    }
};

struct RegexpReplaceImpl {
    static constexpr auto name = "regexp_replace";

    // `null_map` holds the NULL rows to skip when CheckNull.
    template <bool CheckNull>
    static void execute_impl(FunctionContext* context, ColumnPtr argument_columns[],
                             const StringRef& options_value, size_t input_rows_count,
                             ColumnString::Chars& result_data, ColumnString::Offsets& result_offset,
                             const NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* replace_col = check_and_get_column<ColumnString>(argument_columns[2].get());

        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            _execute_inner_loop<false>(context, str_col, pattern_col, replace_col, options_value,
                                       result_data, result_offset, i);
        }
    }

    template <bool CheckNull>
    static void execute_impl_const_args(FunctionContext* context, ColumnPtr argument_columns[],
                                        const StringRef& options_value, size_t input_rows_count,
                                        ColumnString::Chars& result_data,
                                        ColumnString::Offsets& result_offset,
                                        const NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* replace_col = check_and_get_column<ColumnString>(argument_columns[2].get());

        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            _execute_inner_loop<true>(context, str_col, pattern_col, replace_col, options_value,
                                      result_data, result_offset, i);
        }
    }
    template <bool Const>
    static void _execute_inner_loop(FunctionContext* context, const ColumnString* str_col,
                                    const ColumnString* pattern_col,
                                    const ColumnString* replace_col, const StringRef& options_value,
                                    ColumnString::Chars& result_data,
                                    ColumnString::Offsets& result_offset, const size_t index_now) {
        auto* re = reinterpret_cast<re2::RE2*>(
                context->get_function_state(FunctionContext::THREAD_LOCAL));
        std::unique_ptr<re2::RE2> scoped_re; // destroys re if state->re is nullptr
        if (re == nullptr) {
            std::string error_str;
            const auto& pattern = pattern_col->get_data_at(index_check_const(index_now, Const));
            bool st = StringFunctions::compile_regex(pattern, &error_str, StringRef(),
                                                     options_value, scoped_re);
            if (!st) {
                context->add_warning(error_str.c_str());
                throw Exception(Status::InvalidArgument(error_str));
            }
            re = scoped_re.get();
        }

        re2::StringPiece replace_str = re2::StringPiece(
                replace_col->get_data_at(index_check_const(index_now, Const)).to_string_view());

        std::string result_str(str_col->get_data_at(index_now).to_string());
        re2::RE2::GlobalReplace(&result_str, *re, replace_str);
        StringOP::push_value_string(result_str, index_now, result_data, result_offset);
    }
};

struct RegexpReplaceOneImpl {
    static constexpr auto name = "regexp_replace_one";

    template <bool CheckNull>
    static void execute_impl(FunctionContext* context, ColumnPtr argument_columns[],
                             const StringRef& options_value, size_t input_rows_count,
                             ColumnString::Chars& result_data, ColumnString::Offsets& result_offset,
                             const NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* replace_col = check_and_get_column<ColumnString>(argument_columns[2].get());
        // 3 args
        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            _execute_inner_loop<false>(context, str_col, pattern_col, replace_col, options_value,
                                       result_data, result_offset, i);
        }
    }

    template <bool CheckNull>
    static void execute_impl_const_args(FunctionContext* context, ColumnPtr argument_columns[],
                                        const StringRef& options_value, size_t input_rows_count,
                                        ColumnString::Chars& result_data,
                                        ColumnString::Offsets& result_offset,
                                        const NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* replace_col = check_and_get_column<ColumnString>(argument_columns[2].get());
        // 3 args
        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            _execute_inner_loop<true>(context, str_col, pattern_col, replace_col, options_value,
                                      result_data, result_offset, i);
        }
    }
    template <bool Const>
    static void _execute_inner_loop(FunctionContext* context, const ColumnString* str_col,
                                    const ColumnString* pattern_col,
                                    const ColumnString* replace_col, const StringRef& options_value,
                                    ColumnString::Chars& result_data,
                                    ColumnString::Offsets& result_offset, const size_t index_now) {
        re2::RE2* re = reinterpret_cast<re2::RE2*>(
                context->get_function_state(FunctionContext::THREAD_LOCAL));
        std::unique_ptr<re2::RE2> scoped_re; // destroys re if state->re is nullptr
        if (re == nullptr) {
            std::string error_str;
            const auto& pattern = pattern_col->get_data_at(index_check_const(index_now, Const));
            bool st = StringFunctions::compile_regex(pattern, &error_str, StringRef(),
                                                     options_value, scoped_re);
            if (!st) {
                context->add_warning(error_str.c_str());
                throw Exception(Status::InvalidArgument(error_str));
            }
            re = scoped_re.get();
        }

        re2::StringPiece replace_str = re2::StringPiece(
                replace_col->get_data_at(index_check_const(index_now, Const)).to_string_view());

        std::string result_str(str_col->get_data_at(index_now).to_string());
        re2::RE2::Replace(&result_str, *re, replace_str);
        StringOP::push_value_string(result_str, index_now, result_data, result_offset);
    }
};

template <bool ReturnNull>
struct RegexpExtractImpl {
    static constexpr auto name = ReturnNull ? "regexp_extract_or_null" : "regexp_extract";
    // 3 args
    template <bool CheckNull>
    static void execute_impl(FunctionContext* context, ColumnPtr argument_columns[],
                             size_t input_rows_count, ColumnString::Chars& result_data,
                             ColumnString::Offsets& result_offset, NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* index_col = check_and_get_column<ColumnInt64>(argument_columns[2].get());
        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            const auto& index_data = index_col->get_int(i);
            if (index_data < 0) {
                ReturnNull ? StringOP::push_null_string(i, result_data, result_offset, null_map)
                           : StringOP::push_empty_string(i, result_data, result_offset);
                continue;
            }
            _execute_inner_loop<false>(context, str_col, pattern_col, index_data, result_data,
                                       result_offset, null_map, i);
        }
    }

    template <bool CheckNull>
    static void execute_impl_const_args(FunctionContext* context, ColumnPtr argument_columns[],
                                        size_t input_rows_count, ColumnString::Chars& result_data,
                                        ColumnString::Offsets& result_offset, NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* index_col = check_and_get_column<ColumnInt64>(argument_columns[2].get());

        const auto& index_data = index_col->get_int(0);
        if (index_data < 0) {
            for (size_t i = 0; i < input_rows_count; ++i) {
                ReturnNull ? StringOP::push_null_string(i, result_data, result_offset, null_map)
                           : StringOP::push_empty_string(i, result_data, result_offset);
            }
            return;
        }

        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }

            _execute_inner_loop<true>(context, str_col, pattern_col, index_data, result_data,
                                      result_offset, null_map, i);
        }
    }
    template <bool Const>
    static void _execute_inner_loop(FunctionContext* context, const ColumnString* str_col,
                                    const ColumnString* pattern_col, const Int64 index_data,
                                    ColumnString::Chars& result_data,
                                    ColumnString::Offsets& result_offset, NullMap& null_map,
                                    const size_t index_now) {
        auto* engine = reinterpret_cast<RegexpExtractEngine*>(
                context->get_function_state(FunctionContext::THREAD_LOCAL));
        std::unique_ptr<RegexpExtractEngine> scoped_engine;

        if (engine == nullptr) {
            std::string error_str;
            const auto& pattern = pattern_col->get_data_at(index_check_const(index_now, Const));
            scoped_engine = std::make_unique<RegexpExtractEngine>();
            bool st = RegexpExtractEngine::compile(pattern, &error_str, *scoped_engine,
                                                   context->state()->enable_extended_regex());
            if (!st) {
                context->add_warning(error_str.c_str());
                throw Exception(Status::InvalidArgument(error_str));
            }
            engine = scoped_engine.get();
        }

        const auto& str = str_col->get_data_at(index_now);

        int max_matches = 1 + engine->number_of_capturing_groups();
        if (index_data >= max_matches) {
            ReturnNull ? StringOP::push_null_string(index_now, result_data, result_offset, null_map)
                       : StringOP::push_empty_string(index_now, result_data, result_offset);
            return;
        }

        std::string match_result;
        bool success = engine->match_and_extract(str.data, str.size, static_cast<int>(index_data),
                                                 match_result);

        if (!success) {
            ReturnNull ? StringOP::push_null_string(index_now, result_data, result_offset, null_map)
                       : StringOP::push_empty_string(index_now, result_data, result_offset);
            return;
        }

        StringOP::push_value_string(std::string_view(match_result.data(), match_result.size()),
                                    index_now, result_data, result_offset);
    }
};

struct RegexpExtractAllImpl {
    static constexpr auto name = "regexp_extract_all";

    size_t get_number_of_arguments() const { return 2; }

    template <bool CheckNull>
    static void execute_impl(FunctionContext* context, ColumnPtr argument_columns[],
                             size_t input_rows_count, ColumnString::Chars& result_data,
                             ColumnString::Offsets& result_offset, const NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        for (int i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            _execute_inner_loop<false>(context, str_col, pattern_col, result_data, result_offset,
                                       i);
        }
    }

    template <bool CheckNull>
    static void execute_impl_const_args(FunctionContext* context, ColumnPtr argument_columns[],
                                        size_t input_rows_count, ColumnString::Chars& result_data,
                                        ColumnString::Offsets& result_offset,
                                        const NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        for (int i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            _execute_inner_loop<true>(context, str_col, pattern_col, result_data, result_offset, i);
        }
    }
    template <bool Const>
    static void _execute_inner_loop(FunctionContext* context, const ColumnString* str_col,
                                    const ColumnString* pattern_col,
                                    ColumnString::Chars& result_data,
                                    ColumnString::Offsets& result_offset, const size_t index_now) {
        auto* engine = reinterpret_cast<RegexpExtractEngine*>(
                context->get_function_state(FunctionContext::THREAD_LOCAL));
        std::unique_ptr<RegexpExtractEngine> scoped_engine;

        if (engine == nullptr) {
            std::string error_str;
            const auto& pattern = pattern_col->get_data_at(index_check_const(index_now, Const));
            scoped_engine = std::make_unique<RegexpExtractEngine>();
            bool st = RegexpExtractEngine::compile(pattern, &error_str, *scoped_engine,
                                                   context->state()->enable_extended_regex());
            if (!st) {
                context->add_warning(error_str.c_str());
                throw Exception(Status::InvalidArgument(error_str));
            }
            engine = scoped_engine.get();
        }

        if (engine->number_of_capturing_groups() == 0) {
            StringOP::push_empty_string(index_now, result_data, result_offset);
            return;
        }
        const auto& str = str_col->get_data_at(index_now);
        std::vector<std::string> res_matches;
        engine->match_all_and_extract(str.data, str.size, res_matches);

        if (res_matches.empty()) {
            StringOP::push_empty_string(index_now, result_data, result_offset);
            return;
        }

        std::string res = "[";
        for (int j = 0; j < res_matches.size(); ++j) {
            res += "'" + res_matches[j] + "'";
            if (j < res_matches.size() - 1) {
                res += ",";
            }
        }
        res += "]";
        StringOP::push_value_string(std::string_view(res), index_now, result_data, result_offset);
    }
};

// template FunctionRegexpFunctionality is used for regexp_xxxx series functions, not for regexp match.
template <typename Impl>
class FunctionRegexpFunctionality : public IFunction {
public:
    static constexpr auto name = Impl::name;

    static FunctionPtr create() { return std::make_shared<FunctionRegexpFunctionality>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override {
        if constexpr (std::is_same_v<Impl, RegexpExtractAllImpl>) {
            return 2;
        }
        return 3;
    }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return make_nullable(std::make_shared<DataTypeString>());
    }

    bool use_default_implementation_for_nulls() const override { return false; }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override {
        if (scope == FunctionContext::THREAD_LOCAL) {
            if (context->is_col_constant(1)) {
                DCHECK(!context->get_function_state(scope));
                const auto pattern_col = context->get_constant_col(1)->column_ptr;
                const auto& pattern = pattern_col->get_data_at(0);
                if (pattern.size == 0) {
                    return Status::OK();
                }

                std::string error_str;
                auto engine = std::make_shared<RegexpExtractEngine>();
                bool st = RegexpExtractEngine::compile(pattern, &error_str, *engine,
                                                       context->state()->enable_extended_regex());
                if (!st) {
                    context->set_error(error_str.c_str());
                    return Status::InvalidArgument(error_str);
                }
                context->set_function_state(scope, engine);
            }
        }
        return Status::OK();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        return execute_regexp_with_nulls(
                block, arguments, result, input_rows_count,
                [&](auto check_null, Block& args_block, const ColumnNumbers& args,
                    ColumnUInt8::MutablePtr null_map) -> ColumnPtr {
                    auto result_null_map = regexp_result_null_map<check_null>(std::move(null_map),
                                                                              input_rows_count);
                    auto result_data_column = ColumnString::create();
                    auto& result_data = result_data_column->get_chars();
                    auto& result_offset = result_data_column->get_offsets();
                    result_offset.resize(input_rows_count);

                    bool parameters_const;
                    constexpr size_t num_args = std::is_same_v<Impl, RegexpExtractAllImpl> ? 2 : 3;
                    ColumnPtr argument_columns[num_args];
                    if constexpr (std::is_same_v<Impl, RegexpExtractAllImpl>) {
                        parameters_const = prepare_regexp_argument_columns(args_block, args, {1},
                                                                           argument_columns);
                    } else {
                        parameters_const = prepare_regexp_argument_columns(args_block, args, {1, 2},
                                                                           argument_columns);
                    }
                    if (parameters_const) {
                        Impl::template execute_impl_const_args<check_null>(
                                context, argument_columns, input_rows_count, result_data,
                                result_offset, result_null_map->get_data());
                    } else {
                        Impl::template execute_impl<check_null>(
                                context, argument_columns, input_rows_count, result_data,
                                result_offset, result_null_map->get_data());
                    }
                    return ColumnNullable::create(std::move(result_data_column),
                                                  std::move(result_null_map));
                });
    }
};

void register_function_regexp_extract(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionRegexpReplace<RegexpReplaceImpl, ThreeParamTypes>>();
    factory.register_function<FunctionRegexpReplace<RegexpReplaceImpl, FourParamTypes>>();
    factory.register_function<FunctionRegexpReplace<RegexpReplaceOneImpl, ThreeParamTypes>>();
    factory.register_function<FunctionRegexpReplace<RegexpReplaceOneImpl, FourParamTypes>>();
    factory.register_function<FunctionRegexpFunctionality<RegexpExtractImpl<true>>>();
    factory.register_function<FunctionRegexpFunctionality<RegexpExtractImpl<false>>>();
    factory.register_function<FunctionRegexpFunctionality<RegexpExtractAllImpl>>();
    factory.register_function<FunctionRegexpCount>();
}

} // namespace doris
