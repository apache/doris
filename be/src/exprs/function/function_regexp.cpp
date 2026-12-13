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
#include <limits>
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
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_execute_util.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "cpp/sync_point.h"
#include "exec/common/stringop_substring.h"
#include "exec/common/util.hpp"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "exprs/string_functions.h"
#include "runtime/runtime_state.h"

namespace doris {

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
            // Iterate over the whole input instead of re-running regex_search on a
            // shrinking range: the iterator keeps the preceding text visible to
            // lookbehind/`^`/`\b` and steps past zero-width matches (e.g. lookahead)
            // without matching the same position twice.
            boost::cregex_iterator it(data, data + size, *boost_regex);
            boost::cregex_iterator end;
            for (; it != end; ++it) {
                const auto& matches = *it;
                if (matches.size() > 1 && matches[1].matched) {
                    results.emplace_back(matches[1].str());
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
                context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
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
        if (scope == FunctionContext::FunctionStateScope::THREAD_LOCAL) {
            if (context->is_col_constant(1)) {
                DCHECK(!context->get_function_state(scope));
                const auto pattern_col = context->get_constant_col(1)->column_ptr();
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

struct RegexpPositionRow {
    StringRef haystack;
    StringRef pattern;
    Int64 position;
    Int64 occurrence;
    Int64 return_option;
    StringRef flags;
    Int64 subexpression;
};

struct RegexpPositionFlags {
    bool case_insensitive = false;
    bool multiline = false;
    bool dot_matches_newline = false;
};

static Status parse_regexp_position_flags(StringRef flags, RegexpPositionFlags* parsed) {
    for (size_t i = 0; i < flags.size; ++i) {
        switch (flags.data[i]) {
        case 'i':
            parsed->case_insensitive = true;
            break;
        case 'c':
            parsed->case_insensitive = false;
            break;
        case 'm':
        case 'n':
            parsed->multiline = true;
            break;
        case 's':
            parsed->dot_matches_newline = true;
            break;
        default:
            return Status::InvalidArgument(
                    "Invalid regexp_position flag (byte {}): expected lowercase i, c, m, n, or s",
                    static_cast<unsigned int>(static_cast<unsigned char>(flags.data[i])));
        }
    }
    return Status::OK();
}

static std::string prepare_regexp_position_pattern(StringRef pattern, StringRef flags,
                                                   const RegexpPositionFlags& parsed) {
    // An unflagged empty literal must stay empty for its byte-by-byte search path; even
    // flags="c" needs a prefix so the same literal uses the general RE2 path.
    if (flags.size == 0) {
        return {pattern.data, pattern.size};
    }

    std::string prepared = "(?";
    if (parsed.case_insensitive) {
        prepared += 'i';
    }
    if (parsed.multiline) {
        prepared += 'm';
    }
    if (parsed.dot_matches_newline) {
        prepared += 's';
    }
    if (!parsed.case_insensitive) {
        prepared += "-i";
    }
    prepared += ')';
    prepared.append(pattern.data, pattern.size);
    return prepared;
}

class RegexpPositionVectorReader {
public:
    RegexpPositionVectorReader(const Block& block, const ColumnNumbers& arguments) {
        for (size_t i = 0; i < 7; ++i) {
            const auto* column = block.get_by_position(arguments[i]).column.get();
            if (const auto* constant = check_and_get_column<ColumnConst>(column)) {
                _columns[i] = &constant->get_data_column();
                _is_const[i] = true;
            } else {
                _columns[i] = column;
                _is_const[i] = false;
            }
            if (const auto* nullable = check_and_get_column<ColumnNullable>(_columns[i])) {
                _null_maps[i] = &nullable->get_null_map_data();
                _columns[i] = &nullable->get_nested_column();
            }
        }
    }

    bool is_null_at(size_t argument, size_t row) const {
        return _null_maps[argument] && (*_null_maps[argument])[_is_const[argument] ? 0 : row];
    }

    bool is_null_at(size_t row) const {
        for (size_t argument = 0; argument < 7; ++argument) {
            if (is_null_at(argument, row)) {
                return true;
            }
        }
        return false;
    }

    RegexpPositionRow read(size_t row) {
        // Delay the first read so a NULL constant haystack can be skipped by the row NULL check.
        if (_is_const[0] && !_constant_haystack_read) {
            _constant_haystack = _columns[0]->get_data_at(0);
            _constant_haystack_read = true;
        }
        auto haystack = _is_const[0] ? _constant_haystack : _columns[0]->get_data_at(row);
        // An empty column string may have a NULL data pointer. Use the same stable
        // non-NULL base for RE2 matches and offset subtraction, e.g. for ("", "").
        if (haystack.size == 0) {
            haystack.data = "";
        }
        return {.haystack = haystack,
                .pattern = _columns[1]->get_data_at(_is_const[1] ? 0 : row),
                .position = _columns[2]->get_int(_is_const[2] ? 0 : row),
                .occurrence = _columns[3]->get_int(_is_const[3] ? 0 : row),
                .return_option = _columns[4]->get_int(_is_const[4] ? 0 : row),
                .flags = _columns[5]->get_data_at(_is_const[5] ? 0 : row),
                .subexpression = _columns[6]->get_int(_is_const[6] ? 0 : row)};
    }

private:
    const IColumn* _columns[7];
    bool _is_const[7];
    const NullMap* _null_maps[7] = {};
    StringRef _constant_haystack;
    bool _constant_haystack_read = false;
};

class FunctionRegexpPosition : public IFunction {
private:
    struct State {
        std::unique_ptr<re2::RE2> compiled_pattern;
        int capturing_groups = 0;
        std::vector<re2::StringPiece> matches;
    };

public:
    static constexpr auto name = "regexp_position";

    static FunctionPtr create() { return std::make_shared<FunctionRegexpPosition>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override { return 7; }

    ColumnNumbers get_arguments_that_are_always_constant() const override { return {1, 5}; }

    bool use_default_implementation_for_nulls() const override { return false; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        auto result_type = std::make_shared<DataTypeInt64>();
        const bool nullable = std::ranges::any_of(arguments, [](const DataTypePtr& type) {
            return type->is_nullable() || type->is_null_literal();
        });
        if (nullable) {
            return make_nullable(result_type);
        }
        return result_type;
    }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override {
        if (scope == FunctionContext::FunctionStateScope::THREAD_LOCAL) {
            context->set_function_state(scope, std::make_shared<State>());
        }
        return Status::OK();
    }

    Status execute_impl(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t input_rows_count) const override {
        RegexpPositionVectorReader reader(block, arguments);
        auto result_data_column = ColumnInt64::create(input_rows_count);
        const bool result_nullable = block.get_by_position(result).type->is_nullable();
        ColumnUInt8::MutablePtr result_null_map;
        if (result_nullable) {
            result_null_map = ColumnUInt8::create(input_rows_count, 0);
        }
        auto* state = static_cast<State*>(
                context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
        DORIS_CHECK(state);
        for (size_t row = 0; row < input_rows_count; ++row) {
            // A NULL in any argument makes the whole row NULL; nested placeholders may contain
            // invalid values, so skip every nested read before processing that row.
            if (reader.is_null_at(row)) {
                DORIS_CHECK(result_nullable);
                result_null_map->get_data()[row] = 1;
                continue;
            }
            auto values = reader.read(row);
            if (!state->compiled_pattern) {
                RETURN_IF_ERROR(compile_pattern(values, state));
            }
            RETURN_IF_ERROR(validate_numeric_arguments(values, state->capturing_groups));
            // Validate every numeric argument before returning 0 for an out-of-range start.
            // position=size+1 still permits an empty match at the end of the haystack.
            if (std::cmp_greater(values.position - 1, values.haystack.size)) {
                result_data_column->get_data()[row] = 0;
                continue;
            }
            re2::StringPiece match;
            if (!match_from_position(values, *state, &match)) {
                result_data_column->get_data()[row] = 0;
                continue;
            }
            RETURN_IF_ERROR(
                    get_return_position(values, match, &result_data_column->get_data()[row]));
        }
        if (result_nullable) {
            block.get_by_position(result).column = ColumnNullable::create(
                    std::move(result_data_column), std::move(result_null_map));
        } else {
            block.get_by_position(result).column = std::move(result_data_column);
        }
        return Status::OK();
    }

private:
    static Status compile_pattern(const RegexpPositionRow& values, State* state) {
        // Constant flags are meaningful only after a complete row exists. For example,
        // flags='Z' must not fail a block where every haystack is NULL.
        RegexpPositionFlags flags;
        RETURN_IF_ERROR(parse_regexp_position_flags(values.flags, &flags));
        const std::string prepared_pattern =
                prepare_regexp_position_pattern(values.pattern, values.flags, flags);
        re2::RE2::Options options;
        options.set_log_errors(false);
        options.set_dot_nl(false);
        TEST_SYNC_POINT_CALLBACK("FunctionRegexpPosition::compile_pattern");
        auto compiled_pattern = std::make_unique<re2::RE2>(
                re2::StringPiece(prepared_pattern.data(), prepared_pattern.size()), options);
        // Malformed UTF-8 pattern bytes can be valid Latin-1 pattern bytes. Retry only
        // this RE2 error; a syntax error such as an unmatched '(' must still fail.
        if (compiled_pattern->error_code() == re2::RE2::ErrorBadUTF8) {
            options.set_encoding(re2::RE2::Options::EncodingLatin1);
            compiled_pattern = std::make_unique<re2::RE2>(
                    re2::StringPiece(prepared_pattern.data(), prepared_pattern.size()), options);
        }
        if (!compiled_pattern->ok()) {
            return Status::InvalidArgument("Invalid regexp_position pattern: {}",
                                           compiled_pattern->error());
        }
        // Match the 1024-group limit of the ClickHouse regexpPosition wrapper.
        constexpr int max_capturing_groups = 1024;
        const int capturing_groups = compiled_pattern->NumberOfCapturingGroups();
        if (capturing_groups > max_capturing_groups) {
            return Status::InvalidArgument(
                    "Invalid regexp_position pattern: {} capturing groups exceed the {} "
                    "limit",
                    capturing_groups, max_capturing_groups);
        }
        state->capturing_groups = capturing_groups;
        state->matches.resize(capturing_groups + 1);
        // Publish only after compilation and group validation succeed. The thread-local
        // state then reuses the regex and match storage for subsequent input blocks.
        state->compiled_pattern = std::move(compiled_pattern);
        return Status::OK();
    }

    static Status get_return_position(const RegexpPositionRow& values,
                                      const re2::StringPiece& match, Int64* result) {
        // The target returns 0 for participating empty groups, such as group 1 in
        // a() on "a"; the unflagged empty literal still returns its byte boundary.
        if (values.subexpression > 0 && match.empty()) {
            *result = 0;
            return Status::OK();
        }
        const auto signed_match_offset = match.data() - values.haystack.data;
        DCHECK_GE(signed_match_offset, 0);
        const auto match_offset = static_cast<size_t>(signed_match_offset);
        DCHECK_LE(match_offset, values.haystack.size);
        DCHECK_LE(match.size(), values.haystack.size - match_offset);
        const auto return_offset = match_offset + (values.return_option == 1 ? match.size() : 0);
        // A zero-based offset of INT64_MAX would overflow the 1-based BIGINT result.
        // Compare before adding one or converting the unsigned byte offset.
        if (std::cmp_greater_equal(return_offset, std::numeric_limits<Int64>::max())) {
            return Status::InvalidArgument("regexp_position result exceeds the BIGINT range");
        }
        *result = static_cast<Int64>(return_offset) + 1;
        return Status::OK();
    }

    static bool match_from_position(const RegexpPositionRow& values, State& state,
                                    re2::StringPiece* match) {
        const re2::StringPiece input(values.haystack.data, values.haystack.size);
        auto search_offset = static_cast<size_t>(values.position - 1);
        auto remaining_occurrences = values.occurrence;
        // Only the unflagged empty literal counts every byte boundary: on "abc",
        // occurrences 1 through 4 match, but occurrence 5 must stop at the end.
        if (values.pattern.size == 0 && values.flags.size == 0) {
            // occurrence=INT64_MAX on a short input has no match. Check the distance
            // first, without adding one to the input length or iterating occurrence times.
            const auto boundary_distance = remaining_occurrences - 1;
            if (std::cmp_greater(boundary_distance, input.size() - search_offset)) {
                return false;
            }
            search_offset += static_cast<size_t>(boundary_distance);
            *match = re2::StringPiece(input.data() + search_offset, 0);
            return true;
        }
        // Keep the original input around the offset: starting at byte 2 of "abc" must
        // not let ^bc or \\bbc treat "bc" as a new input string.
        const int match_count = state.capturing_groups + 1;
        auto& matches = state.matches;
        while (state.compiled_pattern->Match(input, search_offset, input.size(),
                                             re2::RE2::UNANCHORED, matches.data(), match_count)) {
            const auto& full_match = matches[0];
            // The target ClickHouse version treats an empty full RE2 match as no match:
            // ^ on "abc" and a* on "ba" return 0 even for the first occurrence. Stop
            // here rather than advancing to a later nonempty match.
            if (full_match.empty()) {
                return false;
            }
            if (--remaining_occurrences == 0) {
                // Count complete matches before selecting a group: for "a1b2" and
                // ([a-z])([0-9]), occurrence=2 and subexpression=2 selects "2".
                *match = matches[values.subexpression];
                // An unmatched optional group has a NULL pointer: (a)?b on "b" with
                // subexpression=1 must return 0 before any offset calculation.
                return match->data() != nullptr;
            }
            // Resume after the entire match: "aaa" contains only one non-overlapping "aa".
            search_offset =
                    static_cast<size_t>(full_match.data() - input.data()) + full_match.size();
        }
        return false;
    }

    static Status validate_numeric_arguments(const RegexpPositionRow& values,
                                             int capturing_groups) {
        // Compile the constant pattern first, so its error wins when position is also invalid.
        if (values.position < 1) {
            return Status::InvalidArgument(
                    "Invalid regexp_position position: expected at least 1, got {}",
                    values.position);
        }
        // occurrence=0 or a negative value cannot identify a 1-based match occurrence.
        if (values.occurrence < 1) {
            return Status::InvalidArgument(
                    "Invalid regexp_position occurrence: expected at least 1, got {}",
                    values.occurrence);
        }
        // Only 0 (start) and 1 (end) identify a supported return position.
        if (values.return_option != 0 && values.return_option != 1) {
            return Status::InvalidArgument(
                    "Invalid regexp_position return_option: expected 0 or 1, got {}",
                    values.return_option);
        }
        // Negative indices and indices beyond the compiled groups cannot select a match.
        if (values.subexpression < 0 || values.subexpression > capturing_groups) {
            return Status::InvalidArgument(
                    "Invalid regexp_position subexpression: expected a value from 0 to {}, got {}",
                    capturing_groups, values.subexpression);
        }
        return Status::OK();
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
        if (scope == FunctionContext::FunctionStateScope::THREAD_LOCAL) {
            if (context->is_col_constant(1)) {
                DCHECK(!context->get_function_state(scope));
                const auto pattern_col = context->get_constant_col(1)->column_ptr();
                StringRef options_value;
                if constexpr (std::is_same_v<FourParamTypes, ParamTypes>) {
                    DCHECK_EQ(context->get_num_args(), 4);
                    // The options are a constant, but a constant expression such as an arithmetic
                    // one is not evaluated in open. Then the regex is compiled in execute.
                    if (!context->is_col_constant(3)) {
                        return Status::OK();
                    }
                    const auto options_col = context->get_constant_col(3)->column_ptr();
                    // A NULL options argument makes the result NULL before regexp compilation.
                    if (options_col->is_null_at(0)) {
                        return Status::OK();
                    }
                    options_value = options_col->get_data_at(0);
                }
                return compile_constant_pattern(context, pattern_col->get_data_at(0),
                                                options_value);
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

                    bool col_const[3];
                    for (int i = 0; i < 3; ++i) {
                        col_const[i] = is_column_const(*args_block.get_by_position(args[i]).column);
                    }
                    ColumnPtr argument_columns[3];
                    const auto& [source_column, source_const] =
                            unpack_if_const(args_block.get_by_position(args[0]).column);
                    argument_columns[0] = source_column;
                    default_preprocess_parameter_columns(argument_columns, col_const, {1, 2},
                                                         args_block, args);
                    const bool parameters_const = col_const[1] && col_const[2];

                    // FE checks that the options are a constant, so the first row holds their
                    // value even when BE evaluates the constant to a full column. Each row that
                    // compiles the pattern, e.g. of an empty constant pattern, needs the options
                    // in both branches below.
                    StringRef options_value;
                    if (args.size() == 4) {
                        options_value = args_block.get_by_position(args[3]).column->get_data_at(0);
                    }

                    if (parameters_const) {
                        if constexpr (std::is_same_v<FourParamTypes, ParamTypes>) {
                            // The regex of a constant pattern was not compiled in open because
                            // the options were not evaluated there. Compile it once with the
                            // options of the first row.
                            // Gate this on the query-level constant-ness of the pattern (as
                            // open() does), not on parameters_const: a lazy join can broadcast a
                            // non-constant probe pattern as a physical ColumnConst for one block,
                            // which would otherwise cache that block's pattern and wrongly reuse
                            // it for later blocks with a different pattern value.
                            if (context->is_col_constant(1) && !context->is_col_constant(3) &&
                                input_rows_count > 0 &&
                                context->get_function_state(
                                        FunctionContext::FunctionStateScope::THREAD_LOCAL) ==
                                        nullptr) {
                                Status st = compile_constant_pattern(
                                        context, argument_columns[1]->get_data_at(0),
                                        options_value);
                                if (!st.ok()) {
                                    throw Exception(st);
                                }
                            }
                        }
                        Impl::template execute_impl_const_args<check_null>(
                                context, argument_columns, source_const, options_value,
                                input_rows_count, result_data, result_offset,
                                result_null_map->get_data());
                    } else {
                        Impl::template execute_impl<check_null>(
                                context, argument_columns, source_const, options_value,
                                input_rows_count, result_data, result_offset,
                                result_null_map->get_data());
                    }

                    return ColumnNullable::create(std::move(result_data_column),
                                                  std::move(result_null_map));
                });
    }

private:
    // Compiles a constant pattern into the THREAD_LOCAL state. An empty pattern is not compiled
    // here, and each row compiles it instead.
    static Status compile_constant_pattern(FunctionContext* context, const StringRef& pattern,
                                           const StringRef& options_value) {
        if (pattern.size == 0) {
            return Status::OK();
        }

        std::string error_str;
        std::unique_ptr<re2::RE2> scoped_re;
        bool st = StringFunctions::compile_regex(pattern, &error_str, StringRef(), options_value,
                                                 scoped_re);
        if (!st) {
            context->set_error(error_str.c_str());
            return Status::InvalidArgument(error_str);
        }
        std::shared_ptr<re2::RE2> re(scoped_re.release());
        context->set_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL, re);
        return Status::OK();
    }
};

template <bool ReplaceOne>
struct RegexpReplaceImpl {
    static constexpr auto name = ReplaceOne ? "regexp_replace_one" : "regexp_replace";

    // `null_map` holds the NULL rows to skip when CheckNull.
    template <bool CheckNull>
    static void execute_impl(FunctionContext* context, ColumnPtr argument_columns[],
                             bool source_const, const StringRef& options_value,
                             size_t input_rows_count, ColumnString::Chars& result_data,
                             ColumnString::Offsets& result_offset, const NullMap& null_map) {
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
            _execute_inner_loop<false>(context, str_col, pattern_col, replace_col, source_const,
                                       options_value, result_data, result_offset, i);
        }
    }

    template <bool CheckNull>
    static void execute_impl_const_args(FunctionContext* context, ColumnPtr argument_columns[],
                                        bool source_const, const StringRef& options_value,
                                        size_t input_rows_count, ColumnString::Chars& result_data,
                                        ColumnString::Offsets& result_offset,
                                        const NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* replace_col = check_and_get_column<ColumnString>(argument_columns[2].get());

        // Pattern and replacement are constant within this block. Skip NULL rows before
        // validating, and do not retain validation state across blocks of a lazy join.
        bool validate_rewrite = true;
        for (size_t i = 0; i < input_rows_count; ++i) {
            if constexpr (CheckNull) {
                if (null_map[i]) {
                    StringOP::push_empty_string(i, result_data, result_offset);
                    continue;
                }
            }
            _execute_inner_loop<true>(context, str_col, pattern_col, replace_col, source_const,
                                      options_value, result_data, result_offset, i,
                                      validate_rewrite);
            validate_rewrite = false;
        }
    }

    template <bool Const>
    static void _execute_inner_loop(FunctionContext* context, const ColumnString* str_col,
                                    const ColumnString* pattern_col,
                                    const ColumnString* replace_col, bool source_const,
                                    const StringRef& options_value,
                                    ColumnString::Chars& result_data,
                                    ColumnString::Offsets& result_offset, const size_t index_now,
                                    bool validate_rewrite = true) {
        auto* re = reinterpret_cast<re2::RE2*>(
                context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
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

        if (validate_rewrite && !re->options().ignore_replace_escape()) {
            std::string error;
            // For invalid rewrites such as X\xY, GlobalReplace can consume a partial
            // replacement while Replace keeps the original string. Reject both before
            // modifying the source, unless the explicit permissive option is enabled.
            if (!re->CheckRewriteString(replace_str, &error)) {
                throw Exception(
                        Status::InvalidArgument("Invalid regexp replacement string: {}", error));
            }
        }

        std::string result_str(
                str_col->get_data_at(index_check_const(index_now, source_const)).to_string());
        if constexpr (ReplaceOne) {
            re2::RE2::Replace(&result_str, *re, replace_str);
        } else {
            re2::RE2::GlobalReplace(&result_str, *re, replace_str);
        }
        StringOP::push_value_string(result_str, index_now, result_data, result_offset);
    }
};

template <bool ReturnNull>
struct RegexpExtractImpl {
    static constexpr auto name = ReturnNull ? "regexp_extract_or_null" : "regexp_extract";
    static constexpr size_t num_args = 3;
    static constexpr size_t PATTERN_ARG_IDX = 1;

    static DataTypePtr return_type() { return make_nullable(std::make_shared<DataTypeString>()); }

    // See execute_regexp_with_nulls() for the arguments.
    template <bool CheckNull>
    static ColumnPtr execute(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                             size_t input_rows_count, ColumnUInt8::MutablePtr input_null_map) {
        ColumnPtr argument_columns[3];
        const bool parameters_const =
                prepare_regexp_argument_columns(block, arguments, {1, 2}, argument_columns);

        auto result_data_column = ColumnString::create();
        auto& result_data = result_data_column->get_chars();
        auto& result_offset = result_data_column->get_offsets();
        result_offset.resize(input_rows_count);
        auto result_null_map =
                regexp_result_null_map<CheckNull>(std::move(input_null_map), input_rows_count);
        auto& null_map = result_null_map->get_data();

        if (parameters_const) {
            _execute_loop<true, CheckNull>(context, argument_columns, input_rows_count, result_data,
                                           result_offset, null_map);
        } else {
            _execute_loop<false, CheckNull>(context, argument_columns, input_rows_count,
                                            result_data, result_offset, null_map);
        }

        return ColumnNullable::create(std::move(result_data_column), std::move(result_null_map));
    }

private:
    // `null_map` is the result NULL map; when CheckNull it starts with the NULL rows to skip.
    template <bool Const, bool CheckNull>
    static void _execute_loop(FunctionContext* context, ColumnPtr argument_columns[],
                              size_t input_rows_count, ColumnString::Chars& result_data,
                              ColumnString::Offsets& result_offset, NullMap& null_map) {
        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());
        const auto* index_col = check_and_get_column<ColumnInt64>(argument_columns[2].get());

        if constexpr (Const) {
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
        } else {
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
    }

    template <bool Const>
    static void _execute_inner_loop(FunctionContext* context, const ColumnString* str_col,
                                    const ColumnString* pattern_col, const Int64 index_data,
                                    ColumnString::Chars& result_data,
                                    ColumnString::Offsets& result_offset, NullMap& null_map,
                                    const size_t index_now) {
        auto* engine = reinterpret_cast<RegexpExtractEngine*>(
                context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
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

// Output handler for existing string-formatted result: "['a','b']"
struct RegexpExtractAllStringOutput {
    static constexpr const char* func_name = "regexp_extract_all";
    static DataTypePtr return_type() { return make_nullable(std::make_shared<DataTypeString>()); }

    ColumnString::Chars& result_data;
    ColumnString::Offsets& result_offset;

    void push_empty(size_t index) {
        StringOP::push_empty_string(index, result_data, result_offset);
    }
    void push_matches(size_t index, const std::vector<std::string>& matches) {
        size_t total_size = 2; // '[' and ']'
        for (const auto& m : matches) {
            total_size += m.size() + 3; // "'xxx',"
        }

        size_t old_size = result_data.size();
        result_data.resize(old_size + total_size);
        char* pos = reinterpret_cast<char*>(&result_data[old_size]);

        *pos++ = '[';
        for (size_t j = 0; j < matches.size(); ++j) {
            if (j > 0) {
                *pos++ = ',';
            }
            *pos++ = '\'';
            memcpy(pos, matches[j].data(), matches[j].size());
            pos += matches[j].size();
            *pos++ = '\'';
        }
        *pos++ = ']';

        result_data.resize(old_size + static_cast<size_t>(pos - reinterpret_cast<char*>(
                                                                        &result_data[old_size])));
        result_offset[index] = static_cast<ColumnString::Offset>(result_data.size());
    }

    struct State {
        ColumnString::MutablePtr data_column;
        explicit State(size_t rows) : data_column(ColumnString::create()) {
            data_column->get_offsets().resize(rows);
        }
        RegexpExtractAllStringOutput create_handler() {
            return {.result_data = data_column->get_chars(),
                    .result_offset = data_column->get_offsets()};
        }
        ColumnPtr finalize(ColumnUInt8::MutablePtr null_map) {
            return ColumnNullable::create(std::move(data_column), std::move(null_map));
        }
    };
};

// Output handler for proper Array<Nullable<String>> result
struct RegexpExtractAllArrayOutput {
    static constexpr const char* func_name = "regexp_extract_all_array";
    static DataTypePtr return_type() {
        return make_nullable(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>())));
    }

    ColumnString& nested_col;
    ColumnArray::Offsets64& array_offsets;
    NullMap& nested_null_map;
    UInt64 current_offset = 0;

    void push_empty(size_t index) { array_offsets.push_back(current_offset); }
    void push_matches(size_t index, const std::vector<std::string>& matches) {
        for (const auto& m : matches) {
            nested_col.insert_data(m.data(), m.size());
            nested_null_map.push_back(0);
            current_offset++;
        }
        array_offsets.push_back(current_offset);
    }

    struct State {
        ColumnArray::MutablePtr array_column;
        ColumnNullable* nested_nullable;
        explicit State(size_t /*rows*/) {
            auto nullable_str = make_nullable(std::make_shared<DataTypeString>());
            array_column = ColumnArray::create(nullable_str->create_column(),
                                               ColumnArray::ColumnOffsets::create());
            nested_nullable = assert_cast<ColumnNullable*>(&array_column->get_data());
        }
        RegexpExtractAllArrayOutput create_handler() {
            return {.nested_col = assert_cast<ColumnString&>(nested_nullable->get_nested_column()),
                    .array_offsets = array_column->get_offsets(),
                    .nested_null_map = nested_nullable->get_null_map_data()};
        }
        ColumnPtr finalize(ColumnUInt8::MutablePtr null_map) {
            return ColumnNullable::create(std::move(array_column), std::move(null_map));
        }
    };
};

// Handler controls return type & column layout
template <typename Handler>
struct RegexpExtractAllImpl {
    static constexpr auto name = Handler::func_name;
    static constexpr size_t num_args = 2;
    static constexpr size_t PATTERN_ARG_IDX = 1;

    static DataTypePtr return_type() { return Handler::return_type(); }

    // See execute_regexp_with_nulls() for the arguments.
    template <bool CheckNull>
    static ColumnPtr execute(FunctionContext* context, Block& block, const ColumnNumbers& arguments,
                             size_t input_rows_count, ColumnUInt8::MutablePtr input_null_map) {
        ColumnPtr argument_columns[2];
        const bool pattern_const =
                prepare_regexp_argument_columns(block, arguments, {1}, argument_columns);

        const auto* str_col = check_and_get_column<ColumnString>(argument_columns[0].get());
        const auto* pattern_col = check_and_get_column<ColumnString>(argument_columns[1].get());

        auto result_null_map =
                regexp_result_null_map<CheckNull>(std::move(input_null_map), input_rows_count);
        const auto& null_map = result_null_map->get_data();
        typename Handler::State state(input_rows_count);
        auto handler = state.create_handler();

        std::visit(
                [&](auto is_const) {
                    for (size_t i = 0; i < input_rows_count; ++i) {
                        if constexpr (CheckNull) {
                            if (null_map[i]) {
                                handler.push_empty(i);
                                continue;
                            }
                        }
                        regexp_extract_all_inner_loop<is_const>(context, str_col, pattern_col,
                                                                handler, i);
                    }
                },
                make_bool_variant(pattern_const));

        return state.finalize(std::move(result_null_map));
    }

private:
    template <bool is_const>
    static void regexp_extract_all_inner_loop(FunctionContext* context, const ColumnString* str_col,
                                              const ColumnString* pattern_col, Handler& handler,
                                              const size_t index_now) {
        auto* engine = reinterpret_cast<RegexpExtractEngine*>(
                context->get_function_state(FunctionContext::FunctionStateScope::THREAD_LOCAL));
        std::unique_ptr<RegexpExtractEngine> scoped_engine;

        if (engine == nullptr) {
            std::string error_str;
            const auto& pattern = pattern_col->get_data_at(index_check_const(index_now, is_const));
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
            handler.push_empty(index_now);
            return;
        }
        const auto& str = str_col->get_data_at(index_now);
        std::vector<std::string> res_matches;
        engine->match_all_and_extract(str.data, str.size, res_matches);

        if (res_matches.empty()) {
            handler.push_empty(index_now);
            return;
        }
        handler.push_matches(index_now, res_matches);
    }
};

// template FunctionRegexpFunctionality is used for regexp_xxxx series functions, not for regexp match.
template <typename Impl>
class FunctionRegexpFunctionality : public IFunction {
public:
    static constexpr auto name = Impl::name;

    static FunctionPtr create() { return std::make_shared<FunctionRegexpFunctionality>(); }

    String get_name() const override { return name; }

    size_t get_number_of_arguments() const override { return Impl::num_args; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        return Impl::return_type();
    }

    bool use_default_implementation_for_nulls() const override { return false; }

    Status open(FunctionContext* context, FunctionContext::FunctionStateScope scope) override {
        if (scope == FunctionContext::FunctionStateScope::THREAD_LOCAL) {
            if (context->is_col_constant(Impl::PATTERN_ARG_IDX)) {
                DCHECK(!context->get_function_state(scope));
                const auto pattern_col =
                        context->get_constant_col(Impl::PATTERN_ARG_IDX)->column_ptr();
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
                    ColumnUInt8::MutablePtr null_map) {
                    return Impl::template execute<check_null>(
                            context, args_block, args, input_rows_count, std::move(null_map));
                });
    }
};

void register_function_regexp_extract(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionRegexpReplace<RegexpReplaceImpl<false>, ThreeParamTypes>>();
    factory.register_function<FunctionRegexpReplace<RegexpReplaceImpl<false>, FourParamTypes>>();
    factory.register_function<FunctionRegexpReplace<RegexpReplaceImpl<true>, ThreeParamTypes>>();
    factory.register_function<FunctionRegexpReplace<RegexpReplaceImpl<true>, FourParamTypes>>();
    factory.register_function<FunctionRegexpFunctionality<RegexpExtractImpl<true>>>();
    factory.register_function<FunctionRegexpFunctionality<RegexpExtractImpl<false>>>();
    factory.register_function<
            FunctionRegexpFunctionality<RegexpExtractAllImpl<RegexpExtractAllStringOutput>>>();
    factory.register_function<
            FunctionRegexpFunctionality<RegexpExtractAllImpl<RegexpExtractAllArrayOutput>>>();
    factory.register_function<FunctionRegexpCount>();
    factory.register_function<FunctionRegexpPosition>();
}

} // namespace doris
