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

#pragma once

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "storage/index/inverted/analysis/analyzer/analyzer_provider.h"
#include "util/debug_points.h"

namespace doris {

class TabletIndex;

enum class InvertedIndexParserType {
    PARSER_UNKNOWN = 0,
    PARSER_NONE = 1,
    PARSER_STANDARD = 2,
    PARSER_ENGLISH = 3,
    PARSER_CHINESE = 4,
    PARSER_UNICODE = 5,
    PARSER_ICU = 6,
    PARSER_BASIC = 7,
    PARSER_IK = 8,
    PARSER_KUROMOJI = 9
};

using CharFilterMap = std::map<std::string, std::string>;

// Configuration for creating analyzer (SRP: only used during analyzer creation)
// This is typically a stack-allocated temporary object, discarded after use
struct InvertedIndexAnalyzerConfig {
    std::string analyzer_name;
    InvertedIndexParserType parser_type = InvertedIndexParserType::PARSER_UNKNOWN;
    std::string parser_mode;
    std::string lower_case;
    std::string stop_words;
    CharFilterMap char_filter_map;
};

const std::string INVERTED_INDEX_PARSER_TRUE = "true";
const std::string INVERTED_INDEX_PARSER_FALSE = "false";

const std::string INVERTED_INDEX_PARSER_MODE_KEY = "parser_mode";
const std::string INVERTED_INDEX_PARSER_FINE_GRANULARITY = "fine_grained";
const std::string INVERTED_INDEX_PARSER_COARSE_GRANULARITY = "coarse_grained";
const std::string INVERTED_INDEX_PARSER_MAX_WORD = "ik_max_word";
const std::string INVERTED_INDEX_PARSER_SMART = "ik_smart";

const std::string INVERTED_INDEX_PARSER_KEY = "parser";
const std::string INVERTED_INDEX_PARSER_KEY_ALIAS = "built_in_analyzer";
const std::string INVERTED_INDEX_PARSER_UNKNOWN = "unknown";
const std::string INVERTED_INDEX_PARSER_NONE = "none";
const std::string INVERTED_INDEX_PARSER_STANDARD = "standard";
const std::string INVERTED_INDEX_PARSER_UNICODE = "unicode";
const std::string INVERTED_INDEX_PARSER_ENGLISH = "english";
const std::string INVERTED_INDEX_PARSER_CHINESE = "chinese";
const std::string INVERTED_INDEX_PARSER_ICU = "icu";
const std::string INVERTED_INDEX_PARSER_BASIC = "basic";
const std::string INVERTED_INDEX_PARSER_IK = "ik";
const std::string INVERTED_INDEX_PARSER_KUROMOJI = "kuromoji";
const std::string INVERTED_INDEX_PARSER_KUROMOJI_NORMAL = "normal";
const std::string INVERTED_INDEX_PARSER_KUROMOJI_SEARCH = "search";
const std::string INVERTED_INDEX_PARSER_KUROMOJI_EXTENDED = "extended";

const std::string INVERTED_INDEX_PARSER_PHRASE_SUPPORT_KEY = "support_phrase";
const std::string INVERTED_INDEX_PARSER_PHRASE_SUPPORT_YES = "true";
const std::string INVERTED_INDEX_PARSER_PHRASE_SUPPORT_NO = "false";

// Whether an analyzed index stores BM25 norms, which take one byte per row of the segment.
const std::string INVERTED_INDEX_NORMS_KEY = "norms";

const std::string INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE = "char_filter_type";
const std::string INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN = "char_filter_pattern";
const std::string INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT = "char_filter_replacement";
const std::string INVERTED_INDEX_CHAR_FILTER_CHAR_REPLACE = "char_replace";

const std::string INVERTED_INDEX_PARSER_IGNORE_ABOVE_KEY = "ignore_above";
const std::string INVERTED_INDEX_PARSER_IGNORE_ABOVE_VALUE = "256";

const std::string INVERTED_INDEX_PARSER_LOWERCASE_KEY = "lower_case";

const std::string INVERTED_INDEX_PARSER_STOPWORDS_KEY = "stopwords";

const std::string INVERTED_INDEX_PARSER_DICT_COMPRESSION_KEY = "dict_compression";

const std::string INVERTED_INDEX_ANALYZER_NAME_KEY = "analyzer";
const std::string INVERTED_INDEX_NORMALIZER_NAME_KEY = "normalizer";
const std::string INVERTED_INDEX_PARSER_FIELD_PATTERN_KEY = "field_pattern";

// Preserve resolved policy names as exact keys. FE canonicalizes built-in names.
std::string normalize_analyzer_key(std::string_view analyzer);

// Runtime context for analyzer
// Contains only the fields needed at runtime
struct InvertedIndexAnalyzerCtx {
    // Physical reader selection key. Empty allows fallback selection.
    std::string analyzer_key;

    // Optional lowercase metadata key verified against the same analyzer policy.
    std::string legacy_analyzer_key;

    // Named custom analyzer or normalizer used to execute the predicate.
    std::string analyzer_name;

    // Builtin parser used to execute the predicate.
    InvertedIndexParserType parser_type = InvertedIndexParserType::PARSER_UNKNOWN;

    // Used for tokenization; the analyzer applies the index's char filter itself.
    CharFilterMap char_filter_map;
    segment_v2::inverted_index::TextAnalyzerPtr analyzer;
    segment_v2::inverted_index::AnalyzerProviderPtr analyzer_provider;

    // MATCH keeps the reader key and the row tokenizer above. Only the lookup
    // terms and their scoring statistics use the optional query provider.
    segment_v2::inverted_index::AnalyzerProviderPtr search_analyzer;
    std::string match_predicate_key;

    // The only index allowed to answer the predicate. Without it the keys above select one.
    std::optional<int64_t> index_id;

    segment_v2::inverted_index::TextAnalyzerPtr get_query_analyzer() const {
        return search_analyzer ? search_analyzer->get_analyzer() : get_analyzer();
    }

    segment_v2::inverted_index::TextAnalyzerPtr get_analyzer() const {
        if (analyzer_provider != nullptr) {
            return analyzer_provider->get_analyzer();
        }
        return analyzer;
    }

    // This controls analyzer execution, not the number of emitted terms.
    bool requires_analysis() const {
        return !analyzer_name.empty() || parser_type != InvertedIndexParserType::PARSER_NONE;
    }
};
using InvertedIndexAnalyzerCtxSPtr = std::shared_ptr<InvertedIndexAnalyzerCtx>;

std::string inverted_index_parser_type_to_string(InvertedIndexParserType parser_type);

InvertedIndexParserType get_inverted_index_parser_type_from_string(const std::string& parser_str);

std::string get_parser_string_from_properties(const std::map<std::string, std::string>& properties);
std::string get_parser_mode_string_from_properties(
        const std::map<std::string, std::string>& properties);
std::string get_parser_phrase_support_string_from_properties(
        const std::map<std::string, std::string>& properties);

// Whether an analyzed index writes BM25 norms: the one policy shared by every index storage format
// and by index compaction. Norms cost one byte per row of the segment, including rows that have no
// value for the field. An explicit "norms" property takes precedence. Without it, an index writes
// norms unless it is on a variant path while inverted_index_skip_norms_for_variant is on.
// CLucene writers supply the skip setting captured at initialization.
bool should_write_index_norms(const TabletIndex& index_meta,
                              std::optional<bool> skip_norms_for_variant = std::nullopt);

// Whether an index that writes norms keeps them only for the rows that hold a value (the CLucene
// sparse norms file), rather than one byte for every row. Only for an index on a variant path, and
// only while inverted_index_sparse_norms_for_variant is on.
bool should_write_sparse_index_norms(const TabletIndex& index_meta, bool sparse_norms_for_variant);

CharFilterMap get_parser_char_filter_map_from_properties(
        const std::map<std::string, std::string>& properties);

// get parser ignore_above value from properties
std::string get_parser_ignore_above_value_from_properties(
        const std::map<std::string, std::string>& properties);

template <bool ReturnTrue = false>
std::string get_parser_lowercase_from_properties(
        const std::map<std::string, std::string>& properties) {
    DBUG_EXECUTE_IF("inverted_index_parser.get_parser_lowercase_from_properties", { return ""; })

    if (properties.find(INVERTED_INDEX_PARSER_LOWERCASE_KEY) != properties.end()) {
        return properties.at(INVERTED_INDEX_PARSER_LOWERCASE_KEY);
    } else {
        if constexpr (ReturnTrue) {
            return INVERTED_INDEX_PARSER_TRUE;
        } else {
            return "";
        }
    }
}

std::string get_parser_stopwords_from_properties(
        const std::map<std::string, std::string>& properties);

std::string get_parser_dict_compression_from_properties(
        const std::map<std::string, std::string>& properties);

std::string get_analyzer_name_from_properties(const std::map<std::string, std::string>& properties);

// Build an exact analyzer key from index properties.
// Include IK mode/lowercase and effective outer character filters to distinguish physical readers.
std::string build_analyzer_key_from_properties(
        const std::map<std::string, std::string>& properties);

// Result structure for analyzer config parsing
struct AnalyzerConfig {
    std::string provider_name;
    InvertedIndexParserType parser_type = InvertedIndexParserType::PARSER_NONE;
    // Physical reader selection key from the Thrift analyzer configuration.
    // Empty allows fallback selection; non-empty requires an exact match.
    std::string analyzer_key;

    // Check if execution uses a named analyzer or normalizer provider.
    bool uses_provider() const { return !provider_name.empty(); }
};

// Parse resolved analyzer names and legacy parser types from Thrift TMatchPredicate.
class AnalyzerConfigParser {
public:
    // Parse the resolved analyzer name and legacy parser type from Thrift.
    // @param analyzer_name: Analyzer selection name from Thrift (custom, builtin, or empty).
    // @param parser_type_str: Parser type string like "chinese", "standard", etc.
    [[nodiscard]] static AnalyzerConfig parse(const std::string& analyzer_name,
                                              const std::string& parser_type_str,
                                              const std::string& parser_mode = "",
                                              bool lowercase = true,
                                              const CharFilterMap& char_filter_map = {});

    // Use the writer's case-sensitive built-in dispatch.
    [[nodiscard]] static bool is_builtin_analyzer(const std::string& analyzer_name);
};

} // namespace doris
