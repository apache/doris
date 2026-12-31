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

#include "storage/index/inverted/analyzer/analyzer.h"

#include <gen_cpp/Exprs_types.h>
#include <glog/logging.h>

#include "CLucene.h"
#include "CLucene/analysis/LanguageBasedAnalyzer.h"

#ifdef __clang__
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wshadow-field"
#endif
// clang-format off
#include "common/compile_check_avoid_begin.h"
#include "CLucene/analysis/standard95/StandardAnalyzer.h"
#include "common/compile_check_avoid_end.h"
// clang-format on
#ifdef __clang__
#pragma clang diagnostic pop
#endif
#include "runtime/exec_env.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "storage/index/inverted/analyzer/basic/basic_analyzer.h"
#include "storage/index/inverted/analyzer/icu/icu_analyzer.h"
#include "storage/index/inverted/analyzer/ik/IKAnalyzer.h"
#include "storage/index/inverted/analyzer/kuromoji/KuromojiAnalyzer.h"
#include "storage/index/inverted/char_filter/char_replace_char_filter_factory.h"

namespace doris::segment_v2::inverted_index {
#include "common/compile_check_begin.h"

namespace {

class BuiltinAnalyzerProvider final : public AnalyzerProvider {
public:
    explicit BuiltinAnalyzerProvider(InvertedIndexAnalyzerConfig config)
            : _analyzer(InvertedIndexAnalyzer::create_builtin_analyzer(
                      config.analyzer_name.empty()
                              ? config.parser_type
                              : get_inverted_index_parser_type_from_string(config.analyzer_name),
                      config.parser_mode, config.lower_case, config.stop_words)) {}

    AnalyzerPtr get_analyzer() const override { return _analyzer; }

private:
    const AnalyzerPtr _analyzer;
};

} // namespace

ReaderPtr InvertedIndexAnalyzer::create_reader(const CharFilterMap& char_filter_map) {
    ReaderPtr reader = std::make_shared<lucene::util::SStringReader<char>>();
    if (!char_filter_map.empty()) {
        auto it_type = char_filter_map.find(INVERTED_INDEX_PARSER_CHAR_FILTER_TYPE);
        if (it_type != char_filter_map.end() &&
            it_type->second == INVERTED_INDEX_CHAR_FILTER_CHAR_REPLACE) {
            auto it_pattern = char_filter_map.find(INVERTED_INDEX_PARSER_CHAR_FILTER_PATTERN);
            auto it_replacement =
                    char_filter_map.find(INVERTED_INDEX_PARSER_CHAR_FILTER_REPLACEMENT);
            if (it_pattern != char_filter_map.end() && it_replacement != char_filter_map.end()) {
                reader = std::make_shared<CharReplaceCharFilter>(reader, it_pattern->second,
                                                                 it_replacement->second);
            }
        }
    }
    return reader;
}

bool InvertedIndexAnalyzer::is_builtin_analyzer(const std::string& analyzer_name) {
    return analyzer_name == INVERTED_INDEX_PARSER_NONE ||
           analyzer_name == INVERTED_INDEX_PARSER_STANDARD ||
           analyzer_name == INVERTED_INDEX_PARSER_UNICODE ||
           analyzer_name == INVERTED_INDEX_PARSER_ENGLISH ||
           analyzer_name == INVERTED_INDEX_PARSER_CHINESE ||
           analyzer_name == INVERTED_INDEX_PARSER_ICU ||
           analyzer_name == INVERTED_INDEX_PARSER_BASIC ||
           analyzer_name == INVERTED_INDEX_PARSER_IK ||
           analyzer_name == INVERTED_INDEX_PARSER_KUROMOJI;
}

AnalyzerPtr InvertedIndexAnalyzer::create_builtin_analyzer(InvertedIndexParserType parser_type,
                                                           const std::string& parser_mode,
                                                           const std::string& lower_case,
                                                           const std::string& stop_words) {
    std::shared_ptr<lucene::analysis::Analyzer> analyzer;

    if (parser_type == InvertedIndexParserType::PARSER_STANDARD ||
        parser_type == InvertedIndexParserType::PARSER_UNICODE) {
        analyzer = std::make_shared<lucene::analysis::standard95::StandardAnalyzer>();
    } else if (parser_type == InvertedIndexParserType::PARSER_ENGLISH) {
        analyzer = std::make_shared<lucene::analysis::SimpleAnalyzer<char>>();
    } else if (parser_type == InvertedIndexParserType::PARSER_CHINESE) {
        auto chinese_analyzer =
                std::make_shared<lucene::analysis::LanguageBasedAnalyzer>(L"chinese", false);
        chinese_analyzer->initDict(config::inverted_index_dict_path);
        if (parser_mode == INVERTED_INDEX_PARSER_COARSE_GRANULARITY) {
            chinese_analyzer->setMode(lucene::analysis::AnalyzerMode::Default);
        } else {
            chinese_analyzer->setMode(lucene::analysis::AnalyzerMode::All);
        }
        analyzer = std::move(chinese_analyzer);
    } else if (parser_type == InvertedIndexParserType::PARSER_ICU) {
        analyzer = std::make_shared<ICUAnalyzer>();
        analyzer->initDict(config::inverted_index_dict_path + "/icu");
    } else if (parser_type == InvertedIndexParserType::PARSER_BASIC) {
        analyzer = std::make_shared<BasicAnalyzer>();
    } else if (parser_type == InvertedIndexParserType::PARSER_IK) {
        auto ik_analyzer = std::make_shared<IKAnalyzer>();
        ik_analyzer->initDict(config::inverted_index_dict_path + "/ik");
        if (parser_mode == INVERTED_INDEX_PARSER_SMART) {
            ik_analyzer->setMode(true);
        } else {
            ik_analyzer->setMode(false);
        }
        analyzer = std::move(ik_analyzer);
    } else if (parser_type == InvertedIndexParserType::PARSER_KUROMOJI) {
        if (!config::enable_kuromoji_analyzer) {
            throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                            "kuromoji analyzer is disabled by default. Set "
                            "enable_kuromoji_analyzer=true in "
                            "be.conf (or via the BE config HTTP API) to enable it.");
        }

        std::string kuromoji_mode = parser_mode;
        if (kuromoji_mode.empty() || kuromoji_mode == INVERTED_INDEX_PARSER_COARSE_GRANULARITY) {
            kuromoji_mode = INVERTED_INDEX_PARSER_KUROMOJI_SEARCH;
        }
        auto kuromoji_analyzer = std::make_shared<KuromojiAnalyzer>();
        kuromoji_analyzer->setMode(kuromoji_mode_from_string(kuromoji_mode));
        kuromoji_analyzer->initDict(config::inverted_index_dict_path + "/kuromoji");
        analyzer = std::move(kuromoji_analyzer);
    } else {
        // default
        analyzer = std::make_shared<lucene::analysis::SimpleAnalyzer<char>>();
    }

    // set lowercase
    if (lower_case == INVERTED_INDEX_PARSER_TRUE) {
        analyzer->set_lowercase(true);
    } else if (lower_case == INVERTED_INDEX_PARSER_FALSE) {
        analyzer->set_lowercase(false);
    }

    // set stop words
    if (stop_words == "none") {
        analyzer->set_stopwords(nullptr);
    } else {
        analyzer->set_stopwords(&lucene::analysis::standard95::stop_words);
    }

    return analyzer;
}

AnalyzerPtr InvertedIndexAnalyzer::create_analyzer(const InvertedIndexAnalyzerConfig* config) {
    DCHECK(config != nullptr);
    if (config->analyzer_name.empty() || is_builtin_analyzer(config->analyzer_name)) {
        const InvertedIndexParserType parser_type =
                config->analyzer_name.empty()
                        ? config->parser_type
                        : get_inverted_index_parser_type_from_string(config->analyzer_name);
        return create_builtin_analyzer(parser_type, config->parser_mode, config->lower_case,
                                       config->stop_words);
    }

    auto* index_policy_mgr = doris::ExecEnv::GetInstance()->index_policy_mgr();
    if (index_policy_mgr == nullptr) {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "Index policy manager is not initialized");
    }
    return index_policy_mgr->get_analyzer_by_name(config->analyzer_name);
}

AnalyzerProviderPtr InvertedIndexAnalyzer::create_analyzer_provider(
        const InvertedIndexAnalyzerConfig* config, std::string* resolved_name,
        std::string* legacy_name, int64_t* resolved_policy_id) {
    DCHECK(config != nullptr);
    if (legacy_name != nullptr) {
        legacy_name->clear();
    }
    if (config->analyzer_name.empty() || is_builtin_analyzer(config->analyzer_name)) {
        if (resolved_name != nullptr) {
            *resolved_name = config->analyzer_name;
        }
        if (resolved_policy_id != nullptr) {
            *resolved_policy_id = 0;
        }
        return std::make_shared<BuiltinAnalyzerProvider>(*config);
    }

    auto* index_policy_mgr = doris::ExecEnv::GetInstance()->index_policy_mgr();
    if (index_policy_mgr == nullptr) {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "Index policy manager is not initialized");
    }
    return index_policy_mgr->get_analyzer_provider_by_name(config->analyzer_name,
                                                           config->char_filter_map, resolved_name,
                                                           legacy_name, resolved_policy_id);
}

AnalyzerProviderPtr InvertedIndexAnalyzer::create_search_analyzer(const TSearchAnalyzer& binding) {
    if (binding.__isset.policy_id) {
        auto* mgr = ExecEnv::GetInstance()->index_policy_mgr();
        if (mgr == nullptr) {
            throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                            "Index policy manager is not initialized");
        }
        return mgr->get_search_analyzer_provider(binding);
    }
    if (!is_builtin_analyzer(binding.name) || binding.name == INVERTED_INDEX_PARSER_NONE) {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "Invalid built-in search analyzer '{}'", binding.name);
    }
    // Start from the defaults of an index declared with "analyzer" = name. For example, an edge
    // n-gram index's char filter must never be applied to a standard query.
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_ANALYZER_NAME_KEY, binding.name}};
    InvertedIndexAnalyzerConfig config;
    config.analyzer_name = binding.name;
    config.parser_mode = get_parser_mode_string_from_properties(properties);
    config.lower_case = get_parser_lowercase_from_properties<true>(properties);
    config.stop_words = get_parser_stopwords_from_properties(properties);
    return create_analyzer_provider(&config);
}

std::vector<TermInfo> InvertedIndexAnalyzer::get_query_tokens(std::string_view value,
                                                              const InvertedIndexAnalyzerCtx& ctx) {
    // On this branch the legacy index char filter belongs to the input reader.
    // A named query analyzer already has its own filter pipeline.
    auto reader = ctx.search_analyzer ? create_reader({}) : create_reader(ctx.char_filter_map);
    reader->init(value.data(), static_cast<int32_t>(value.size()), true);
    auto analyzer = ctx.get_query_analyzer();
    return get_analyse_result(reader, analyzer.get());
}

std::vector<TermInfo> InvertedIndexAnalyzer::get_analyse_result(
        ReaderPtr reader, lucene::analysis::Analyzer* analyzer) {
    std::vector<TermInfo> analyse_result;

    std::unique_ptr<lucene::analysis::TokenStream> token_stream(analyzer->tokenStream(L"", reader));

    lucene::analysis::Token token;
    int32_t position = 0;
    while (token_stream->next(&token)) {
        if (token.termLength<char>() != 0) {
            TermInfo t;
            t.term = std::string(token.termBuffer<char>(), token.termLength<char>());
            position += token.getPositionIncrement();
            t.position = position;
            analyse_result.emplace_back(std::move(t));
        }
    }

    if (token_stream != nullptr) {
        token_stream->close();
    }

    return analyse_result;
}

std::vector<TermInfo> InvertedIndexAnalyzer::get_analyse_result(
        const std::string& search_str, const std::map<std::string, std::string>& properties) {
    if (!should_analyzer(properties)) {
        // Keyword index: all strings (including empty) are valid tokens for exact match.
        // Empty string is a valid value in keyword index and should be matchable.
        std::vector<TermInfo> result;
        result.emplace_back(search_str);
        return result;
    }
    InvertedIndexAnalyzerConfig config;
    config.analyzer_name = get_analyzer_name_from_properties(properties);
    config.parser_type = get_inverted_index_parser_type_from_string(
            get_parser_string_from_properties(properties));
    config.parser_mode = get_parser_mode_string_from_properties(properties);
    config.lower_case = get_parser_lowercase_from_properties(properties);
    config.stop_words = get_parser_stopwords_from_properties(properties);
    config.char_filter_map = get_parser_char_filter_map_from_properties(properties);
    auto analyzer = create_analyzer(&config);
    auto reader = create_reader(config.char_filter_map);
    reader->init(search_str.data(), static_cast<int32_t>(search_str.size()), true);
    return get_analyse_result(reader, analyzer.get());
}

bool InvertedIndexAnalyzer::should_analyzer(const std::map<std::string, std::string>& properties) {
    auto parser_type = get_inverted_index_parser_type_from_string(
            get_parser_string_from_properties(properties));
    auto analyzer_name = get_analyzer_name_from_properties(properties);
    if (!analyzer_name.empty()) {
        return true;
    }
    if (parser_type != InvertedIndexParserType::PARSER_UNKNOWN &&
        parser_type != InvertedIndexParserType::PARSER_NONE) {
        return true;
    }
    return false;
}

} // namespace doris::segment_v2::inverted_index
#include "common/compile_check_end.h"
