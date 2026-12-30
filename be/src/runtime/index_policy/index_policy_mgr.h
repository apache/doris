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

#include <gen_cpp/AgentService_types.h>

#include <cstdint>
#include <functional>
#include <map>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include "storage/index/inverted/analysis/analyzer/analyzer_provider.h"
#include "storage/index/inverted/analysis/analyzer/custom_analyzer_config.h"
#include "storage/index/inverted/analysis/setting.h"

namespace doris {

class TSearchAnalyzer;

using Policys = std::unordered_map<int64_t, TIndexPolicy>;
using TextAnalyzerPtr = segment_v2::inverted_index::TextAnalyzerPtr;
using AnalyzerProviderPtr = segment_v2::inverted_index::AnalyzerProviderPtr;

class IndexPolicyMgr {
public:
    IndexPolicyMgr() = default;
    ~IndexPolicyMgr() = default;

    void apply_policy_changes(const std::vector<TIndexPolicy>& policies_to_update,
                              const std::vector<int64_t>& policies_to_delete);

    Policys get_index_policys();
    TextAnalyzerPtr get_policy_by_name(const std::string& name);
    TextAnalyzerPtr get_analyzer_by_name(const std::string& name);
    // The analyzer comes without the index's char filter, which InvertedIndexAnalyzer puts in
    // front of every analyzer.
    AnalyzerProviderPtr get_analyzer_provider_by_name(const std::string& name,
                                                      std::string* resolved_name = nullptr,
                                                      std::string* legacy_name = nullptr,
                                                      int64_t* resolved_policy_id = nullptr);
    AnalyzerProviderPtr get_search_analyzer_provider(const TSearchAnalyzer& binding);
    // The per-character part of a named analyzer or normalizer, which prefix and wildcard terms
    // go through instead of analysis: its char filters and the token filters that neither split
    // nor drop tokens. nullptr for an analyzer that has neither.
    TextAnalyzerPtr get_normalizer_by_name(const std::string& name);

    // Whether the name is one of the normalizers built into Doris rather than a policy.
    static bool is_builtin_normalizer(const std::string& name);

private:
    segment_v2::inverted_index::CustomAnalyzerConfigPtr build_analyzer_config_from_policy(
            const TIndexPolicy& index_policy_analyzer);
    AnalyzerProviderPtr build_analyzer_provider_from_config(
            segment_v2::inverted_index::CustomAnalyzerConfigPtr config);
    TextAnalyzerPtr build_analyzer_from_policy(const TIndexPolicy& index_policy_analyzer);
    TextAnalyzerPtr build_normalizer_from_policy(const TIndexPolicy& index_policy_normalizer);

    void process_filter_configs(
            const TIndexPolicy& index_policy_analyzer, const std::string& prop_name,
            TIndexPolicyType::type expected_type, const std::string& error_prefix,
            std::function<void(const std::string&, const segment_v2::inverted_index::Settings&)>
                    add_config_func);

    TextAnalyzerPtr build_builtin_normalizer(const std::string& name);

    const TIndexPolicy* find_policy_by_name_locked(const std::string& name) const;
    const TIndexPolicy* find_top_level_policy_locked(const std::string& name,
                                                     bool* builtin_normalizer) const;
    void register_policy_name_locked(const TIndexPolicy& policy);
    void unregister_policy_name_locked(const TIndexPolicy& policy);

    static std::string trim_name(const std::string& name);
    // Normalize policy name to lowercase for case-insensitive lookup
    static std::string normalize_name(const std::string& name);

    constexpr static auto PROP_TOKENIZER = "tokenizer";
    constexpr static auto PROP_CHAR_FILTER = "char_filter";
    constexpr static auto PROP_TOKEN_FILTER = "token_filter";
    constexpr static auto PROP_TYPE = "type";

    static const std::unordered_set<std::string> BUILTIN_NORMALIZERS;
    static const std::unordered_set<std::string> PER_CHARACTER_TOKEN_FILTERS;

    std::shared_mutex _mutex;

    Policys _policys;
    std::unordered_map<std::string, int64_t> _name_to_id;
    std::unordered_map<std::string, int64_t> _exact_name_to_id;
};

} // namespace doris
