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

#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace doris::segment_v2 {

class TermInfo {
public:
    using Term = std::variant<std::string, std::vector<std::string>>;

    Term term;
    int32_t position = 0;

    bool is_single_term() const { return std::holds_alternative<std::string>(term); }
    bool is_multi_terms() const { return std::holds_alternative<std::vector<std::string>>(term); }

    const std::string& get_single_term() const { return std::get<std::string>(term); }
    const std::vector<std::string>& get_multi_terms() const {
        return std::get<std::vector<std::string>>(term);
    }
};

class InvertedIndexQueryInfo {
public:
    std::wstring field_name;
    // The name of the statistics that score the query, see match_statistics_field().
    std::wstring statistics_field;
    std::vector<TermInfo> term_infos;
    int32_t slop = 0;
    bool ordered = false;
    bool is_similarity_score = false;

    // for test
    bool use_mock_iter = false;

    // A term may contain digits and spaces, so its length marks where it ends.
    std::string generate_tokens_key() const {
        std::string key;
        for (const auto& token : term_infos) {
            const auto& term = token.get_single_term();
            if (!key.empty()) {
                key += ' ';
            }
            key += std::to_string(term.size());
            key += ':';
            key += term;
            key += std::to_string(token.position);
        }
        return key;
    }
};

// The name BM25 statistics of a MATCH are kept under. The indexes of one column hold different
// terms and lengths under the same field, and a MATCH reads the one of its analyzer: over Apple and
// apple, an index that folds case has df(apple) = 2 and one that does not has df(apple) = 1.
// SEARCH keys its statistics by the field itself, which starts with a digit, so '@' keeps the two
// apart. The key's length marks where the key ends.
inline std::wstring match_statistics_field(const std::wstring& field,
                                           std::string_view analyzer_key) {
    return L"@" + std::to_wstring(analyzer_key.size()) + L"@" +
           std::wstring(analyzer_key.begin(), analyzer_key.end()) + L"@" + field;
}

} // namespace doris::segment_v2