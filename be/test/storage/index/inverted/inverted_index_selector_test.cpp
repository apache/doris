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

#include "storage/index/inverted/inverted_index_selector.h"

#include <gtest/gtest.h>

#include <map>
#include <string>

#include "storage/index/inverted/inverted_index_parser.h"

namespace doris::segment_v2 {

namespace {
const std::map<std::string, std::string> kAnalyzed = {{"parser", "english"}};
const std::map<std::string, std::string> kKeyword = {};
const std::map<std::string, std::string> kKeywordWithPattern = {{"field_pattern", "string_*"}};
} // namespace

TEST(SearchIndexSelectionTest, TextVariantPathReadsTheBoundAnalyzedIndex) {
    const std::string analyzed_key =
            normalize_analyzer_key(build_analyzer_key_from_properties(kAnalyzed));
    for (const auto& [query_type, expected_type] :
         std::vector<std::pair<InvertedIndexQueryType, InvertedIndexQueryType>> {
                 {InvertedIndexQueryType::EQUAL_QUERY, InvertedIndexQueryType::MATCH_ANY_QUERY},
                 {InvertedIndexQueryType::WILDCARD_QUERY, InvertedIndexQueryType::MATCH_ANY_QUERY},
                 {InvertedIndexQueryType::MATCH_PHRASE_QUERY,
                  InvertedIndexQueryType::MATCH_PHRASE_QUERY},
                 {InvertedIndexQueryType::MATCH_ALL_QUERY,
                  InvertedIndexQueryType::MATCH_ALL_QUERY}}) {
        auto selection = search_index_selection(query_type, true, true, &kAnalyzed);
        EXPECT_EQ(selection.query_type, expected_type) << query_type_to_string(query_type);
        EXPECT_EQ(selection.analyzer_key, analyzed_key) << query_type_to_string(query_type);
    }
}

TEST(SearchIndexSelectionTest, TextVariantPathBoundToKeywordIndexKeepsQueryType) {
    auto selection = search_index_selection(InvertedIndexQueryType::EQUAL_QUERY, true, true,
                                            &kKeywordWithPattern);
    EXPECT_EQ(selection.query_type, InvertedIndexQueryType::EQUAL_QUERY);
    EXPECT_EQ(selection.analyzer_key,
              normalize_analyzer_key(build_analyzer_key_from_properties(kKeywordWithPattern)));
}

TEST(SearchIndexSelectionTest, OtherFieldsSelectByQueryTypeAlone) {
    // A plain column, a VARIANT path that is not text, and a path without a bound index.
    for (const auto& [is_text_field, is_variant_subcolumn, bound] :
         std::vector<std::tuple<bool, bool, const std::map<std::string, std::string>*>> {
                 {true, false, &kAnalyzed},
                 {false, true, &kAnalyzed},
                 {true, true, nullptr},
                 {true, true, &kKeyword}}) {
        auto selection = search_index_selection(InvertedIndexQueryType::EQUAL_QUERY, is_text_field,
                                                is_variant_subcolumn, bound);
        EXPECT_EQ(selection.query_type, InvertedIndexQueryType::EQUAL_QUERY);
        EXPECT_TRUE(selection.analyzer_key.empty());
    }
}

} // namespace doris::segment_v2
