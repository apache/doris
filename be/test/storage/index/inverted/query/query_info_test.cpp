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

#include "storage/index/inverted/query/query_info.h"

#include <gtest/gtest.h>

#include <string>
#include <utility>
#include <vector>

namespace doris::segment_v2 {

static std::string tokens_key(std::vector<TermInfo> terms) {
    InvertedIndexQueryInfo info;
    info.term_infos = std::move(terms);
    return info.generate_tokens_key();
}

TEST(InvertedIndexQueryInfoTest, TokensKeyDistinguishesTermBoundaries) {
    // "a,b1 c" and "a1 b,c" cut at commas.
    EXPECT_NE(tokens_key({{"a", 1}, {"b1 c", 2}}), tokens_key({{"a1 b", 1}, {"c", 2}}));
    // "a,b:1 c" and "a:1 b,c": a colon alone does not mark where a term ends.
    EXPECT_NE(tokens_key({{"a", 1}, {"b:1 c", 2}}), tokens_key({{"a:1 b", 1}, {"c", 2}}));
    // One term against two.
    EXPECT_NE(tokens_key({{"a1 b", 2}}), tokens_key({{"a", 1}, {"b", 2}}));
    // Digits belong to the term or to its position.
    EXPECT_NE(tokens_key({{"a1", 1}}), tokens_key({{"a", 11}}));
    // A term that looks like an encoded one.
    EXPECT_NE(tokens_key({{"a1 1:b", 2}}), tokens_key({{"a", 1}, {"b", 2}}));
    // Without the space, position 2 and length 11 would read as position 21 and length 1.
    EXPECT_NE(tokens_key({{"a", 2}, {"b225:cdefg2", 3}}),
              tokens_key({{"a", 21}, {"b", 22}, {"cdefg", 23}}));
    // Without the colon, length 1 and term "1" would read as length 11.
    EXPECT_NE(tokens_key({{"1", 1}, {"abcdefg1 1z", 2}}),
              tokens_key({{"1 11abcdefg", 1}, {"z", 2}}));
    EXPECT_NE(tokens_key({{"", 1}}), tokens_key({}));
}

TEST(InvertedIndexQueryInfoTest, TokensKeyIsStableForEqualTerms) {
    EXPECT_EQ(tokens_key({{"a", 1}, {"b1 c", 2}}), tokens_key({{"a", 1}, {"b1 c", 2}}));
    EXPECT_NE(tokens_key({{"a", 1}, {"b", 2}}), tokens_key({{"b", 1}, {"a", 2}}));
}

} // namespace doris::segment_v2
