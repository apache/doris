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

#include "storage/index/index_reader_helper.h"

namespace doris::segment_v2 {

bool IndexReaderHelper::is_need_similarity_score(InvertedIndexQueryType query_type) {
    // A regexp scores a constant 1 per matching row, as an Elasticsearch regexp query does in
    // query context: body MATCH 'apple' AND body MATCH_REGEXP 'ap.*' adds 1 to the apple score.
    return query_type == InvertedIndexQueryType::MATCH_ANY_QUERY ||
           query_type == InvertedIndexQueryType::MATCH_ALL_QUERY ||
           query_type == InvertedIndexQueryType::MATCH_PHRASE_QUERY ||
           query_type == InvertedIndexQueryType::MATCH_PHRASE_PREFIX_QUERY ||
           query_type == InvertedIndexQueryType::MATCH_REGEXP_QUERY;
}

bool IndexReaderHelper::is_need_similarity_score(TExprOpcode::type query_type) {
    return query_type == TExprOpcode::MATCH_ANY || query_type == TExprOpcode::MATCH_ALL ||
           query_type == TExprOpcode::MATCH_PHRASE ||
           query_type == TExprOpcode::MATCH_PHRASE_PREFIX ||
           query_type == TExprOpcode::MATCH_REGEXP;
}

} // namespace doris::segment_v2
