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

// A VARIANT path whose first index has "parser" = "none" and whose second index is analyzed.
// MATCH gets no analyzer and looks the whole value up in the analyzed index, except for
// MATCH_PHRASE, which splits it. The BM25 statistics must use the same terms, so every score
// equals the one of a plain column with the same text.
suite("test_match_score_variant_parser_none_index", "p0") {
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_inverted_index_query = true"
    sql "set enable_match_without_inverted_index = false"
    sql "set default_variant_enable_typed_paths_to_sparse = false"
    sql "set default_variant_enable_doc_mode = false"

    // Score TopN pushdown accepts one ordering key. Sort ties outside the bounded query.
    def scoredQuery = { table, predicate ->
        """
            SELECT id, ROUND(bm25_score, 6)
            FROM (
                SELECT id, score() AS bm25_score FROM ${table}
                WHERE ${predicate}
                ORDER BY bm25_score DESC LIMIT 10
            ) hits
            ORDER BY bm25_score DESC, id
        """
    }

    sql "DROP TABLE IF EXISTS test_match_score_variant_parser_none"
    sql """
        CREATE TABLE test_match_score_variant_parser_none (
            id BIGINT NOT NULL,
            v VARIANT<MATCH_NAME_GLOB 'string_*' : STRING> NULL,
            INDEX idx_keyword(v) USING INVERTED PROPERTIES(
                "parser" = "none", "field_pattern" = "string_*"),
            INDEX idx_analyzed(v) USING INVERTED PROPERTIES(
                "parser" = "english", "field_pattern" = "string_*",
                "norms" = "true", "support_phrase" = "true")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "inverted_index_storage_format" = "V3",
            "disable_auto_compaction" = "true"
        )
    """
    sql "DROP TABLE IF EXISTS test_match_score_plain_column"
    sql """
        CREATE TABLE test_match_score_plain_column (
            id BIGINT NOT NULL,
            content STRING NULL,
            INDEX idx_analyzed(content) USING INVERTED PROPERTIES(
                "parser" = "english", "support_phrase" = "true")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "inverted_index_storage_format" = "V3",
            "disable_auto_compaction" = "true"
        )
    """
    sql """INSERT INTO test_match_score_variant_parser_none VALUES
        (1, '{"string_subject":"apple apple banana search"}'),
        (2, '{"string_subject":"apple database"}'),
        (3, '{"string_subject":"banana archive"}'),
        (4, '{"string_subject":"apple banana analytics"}')
    """
    sql """INSERT INTO test_match_score_plain_column VALUES
        (1, 'apple apple banana search'),
        (2, 'apple database'),
        (3, 'banana archive'),
        (4, 'apple banana analytics')
    """
    sql "sync"

    qt_plain_any scoredQuery("test_match_score_plain_column", "content MATCH_ANY 'apple'")
    qt_variant_any scoredQuery("test_match_score_variant_parser_none",
            "v['string_subject'] MATCH_ANY 'apple'")
    qt_plain_all scoredQuery("test_match_score_plain_column", "content MATCH_ALL 'banana'")
    qt_variant_all scoredQuery("test_match_score_variant_parser_none",
            "v['string_subject'] MATCH_ALL 'banana'")
    qt_plain_phrase scoredQuery("test_match_score_plain_column",
            "content MATCH_PHRASE 'apple database'")
    qt_variant_phrase scoredQuery("test_match_score_variant_parser_none",
            "v['string_subject'] MATCH_PHRASE 'apple database'")
    // "~1" is the slop of the phrase, not a word of it.
    qt_plain_phrase_slop scoredQuery("test_match_score_plain_column",
            "content MATCH_PHRASE 'apple search ~1'")
    qt_variant_phrase_slop scoredQuery("test_match_score_variant_parser_none",
            "v['string_subject'] MATCH_PHRASE 'apple search ~1'")
    qt_plain_phrase_prefix scoredQuery("test_match_score_plain_column",
            "content MATCH_PHRASE_PREFIX 'data'")
    qt_variant_phrase_prefix scoredQuery("test_match_score_variant_parser_none",
            "v['string_subject'] MATCH_PHRASE_PREFIX 'data'")

    // No indexed term is the whole value "apple database".
    qt_variant_any_two_words scoredQuery("test_match_score_variant_parser_none",
            "v['string_subject'] MATCH_ANY 'apple database'")
}
