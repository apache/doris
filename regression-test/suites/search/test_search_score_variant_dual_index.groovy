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

// A VARIANT path with a keyword and an analyzed index from the same field pattern. SEARCH reads
// the analyzed index, so its BM25 statistics must come from that index too: each SEARCH clause
// scores every row as the MATCH predicate that reads the same index, whichever index is declared
// first.
suite("test_search_score_variant_dual_index", "p0") {
    sql "set enable_common_expr_pushdown = true"
    sql "set enable_inverted_index_query = true"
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

    sql "DROP TABLE IF EXISTS test_search_score_variant_keyword_first"
    sql """
        CREATE TABLE test_search_score_variant_keyword_first (
            id BIGINT NOT NULL,
            v VARIANT<MATCH_NAME_GLOB 'string_*' : STRING> NULL,
            INDEX idx_keyword(v) USING INVERTED PROPERTIES(
                "field_pattern" = "string_*", "norms" = "true"),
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
    sql "DROP TABLE IF EXISTS test_search_score_variant_analyzed_first"
    sql """
        CREATE TABLE test_search_score_variant_analyzed_first (
            id BIGINT NOT NULL,
            v VARIANT<MATCH_NAME_GLOB 'string_*' : STRING> NULL,
            INDEX idx_analyzed(v) USING INVERTED PROPERTIES(
                "parser" = "english", "field_pattern" = "string_*",
                "norms" = "true", "support_phrase" = "true"),
            INDEX idx_keyword(v) USING INVERTED PROPERTIES(
                "field_pattern" = "string_*", "norms" = "true")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "inverted_index_storage_format" = "V3",
            "disable_auto_compaction" = "true"
        )
    """
    for (def table : ["test_search_score_variant_keyword_first",
                      "test_search_score_variant_analyzed_first"]) {
        sql """INSERT INTO ${table} VALUES
            (1, '{"string_subject":"apple apple banana search"}'),
            (2, '{"string_subject":"apple database"}'),
            (3, '{"string_subject":"banana archive"}'),
            (4, '{"string_subject":"apple banana analytics"}')
        """
        sql "sync"
    }

    def lucene = "'{\"default_operator\":\"AND\",\"mode\":\"lucene\",\"minimum_should_match\":0}'"

    qt_keyword_first_match_phrase scoredQuery("test_search_score_variant_keyword_first",
            "v['string_subject'] MATCH_PHRASE 'apple database'")
    qt_keyword_first_search_phrase scoredQuery("test_search_score_variant_keyword_first",
            "search('v.string_subject:\"apple database\"', ${lucene})")
    qt_keyword_first_match_any scoredQuery("test_search_score_variant_keyword_first",
            "v['string_subject'] MATCH_ANY 'apple database'")
    qt_keyword_first_search_any scoredQuery("test_search_score_variant_keyword_first",
            "search('v.string_subject:ANY(apple database)')")
    qt_keyword_first_match_all scoredQuery("test_search_score_variant_keyword_first",
            "v['string_subject'] MATCH_ALL 'apple banana'")
    qt_keyword_first_search_all scoredQuery("test_search_score_variant_keyword_first",
            "search('v.string_subject:ALL(apple banana)')")
    qt_keyword_first_search_term scoredQuery("test_search_score_variant_keyword_first",
            "search('v.string_subject:banana')")

    qt_analyzed_first_match_phrase scoredQuery("test_search_score_variant_analyzed_first",
            "v['string_subject'] MATCH_PHRASE 'apple database'")
    qt_analyzed_first_search_phrase scoredQuery("test_search_score_variant_analyzed_first",
            "search('v.string_subject:\"apple database\"', ${lucene})")
    qt_analyzed_first_search_any scoredQuery("test_search_score_variant_analyzed_first",
            "search('v.string_subject:ANY(apple database)')")

    // Two clauses of one field that read different indexes cannot share one set of statistics.
    sql "DROP TABLE IF EXISTS test_search_score_dual_index_mixed_clauses"
    sql """
        CREATE TABLE test_search_score_dual_index_mixed_clauses (
            id INT NOT NULL,
            content STRING NULL,
            INDEX idx_keyword(content) USING INVERTED,
            INDEX idx_analyzed(content) USING INVERTED
                PROPERTIES("parser" = "english", "support_phrase" = "true")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """INSERT INTO test_search_score_dual_index_mixed_clauses VALUES
        (1, 'apple banana'), (2, 'apple'), (3, 'apple banana orange')
    """
    sql "sync"
    test {
        sql scoredQuery("test_search_score_dual_index_mixed_clauses",
                "search('content:\"apple banana\" OR content:EXACT(apple banana)', '{\"mode\":\"standard\"}')")
        exception "select different inverted indexes"
    }

    // The numbers of a VARIANT path score a constant, whether or not a template types the path.
    sql "DROP TABLE IF EXISTS test_search_score_variant_number"
    sql """
        CREATE TABLE test_search_score_variant_number (
            id INT NOT NULL,
            v VARIANT<MATCH_NAME 'n' : INT, MATCH_NAME 's' : STRING> NULL,
            INDEX idx_n(v) USING INVERTED PROPERTIES("field_pattern" = "n"),
            INDEX idx_s(v) USING INVERTED PROPERTIES(
                "parser" = "english", "field_pattern" = "s",
                "norms" = "true", "support_phrase" = "true")
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_allocation" = "tag.location.default: 1")
    """
    sql """INSERT INTO test_search_score_variant_number VALUES
        (1, '{"n":1,"s":"apple"}'), (2, '{"n":2,"s":"apple pear"}'), (3, '{"n":1,"s":"cherry"}')
    """
    sql "sync"
    qt_variant_number scoredQuery("test_search_score_variant_number", "search('v.n:1')")
    qt_variant_number_and_text scoredQuery("test_search_score_variant_number",
            "search('v.n:1 AND v.s:apple')")
}
