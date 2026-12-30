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

// Terms that an analyzer puts at one position are alternatives of one word: "café" becomes
// "cafe" and "café" here. A query for all words needs one of them from each position.
suite("test_match_all_same_position") {
    def filter = "test_match_all_same_position_filter"
    def folding = "test_match_all_same_position_folding"
    def pinyin = "test_match_all_same_position_pinyin"
    sql """
        CREATE INVERTED INDEX TOKEN_FILTER IF NOT EXISTS ${filter}
        PROPERTIES ("type" = "asciifolding", "preserve_original" = "true")
    """
    sql """
        CREATE INVERTED INDEX ANALYZER IF NOT EXISTS ${folding}
        PROPERTIES ("tokenizer" = "standard", "token_filter" = "${filter}, lowercase")
    """
    sql """
        CREATE INVERTED INDEX ANALYZER IF NOT EXISTS ${pinyin}
        PROPERTIES ("tokenizer" = "pinyin")
    """
    waitAnalyzerReady(folding)
    waitAnalyzerReady(pinyin)

    def tables = [:]
    ["V3", "SNII"].each { fmt ->
        def table = "test_match_all_same_position_${fmt.toLowerCase()}"
        tables[fmt] = table
        sql "DROP TABLE IF EXISTS ${table}"
        sql """
            CREATE TABLE ${table} (
                id INT,
                body TEXT,
                chinese TEXT,
                INDEX idx_body (body) USING INVERTED PROPERTIES(
                    "analyzer" = "${folding}", "support_phrase" = "true"),
                INDEX idx_chinese (chinese) USING INVERTED PROPERTIES(
                    "analyzer" = "${pinyin}", "support_phrase" = "true")
            ) ENGINE=OLAP
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1",
                "inverted_index_storage_format" = "${fmt}"
            )
        """
        sql """
            INSERT INTO ${table} VALUES
            (1, 'cafe noir', '合作高峰论坛'),
            (2, 'café noir', '合作伙伴关系'),
            (3, 'café', '高峰论坛会议'),
            (4, 'noir', '合作'),
            (5, NULL, NULL),
            (6, 'thé noir au café', '作合')
        """
    }
    sql "sync"

    def ids = { String fmt, String predicate ->
        sql("SELECT id FROM ${tables[fmt]} WHERE ${predicate} ORDER BY id").collect { it[0] }
    }
    // Records the V3 answer and checks that SNII gives the same one.
    def same = { String tag, String predicate ->
        "order_qt_${tag}"("SELECT id FROM ${tables['V3']} WHERE ${predicate}")
        assertEquals(ids("V3", predicate), ids("SNII", predicate), "SNII differs from V3: ${tag}")
    }

    // The index has to answer, not a scan of the rows.
    sql "set enable_match_without_inverted_index = false"
    same("match_all", "body match_all 'café noir'")
    same("match_all_one_position", "body match_all 'café'")
    same("match_all_plain", "body match_all 'cafe noir'")
    same("match_any", "body match_any 'café noir'")
    same("multi_match_all", "multi_match(body, 'all', 'café noir')")
    same("search_all", "search('body:ALL(café noir)')")
    same("search_term_and", "search('body:café/noir', '{\"default_operator\":\"and\"}')")
    // Row 3 holds both spellings of "café", which is one of the two words the threshold needs.
    same("search_minimum_should_match",
         "search('body:café/noir/thé', '{\"minimum_should_match\":2}')")
    // The first letters share the position of the first syllable: 合作 is he and hz, then zuo.
    same("pinyin_match_all", "chinese match_all '合作'")
    same("pinyin_search_all", "search('chinese:ALL(合作)')")

    def scores = { String fmt ->
        sql("""
            SELECT id, round(score(), 4) FROM ${tables[fmt]} WHERE body match_all 'café noir'
            ORDER BY score() DESC LIMIT 10
        """).sort { it[0] }
    }
    order_qt_scored """
        SELECT id FROM (
            SELECT id, score() s FROM ${tables['V3']} WHERE body match_all 'café noir'
            ORDER BY s DESC LIMIT 10
        ) t WHERE s > 0
    """
    assertEquals(scores("V3"), scores("SNII"), "SNII scores differ from V3")

    // Reading the rows gives the same answer, and equality still asks for the exact value.
    sql "set enable_inverted_index_query = false"
    sql "set enable_match_without_inverted_index = true"
    same("row_match_all", "body match_all 'café noir'")
    same("row_match_all_one_position", "body match_all 'café'")
    same("row_pinyin_match_all", "chinese match_all '合作'")
    same("equal", "body = 'café noir'")
}
