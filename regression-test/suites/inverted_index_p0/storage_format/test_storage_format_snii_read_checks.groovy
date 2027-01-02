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

// The SNII text index checks its postings, sections, NULL rows and dictionary blocks before it
// answers. On intact data those checks never fire: the index answers every query below itself, with
// the same answer as the rows, before and after the segments are compacted into one.
suite("test_storage_format_snii_read_checks", "p0") {
    sql "DROP TABLE IF EXISTS test_storage_format_snii_read_checks"
    sql """
        CREATE TABLE test_storage_format_snii_read_checks (
            id INT,
            body TEXT,
            tag VARCHAR(32),
            INDEX idx_body (body) USING INVERTED PROPERTIES(
                "parser" = "english", "support_phrase" = "true"),
            INDEX idx_tag (tag) USING INVERTED
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "inverted_index_storage_format" = "SNII",
            "disable_auto_compaction" = "true"
        )
    """
    // Three loads give three segments. "common" is in every row but every 997th, so its posting
    // is windowed with gaps; "seventh" (every 7th row) is slim until compaction makes it windowed;
    // "rare", "gap" and the "word" terms are small enough to be inline. Every 50th body is NULL.
    for (int batch = 0; batch < 3; batch++) {
        sql """
            INSERT INTO test_storage_format_snii_read_checks
            SELECT number,
                   IF(number % 50 = 0, NULL, concat_ws(' ',
                       IF(number % 997 = 0, 'gap', 'common'),
                       IF(number % 7 = 0, 'seventh', 'other'),
                       IF(number % 1000 = 3, 'rare', 'plain'),
                       concat('word', cast(number % 300 AS STRING)))),
                   IF(number % 11 = 0, NULL, concat('tag', cast(number % 5 AS STRING)))
            FROM numbers("number" = "6000")
            WHERE number % 3 = ${batch}
        """
    }
    sql "sync"
    // Every answer must come from the segments, not from a cache of an earlier answer.
    sql "set enable_sql_cache = false"
    sql "set enable_inverted_index_query_cache = false"
    sql "set enable_inverted_index_searcher_cache = false"
    sql "set enable_condition_cache = false"

    def predicates = [
            match_any      : "body MATCH_ANY 'common'",
            match_any_rare : "body MATCH_ANY 'rare gap'",
            match_all      : "body MATCH_ALL 'common seventh'",
            match_phrase   : "body MATCH_PHRASE 'common seventh'",
            phrase_prefix  : "body MATCH_PHRASE_PREFIX 'seventh pl'",
            not_match      : "NOT body MATCH_ANY 'seventh'",
            match_or_null  : "body MATCH_ANY 'word7' OR body IS NULL",
            tag_match      : "tag MATCH 'tag3'",
            not_tag_match  : "NOT tag MATCH 'tag3'",
    ]
    // Each predicate gives its row count, which a lone MATCH answers from the index alone, a
    // fingerprint of its rows and their ordered IDs, once from the index and once from the rows.
    // Different ID sets can share a fingerprint, so the two ID lists must be equal. A failed
    // index query falls back to the rows and still answers right, so the index half disables
    // that fallback.
    def compare = { String stage ->
        predicates.each { name, predicate ->
            def ids = [:]
            [true, false].each { useIndex ->
                def source = useIndex ? "index" : "rows"
                sql "set enable_inverted_index_query = ${useIndex}"
                sql "set enable_match_without_inverted_index = ${!useIndex}"
                "order_qt_${stage}_${name}_count_${source}" """
                    SELECT count(*) FROM test_storage_format_snii_read_checks WHERE ${predicate}
                """
                "order_qt_${stage}_${name}_rows_${source}" """
                    SELECT count(*), sum(id), min(id), max(id)
                    FROM test_storage_format_snii_read_checks WHERE ${predicate}
                """
                ids[source] = sql("""
                    SELECT id FROM test_storage_format_snii_read_checks
                    WHERE ${predicate} ORDER BY id
                """).collect { it[0] }
            }
            assertEquals(ids.rows, ids.index,
                    "${stage} ${name}: the index and the rows matched different IDs")
        }
        sql "set enable_inverted_index_query = true"
        sql "set enable_match_without_inverted_index = true"
    }

    // The rowsets of the table's one tablet, as its compaction status lists them.
    def rowsetCount = {
        def tablets = sql_return_maparray "SHOW TABLETS FROM test_storage_format_snii_read_checks"
        assertEquals(1, tablets.size())
        def (code, out, err) = curl("GET", tablets[0].CompactionStatus)
        assertEquals(0, code)
        return parseJson(out.trim()).rowsets.size()
    }

    compare("loaded")
    // The three loads and the empty first version are four rowsets. A full compaction merges them
    // into one, except that cloud mode keeps the first version apart.
    assertEquals(4, rowsetCount())
    trigger_and_wait_compaction("test_storage_format_snii_read_checks", "full")
    assertEquals(isCloudMode() ? 2 : 1, rowsetCount())
    compare("compacted")
}
