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

// Light deletes use versioned predicates instead of marking the deleted rows in the MoW bitmap.
// The rows they hide must not change the BM25 scores of the others, so every phase compares the
// table with a new table that is loaded with the visible rows only.
suite("test_bm25_score_light_delete_statistics", "p0") {
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"

    for (String format : ["V2", "V3", "SNII"]) {
        for (String phrase : format == "SNII" ? ["true"] : ["true", "false"]) {
            String prefix = "bm25_light_delete_${format.toLowerCase()}_${phrase}"
            String history = "${prefix}_history"
            String survivors = "${prefix}_survivors"
            for (String table : [history, survivors]) {
                sql "DROP TABLE IF EXISTS ${table}"
                sql """CREATE TABLE ${table} (
                    id INT, tag VARCHAR(16), body TEXT NULL,
                    INDEX body_idx(body) USING INVERTED
                        PROPERTIES("parser"="english", "support_phrase"="${phrase}")
                ) ENGINE=OLAP UNIQUE KEY(id, tag)
                DISTRIBUTED BY HASH(id) BUCKETS 1
                PROPERTIES("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "enable_mow_light_delete"="true", "disable_auto_compaction"="true",
                    "inverted_index_storage_format"="${format}")"""
            }
            // The norms of the index round lengths above 40 tokens, or stop at 255 in SNII.
            sql """INSERT INTO ${history} VALUES (1, 'keep', 'alpha'),
                (2, 'keep', CONCAT('alpha alpha ', REPEAT('omega ', 39))), (3, NULL, NULL),
                (100, 'drop', REPEAT('alpha ', 256)), (101, 'archive', REPEAT('omega ', 257)),
                (102, 'keep', REPEAT('alpha ', 300))"""
            // Enough rows for several scanners.
            for (int batch = 0; batch < 3; ++batch) {
                sql """INSERT INTO ${history} SELECT 1000 + ${batch} * 1100 + number, 'keep',
                    IF(number % 7 = 0, 'alpha beta', 'omega') FROM numbers('number'='1100')"""
            }

            String serial = "enable_parallel_scan=false"
            // In cloud mode an index scan otherwise gets one scanner per segment.
            String split = "enable_parallel_scan=true, parallel_scan_min_rows_per_scanner=1024, parallel_scan_max_scanners_count=8, optimize_index_scan_parallelism=false"
            def scoreQuery = { String table, String predicate, String vars ->
                """SELECT /*+ SET_VAR(${vars}) */ id, tag, s FROM (
                    SELECT id, tag, score() AS s FROM ${table} WHERE ${predicate}
                    ORDER BY s DESC LIMIT 1000000) ranked ORDER BY id, tag"""
            }
            def compare = { String phase, int visibleRows, int scoredRows, List<String> settings ->
                sql "SYNC"
                sql "TRUNCATE TABLE ${survivors}"
                sql "INSERT INTO ${survivors} SELECT * FROM ${history}"
                sql "SYNC"
                assertEquals(visibleRows, sql("SELECT * FROM ${survivors}").size(), phase)
                for (String predicate : ["SEARCH('body:alpha')", "body MATCH_ANY 'alpha'"]) {
                    def expected = sql scoreQuery(survivors, predicate, serial)
                    assertEquals(scoredRows, expected.size(), phase)
                    for (String table : [history, survivors]) {
                        for (String vars : settings) {
                            assertEquals(expected, sql(scoreQuery(table, predicate, vars)),
                                    "${table}: ${phase}, ${predicate}, ${vars}")
                        }
                    }
                }
            }

            sql "DELETE FROM ${history} WHERE id >= 100 AND tag IN ('drop', 'archive')"
            // No row was overwritten, so a scan without the bitmap still returns the same rows.
            compare("compound light delete", 3304, 477,
                    [serial, split, "${serial}, skip_delete_bitmap=true".toString()])

            for (String table : [survivors, history]) {
                String token = UUID.randomUUID().toString()
                sql "/* ${token} */ ${scoreQuery(table, "SEARCH('body:alpha')", split)}"
                String profile = checkProfileCounters(token, ["NumScanners"], [])
                def scanners = (profile =~ /(?m)^\s*-\s*NumScanners:\s*(\d+)/).collect { it[1] as int }
                assertTrue(scanners.max() > 1, "${table} was not split: ${scanners}")
            }

            // No row matches this query, so its scan bytes are what the statistics read of the
            // columns of the DELETE.
            String token = UUID.randomUUID().toString()
            sql "/* ${token} */ ${scoreQuery(history, "SEARCH('body:absent')", serial)}"
            checkProfileCounters(token, ["ScanBytes"], ["ScanRows"])

            // A newer row matching an older DELETE must remain in the corpus.
            sql "INSERT INTO ${history} VALUES (100, 'drop', 'alpha beta')"
            compare("insert after delete", 3305, 478, [serial, split])

            // One row is both overwritten and matched by a DELETE.
            sql "INSERT INTO ${history} VALUES (2, 'keep', REPEAT('alpha ', 43))"
            sql "DELETE FROM ${history} WHERE tag IS NULL"
            sql "DELETE FROM ${history} WHERE id = 2"
            compare("overwrite and NULL predicate", 3303, 477, [serial, split])

            sql "DELETE FROM ${history} WHERE id >= 0"
            compare("all rows hidden", 0, 0, [serial, split])

            sql "INSERT INTO ${history} VALUES (7, 'new', 'alpha alpha')"
            compare("insert after empty", 1, 1, [serial, split])
        }
    }
}
