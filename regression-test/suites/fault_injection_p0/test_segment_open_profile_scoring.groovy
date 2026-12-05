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

import org.apache.doris.regression.action.ProfileAction

suite("test_segment_open_profile_scoring", "nonConcurrent") {
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    sql "SET enable_sql_cache = false"
    sql "SET enable_query_cache = false"
    // The same logical scoring query exercises direct collection and the shared tablet
    // collector. Disabling cache insertion only during load leaves fresh segments cold.
    [false, true].each { parallel ->
        sql "DROP TABLE IF EXISTS test_segment_open_profile_scoring"
        sql """
            CREATE TABLE test_segment_open_profile_scoring (
                id BIGINT NOT NULL, content TEXT,
                INDEX idx_content(content) USING INVERTED PROPERTIES("parser" = "english")
            ) UNIQUE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                        "disable_auto_compaction" = "true")
        """
        setBeConfigTemporary([disable_segment_cache: true]) {
            (0..<3).each { batch ->
                sql """ INSERT INTO test_segment_open_profile_scoring
                        SELECT ${batch} * 4096 + number, 'alpha beta'
                        FROM numbers("number" = "4096") """
            }
        }
        sql "SYNC"
        sql "SET enable_parallel_scan = ${parallel}"
        sql "SET parallel_scan_min_rows_per_scanner = 1024"
        sql "SET parallel_scan_max_scanners_count = 16"
        // Fuzzy mode can disable cache insertion, but both queries must reuse collected segments.
        setBeConfigTemporary([disable_segment_cache: false]) {
            ["cold", "warm"].each { cache ->
                String token = "scoring_opens_${UUID.randomUUID().toString().replace('-', '')}"
                quickTest("${parallel ? 'parallel' : 'serial'}_${cache}", """
                    SELECT /* ${token} */ count(*), min(s) > 0, min(s) = max(s)
                    FROM (SELECT score() AS s FROM test_segment_open_profile_scoring
                          WHERE content MATCH 'alpha' ORDER BY score() DESC LIMIT 20000) hits
                """, true)
                String profile = new ProfileAction(context).getProfileBySql(token, ["NumSegmentOpened"])
                // Profile storage can append a second snapshot while the text is rendered.
                // Count every scanner in one complete execution detail, not both copies.
                def detail = (profile =~ /(?s)DetailProfile\([^\n]+\):\n(.*?)\nAppendix:/)
                assertTrue(detail.find(), "missing detailed profile: ${profile}")
                def opens = (detail.group(1) =~ /NumSegmentOpened:\s*([0-9,]+)/).collect {
                    Long.parseLong(it[1].replace(",", ""))
                }
                assertFalse(opens.isEmpty(), "missing open counter: ${profile}")
                long total = opens.sum() as long
                logger.info("Scoring segment opens: parallel=${parallel}, cache=${cache}, opens=${total}")
                // Three loaded segments are opened once by collection, then reused by all readers.
                assertEquals(cache == "cold" ? 3L : 0L, total,
                             "collection opens must be charged once, not lost or copied to every scanner: ${profile}")
            }
        }
    }
}
