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

suite("test_match_condition_cache", "p0") {
    sql "SET enable_sql_cache = false"
    sql "SET enable_inverted_index_query_cache = false"
    sql "SET enable_profile = true"
    sql "SET profile_level = 2"
    sql "SET enable_inverted_index_query = true"
    // The condition cache covers only predicates pushed down to the scan.
    sql "SET enable_common_expr_pushdown = true"

    sql "DROP TABLE IF EXISTS test_match_condition_cache"
    sql """
        CREATE TABLE test_match_condition_cache (
            id INT NOT NULL,
            name STRING,
            d INT,
            INDEX idx_std(name) USING INVERTED PROPERTIES("parser" = "standard", "lower_case" = "false"),
            INDEX idx_en(name) USING INVERTED PROPERTIES("parser" = "english", "lower_case" = "true")
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num" = "1")
    """
    // Place APPLE in a different 2,048-row group from the case-sensitive match.
    sql """
        INSERT INTO test_match_condition_cache
        SELECT number, CASE number WHEN 1 THEN 'apple' WHEN 3000 THEN 'APPLE' ELSE 'filler' END, 200
        FROM numbers("number" = "4096")
    """
    sql "SYNC"

    // The unindexed filter keeps the condition cache active after the index lookup.
    def query = { String analyzer, String columns = "id" ->
        """SELECT ${columns} FROM test_match_condition_cache
           WHERE abs(d) >= 100 AND name MATCH 'apple' USING ANALYZER ${analyzer}
           ORDER BY id"""
    }
    def profiles = new ProfileAction(context)
    def checkHit = { String analyzer ->
        def token = UUID.randomUUID().toString()
        sql query(analyzer, "id, '${token}'")
        def profile = profiles.getProfileBySql(token, ["ConditionCacheSegmentHit"])
        def hits = (profile =~ /ConditionCacheSegmentHit: (\d+)/)
        assertTrue(hits.findAll().any { (it[1] as long) > 0 },
                "Expected a condition cache hit for ${analyzer}: ${profile}")
    }

    sql "SET enable_condition_cache = true"
    // A full LRU-K shard can defer admission until the second execution.
    qt_standard query("standard")
    sql query("standard")
    checkHit("standard")

    qt_english query("english")
    qt_english_repeat query("english")
    checkHit("english")

    sql "SET enable_condition_cache = false"
    qt_english_uncached query("english")
}
