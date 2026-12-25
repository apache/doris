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

import java.util.regex.Pattern
import org.apache.doris.regression.action.ProfileAction

// A SEARCH next to a filter reads only the rows the filter kept. Its result is cached for those
// rows: the same filter hits the cache, and another filter, no filter, or the same filter after
// some of its rows changed never takes that result.
suite("test_search_filtered_cache", "nonConcurrent") {
    def table = "test_search_filtered_cache"
    sql "DROP TABLE IF EXISTS ${table}"
    // The sort key answers the account filter, so every cache hit below is the SEARCH's.
    sql """
        CREATE TABLE ${table} (
            account INT NOT NULL,
            id INT NOT NULL,
            title TEXT,
            INDEX idx_title (title) USING INVERTED PROPERTIES("parser" = "unicode", "support_phrase" = "true")
        ) ENGINE=OLAP
        UNIQUE KEY(account, id)
        DISTRIBUTED BY HASH(account) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "disable_auto_compaction" = "true"
        )
    """
    sql """
        INSERT INTO ${table}
        SELECT number % 10, number, if(number % 3 = 0, 'software engineer', 'sales manager')
        FROM numbers("number" = "3000")
    """
    sql "sync"

    sql "SET enable_common_expr_pushdown = true"
    sql "SET enable_sql_cache = false"
    // Without it a repeated query could skip the SEARCH altogether.
    sql "SET enable_condition_cache = false"
    // The cache belongs to one backend, so every run must read the same replica.
    sql "SET use_fix_replica = 0"
    sql "SET profile_level = 2"

    def search = """search('title:"software engineer"')"""
    def runs = 0
    // Runs the query and returns its count and the number of query cache hits.
    def run = { String filter ->
        def tag = "search_filtered_cache_${System.currentTimeMillis()}_${runs++}"
        sql "SET enable_profile = true"
        try {
            def count = sql("/* ${tag} */ SELECT count(id) FROM ${table} WHERE ${filter} ${search}")[0][0]
            def profile = new ProfileAction(context).getProfileBySql(tag, ["InvertedIndexQueryCacheHit"])
            def hits = 0L
            def matcher = Pattern.compile("InvertedIndexQueryCacheHit:(?:&nbsp;|\\s)*(\\d+)").matcher(profile)
            while (matcher.find()) {
                hits += Long.parseLong(matcher.group(1))
            }
            return [count as long, hits]
        } finally {
            sql "SET enable_profile = false"
        }
    }

    sql "SET enable_inverted_index_query_cache = false"
    assertEquals([100L, 0L], run("account = 3 AND"))

    sql "SET enable_inverted_index_query_cache = true"
    assertEquals([100L, 0L], run("account = 3 AND"))
    def repeated = run("account = 3 AND")
    assertEquals(100L, repeated[0])
    assertTrue(repeated[1] > 0, "the same filter should hit the cache")

    assertEquals([100L, 0L], run("account = 4 AND"))
    assertEquals([200L, 0L], run("account IN (3, 4) AND"))

    // Row 3 leaves the search and row 13 joins it. The old versions are deleted rows now.
    sql "INSERT INTO ${table} VALUES (3, 3, 'sales manager'), (3, 13, 'software engineer'), (3, 23, 'software engineer')"
    sql "sync"
    assertEquals(101L, run("account = 3 AND")[0])
    assertEquals(101L, run("account = 3 AND")[0])
    assertEquals(1001L, run("")[0])
    assertEquals(1001L, run("")[0])

    sql "DROP TABLE IF EXISTS ${table}"
}
