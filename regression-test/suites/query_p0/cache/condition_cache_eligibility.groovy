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

suite("condition_cache_eligibility") {
    sql "DROP TABLE IF EXISTS condition_cache_eligibility"
    sql """
        CREATE TABLE condition_cache_eligibility (
            k BIGINT,
            a ARRAY<INT>,
            dt1 DATETIME,
            dt2 DATETIME
        ) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO condition_cache_eligibility
        SELECT number, [1,2,3,4,5,6,7], '2026-09-30 12:00:00', '2026-09-30 12:00:00'
        FROM numbers("number" = "100000")
    """

    sql "set enable_parallel_scan = false"
    sql "set enable_sql_cache = false"
    sql "set enable_query_cache = false"
    sql "set enable_condition_cache = true"
    sql "set enable_profile = true"
    sql "set profile_level = 2"

    def profileAction = new ProfileAction(context)
    def checkNoCacheLookup = { String query, Closure execute ->
        // A unique statement marker identifies this execution, including repeated queries.
        // Query profiles are unaffected by concurrent suites or internal statistics queries.
        def token = UUID.randomUUID().toString()
        execute("/* ${token} */ ${query}")
        def profile = profileAction.getProfileBySql(token, ["ConditionCacheLookup"])
        def lookups = (profile =~ /ConditionCacheLookup: (\d+)/).findAll()
        assertFalse(lookups.isEmpty(), "Missing condition-cache lookup counter: ${profile}")
        assertTrue(lookups.every { (it[1] as long) == 0 },
                "Ineligible scan looked up condition cache: ${query}\n${profile}")
    }

    sql "set experimental_enable_virtual_slot_for_cse = true"
    def virtualFirst = """
        SELECT k FROM condition_cache_eligibility
        WHERE abs(k + 1) + abs(k + 1) = 0 ORDER BY k
    """
    def virtualSecond = """
        SELECT k FROM condition_cache_eligibility
        WHERE abs(k - 9999) + abs(k - 9999) = 0 ORDER BY k
    """
    for (String query : [virtualFirst, virtualSecond]) {
        explain {
            sql query
            verbose true
            contains "virtualColumn=abs"
        }
    }
    // Compare with uncached base-column predicates to verify virtual-column results.
    def emptyReference = """
        SELECT /*+ SET_VAR(enable_condition_cache=false) */ k
        FROM condition_cache_eligibility WHERE k = -1 ORDER BY k
    """
    def matchingReference = """
        SELECT /*+ SET_VAR(enable_condition_cache=false) */ k
        FROM condition_cache_eligibility WHERE k = 9999 ORDER BY k
    """
    checkNoCacheLookup(virtualFirst, { query -> check_sqls_result_equal(query, emptyReference) })
    2.times {
        checkNoCacheLookup(virtualSecond, { query -> check_sqls_result_equal(query, matchingReference) })
    }

    // Seeded shuffle is repeatable within a block, but its count changes with block boundaries.
    // Check that volatile scans never look up the cache instead of recording their random counts.
    for (int batchSize : [1, 1024]) {
        sql "set batch_size = ${batchSize}"
        for (String predicate : [
                "k < 0 OR rand(1) < 0.0001",
                "k < 0 OR rand() < 0.0001",
                "array_shuffle(a) = [1,2,3,4,5,6,7]",
                "array_shuffle(a, 1) = [1,2,3,4,5,6,7]",
                "shuffle(a, 1) = [1,2,3,4,5,6,7]",
                "CAST(TIMEDIFF(dt1, dt2) AS DATE) = CURRENT_DATE()",
                "CAST(TIMEDIFF(dt1, dt2) AS DATETIME) = CAST(CURRENT_DATE() AS DATETIME)",
                "CAST(ARRAY(TIMEDIFF(dt1, dt2)) AS ARRAY<DATETIME>)[1] = CAST(CURRENT_DATE() AS DATETIME)",
                "CAST(MAP(1, TIMEDIFF(dt1, dt2)) AS MAP<INT, DATETIME>)[1] = CAST(CURRENT_DATE() AS DATETIME)",
                "STRUCT_ELEMENT(CAST(STRUCT(k, TIMEDIFF(dt1, dt2)) AS STRUCT<id:BIGINT, d:DATETIME>), 2)"
                        + " = CAST(CURRENT_DATE() AS DATETIME)"]) {
            2.times {
                // Keep one-row batches inexpensive under ASAN while retaining the volatile scan predicate.
                checkNoCacheLookup(
                        "SELECT count(*) FROM condition_cache_eligibility WHERE k < 1000 AND (${predicate})",
                        { query -> sql query })
            }
        }
    }

    sql "DROP TABLE IF EXISTS condition_cache_rf_probe"
    sql """
        CREATE TABLE condition_cache_rf_probe (k BIGINT, s STRING NOT NULL)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO condition_cache_rf_probe
        SELECT number, '00:00:00' FROM numbers("number" = "10000")
    """
    sql "DROP TABLE IF EXISTS condition_cache_rf_build"
    sql """
        CREATE TABLE condition_cache_rf_build (d DATETIME NOT NULL)
        DUPLICATE KEY(d) DISTRIBUTED BY HASH(d) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    // Keep the expected join count stable even if these executions cross midnight.
    sql """
        INSERT INTO condition_cache_rf_build VALUES
            (CURRENT_DATE() - INTERVAL 1 DAY), (CURRENT_DATE()), (CURRENT_DATE() + INTERVAL 1 DAY)
    """
    sql "set enable_runtime_filter_prune = false"
    sql "set runtime_filter_wait_infinitely = true"
    sql "set disable_join_reorder = true"
    def rfQuery = """
        SELECT count(*) FROM condition_cache_rf_probe p
        JOIN [broadcast] condition_cache_rf_build b
        ON CAST(CAST(p.s AS TIME) AS DATETIME) = b.d
    """
    // The original join has no storage predicate. Add an independent predicate to exercise the cache.
    def filteredRfQuery = rfQuery + " WHERE p.k % 2 = 0"
    for (String query : [rfQuery, filteredRfQuery]) {
        explain {
            sql query
            // TIME to DATETIME uses the query date, so the cast must not become a scan predicate.
            contains "CAST(CAST"
            notContains "runtime filters"
        }
    }
    checkNoCacheLookup(rfQuery, { query -> order_qt_volatile_rf_first query })
    checkNoCacheLookup(rfQuery, { query -> order_qt_volatile_rf_second query })

    def checkCacheHit = { String tag, String query ->
        // Use identical SQL for both runs and only profile the second one.
        def token = UUID.randomUUID().toString()
        def markedQuery = "/* ${token} */ ${query}"
        sql "set enable_profile = false"
        quickRunTest("${tag}_first", markedQuery, true)
        sql "set enable_profile = true"
        sql "set profile_level = 2"
        quickRunTest("${tag}_second", markedQuery, true)
        def profile = profileAction.getProfileBySql(token, ["ConditionCacheLookup", "ConditionCacheHit"])
        for (String counter : ["ConditionCacheLookup", "ConditionCacheHit"]) {
            def values = (profile =~ /${counter}: (\d+)/)
            assertTrue(values.findAll().any { (it[1] as long) > 0 },
                    "Expected positive ${counter} for ${query}\n${profile}")
        }
    }
    checkCacheHit("filtered_rf", filteredRfQuery)
    checkCacheHit("deterministic", """
        SELECT count(*) FROM condition_cache_eligibility WHERE k % 10000 = 0
    """)

    order_qt_null_expressions """
        SELECT count(*) FROM condition_cache_eligibility
        WHERE CAST(CAST(NULL AS TIME) AS DATETIME) IS NULL
            AND array_shuffle(CAST(NULL AS ARRAY<INT>), 1) IS NULL
            AND shuffle(CAST(NULL AS ARRAY<INT>)) IS NULL
            AND array_shuffle(a, NULL) IS NULL
    """
}
