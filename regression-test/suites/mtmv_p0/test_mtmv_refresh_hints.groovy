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

suite("test_mtmv_refresh_hints") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS test_mtmv_refresh_hints_mv_complete"
    sql "DROP MATERIALIZED VIEW IF EXISTS test_mtmv_refresh_hints_mv_ivm"
    sql "DROP TABLE IF EXISTS test_mtmv_refresh_hints_base"

    sql """
        CREATE TABLE test_mtmv_refresh_hints_base (
            k1 INT,
            v1 INT
        )
        UNIQUE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true",
            "enable_unique_key_merge_on_write" = "true"
        )
    """

    sql """
        INSERT INTO test_mtmv_refresh_hints_base VALUES
            (1, 10), (2, 20), (3, 30), (4, 40)
    """

    // MV definition SQL carries SET_VAR(debug_skip_fold_constant=true), while MV property
    // refresh_hints sets debug_skip_fold_constant=false so (1 + 2) is folded during refresh.
    sql """
        CREATE MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete
        BUILD DEFERRED REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES (
            'replication_num' = '1',
            'refresh_hints' = 'SET_VAR(debug_skip_fold_constant=false, query_timeout=600)'
        )
        AS SELECT /*+ SET_VAR(debug_skip_fold_constant=true) */ k1, v1
           FROM test_mtmv_refresh_hints_base
           WHERE k1 <= 1 + 2
    """

    sql """
        CREATE MATERIALIZED VIEW test_mtmv_refresh_hints_mv_ivm
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES (
            'replication_num' = '1',
            'refresh_hints' = 'SET_VAR(debug_skip_fold_constant=false)'
        )
        AS SELECT /*+ SET_VAR(debug_skip_fold_constant=true) */ k1, SUM(v1) AS sum_v1
           FROM test_mtmv_refresh_hints_base
           WHERE k1 <= 1 + 2
           GROUP BY k1
    """

    // 1. SHOW CREATE MATERIALIZED VIEW displays refresh_hints.
    def showCreateComplete = sql("SHOW CREATE MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete")[0][1].toString()
    assertTrue(showCreateComplete.contains('"refresh_hints" = "SET_VAR(debug_skip_fold_constant=false, query_timeout=600)"'),
            "Expected SHOW CREATE to contain refresh_hints:\n${showCreateComplete}")

    // 2. EXPLAIN REFRESH COMPLETE: refresh_hints overrides MV SQL SET_VAR (folds 1 + 2 -> 3).
    def explainCompleteProp = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete COMPLETE
    """).collect { it.join(" ") }.join("\n")
    assertFalse(explainCompleteProp.contains("(1 + 2)"),
            "Expected MV refresh_hints to override MV SQL SET_VAR and fold (1 + 2), plan:\n${explainCompleteProp}")
    assertTrue(explainCompleteProp.contains("<= 3"),
            "Expected folded predicate (k1 <= 3), plan:\n${explainCompleteProp}")

    // 3. Manual REFRESH /*+ SET_VAR(...) */ overrides MV refresh_hints (keeps 1 + 2 unfolded).
    def explainCompleteManualOverride = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH /*+ SET_VAR(debug_skip_fold_constant=true) */
        MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete COMPLETE
    """).collect { it.join(" ") }.join("\n")
    assertTrue(explainCompleteManualOverride.contains("(1 + 2)"),
            "Expected manual REFRESH SET_VAR to override MV refresh_hints, plan:\n${explainCompleteManualOverride}")

    // 4. Refresh COMPLETE MV and verify rows.
    sql "REFRESH MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete COMPLETE"
    waitingMTMVTaskFinishedByMvName("test_mtmv_refresh_hints_mv_complete")
    order_qt_complete_initial "SELECT k1, v1 FROM test_mtmv_refresh_hints_mv_complete"

    // 5. ALTER refresh_hints does not trigger whole-MV rebuild and takes effect immediately.
    sql """
        ALTER MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete
        SET ('refresh_hints' = 'SET_VAR(query_timeout=500)')
    """
    def showCreateAltered = sql("SHOW CREATE MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete")[0][1].toString()
    assertTrue(showCreateAltered.contains('"refresh_hints" = "SET_VAR(query_timeout=500)"'),
            "Expected SHOW CREATE to reflect altered refresh_hints:\n${showCreateAltered}")

    def mvStatusAfterAlter = sql_return_maparray("""
        SELECT State FROM mv_infos('database'='${context.dbName}')
        WHERE Name = 'test_mtmv_refresh_hints_mv_complete'
    """)
    assertEquals("NORMAL", mvStatusAfterAlter[0].State)
    order_qt_complete_after_alter "SELECT k1, v1 FROM test_mtmv_refresh_hints_mv_complete"

    // Without debug_skip_fold_constant=false in refresh_hints, MV SQL SET_VAR keeps (1 + 2) unfolded.
    def explainCompleteAfterAlter = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete COMPLETE
    """).collect { it.join(" ") }.join("\n")
    assertTrue(explainCompleteAfterAlter.contains("(1 + 2)"),
            "Expected MV SQL SET_VAR to take effect again after altering refresh_hints, plan:\n${explainCompleteAfterAlter}")

    // 6. Clear refresh_hints via empty string without triggering rebuild.
    sql """
        ALTER MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete
        SET ('refresh_hints' = '')
    """
    def mvStatusAfterClear = sql_return_maparray("""
        SELECT State FROM mv_infos('database'='${context.dbName}')
        WHERE Name = 'test_mtmv_refresh_hints_mv_complete'
    """)
    assertEquals("NORMAL", mvStatusAfterClear[0].State)
    sql "REFRESH MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete COMPLETE"
    waitingMTMVTaskFinishedByMvName("test_mtmv_refresh_hints_mv_complete")
    order_qt_complete_after_clear "SELECT k1, v1 FROM test_mtmv_refresh_hints_mv_complete"

    // 7. INCREMENTAL MV: baseline + incremental delta with refresh_hints and manual override.
    sql "REFRESH MATERIALIZED VIEW test_mtmv_refresh_hints_mv_ivm COMPLETE"
    waitingMTMVTaskFinishedByMvName("test_mtmv_refresh_hints_mv_ivm")
    order_qt_ivm_baseline "SELECT k1, sum_v1 FROM test_mtmv_refresh_hints_mv_ivm"

    sql "INSERT INTO test_mtmv_refresh_hints_base VALUES (1, 15), (3, 35), (5, 50)"

    def explainIvmProp = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH MATERIALIZED VIEW test_mtmv_refresh_hints_mv_ivm INCREMENTAL
    """).collect { it.join(" ") }.join("\n")
    assertFalse(explainIvmProp.contains("(1 + 2)"),
            "Expected MV refresh_hints to fold (1 + 2) in incremental refresh, plan:\n${explainIvmProp}")

    def explainIvmManualOverride = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH /*+ SET_VAR(debug_skip_fold_constant=true) */
        MATERIALIZED VIEW test_mtmv_refresh_hints_mv_ivm INCREMENTAL
    """).collect { it.join(" ") }.join("\n")
    assertTrue(explainIvmManualOverride.contains("(1 + 2)"),
            "Expected manual REFRESH SET_VAR to override MV refresh_hints in incremental refresh, plan:\n${explainIvmManualOverride}")

    sql "REFRESH MATERIALIZED VIEW test_mtmv_refresh_hints_mv_ivm INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("test_mtmv_refresh_hints_mv_ivm")
    order_qt_ivm_after_incr "SELECT k1, sum_v1 FROM test_mtmv_refresh_hints_mv_ivm"

    // 8. Negative validation cases on CREATE and ALTER.
    test {
        sql """
            CREATE MATERIALIZED VIEW test_mtmv_refresh_hints_mv_bad
            BUILD DEFERRED REFRESH COMPLETE ON MANUAL
            DISTRIBUTED BY RANDOM BUCKETS 2
            PROPERTIES (
                'replication_num' = '1',
                'refresh_hints' = '/*+ SET_VAR(query_timeout=600) */'
            )
            AS SELECT k1, v1 FROM test_mtmv_refresh_hints_base
        """
        exception "Invalid hint syntax"
    }

    test {
        sql """
            ALTER MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete
            SET ('refresh_hints' = 'LEADING(t1 t2)')
        """
        exception "Only SET_VAR hint is supported"
    }

    test {
        sql """
            ALTER MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete
            SET ('refresh_hints' = 'SET_VAR(time_zone="UTC")')
        """
        exception "Result-affecting session variable"
    }

    test {
        sql """
            ALTER MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete
            SET ('refresh_hints' = 'SET_VAR(non_existent_var=1)')
        """
        exception "Can not set session variable"
    }

    test {
        sql """
            ALTER MATERIALIZED VIEW test_mtmv_refresh_hints_mv_complete
            SET ('refresh_hints' = '   ')
        """
        exception "Invalid hint syntax"
    }
}
