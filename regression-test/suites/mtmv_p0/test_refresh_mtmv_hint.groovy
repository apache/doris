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

suite("test_refresh_mtmv_hint") {
    sql "SET enable_materialized_view_rewrite = false"
    sql "SET enable_dml_materialized_view_rewrite = false"
    sql "DROP MATERIALIZED VIEW IF EXISTS test_refresh_mtmv_hint_mv_complete"
    sql "DROP MATERIALIZED VIEW IF EXISTS test_refresh_mtmv_hint_mv_ivm"
    sql "DROP MATERIALIZED VIEW IF EXISTS test_refresh_mtmv_hint_mv_tz"
    sql "DROP TABLE IF EXISTS test_refresh_mtmv_hint_base"
    sql "DROP TABLE IF EXISTS test_refresh_mtmv_hint_tz_base"

    sql """
        CREATE TABLE test_refresh_mtmv_hint_base (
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
        INSERT INTO test_refresh_mtmv_hint_base VALUES
            (1, 10), (2, 20), (3, 30), (4, 40)
    """

    // MV definition SQL carries SET_VAR(debug_skip_fold_constant=true), so by default `k1 <= 1 + 2` is NOT folded.
    sql """
        CREATE MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete
        BUILD DEFERRED REFRESH COMPLETE ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS SELECT /*+ SET_VAR(debug_skip_fold_constant=true) */ k1, v1
           FROM test_refresh_mtmv_hint_base
           WHERE k1 <= 1 + 2
    """

    sql """
        CREATE MATERIALIZED VIEW test_refresh_mtmv_hint_mv_ivm
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS SELECT /*+ SET_VAR(debug_skip_fold_constant=true) */ k1, SUM(v1) AS sum_v1
           FROM test_refresh_mtmv_hint_base
           WHERE k1 <= 1 + 2
           GROUP BY k1
    """

    // 1. EXPLAIN REFRESH COMPLETE: verify REFRESH hint overrides MV definition SQL SET_VAR.
    def explainCompleteDefault = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
    """).collect { it.join(" ") }.join("\n")
    assertTrue(explainCompleteDefault.contains("(1 + 2)"),
            "Expected MV SQL SET_VAR to keep (1 + 2) unfolded, plan:\n${explainCompleteDefault}")

    def explainCompleteWithHint = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH /*+ SET_VAR(debug_skip_fold_constant=false) */
        MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
    """).collect { it.join(" ") }.join("\n")
    assertFalse(explainCompleteWithHint.contains("(1 + 2)"),
            "Expected REFRESH SET_VAR hint to override MV SQL SET_VAR and fold (1 + 2), plan:\n${explainCompleteWithHint}")
    assertTrue(explainCompleteWithHint.contains("<= 3"),
            "Expected folded predicate (k1 <= 3), plan:\n${explainCompleteWithHint}")

    // 2. Manual REFRESH COMPLETE with SET_VAR hint: verify caller session isolation and TaskContext persistence.
    def origTimeoutRows = sql_return_maparray("SHOW VARIABLES LIKE 'query_timeout'")
    def origTimeout = origTimeoutRows[0].Value
    def hintTimeout = (origTimeout.toInteger() == 321) ? "322" : "321"

    sql """
        REFRESH /*+ SET_VAR(query_timeout=${hintTimeout}, parallel_pipeline_task_num=2, debug_skip_fold_constant=false) */
        MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
    """
    waitingMTMVTaskFinishedByMvName("test_refresh_mtmv_hint_mv_complete")

    def afterTimeoutRows = sql_return_maparray("SHOW VARIABLES LIKE 'query_timeout'")
    assertEquals(origTimeout, afterTimeoutRows[0].Value)

    def completeTasksWithHint = sql_return_maparray("""
        SELECT TaskContext, Status FROM tasks("type"="mv")
        WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'test_refresh_mtmv_hint_mv_complete'
        ORDER BY CreateTime DESC, CAST(TaskId AS BIGINT) DESC LIMIT 1
    """)
    assertEquals("SUCCESS", completeTasksWithHint[0].Status)
    assertTrue(completeTasksWithHint[0].TaskContext.contains("\"query_timeout\":\"${hintTimeout}\""),
            "Expected TaskContext to record SET_VAR hint: ${completeTasksWithHint[0].TaskContext}")

    order_qt_complete_after_hint_refresh "SELECT k1, v1 FROM test_refresh_mtmv_hint_mv_complete"

    // Plain REFRESH without hint must omit sv in TaskContext.
    sql "REFRESH MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE"
    waitingMTMVTaskFinishedByMvName("test_refresh_mtmv_hint_mv_complete")
    def completeTasksNoHint = sql_return_maparray("""
        SELECT TaskContext, Status FROM tasks("type"="mv")
        WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'test_refresh_mtmv_hint_mv_complete'
        ORDER BY CreateTime DESC, CAST(TaskId AS BIGINT) DESC LIMIT 1
    """)
    assertEquals("SUCCESS", completeTasksNoHint[0].Status)
    assertFalse(completeTasksNoHint[0].TaskContext.contains("\"sv\""),
            "Expected no sv field without hint: ${completeTasksNoHint[0].TaskContext}")

    // 3. IVM INCREMENTAL refresh, EXPLAIN REFRESH INCREMENTAL, and WITH DRY RUN with SET_VAR hint.
    sql """
        REFRESH /*+ SET_VAR(query_timeout=${hintTimeout}, debug_skip_fold_constant=false) */
        MATERIALIZED VIEW test_refresh_mtmv_hint_mv_ivm INCREMENTAL
    """
    waitingMTMVTaskFinishedByMvName("test_refresh_mtmv_hint_mv_ivm")
    order_qt_ivm_initial "SELECT k1, sum_v1 FROM test_refresh_mtmv_hint_mv_ivm"

    sql "INSERT INTO test_refresh_mtmv_hint_base VALUES (0, 5), (1, 15), (3, 35)"

    def explainIncrDefault = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH MATERIALIZED VIEW test_refresh_mtmv_hint_mv_ivm INCREMENTAL WITH ALL STREAMS
    """).collect { it.join(" ") }.join("\n")
    assertTrue(explainIncrDefault.contains("(1 + 2)"),
            "Expected MV SQL SET_VAR to keep (1 + 2) unfolded in incremental explain, plan:\n${explainIncrDefault}")

    def explainIncrWithHint = sql("""
        EXPLAIN REWRITTEN PLAN REFRESH /*+ SET_VAR(debug_skip_fold_constant=false) */
        MATERIALIZED VIEW test_refresh_mtmv_hint_mv_ivm INCREMENTAL WITH ALL STREAMS
    """).collect { it.join(" ") }.join("\n")
    assertFalse(explainIncrWithHint.contains("(1 + 2)"),
            "Expected REFRESH SET_VAR hint to override MV SQL SET_VAR in incremental explain, plan:\n${explainIncrWithHint}")
    assertTrue(explainIncrWithHint.contains("<= 3"),
            "Expected folded predicate (k1 <= 3) in incremental explain, plan:\n${explainIncrWithHint}")

    ivm_hidden_qt("order_ivm_dry_run_with_hint", """
        REFRESH /*+ SET_VAR(query_timeout=${hintTimeout}, debug_skip_fold_constant=false) */
        MATERIALIZED VIEW test_refresh_mtmv_hint_mv_ivm INCREMENTAL WITH DRY RUN
    """)

    sql """
        REFRESH /*+ SET_VAR(query_timeout=${hintTimeout}, parallel_pipeline_task_num=2) */
        MATERIALIZED VIEW test_refresh_mtmv_hint_mv_ivm INCREMENTAL
    """
    waitingMTMVTaskFinishedByMvName("test_refresh_mtmv_hint_mv_ivm")
    order_qt_ivm_after_incr "SELECT k1, sum_v1 FROM test_refresh_mtmv_hint_mv_ivm"

    // 4. Baseline semantic consistency: result-affecting overrides (e.g. time_zone) must be rejected
    // so incremental UPDATE/DELETE retractions always match the MV's stored baseline semantics.
    sql """
        CREATE TABLE test_refresh_mtmv_hint_tz_base (
            id INT,
            ts BIGINT
        )
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true",
            "enable_unique_key_merge_on_write" = "true"
        )
    """
    sql "INSERT INTO test_refresh_mtmv_hint_tz_base VALUES (1, 0), (2, 0)"
    sql """
        CREATE MATERIALIZED VIEW test_refresh_mtmv_hint_mv_tz
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS SELECT /*+ SET_VAR(time_zone='+00:00') */ id, ts
           FROM test_refresh_mtmv_hint_tz_base
           WHERE FROM_UNIXTIME(ts, '%H') = '00'
    """
    sql "REFRESH MATERIALIZED VIEW test_refresh_mtmv_hint_mv_tz INCREMENTAL"
    waitingMTMVTaskFinishedByMvName("test_refresh_mtmv_hint_mv_tz")
    order_qt_tz_baseline "SELECT id, ts FROM test_refresh_mtmv_hint_mv_tz"

    sql "UPDATE test_refresh_mtmv_hint_tz_base SET ts = 3600 WHERE id = 1"
    sql "DELETE FROM test_refresh_mtmv_hint_tz_base WHERE id = 2"

    test {
        sql """
            REFRESH /*+ SET_VAR(time_zone='+02:00') */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_tz INCREMENTAL
        """
        exception "Result-affecting session variable 'time_zone' is not supported in REFRESH MATERIALIZED VIEW"
    }
    test {
        sql """
            REFRESH /*+ SET_VAR(time_zone='+02:00') */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_tz INCREMENTAL WITH DRY RUN
        """
        exception "Result-affecting session variable 'time_zone' is not supported in REFRESH MATERIALIZED VIEW"
    }
    test {
        sql """
            EXPLAIN REFRESH /*+ SET_VAR(time_zone='+02:00') */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_tz INCREMENTAL
        """
        exception "Result-affecting session variable 'time_zone' is not supported in REFRESH MATERIALIZED VIEW"
    }
    test {
        sql """
            REFRESH /*+ SET_VAR(sql_mode='PIPES_AS_CONCAT') */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Result-affecting session variable 'sql_mode' is not supported in REFRESH MATERIALIZED VIEW"
    }
    test {
        sql """
            REFRESH /*+ SET_VAR(skip_delete_sign=true) */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Result-affecting session variable 'skip_delete_sign' is not supported in REFRESH MATERIALIZED VIEW"
    }

    // Valid non-result-affecting hint still preserves the MV's UTC baseline and retracts both rows cleanly.
    sql """
        REFRESH /*+ SET_VAR(query_timeout=${hintTimeout}) */
        MATERIALIZED VIEW test_refresh_mtmv_hint_mv_tz INCREMENTAL
    """
    waitingMTMVTaskFinishedByMvName("test_refresh_mtmv_hint_mv_tz")
    order_qt_tz_after_retraction "SELECT id, ts FROM test_refresh_mtmv_hint_mv_tz"

    // 5. Negative cases: misplaced hint, unsupported hint type, unknown var, invalid value across all 3 forms.
    test {
        sql """
            REFRESH MATERIALIZED VIEW /*+ SET_VAR(query_timeout=10) */
            test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Hint must be placed right after REFRESH"
    }
    test {
        sql """
            EXPLAIN /*+ SET_VAR(query_timeout=10) */
            REFRESH MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Hint must be placed right after REFRESH"
    }
    test {
        sql """
            REFRESH /*+ LEADING(test_refresh_mtmv_hint_base) */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Only SET_VAR hint is supported"
    }
    test {
        sql """
            REFRESH /*+ SET_VAR(non_existent_refresh_var_xyz=1) */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Can not set session variable 'non_existent_refresh_var_xyz'"
    }
    test {
        sql """
            EXPLAIN REFRESH /*+ SET_VAR(non_existent_refresh_var_xyz=1) */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Can not set session variable 'non_existent_refresh_var_xyz'"
    }
    test {
        sql """
            REFRESH /*+ SET_VAR(non_existent_refresh_var_xyz=1) */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_ivm INCREMENTAL WITH DRY RUN
        """
        exception "Can not set session variable 'non_existent_refresh_var_xyz'"
    }
    test {
        sql """
            REFRESH /*+ SET_VAR(query_timeout='not_a_number') */
            MATERIALIZED VIEW test_refresh_mtmv_hint_mv_complete COMPLETE
        """
        exception "Can not set session variable"
    }
}
