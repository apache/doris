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

suite("test_ivm_column_case_insensitive") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_case_up_on_lo"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_case_up_on_lo_fk"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_case_lo_on_up_auto"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_case_expr_lo_on_up"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_case_dup_mow"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_case_agg_gb_diff"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_ivm_case_agg_collist_fk"""
    sql """DROP TABLE IF EXISTS t_ivm_case_lower"""
    sql """DROP TABLE IF EXISTS t_ivm_case_upper"""
    sql """DROP TABLE IF EXISTS t_ivm_case_dup_upper"""

    def assertLatestTaskIncremental = { String mvName ->
        def tasks = sql_return_maparray """
            SELECT Status, IvmRefreshMethod, IvmFallbackReason, ErrorMsg
            FROM tasks('type'='mv')
            WHERE MvDatabaseName = '${context.dbName}'
              AND MvName = '${mvName}'
            ORDER BY CreateTime DESC
            LIMIT 1
        """
        assertEquals(1, tasks.size())
        assertEquals("SUCCESS", tasks[0].Status)
        assertEquals("INCREMENTAL", tasks[0].IvmRefreshMethod)
    }

    // 1. Lowercase MOW base table + uppercase/mixed-case SELECT (default & ivm_use_full_keys)
    sql """
        CREATE TABLE t_ivm_case_lower (
            id INT,
            grpkey INT,
            valamt INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """INSERT INTO t_ivm_case_lower VALUES (1, 10, 100), (2, 10, 200)"""

    sql """
        CREATE MATERIALIZED VIEW mv_ivm_case_up_on_lo
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT ID, GrpKey, ValAmt FROM t_ivm_case_lower
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_up_on_lo")

    sql """
        CREATE MATERIALIZED VIEW mv_ivm_case_up_on_lo_fk
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1", "ivm_use_full_keys" = "true")
        AS SELECT ID, GrpKey, ValAmt FROM t_ivm_case_lower
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_up_on_lo_fk")

    // Aggregate MV where SELECT and GROUP BY differ in case (with ivm_use_full_keys)
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_case_agg_gb_diff
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1", "ivm_use_full_keys" = "true")
        AS SELECT GrpKey, SUM(ValAmt) AS S FROM t_ivm_case_lower GROUP BY grpkey
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_agg_gb_diff")

    // Aggregate MV with ivm_use_full_keys and explicit lowercase column list vs mixed-case SELECT
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_case_agg_collist_fk (grpkey, s)
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1", "ivm_use_full_keys" = "true")
        AS SELECT GrpKey, SUM(ValAmt) AS S FROM t_ivm_case_lower GROUP BY GrpKey
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_agg_collist_fk")

    sql """INSERT INTO t_ivm_case_lower VALUES (3, 10, 300), (4, 20, 400)"""
    sql """UPDATE t_ivm_case_lower SET valamt = 250 WHERE id = 2"""
    sql """DELETE FROM t_ivm_case_lower WHERE id = 1"""

    // Verify apply-join keeps identity key conjunct (GrpKey <=> grpkey) for ivm_use_full_keys
    def explainLines = sql """EXPLAIN ANALYZED PLAN REFRESH MATERIALIZED VIEW mv_ivm_case_agg_gb_diff INCREMENTAL"""
    def explainText = explainLines.collect { it[0] }.join("\n")
    assertTrue((explainText =~ /GrpKey#\d+\s*<=>\s*grpkey#\d+/).find(),
            "Expected case-insensitive identity key join conjunct in explain:\n${explainText}")

    sql """REFRESH MATERIALIZED VIEW mv_ivm_case_up_on_lo INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_up_on_lo")
    assertLatestTaskIncremental("mv_ivm_case_up_on_lo")

    sql """REFRESH MATERIALIZED VIEW mv_ivm_case_up_on_lo_fk INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_up_on_lo_fk")
    assertLatestTaskIncremental("mv_ivm_case_up_on_lo_fk")

    sql """REFRESH MATERIALIZED VIEW mv_ivm_case_agg_gb_diff INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_agg_gb_diff")
    assertLatestTaskIncremental("mv_ivm_case_agg_gb_diff")

    sql """REFRESH MATERIALIZED VIEW mv_ivm_case_agg_collist_fk INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_agg_collist_fk")
    assertLatestTaskIncremental("mv_ivm_case_agg_collist_fk")

    order_qt_up_on_lo """SELECT ID, GrpKey, ValAmt FROM mv_ivm_case_up_on_lo"""
    order_qt_up_on_lo_fk """SELECT ID, GrpKey, ValAmt FROM mv_ivm_case_up_on_lo_fk"""
    order_qt_agg_gb_diff """SELECT GrpKey, S FROM mv_ivm_case_agg_gb_diff"""
    order_qt_agg_collist_fk """SELECT grpkey, s FROM mv_ivm_case_agg_collist_fk"""

    // 2. Uppercase MOW base table + lowercase SELECT (REFRESH AUTO & expression column)
    sql """
        CREATE TABLE t_ivm_case_upper (
            ID INT,
            GrpKey INT,
            ValAmt INT
        ) UNIQUE KEY(ID)
        DISTRIBUTED BY HASH(ID) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """INSERT INTO t_ivm_case_upper VALUES (1, 10, 100), (2, 10, 200)"""

    sql """
        CREATE MATERIALIZED VIEW mv_ivm_case_lo_on_up_auto
        BUILD IMMEDIATE REFRESH AUTO ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, grpkey, valamt FROM t_ivm_case_upper
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_lo_on_up_auto")

    sql """
        CREATE MATERIALIZED VIEW mv_ivm_case_expr_lo_on_up
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, grpkey, valamt + 1 AS valplus FROM t_ivm_case_upper
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_expr_lo_on_up")

    sql """INSERT INTO t_ivm_case_upper VALUES (3, 20, 300)"""
    sql """DELETE FROM t_ivm_case_upper WHERE ID = 1"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_case_lo_on_up_auto AUTO"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_lo_on_up_auto")
    assertLatestTaskIncremental("mv_ivm_case_lo_on_up_auto")

    sql """REFRESH MATERIALIZED VIEW mv_ivm_case_expr_lo_on_up INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_expr_lo_on_up")
    assertLatestTaskIncremental("mv_ivm_case_expr_lo_on_up")

    order_qt_lo_on_up_auto """SELECT id, grpkey, valamt FROM mv_ivm_case_lo_on_up_auto"""
    order_qt_expr_lo_on_up """SELECT id, grpkey, valplus FROM mv_ivm_case_expr_lo_on_up"""

    // 3. Uppercase DUP base table + ivm_force_mow='true' + lowercase SELECT
    sql """
        CREATE TABLE t_ivm_case_dup_upper (
            ID INT,
            ValAmt INT
        ) DUPLICATE KEY(ID)
        DISTRIBUTED BY HASH(ID) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true"
        )
    """
    sql """INSERT INTO t_ivm_case_dup_upper VALUES (1, 100), (2, 200)"""

    sql """
        CREATE MATERIALIZED VIEW mv_ivm_case_dup_mow
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1", "ivm_force_mow" = "true")
        AS SELECT id, valamt FROM t_ivm_case_dup_upper
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_dup_mow")

    sql """INSERT INTO t_ivm_case_dup_upper VALUES (3, 300)"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_case_dup_mow INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_case_dup_mow")
    assertLatestTaskIncremental("mv_ivm_case_dup_mow")

    order_qt_dup_mow """SELECT id, valamt FROM mv_ivm_case_dup_mow"""
}
