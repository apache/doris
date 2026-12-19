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

suite("test_ivm_legacy_datetime_types") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    def assertLastRefreshMethod = { String mvName, String expectedMethod ->
        def task = sql_return_maparray """
            SELECT IvmRefreshMethod FROM tasks('type'='mv')
            WHERE MvDatabaseName = '${context.dbName}' AND MvName = '${mvName}'
            ORDER BY CreateTime DESC LIMIT 1
        """
        assertEquals(expectedMethod, task[0].IvmRefreshMethod)
    }

    sql """drop materialized view if exists mv_ivm_legacy_det"""
    sql """drop materialized view if exists mv_ivm_legacy_grp"""
    sql """drop materialized view if exists mv_ivm_legacy_full_keys"""
    sql """drop materialized view if exists mv_ivm_legacy_agg_funcs"""
    sql """drop materialized view if exists mv_ivm_legacy_hidden_agg"""
    sql """drop table if exists t_ivm_legacy_dt"""

    sql """
        CREATE TABLE t_ivm_legacy_dt (
            id INT NOT NULL,
            grp INT,
            v INT,
            dtv1 DATETIMEV1
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """

    sql """
        INSERT INTO t_ivm_legacy_dt VALUES
            (1, 1, 10, '2026-01-01 10:00:00'),
            (2, 1, 20, '2026-01-01 10:00:00'),
            (3, 2, 30, '2026-01-02 10:00:00')
    """

    // 1. Detail MV with DATETIMEV1 column
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_det
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT id, dtv1 FROM t_ivm_legacy_dt
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_det")
    order_qt_det_complete """SELECT id, dtv1 FROM mv_ivm_legacy_det"""

    // 2. Single-key GROUP BY DATETIMEV1 MV (row_id reuses dtv1 directly)
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_grp
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(dtv1) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT dtv1, SUM(v) AS s FROM t_ivm_legacy_dt GROUP BY dtv1
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_grp")
    order_qt_grp_complete """SELECT dtv1, s FROM mv_ivm_legacy_grp"""

    // 3. Multi-key GROUP BY DATETIMEV1, grp with ivm_use_full_keys
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_full_keys
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(dtv1) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'ivm_use_full_keys' = 'true'
        )
        AS SELECT dtv1, grp, SUM(v) AS s FROM t_ivm_legacy_dt GROUP BY dtv1, grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_full_keys")
    order_qt_full_keys_complete """SELECT dtv1, grp, s FROM mv_ivm_legacy_full_keys"""

    // 4. Aggregate functions over DATETIMEV1 (MIN, MAX, COLLECT_LIST)
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_agg_funcs
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT grp, MIN(dtv1) AS min_dt, MAX(dtv1) AS max_dt, COLLECT_LIST(dtv1) AS dt_list
        FROM t_ivm_legacy_dt GROUP BY grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_agg_funcs")
    order_qt_agg_funcs_complete """SELECT grp, min_dt, max_dt, array_sort(dt_list) FROM mv_ivm_legacy_agg_funcs"""

    // 5. Hidden aggregate state carrier over DATETIMEV1 (COLLECT_LIST consumed by cardinality)
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_hidden_agg
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT grp, cardinality(COLLECT_LIST(dtv1)) AS dt_cnt
        FROM t_ivm_legacy_dt GROUP BY grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_hidden_agg")
    order_qt_hidden_agg_complete """SELECT grp, dt_cnt FROM mv_ivm_legacy_hidden_agg"""

    // Apply DML (UPDATE + INSERT + DELETE) and run INCREMENTAL refresh on all five MVs
    sql """UPDATE t_ivm_legacy_dt SET dtv1 = '2026-01-03 10:00:00', v = 15 WHERE id = 1"""
    sql """INSERT INTO t_ivm_legacy_dt VALUES (4, 1, 40, '2026-01-04 10:00:00')"""
    sql """DELETE FROM t_ivm_legacy_dt WHERE id = 3"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_det INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_det")
    assertLastRefreshMethod("mv_ivm_legacy_det", "INCREMENTAL")
    order_qt_det_incr """SELECT id, dtv1 FROM mv_ivm_legacy_det"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_grp INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_grp")
    assertLastRefreshMethod("mv_ivm_legacy_grp", "INCREMENTAL")
    order_qt_grp_incr """SELECT dtv1, s FROM mv_ivm_legacy_grp"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_full_keys INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_full_keys")
    assertLastRefreshMethod("mv_ivm_legacy_full_keys", "INCREMENTAL")
    order_qt_full_keys_incr """SELECT dtv1, grp, s FROM mv_ivm_legacy_full_keys"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_agg_funcs INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_agg_funcs")
    assertLastRefreshMethod("mv_ivm_legacy_agg_funcs", "INCREMENTAL")
    order_qt_agg_funcs_incr """SELECT grp, min_dt, max_dt, array_sort(dt_list) FROM mv_ivm_legacy_agg_funcs"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_hidden_agg INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_hidden_agg")
    assertLastRefreshMethod("mv_ivm_legacy_hidden_agg", "INCREMENTAL")
    order_qt_hidden_agg_incr """SELECT grp, dt_cnt FROM mv_ivm_legacy_hidden_agg"""
}
