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
    sql """drop materialized view if exists mv_ivm_legacy_collect_null"""
    sql """drop materialized view if exists mv_ivm_legacy_array_agg_null"""
    sql """drop materialized view if exists mv_ivm_legacy_lambda_agg"""
    sql """drop materialized view if exists mv_ivm_legacy_swapped_keys"""
    sql """drop materialized view if exists mv_ivm_legacy_nested_rowid_alias"""
    sql """drop materialized view if exists mv_ivm_legacy_full_keys_char_alias"""
    sql """drop table if exists t_ivm_legacy_dt"""
    sql """drop table if exists t_ivm_legacy_swapped_keys"""
    sql """drop table if exists t_ivm_legacy_nested_rowid"""
    sql """drop table if exists t_ivm_legacy_char_keys"""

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
            (2, 1, 20, '2026-01-02 10:00:00'),
            (3, 1, 25, '2026-01-03 10:00:00'),
            (4, 1, 28, '2026-01-05 10:00:00'),
            (5, 2, 30, '2026-01-02 10:00:00')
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

    // 4. Aggregate functions over DATETIMEV1 (MIN, MAX with non-NULL top-K bound, COLLECT_LIST)
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_agg_funcs
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'ivm_minmax_top_k' = '2'
        )
        AS SELECT grp, MIN(dtv1) AS min_dt, MAX(dtv1) AS max_dt, COLLECT_LIST(dtv1) AS dt_list
        FROM t_ivm_legacy_dt GROUP BY grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_agg_funcs")
    order_qt_agg_funcs_complete """SELECT grp, min_dt, max_dt, array_sort(dt_list) FROM mv_ivm_legacy_agg_funcs"""
    // Verify storage conversion is active: base table stores DATETIMEV1 while MV visible & hidden state columns store DATETIMEV2(0)
    def baseExplain = sql("""EXPLAIN VERBOSE SELECT dtv1 FROM t_ivm_legacy_dt""").collect { it[0].toString() }.join("\n")
    assertTrue(baseExplain.contains("col=dtv1") && baseExplain.contains("type=datetime,"),
            "Expected base table dtv1 to be legacy DATETIMEV1, got:\n${baseExplain}")
    def mvDetExplain = sql("""EXPLAIN VERBOSE SELECT dtv1 FROM mv_ivm_legacy_det""").collect { it[0].toString() }.join("\n")
    assertTrue(mvDetExplain.contains("col=dtv1") && mvDetExplain.contains("type=datetimev2(0),"),
            "Expected MV visible dtv1 to be converted to DATETIMEV2(0), got:\n${mvDetExplain}")
    sql """SET show_hidden_columns = true"""
    try {
        def mvAggExplain = sql("""
            EXPLAIN VERBOSE SELECT min_dt, __DORIS_IVM_AGG_0_MIN_TOPK_COL__, __DORIS_IVM_AGG_0_MIN_TOPK_BOUND_COL__
            FROM mv_ivm_legacy_agg_funcs
        """).collect { it[0].toString() }.join("\n")
        assertTrue(mvAggExplain.contains("col=min_dt") && mvAggExplain.contains("type=datetimev2(0),"),
                "Expected MV visible min_dt to be DATETIMEV2(0), got:\n${mvAggExplain}")
        assertTrue(mvAggExplain.contains("col=__DORIS_IVM_AGG_0_MIN_TOPK_COL__")
                && mvAggExplain.contains("type=array<struct<value:datetimev2(0),count:bigint>>,"),
                "Expected MV hidden top-K state to be array<struct<value:datetimev2(0),count:bigint>>, got:\n${mvAggExplain}")
        assertTrue(mvAggExplain.contains("col=__DORIS_IVM_AGG_0_MIN_TOPK_BOUND_COL__")
                && mvAggExplain.contains("type=datetimev2(0),"),
                "Expected MV hidden bound state to be DATETIMEV2(0), got:\n${mvAggExplain}")
    } finally {
        sql """SET show_hidden_columns = false"""
    }
    ivm_hidden_qt("order_agg_funcs_bound_complete", """
        SELECT grp, min_dt, max_dt,
               __DORIS_IVM_AGG_0_MIN_TOPK_COL__, __DORIS_IVM_AGG_0_MIN_TOPK_BOUND_COL__,
               __DORIS_IVM_AGG_1_MAX_TOPK_COL__, __DORIS_IVM_AGG_1_MAX_TOPK_BOUND_COL__
        FROM mv_ivm_legacy_agg_funcs
        WHERE __DORIS_DELETE_SIGN__ = 0
    """)

    // 5. Hidden aggregate state carrier over DATETIMEV1 (COLLECT_LIST behind array_sort)
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_hidden_agg
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT grp, array_sort(COLLECT_LIST(dtv1)) AS sorted_dt_list
        FROM t_ivm_legacy_dt GROUP BY grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_hidden_agg")
    order_qt_hidden_agg_complete """SELECT grp, sorted_dt_list FROM mv_ivm_legacy_hidden_agg"""

    // 6. COLLECT_LIST(NULL) whose MV storage type is ARRAY<TINYINT> (must not cast TINYINT -> NULL)
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_collect_null
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT grp, COLLECT_LIST(NULL) AS xs
        FROM t_ivm_legacy_dt GROUP BY grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_collect_null")
    order_qt_collect_null_complete """SELECT grp, xs FROM mv_ivm_legacy_collect_null"""

    // 7. ARRAY_AGG over nullable DATETIMEV1 (retains NULL elements through incremental apply)
    sql """INSERT INTO t_ivm_legacy_dt VALUES (7, 1, 5, NULL), (8, 1, 6, NULL)"""
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_array_agg_null
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT grp, ARRAY_AGG(dtv1) AS dt_arr
        FROM t_ivm_legacy_dt GROUP BY grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_array_agg_null")
    order_qt_array_agg_null_complete """SELECT grp, array_sort(dt_arr) FROM mv_ivm_legacy_array_agg_null"""

    // 7b. Bound lambda consuming converted COLLECT_LIST(dtv1) with nested-column pruning disabled
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_lambda_agg
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT grp, array_sort(ARRAY_MAP(x -> x, COLLECT_LIST(dtv1))) AS mapped_dts
        FROM t_ivm_legacy_dt GROUP BY grp
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_lambda_agg")
    order_qt_lambda_agg_complete """SELECT grp, mapped_dts FROM mv_ivm_legacy_lambda_agg"""

    // Apply DML (UPDATE + INSERT + DELETE, retracting both min and max extremes and one NULL in grp=1)
    // and run INCREMENTAL refresh on all MVs
    sql """UPDATE t_ivm_legacy_dt SET dtv1 = '2026-01-04 10:00:00', v = 15 WHERE id = 1"""
    sql """DELETE FROM t_ivm_legacy_dt WHERE id IN (4, 5, 7)"""
    sql """INSERT INTO t_ivm_legacy_dt VALUES (6, 1, 40, '2026-01-06 10:00:00')"""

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
    ivm_hidden_qt("order_agg_funcs_bound_incr", """
        SELECT grp, min_dt, max_dt,
               __DORIS_IVM_AGG_0_MIN_TOPK_COL__, __DORIS_IVM_AGG_0_MIN_TOPK_BOUND_COL__,
               __DORIS_IVM_AGG_1_MAX_TOPK_COL__, __DORIS_IVM_AGG_1_MAX_TOPK_BOUND_COL__
        FROM mv_ivm_legacy_agg_funcs
        WHERE __DORIS_DELETE_SIGN__ = 0
    """)

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_hidden_agg INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_hidden_agg")
    assertLastRefreshMethod("mv_ivm_legacy_hidden_agg", "INCREMENTAL")
    order_qt_hidden_agg_incr """SELECT grp, sorted_dt_list FROM mv_ivm_legacy_hidden_agg"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_collect_null INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_collect_null")
    assertLastRefreshMethod("mv_ivm_legacy_collect_null", "INCREMENTAL")
    order_qt_collect_null_incr """SELECT grp, xs FROM mv_ivm_legacy_collect_null"""

    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_array_agg_null INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_array_agg_null")
    assertLastRefreshMethod("mv_ivm_legacy_array_agg_null", "INCREMENTAL")
    order_qt_array_agg_null_incr """SELECT grp, array_sort(dt_arr) FROM mv_ivm_legacy_array_agg_null"""

    sql """REFRESH /*+ SET_VAR(enable_prune_nested_column=false) */ MATERIALIZED VIEW mv_ivm_legacy_lambda_agg INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_lambda_agg")
    assertLastRefreshMethod("mv_ivm_legacy_lambda_agg", "INCREMENTAL")
    order_qt_lambda_agg_incr """SELECT grp, mapped_dts FROM mv_ivm_legacy_lambda_agg"""

    // 6. Swapped legacy DATETIMEV1 group key aliases with ivm_use_full_keys
    sql """
        CREATE TABLE t_ivm_legacy_swapped_keys (
            id INT NOT NULL,
            a DATETIMEV1,
            b DATETIMEV1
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
        INSERT INTO t_ivm_legacy_swapped_keys VALUES
            (1, '2026-01-01 10:00:00', '2026-02-02 10:00:00')
    """
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_swapped_keys
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(b) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'ivm_use_full_keys' = 'true'
        )
        AS SELECT a AS b, b AS a, COUNT(*) AS n
        FROM t_ivm_legacy_swapped_keys GROUP BY a, b
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_swapped_keys")
    order_qt_swapped_keys_complete """SELECT b, a, n FROM mv_ivm_legacy_swapped_keys"""

    sql """
        INSERT INTO t_ivm_legacy_swapped_keys VALUES
            (2, '2026-01-01 10:00:00', '2026-02-02 10:00:00')
    """
    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_swapped_keys INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_swapped_keys")
    assertLastRefreshMethod("mv_ivm_legacy_swapped_keys", "INCREMENTAL")
    order_qt_swapped_keys_incr """SELECT b, a, n FROM mv_ivm_legacy_swapped_keys"""

    // 8. Nested user alias with __DORIS_IVM_ROW_ID_COL__ name must not narrow DATETIMEV2 row_id to DATEV2
    sql """
        CREATE TABLE t_ivm_legacy_nested_rowid (
            ts DATETIMEV2(0) NOT NULL,
            v INT
        ) UNIQUE KEY(ts)
        DISTRIBUTED BY HASH(ts) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """
    sql """
        INSERT INTO t_ivm_legacy_nested_rowid VALUES
            ('2026-01-01 10:00:00', 100),
            ('2026-01-01 11:00:00', 200)
    """
    sql """
        CREATE MATERIALIZED VIEW mv_ivm_legacy_nested_rowid_alias
        BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT s.v
        FROM (SELECT v, CAST(NULL AS DATEV2) AS __DORIS_IVM_ROW_ID_COL__ FROM t_ivm_legacy_nested_rowid) s
    """
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_nested_rowid_alias")
    order_qt_nested_rowid_complete """SELECT v FROM mv_ivm_legacy_nested_rowid_alias"""

    sql """
        INSERT INTO t_ivm_legacy_nested_rowid VALUES
            ('2026-01-01 12:00:00', 300)
    """
    sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_nested_rowid_alias INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_nested_rowid_alias")
    assertLastRefreshMethod("mv_ivm_legacy_nested_rowid_alias", "INCREMENTAL")
    order_qt_nested_rowid_incr """SELECT v FROM mv_ivm_legacy_nested_rowid_alias"""

    // 9. Aliased computed CHAR(3) key with embedded NUL under ivm_use_full_keys=true
    sql """SET use_max_length_of_varchar_in_ctas = false"""
    try {
        sql """
            CREATE TABLE t_ivm_legacy_char_keys (
                id INT NOT NULL,
                grp INT,
                v VARCHAR(10)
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
            INSERT INTO t_ivm_legacy_char_keys
            SELECT 1, 1, CONCAT('a', CHAR(0), 'b')
        """
        sql """
            CREATE MATERIALIZED VIEW mv_ivm_legacy_full_keys_char_alias
            BUILD IMMEDIATE REFRESH INCREMENTAL ON MANUAL
            DISTRIBUTED BY HASH(grp) BUCKETS 1
            PROPERTIES (
                'replication_num' = '1',
                'ivm_use_full_keys' = 'true'
            )
            AS SELECT grp, raw_key AS grp_key, COUNT(*) AS n
            FROM (
                SELECT grp, element_at(CAST(ARRAY(v) AS ARRAY<CHAR(3)>), 1) AS raw_key
                FROM t_ivm_legacy_char_keys
            ) s
            GROUP BY grp, raw_key
        """
        waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_full_keys_char_alias")
        order_qt_char_alias_complete """SELECT grp, grp_key, n FROM mv_ivm_legacy_full_keys_char_alias"""

        sql """
            INSERT INTO t_ivm_legacy_char_keys
            SELECT 2, 1, CONCAT('a', CHAR(0), 'b')
        """
        sql """REFRESH MATERIALIZED VIEW mv_ivm_legacy_full_keys_char_alias INCREMENTAL"""
        waitingMTMVTaskFinishedByMvName("mv_ivm_legacy_full_keys_char_alias")
        assertLastRefreshMethod("mv_ivm_legacy_full_keys_char_alias", "INCREMENTAL")
        order_qt_char_alias_incr """SELECT grp, grp_key, n FROM mv_ivm_legacy_full_keys_char_alias"""
    } finally {
        sql """SET use_max_length_of_varchar_in_ctas = true"""
    }
}
