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

suite("test_ivm_agg_array_not_null") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_arr_nn_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_arr_key_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_arr_expr_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_arr_nu_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_arr_loj_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_arr_union_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_arr_gs_mv"""
    sql """DROP TABLE IF EXISTS ivm_arr_nn_src"""
    sql """DROP TABLE IF EXISTS ivm_arr_nn_src2"""

    sql """
        CREATE TABLE ivm_arr_nn_src (
            id INT NOT NULL,
            k INT NOT NULL,
            nn INT NOT NULL,
            nu INT NULL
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
        CREATE TABLE ivm_arr_nn_src2 (
            id INT NOT NULL,
            k INT NOT NULL,
            nn INT NOT NULL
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
        INSERT INTO ivm_arr_nn_src VALUES
            (1, 1, 10, 10),
            (2, 1, 20, NULL),
            (3, 2, 30, 30)
    """
    sql """INSERT INTO ivm_arr_nn_src2 VALUES (11, 1, 110), (12, 3, 130)"""

    sql """
        CREATE MATERIALIZED VIEW ivm_arr_nn_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY_AGG(nn) AS a FROM ivm_arr_nn_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_arr_key_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY_AGG(id) AS a FROM ivm_arr_nn_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_arr_expr_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY_AGG(nn + 1) AS a FROM ivm_arr_nn_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_arr_nu_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY_AGG(nu) AS a FROM ivm_arr_nn_src GROUP BY k
    """
    // The NOT NULL key column of the null-supplying side is widened by the outer join.
    sql """
        CREATE MATERIALIZED VIEW ivm_arr_loj_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT l.k, ARRAY_AGG(r.id) AS a
        FROM ivm_arr_nn_src l LEFT OUTER JOIN ivm_arr_nn_src2 r ON l.k = r.k
        GROUP BY l.k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_arr_union_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY_AGG(nn) AS a
        FROM (SELECT k, nn FROM ivm_arr_nn_src UNION ALL SELECT k, nn FROM ivm_arr_nn_src2) u
        GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_arr_gs_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, id, GROUPING_ID(k, id) AS gid, ARRAY_AGG(nn) AS a
        FROM ivm_arr_nn_src
        GROUP BY GROUPING SETS ((k, id), (k), ())
    """

    def allMvs = ["ivm_arr_nn_mv", "ivm_arr_key_mv", "ivm_arr_expr_mv", "ivm_arr_nu_mv",
                  "ivm_arr_loj_mv", "ivm_arr_union_mv", "ivm_arr_gs_mv"]
    def refreshAll = { mode ->
        for (String mv : allMvs) {
            sql """REFRESH MATERIALIZED VIEW ${mv} ${mode}"""
            waitingMTMVTaskFinishedByMvName(mv)
        }
    }

    refreshAll("COMPLETE")

    // Pure INSERT: previously failed 100% on BE array_filter return type mismatch for NOT NULL non-key columns.
    sql """INSERT INTO ivm_arr_nn_src VALUES (4, 1, 40, 40)"""
    sql """INSERT INTO ivm_arr_nn_src2 VALUES (13, 1, 140)"""
    refreshAll("INCREMENTAL")

    order_qt_after_insert_nn """SELECT k, ARRAY_SORT(a) FROM ivm_arr_nn_mv"""
    order_qt_after_insert_key """SELECT k, ARRAY_SORT(a) FROM ivm_arr_key_mv"""
    order_qt_after_insert_expr """SELECT k, ARRAY_SORT(a) FROM ivm_arr_expr_mv"""
    order_qt_after_insert_nu """SELECT k, ARRAY_SORT(a) FROM ivm_arr_nu_mv"""
    order_qt_after_insert_loj """SELECT k, ARRAY_SORT(a) FROM ivm_arr_loj_mv"""
    order_qt_after_insert_union """SELECT k, ARRAY_SORT(a) FROM ivm_arr_union_mv"""
    order_qt_after_insert_gs """SELECT k, id, gid, ARRAY_SORT(a) FROM ivm_arr_gs_mv"""

    // UPDATE existing row and DELETE last row of group k=2.
    sql """UPDATE ivm_arr_nn_src SET nn = 25, nu = 25 WHERE id = 2"""
    sql """DELETE FROM ivm_arr_nn_src WHERE id = 3"""
    sql """DELETE FROM ivm_arr_nn_src2 WHERE id = 11"""
    refreshAll("INCREMENTAL")

    order_qt_after_dml_nn """SELECT k, ARRAY_SORT(a) FROM ivm_arr_nn_mv"""
    order_qt_after_dml_key """SELECT k, ARRAY_SORT(a) FROM ivm_arr_key_mv"""
    order_qt_after_dml_expr """SELECT k, ARRAY_SORT(a) FROM ivm_arr_expr_mv"""
    order_qt_after_dml_nu """SELECT k, ARRAY_SORT(a) FROM ivm_arr_nu_mv"""
    order_qt_after_dml_loj """SELECT k, ARRAY_SORT(a) FROM ivm_arr_loj_mv"""
    order_qt_after_dml_union """SELECT k, ARRAY_SORT(a) FROM ivm_arr_union_mv"""
    order_qt_after_dml_gs """SELECT k, id, gid, ARRAY_SORT(a) FROM ivm_arr_gs_mv"""

    // Delete the last remaining right-side match for k=1 to exercise the outer-join NULL repair
    // event through the nullable-packed ARRAY_AGG delta path.
    sql """DELETE FROM ivm_arr_nn_src2 WHERE id = 13"""
    sql """REFRESH MATERIALIZED VIEW ivm_arr_loj_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("ivm_arr_loj_mv")
    order_qt_after_loj_null_repair """SELECT k, ARRAY_SORT(a) FROM ivm_arr_loj_mv"""
}
