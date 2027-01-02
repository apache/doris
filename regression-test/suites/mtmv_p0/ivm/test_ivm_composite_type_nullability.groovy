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

suite("test_ivm_composite_type_nullability") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_ct_if_struct"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_ct_array_struct_cast"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_ct_array_map_struct"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_ct_case_map_concat"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_ct_dup_composite"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_ct_dup_union_struct"""
    sql """DROP TABLE IF EXISTS ivm_ct_agg_src"""
    sql """DROP TABLE IF EXISTS ivm_ct_dup_src1"""
    sql """DROP TABLE IF EXISTS ivm_ct_dup_src2"""

    sql """
        CREATE TABLE ivm_ct_agg_src (
            id INT NOT NULL,
            k INT NOT NULL,
            n INT NOT NULL,
            s VARCHAR(32) NOT NULL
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
        CREATE TABLE ivm_ct_dup_src1 (
            id INT NOT NULL,
            k INT NOT NULL,
            b BOOLEAN NOT NULL,
            s VARCHAR(32) NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'changelog.enable' = 'true'
        )
    """

    sql """
        CREATE TABLE ivm_ct_dup_src2 (
            id INT NOT NULL,
            k INT NOT NULL,
            s VARCHAR(32) NOT NULL
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            'replication_num' = '1',
            'changelog.enable' = 'true'
        )
    """

    sql """
        INSERT INTO ivm_ct_agg_src (id, k, n, s) VALUES
            (1, 1, 10, 'aa'),
            (2, 1, 20, 'zz'),
            (3, 2, 30, 'mm')
    """
    sql """
        INSERT INTO ivm_ct_dup_src1 (id, k, b, s) VALUES
            (1, 10, true, 'x'),
            (2, 20, false, 'y')
    """
    sql """
        INSERT INTO ivm_ct_dup_src2 (id, k, s) VALUES
            (10, 100, 'u')
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_ct_if_struct
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k,
                  IF(COUNT(*) > 1, named_struct('lo', MIN(n)), named_struct('lo', CAST(0 AS INT))) AS st
           FROM ivm_ct_agg_src GROUP BY k
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_ct_array_struct_cast
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k,
                  ARRAY(named_struct('k', k), named_struct('k', CAST(0 AS BIGINT))) AS arr_st
           FROM ivm_ct_agg_src GROUP BY k
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_ct_array_map_struct
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k,
                  ARRAY_MAP(x -> x, ARRAY(named_struct('k', k))) AS arr_st
           FROM ivm_ct_agg_src GROUP BY k
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_ct_case_map_concat
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k,
                  CASE WHEN COUNT(*) > 1 THEN named_struct('k', k) ELSE named_struct('k', 0) END AS case_st,
                  COALESCE(named_struct('lo', MIN(n)), named_struct('lo', 0)) AS coal_st,
                  MAP('a', named_struct('k', k), 'b', named_struct('k', 0)) AS map_st,
                  ARRAY_CONCAT(ARRAY(named_struct('k', k)), ARRAY(named_struct('k', 0))) AS concat_st
           FROM ivm_ct_agg_src GROUP BY k
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_ct_dup_composite
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT id,
                  named_struct('k', k, 's', s) AS st,
                  IF(id > 0, named_struct('k', k), named_struct('k', 0)) AS if_st,
                  ARRAY(named_struct('k', k), named_struct('k', CAST(0 AS BIGINT))) AS arr_st,
                  ARRAY_MAP(x -> x, ARRAY(named_struct('k', k))) AS map_st,
                  ARRAY_PUSHBACK(ARRAY(named_struct('b', b)), named_struct('b', TRUE)) AS push_st
           FROM ivm_ct_dup_src1
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_ct_dup_union_struct
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT id, named_struct('k', k) AS st FROM ivm_ct_dup_src1
           UNION ALL
           SELECT id, named_struct('k', k) AS st FROM ivm_ct_dup_src2
    """

    def allMvs = [
        "ivm_ct_if_struct",
        "ivm_ct_array_struct_cast",
        "ivm_ct_array_map_struct",
        "ivm_ct_case_map_concat",
        "ivm_ct_dup_composite",
        "ivm_ct_dup_union_struct"
    ]

    def refreshAll = { mode ->
        for (String mv : allMvs) {
            sql """REFRESH MATERIALIZED VIEW ${mv} ${mode}"""
            waitingMTMVTaskFinishedByMvName(mv)
        }
    }

    refreshAll("COMPLETE")

    // Incremental DML across agg IVM (delete non-last row, update, insert new group) and append-only detail IVM.
    sql """DELETE FROM ivm_ct_agg_src WHERE id = 2"""
    sql """INSERT INTO ivm_ct_agg_src (id, k, n, s) VALUES (4, 2, 15, 'bb'), (5, 3, 50, 'cc')"""
    sql """INSERT INTO ivm_ct_dup_src1 (id, k, b, s) VALUES (3, 30, true, 'z')"""
    sql """INSERT INTO ivm_ct_dup_src2 (id, k, s) VALUES (11, 200, 'v')"""

    order_qt_dry_run_dup_composite """
        REFRESH MATERIALIZED VIEW ivm_ct_dup_composite INCREMENTAL WITH DRY RUN
    """

    refreshAll("INCREMENTAL")

    order_qt_after_incr_if_struct """SELECT k, st FROM ivm_ct_if_struct"""
    order_qt_after_incr_array_struct_cast """SELECT k, arr_st FROM ivm_ct_array_struct_cast"""
    order_qt_after_incr_array_map_struct """SELECT k, arr_st FROM ivm_ct_array_map_struct"""
    order_qt_after_incr_case_map_concat """SELECT k, case_st, coal_st, map_st, concat_st FROM ivm_ct_case_map_concat"""
    order_qt_after_incr_dup_composite """SELECT id, st, if_st, arr_st, map_st, push_st FROM ivm_ct_dup_composite"""
    order_qt_after_incr_dup_union_struct """SELECT id, st FROM ivm_ct_dup_union_struct"""

    // Second incremental round: update existing group to verify incremental updates stay consistent.
    sql """UPDATE ivm_ct_agg_src SET n = 5 WHERE id = 1"""
    sql """INSERT INTO ivm_ct_agg_src (id, k, n, s) VALUES (6, 1, 25, 'dd')"""
    sql """INSERT INTO ivm_ct_dup_src1 (id, k, b, s) VALUES (4, 40, false, 'w')"""
    refreshAll("INCREMENTAL")

    order_qt_after_update_if_struct """SELECT k, st FROM ivm_ct_if_struct"""
    order_qt_after_update_array_struct_cast """SELECT k, arr_st FROM ivm_ct_array_struct_cast"""
    order_qt_after_update_array_map_struct """SELECT k, arr_st FROM ivm_ct_array_map_struct"""
    order_qt_after_update_case_map_concat """SELECT k, case_st, coal_st, map_st, concat_st FROM ivm_ct_case_map_concat"""
    order_qt_after_update_dup_composite """SELECT id, st, if_st, arr_st, map_st, push_st FROM ivm_ct_dup_composite"""
    order_qt_after_update_dup_union_struct """SELECT id, st FROM ivm_ct_dup_union_struct"""
}
