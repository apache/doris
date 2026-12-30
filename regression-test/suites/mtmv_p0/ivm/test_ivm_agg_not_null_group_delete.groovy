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

suite("test_ivm_agg_not_null_group_delete") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_max_int"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_min_str"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_max_dt"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_avg"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_expr_over_agg"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_variant_agg"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_struct_agg"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_group_key_struct"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_struct_varchar"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_if_struct"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_array_struct_cast"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_array_map_struct"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_domain_expr"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_nn_scalar_max"""
    sql """DROP TABLE IF EXISTS ivm_nn_agg_src"""

    sql """
        CREATE TABLE ivm_nn_agg_src (
            id INT NOT NULL,
            k INT NOT NULL,
            n INT NOT NULL,
            d DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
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
        INSERT INTO ivm_nn_agg_src (id, k, n, d, s) VALUES
            (1, 1, 10, '2026-01-01 00:00:00.000', 'aa'),
            (2, 1, 20, '2026-01-02 00:00:00.000', 'zz'),
            (3, 2, 30, '2026-01-03 00:00:00.000', 'mm')
    """

    sql """
        CREATE MATERIALIZED VIEW ivm_nn_max_int
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, MAX(n) AS mx FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_min_str
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, MIN(s) AS mn FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_max_dt
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, MAX(d) AS md FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_avg
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, AVG(n) AS av FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_expr_over_agg
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, MAX(n) + 1 AS mx_plus, CONCAT(MIN(s), '_x') AS mn_str, ROUND(AVG(n), 2) AS av_r
           FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_variant_agg
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, CAST(MIN(n) AS VARIANT) AS r FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_struct_agg
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, named_struct('lo', MIN(n), 'av', AVG(n)) AS s FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_group_key_struct
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, named_struct('k', k) AS st FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_struct_varchar
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, named_struct('mn', MIN(s)) AS st FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_if_struct
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, IF(COUNT(*) > 1, named_struct('lo', MIN(n)), named_struct('lo', CAST(0 AS INT))) AS st
           FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_array_struct_cast
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY(named_struct('k', k), named_struct('k', CAST(0 AS BIGINT))) AS arr
           FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_array_map_struct
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY_MAP(x -> x, ARRAY(named_struct('k', k))) AS arr
           FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_domain_expr
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, DATE_SUB(MAX(d), INTERVAL 1 DAY) AS prev_d,
                  IF(k > 0, from_days(MIN(n)), NULL) AS fd
           FROM ivm_nn_agg_src GROUP BY k
    """
    sql """
        CREATE MATERIALIZED VIEW ivm_nn_scalar_max
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ('replication_num' = '1')
        AS SELECT MAX(n) AS mx FROM ivm_nn_agg_src
    """

    def allMvs = [
        "ivm_nn_max_int",
        "ivm_nn_min_str",
        "ivm_nn_max_dt",
        "ivm_nn_avg",
        "ivm_nn_expr_over_agg",
        "ivm_nn_variant_agg",
        "ivm_nn_struct_agg",
        "ivm_nn_group_key_struct",
        "ivm_nn_struct_varchar",
        "ivm_nn_if_struct",
        "ivm_nn_array_struct_cast",
        "ivm_nn_array_map_struct",
        "ivm_nn_domain_expr",
        "ivm_nn_scalar_max"
    ]

    def refreshAll = { mode ->
        for (String mv : allMvs) {
            sql """REFRESH MATERIALIZED VIEW ${mv} ${mode}"""
            waitingMTMVTaskFinishedByMvName(mv)
        }
    }

    refreshAll("COMPLETE")
    order_qt_initial_if_struct """SELECT k, st FROM ivm_nn_if_struct"""

    // Step 1: Delete the current max row in group k=1 (group k=1 still has remaining rows).
    sql """DELETE FROM ivm_nn_agg_src WHERE id = 2"""
    refreshAll("INCREMENTAL")

    // Step 2: Delete the last row of group k=2 (empties group k=2, emits delete-sign row).
    sql """DELETE FROM ivm_nn_agg_src WHERE id = 3"""
    ivm_hidden_qt("dry_run_group_delete_struct_agg", """
        REFRESH MATERIALIZED VIEW ivm_nn_struct_agg INCREMENTAL WITH DRY RUN
    """)
    ivm_hidden_qt("dry_run_group_delete_group_key_struct", """
        REFRESH MATERIALIZED VIEW ivm_nn_group_key_struct INCREMENTAL WITH DRY RUN
    """)
    ivm_hidden_qt("dry_run_group_delete_struct_varchar", """
        REFRESH MATERIALIZED VIEW ivm_nn_struct_varchar INCREMENTAL WITH DRY RUN
    """)
    refreshAll("INCREMENTAL")

    order_qt_after_group_delete_max_int """SELECT k, mx FROM ivm_nn_max_int"""
    order_qt_after_group_delete_min_str """SELECT k, mn FROM ivm_nn_min_str"""
    order_qt_after_group_delete_max_dt """SELECT k, md FROM ivm_nn_max_dt"""
    order_qt_after_group_delete_avg """SELECT k, av FROM ivm_nn_avg"""
    order_qt_after_group_delete_expr """SELECT k, mx_plus, mn_str, av_r FROM ivm_nn_expr_over_agg"""
    order_qt_after_group_delete_variant """SELECT k, CAST(r AS INT) FROM ivm_nn_variant_agg"""
    order_qt_after_group_delete_struct """SELECT k, s FROM ivm_nn_struct_agg"""
    order_qt_after_group_delete_group_key_struct """SELECT k, st FROM ivm_nn_group_key_struct"""
    order_qt_after_group_delete_struct_varchar """SELECT k, st FROM ivm_nn_struct_varchar"""
    order_qt_after_group_delete_if_struct """SELECT k, st FROM ivm_nn_if_struct"""
    order_qt_after_group_delete_array_struct_cast """SELECT k, arr FROM ivm_nn_array_struct_cast"""
    order_qt_after_group_delete_array_map_struct """SELECT k, arr FROM ivm_nn_array_map_struct"""
    order_qt_after_group_delete_domain """SELECT k, prev_d, fd FROM ivm_nn_domain_expr"""

    // Step 3: UPDATE group key of the sole remaining row in k=1 to k=3 (empties k=1, creates k=3).
    sql """UPDATE ivm_nn_agg_src SET k = 3, n = 45, d = '2026-01-15 08:09:10.123', s = 'bb' WHERE id = 1"""
    ivm_hidden_qt("dry_run_mixed_group_key_struct", """
        REFRESH MATERIALIZED VIEW ivm_nn_group_key_struct INCREMENTAL WITH DRY RUN
    """)
    refreshAll("INCREMENTAL")

    // Step 4: Re-insert into previously emptied group k=2 to verify clean state with no stale placeholder.
    sql """INSERT INTO ivm_nn_agg_src (id, k, n, d, s) VALUES (4, 2, 77, '2026-02-02 12:34:56.789', 'reborn')"""
    refreshAll("INCREMENTAL")

    order_qt_after_reinsert_max_int """SELECT k, mx FROM ivm_nn_max_int"""
    order_qt_after_reinsert_min_str """SELECT k, mn FROM ivm_nn_min_str"""
    order_qt_after_reinsert_max_dt """SELECT k, md FROM ivm_nn_max_dt"""
    order_qt_after_reinsert_avg """SELECT k, av FROM ivm_nn_avg"""
    order_qt_after_reinsert_expr """SELECT k, mx_plus, mn_str, av_r FROM ivm_nn_expr_over_agg"""
    order_qt_after_reinsert_variant """SELECT k, CAST(r AS INT) FROM ivm_nn_variant_agg"""
    order_qt_after_reinsert_struct """SELECT k, s FROM ivm_nn_struct_agg"""
    order_qt_after_reinsert_group_key_struct """SELECT k, st FROM ivm_nn_group_key_struct"""
    order_qt_after_reinsert_struct_varchar """SELECT k, st FROM ivm_nn_struct_varchar"""
    order_qt_after_reinsert_if_struct """SELECT k, st FROM ivm_nn_if_struct"""
    order_qt_after_reinsert_array_struct_cast """SELECT k, arr FROM ivm_nn_array_struct_cast"""
    order_qt_after_reinsert_array_map_struct """SELECT k, arr FROM ivm_nn_array_map_struct"""
    order_qt_after_reinsert_domain """SELECT k, prev_d, fd FROM ivm_nn_domain_expr"""

    // Step 4b: Insert a second row into existing group k=2, a single row into brand-new group k=4
    // (COUNT(*) = 1, false arm), and two rows into brand-new group k=5 (COUNT(*) = 2 > 1, true arm)
    // in the same batch so finish_probing() emits k=4 (false) and k=5 (true) in one block,
    // unconditionally exercising mixed-condition VectorizedIfExpr::execute_generic.
    sql """
        INSERT INTO ivm_nn_agg_src (id, k, n, d, s) VALUES
            (5, 2, 55, '2026-02-03 12:34:56.789', 'second'),
            (6, 4, 66, '2026-02-04 12:34:56.789', 'single'),
            (7, 5, 70, '2026-02-05 12:34:56.789', 'new_a'),
            (8, 5, 80, '2026-02-06 12:34:56.789', 'new_b')
    """
    refreshAll("INCREMENTAL")
    order_qt_after_multi_row_if_struct """SELECT k, st FROM ivm_nn_if_struct"""

    // Step 5: Delete all rows; grouped MVs become empty while scalar agg MV must still return NULL (not 0).
    sql """DELETE FROM ivm_nn_agg_src WHERE id IN (1, 4, 5, 6, 7, 8)"""
    refreshAll("INCREMENTAL")

    order_qt_empty_max_int """SELECT k, mx FROM ivm_nn_max_int"""
    order_qt_empty_min_str """SELECT k, mn FROM ivm_nn_min_str"""
    order_qt_empty_max_dt """SELECT k, md FROM ivm_nn_max_dt"""
    order_qt_empty_avg """SELECT k, av FROM ivm_nn_avg"""
    order_qt_empty_expr """SELECT k, mx_plus, mn_str, av_r FROM ivm_nn_expr_over_agg"""
    order_qt_empty_variant """SELECT k, CAST(r AS INT) FROM ivm_nn_variant_agg"""
    order_qt_empty_struct """SELECT k, s FROM ivm_nn_struct_agg"""
    order_qt_empty_group_key_struct """SELECT k, st FROM ivm_nn_group_key_struct"""
    order_qt_empty_struct_varchar """SELECT k, st FROM ivm_nn_struct_varchar"""
    order_qt_empty_if_struct """SELECT k, st FROM ivm_nn_if_struct"""
    order_qt_empty_array_struct_cast """SELECT k, arr FROM ivm_nn_array_struct_cast"""
    order_qt_empty_array_map_struct """SELECT k, arr FROM ivm_nn_array_map_struct"""
    order_qt_empty_domain """SELECT k, prev_d, fd FROM ivm_nn_domain_expr"""
    order_qt_empty_scalar_max """SELECT mx FROM ivm_nn_scalar_max"""
}
