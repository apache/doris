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

suite("test_ivm_array_agg_unsupported_types") {
    sql """SET enable_materialized_view_rewrite = false;"""
    sql """SET enable_dml_materialized_view_rewrite = false;"""

    String dbName = context.config.getDbNameByFile(context.file)

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_auto_collect_arr"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_auto_array_agg_map"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_inc_collect_arr"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_inc_collect_struct"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_inc_array_agg_map"""
    sql """DROP TABLE IF EXISTS t_ivm_arr_complex"""

    sql """
        CREATE TABLE t_ivm_arr_complex (
            id INT NOT NULL,
            k INT NOT NULL,
            a ARRAY<INT>,
            s STRUCT<f1:INT, f2:STRING>,
            m MAP<INT, STRING>
        ) UNIQUE KEY(id, k)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            'replication_num' = '1',
            'enable_unique_key_merge_on_write' = 'true',
            'changelog.enable' = 'true',
            'changelog.need_historical_value' = 'true'
        )
    """

    sql """
        INSERT INTO t_ivm_arr_complex VALUES
            (1, 1, [1, 2], named_struct('f1', 10, 'f2', 'a'), map(1, 'x'))
    """

    // 1. REFRESH INCREMENTAL must reject ARRAY/STRUCT/MAP element types at CREATE time
    test {
        sql """
            CREATE MATERIALIZED VIEW mv_inc_collect_arr
            BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
            DISTRIBUTED BY HASH(k) BUCKETS 2
            PROPERTIES ('replication_num' = '1')
            AS SELECT k, COLLECT_LIST(a) AS ca FROM t_ivm_arr_complex GROUP BY k
        """
        exception "not incrementally maintainable"
    }

    test {
        sql """
            CREATE MATERIALIZED VIEW mv_inc_collect_struct
            BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
            DISTRIBUTED BY HASH(k) BUCKETS 2
            PROPERTIES ('replication_num' = '1')
            AS SELECT k, COLLECT_LIST(s) AS cs FROM t_ivm_arr_complex GROUP BY k
        """
        exception "not incrementally maintainable"
    }

    test {
        sql """
            CREATE MATERIALIZED VIEW mv_inc_array_agg_map
            BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
            DISTRIBUTED BY HASH(k) BUCKETS 2
            PROPERTIES ('replication_num' = '1')
            AS SELECT k, ARRAY_AGG(m) AS am FROM t_ivm_arr_complex GROUP BY k
        """
        exception "not incrementally maintainable"
    }

    // 2. REFRESH AUTO must fall back to regular COMPLETE async MV (not IVM) and refresh cleanly
    sql """
        CREATE MATERIALIZED VIEW mv_auto_collect_arr
        BUILD DEFERRED REFRESH AUTO ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, COLLECT_LIST(a) AS ca FROM t_ivm_arr_complex GROUP BY k
    """

    sql """
        CREATE MATERIALIZED VIEW mv_auto_array_agg_map
        BUILD DEFERRED REFRESH AUTO ON MANUAL
        DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ('replication_num' = '1')
        AS SELECT k, ARRAY_AGG(m) AS am FROM t_ivm_arr_complex GROUP BY k
    """

    // Verify both REFRESH AUTO MVs were created as regular async MVs (not IVM)
    test {
        sql """EXPLAIN REFRESH MATERIALIZED VIEW mv_auto_collect_arr INCREMENTAL"""
        exception "Cannot use INCREMENTAL refresh on a materialized view with AUTO refresh policy"
    }
    test {
        sql """EXPLAIN REFRESH MATERIALIZED VIEW mv_auto_array_agg_map INCREMENTAL"""
        exception "Cannot use INCREMENTAL refresh on a materialized view with AUTO refresh policy"
    }

    def job1 = getJobName(dbName, "mv_auto_collect_arr")
    def job2 = getJobName(dbName, "mv_auto_array_agg_map")

    sql """REFRESH MATERIALIZED VIEW mv_auto_collect_arr COMPLETE"""
    waitingMTMVTaskFinishedByMvName("mv_auto_collect_arr", dbName)
    sql """REFRESH MATERIALIZED VIEW mv_auto_array_agg_map COMPLETE"""
    waitingMTMVTaskFinishedByMvName("mv_auto_array_agg_map", dbName)

    // Subsequent DML + REFRESH AUTO must succeed via COMPLETE refresh instead of failing in BE array_except_all
    sql """
        INSERT INTO t_ivm_arr_complex VALUES
            (2, 1, [3, 4], named_struct('f1', 20, 'f2', 'b'), map(2, 'y'))
    """

    sql """REFRESH MATERIALIZED VIEW mv_auto_collect_arr AUTO"""
    waitingMTMVTaskFinished(job1)
    sql """REFRESH MATERIALIZED VIEW mv_auto_array_agg_map AUTO"""
    waitingMTMVTaskFinished(job2)

    order_qt_auto_collect_arr """SELECT k, array_size(ca) FROM mv_auto_collect_arr ORDER BY k"""
    order_qt_auto_array_agg_map """SELECT k, array_size(am) FROM mv_auto_array_agg_map ORDER BY k"""
}
