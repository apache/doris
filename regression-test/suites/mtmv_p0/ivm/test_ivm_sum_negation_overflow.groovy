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

suite("test_ivm_sum_negation_overflow", "mtmv") {
    // Compare the MV against the base table, so transparent rewrite must be off.
    sql """set enable_materialized_view_rewrite = false;"""
    sql """set enable_dml_materialized_view_rewrite = false;"""

    sql """DROP MATERIALIZED VIEW IF EXISTS test_ivm_sum_neg_ovf_mv"""
    sql """DROP TABLE IF EXISTS test_ivm_sum_neg_ovf_base"""

    sql """
        CREATE TABLE test_ivm_sum_neg_ovf_base (
            id BIGINT NOT NULL,
            k INT,
            ti TINYINT,
            si SMALLINT,
            i INT
        )
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """

    // Row 1 holds the minimum value of each narrow integer type; deleting it makes the
    // delete-side delta negate the most-negative value, which must not wrap in the narrow type.
    sql """INSERT INTO test_ivm_sum_neg_ovf_base VALUES
        (1, 1, -128, -32768, -2147483648),
        (2, 1, 10, 10, 10)
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_sum_neg_ovf_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS
        SELECT k,
               SUM(ti) AS sum_ti,
               SUM(si) AS sum_si,
               SUM(i) AS sum_i,
               AVG(i) AS avg_i
        FROM test_ivm_sum_neg_ovf_base
        GROUP BY k
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_sum_neg_ovf_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_sum_neg_ovf_mv")

    order_qt_before_delete """
        SELECT k, SUM(ti), SUM(si), SUM(i), AVG(i)
        FROM test_ivm_sum_neg_ovf_base
        GROUP BY k
    """

    // Delete the minimum-value row and insert another row in the same delta.
    sql """DELETE FROM test_ivm_sum_neg_ovf_base WHERE id = 1"""
    sql """INSERT INTO test_ivm_sum_neg_ovf_base VALUES (3, 1, 20, 20, 20)"""

    sql """REFRESH MATERIALIZED VIEW test_ivm_sum_neg_ovf_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_sum_neg_ovf_mv")

    order_qt_base_after_delete """
        SELECT k, SUM(ti), SUM(si), SUM(i), AVG(i)
        FROM test_ivm_sum_neg_ovf_base
        GROUP BY k
    """
    order_qt_mv_after_delete """
        SELECT k, sum_ti, sum_si, sum_i, avg_i
        FROM test_ivm_sum_neg_ovf_mv
        ORDER BY k
    """

    // A complete refresh is the independent reference for the incremental result.
    sql """REFRESH MATERIALIZED VIEW test_ivm_sum_neg_ovf_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("test_ivm_sum_neg_ovf_mv")

    order_qt_mv_complete """
        SELECT k, sum_ti, sum_si, sum_i, avg_i
        FROM test_ivm_sum_neg_ovf_mv
        ORDER BY k
    """
}
