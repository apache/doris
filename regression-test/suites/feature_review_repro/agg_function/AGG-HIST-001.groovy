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

suite("AGG-HIST-001") {
    sql "DROP TABLE IF EXISTS agg_hist_001"
    sql """
        CREATE TABLE agg_hist_001 (
            id INT,
            v DOUBLE,
            d DECIMAL(18,2),
            w DECIMAL(9,1),
            o DECIMAL(9,2),
            f FLOAT
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 8
        PROPERTIES("replication_num"="1")
    """

    sql "INSERT INTO agg_hist_001 (id, v) VALUES (1, 0.1), (2, 0.2), (3, 0.3), (4, 0.4)"

    order_qt_linear_histogram_decimal_boundary """
        SELECT linear_histogram(v, 0.1) FROM agg_hist_001
    """

    order_qt_linear_histogram_large_near_boundary """
        SELECT linear_histogram(v, 1) FROM (
            SELECT 999999999.999999 AS v
            UNION ALL
            SELECT 1000000000.0 AS v
        ) t
    """

    order_qt_linear_histogram_near_decimal_interval """
        SELECT linear_histogram(v, 0.10000000000000002) FROM (
            SELECT 0.1 AS v
        ) t
    """

    order_qt_linear_histogram_small_nonzero_interval """
        SELECT linear_histogram(v, 1e-16) FROM (
            SELECT 1e-16 AS v
            UNION ALL
            SELECT 2e-16 AS v
        ) t
    """


    sql """
        INSERT INTO agg_hist_001 VALUES
        (100, 0.29999999999999993, -0.16, 0.1, 0.05, 1000000000),
        (101, 0.3, -0.15, 0.1, 0.05, NULL),
        (102, 1.7, -0.05, 0.1, 0.05, NULL),
        (103, 1.7000000000000002, 0.05, 0.1, 0.05, NULL)
    """

    order_qt_double_column_decimal_width """
        SELECT linear_histogram(v, 0.1) FROM agg_hist_001 WHERE id IN (100, 101)
    """

    order_qt_explicit_double_width """
        SELECT linear_histogram(v, CAST(0.1 AS DOUBLE)) FROM agg_hist_001 WHERE id IN (102, 103)
    """

    order_qt_legacy_string_width """
        SELECT linear_histogram(v, '0.1') FROM agg_hist_001 WHERE id IN (102, 103)
    """

    order_qt_decimal_columns_negative_offset """
        SELECT linear_histogram(d, w, o) FROM agg_hist_001 WHERE id >= 100
    """

    order_qt_decimal_expression_parameters """
        SELECT linear_histogram(d, w + CAST(0 AS DECIMAL(9,1)), o + 0.00)
        FROM agg_hist_001 WHERE id >= 100
    """

    order_qt_float_collapsed_endpoints """
        SELECT linear_histogram(f, 1) FROM agg_hist_001 WHERE id = 100
    """

    order_qt_partial_state_merge """
        SELECT linear_histogram_merge(s) FROM (
            SELECT linear_histogram_union(linear_histogram_state(v, 0.1)) AS s
            FROM agg_hist_001 WHERE id IN (100, 101) GROUP BY id
        ) t
    """

    order_qt_decimal_partial_state_merge """
        SELECT linear_histogram_merge(s) FROM (
            SELECT linear_histogram_union(linear_histogram_state(d, w, o)) AS s
            FROM agg_hist_001 WHERE id >= 100 GROUP BY id
        ) t
    """

    order_qt_partial_combine_merge """
        SELECT linear_histogram_merge(s) FROM (
            SELECT linear_histogram_combine(v, 0.1) AS s
            FROM agg_hist_001 WHERE id IN (100, 101) GROUP BY id
        ) t
    """

    order_qt_decimal_partial_combine_merge """
        SELECT linear_histogram_merge(s) FROM (
            SELECT linear_histogram_combine(d, w, o) AS s
            FROM agg_hist_001 WHERE id >= 100 GROUP BY id
        ) t
    """

    order_qt_typed_null_input """
        SELECT linear_histogram(CAST(NULL AS DOUBLE), 0.1) FROM agg_hist_001
    """

    order_qt_typed_null_interval """
        SELECT linear_histogram(v, CAST(NULL AS DECIMAL(9,1))) FROM agg_hist_001
    """

    order_qt_untyped_null_parameters """
        SELECT linear_histogram(NULL, NULL) FROM agg_hist_001
    """

    order_qt_empty_typed_histogram """
        SELECT linear_histogram(d, 0.1, 0.05) FROM agg_hist_001 WHERE id < 0
    """

    test {
        sql "SELECT linear_histogram(v, 0) FROM agg_hist_001"
        exception "interval should be larger than 0"
    }

    test {
        sql """
            SELECT linear_histogram(v, CASE WHEN id = 100 THEN 0.1 ELSE 0.2 END)
            FROM agg_hist_001 WHERE id IN (100, 101)
        """
        exception "interval and offset must be constant within a group"
    }
}
