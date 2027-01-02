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

suite("test_ivm_decimal_avg_precision", "mtmv") {
    // Base-table queries below compare directly against the MV, so transparent rewrite must be off.
    sql """set enable_materialized_view_rewrite = false;"""
    sql """set enable_materialized_view_nest_rewrite = false;"""

    // 1. High-scale DECIMAL(35, 6): valid sums >= 10^28 overflowed DECIMAL(38, 10) under +4 scale inflation.
    sql """DROP MATERIALIZED VIEW IF EXISTS test_ivm_decimal_avg_p35_s6_mv"""
    sql """DROP TABLE IF EXISTS test_ivm_decimal_avg_p35_s6_base"""
    sql """
        CREATE TABLE test_ivm_decimal_avg_p35_s6_base (
            id BIGINT NOT NULL,
            grp VARCHAR(20),
            v DECIMAL(35, 6) NULL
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

    sql """
        INSERT INTO test_ivm_decimal_avg_p35_s6_base VALUES
            (1, 'pos', 10000000000000000000000000000.000001),
            (2, 'pos', 10000000000000000000000000000.000001),
            (3, 'neg', -10000000000000000000000000000.000001),
            (4, 'neg', -10000000000000000000000000000.000001),
            (5, 'zero_cnt', 10000000000000000000000000000.000000),
            (6, 'del_grp', 10000000000000000000000000000.000000)
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_decimal_avg_p35_s6_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        KEY(grp)
        DISTRIBUTED BY HASH(grp) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS
        SELECT grp,
               COUNT(*) AS row_cnt,
               COUNT(v) AS val_cnt,
               SUM(v) AS sum_v,
               AVG(v) AS avg_v
        FROM test_ivm_decimal_avg_p35_s6_base
        GROUP BY grp
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_p35_s6_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_p35_s6_mv")

    // Incremental DML: add 3rd row for non-terminating truncation toward zero, UPDATE to NULL
    // (zero-count guard), and DELETE all rows of 'del_grp'.
    sql """
        INSERT INTO test_ivm_decimal_avg_p35_s6_base VALUES
            (7, 'pos', 10000000000000000000000000000.000000),
            (8, 'neg', -10000000000000000000000000000.000000)
    """
    sql """UPDATE test_ivm_decimal_avg_p35_s6_base SET v = NULL WHERE id = 5"""
    sql """DELETE FROM test_ivm_decimal_avg_p35_s6_base WHERE id = 6"""

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_p35_s6_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_p35_s6_mv")

    order_qt_dec35_s6_direct """
        SELECT grp, COUNT(*) AS row_cnt, COUNT(v) AS val_cnt, SUM(v) AS sum_v, AVG(v) AS avg_v
        FROM test_ivm_decimal_avg_p35_s6_base
        GROUP BY grp
    """
    order_qt_dec35_s6_incremental """
        SELECT grp, row_cnt, val_cnt, sum_v, avg_v
        FROM test_ivm_decimal_avg_p35_s6_mv
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_p35_s6_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_p35_s6_mv")

    order_qt_dec35_s6_complete """
        SELECT grp, row_cnt, val_cnt, sum_v, avg_v
        FROM test_ivm_decimal_avg_p35_s6_mv
    """

    // 2. Low-scale DECIMAL(35, 2) and DECIMAL(35, 0): valid sums >= 10^34 (and < 1.7014e34)
    // overflowed even DECIMAL(38, 4) pre-casting, so decomposition at sum scale is required.
    sql """DROP MATERIALIZED VIEW IF EXISTS test_ivm_decimal_avg_low_scale_mv"""
    sql """DROP TABLE IF EXISTS test_ivm_decimal_avg_low_scale_base"""
    sql """
        CREATE TABLE test_ivm_decimal_avg_low_scale_base (
            id BIGINT NOT NULL,
            grp VARCHAR(20),
            v2 DECIMAL(35, 2) NULL,
            v0 DECIMAL(35, 0) NULL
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

    sql """
        INSERT INTO test_ivm_decimal_avg_low_scale_base VALUES
            (1, 'mid', 60000000000000000000000000000000.01, 6000000000000000000000000000000000),
            (2, 'mid', 60000000000000000000000000000000.01, 6000000000000000000000000000000000),
            (101, 'huge', 600000000000000000000000000000000.01, 6000000000000000000000000000000000),
            (102, 'huge', 600000000000000000000000000000000.01, 6000000000000000000000000000000000),
            (103, 'huge', 600000000000000000000000000000000.01, NULL),
            (104, 'huge', 600000000000000000000000000000000.01, NULL),
            (105, 'huge', 600000000000000000000000000000000.01, NULL),
            (106, 'huge', 600000000000000000000000000000000.01, NULL),
            (107, 'huge', 600000000000000000000000000000000.01, NULL),
            (108, 'huge', 600000000000000000000000000000000.01, NULL),
            (109, 'huge', 600000000000000000000000000000000.01, NULL),
            (110, 'huge', 600000000000000000000000000000000.01, NULL),
            (111, 'huge', 600000000000000000000000000000000.01, NULL),
            (112, 'huge', 600000000000000000000000000000000.01, NULL),
            (113, 'huge', 600000000000000000000000000000000.01, NULL),
            (114, 'huge', 600000000000000000000000000000000.01, NULL),
            (115, 'huge', 600000000000000000000000000000000.01, NULL),
            (116, 'huge', 600000000000000000000000000000000.01, NULL),
            (117, 'huge', 600000000000000000000000000000000.01, NULL),
            (118, 'huge', 600000000000000000000000000000000.01, NULL),
            (201, 'neg', -600000000000000000000000000000000.01, -6000000000000000000000000000000000),
            (202, 'neg', -600000000000000000000000000000000.01, -6000000000000000000000000000000000),
            (203, 'neg', -600000000000000000000000000000000.01, NULL),
            (204, 'neg', -600000000000000000000000000000000.01, NULL),
            (205, 'neg', -600000000000000000000000000000000.01, NULL),
            (206, 'neg', -600000000000000000000000000000000.01, NULL),
            (207, 'neg', -600000000000000000000000000000000.01, NULL),
            (208, 'neg', -600000000000000000000000000000000.01, NULL),
            (209, 'neg', -600000000000000000000000000000000.01, NULL),
            (210, 'neg', -600000000000000000000000000000000.01, NULL),
            (211, 'neg', -600000000000000000000000000000000.01, NULL),
            (212, 'neg', -600000000000000000000000000000000.01, NULL),
            (213, 'neg', -600000000000000000000000000000000.01, NULL),
            (214, 'neg', -600000000000000000000000000000000.01, NULL),
            (215, 'neg', -600000000000000000000000000000000.01, NULL),
            (216, 'neg', -600000000000000000000000000000000.01, NULL),
            (217, 'neg', -600000000000000000000000000000000.01, NULL),
            (218, 'neg', -600000000000000000000000000000000.01, NULL)
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_decimal_avg_low_scale_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        KEY(grp)
        DISTRIBUTED BY HASH(grp) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS
        SELECT grp,
               SUM(v2) AS sum_v2,
               AVG(v2) AS avg_v2,
               SUM(v0) AS sum_v0,
               AVG(v0) AS avg_v0
        FROM test_ivm_decimal_avg_low_scale_base
        GROUP BY grp
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_low_scale_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_low_scale_mv")

    // Push 'huge' v2 sum to 1.2e34 + 0.20 (20 rows) and 'mid'/'neg' v0 to non-terminating remainders.
    sql """
        INSERT INTO test_ivm_decimal_avg_low_scale_base VALUES
            (3, 'mid', 1.00, 1),
            (119, 'huge', 600000000000000000000000000000000.01, 1),
            (120, 'huge', 600000000000000000000000000000000.01, NULL),
            (219, 'neg', -1.01, -1)
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_low_scale_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_low_scale_mv")

    order_qt_low_scale_direct """
        SELECT grp, SUM(v2) AS sum_v2, AVG(v2) AS avg_v2, SUM(v0) AS sum_v0, AVG(v0) AS avg_v0
        FROM test_ivm_decimal_avg_low_scale_base
        GROUP BY grp
    """
    order_qt_low_scale_incremental """
        SELECT grp, sum_v2, avg_v2, sum_v0, avg_v0
        FROM test_ivm_decimal_avg_low_scale_mv
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_low_scale_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_low_scale_mv")

    order_qt_low_scale_complete """
        SELECT grp, sum_v2, avg_v2, sum_v0, avg_v0
        FROM test_ivm_decimal_avg_low_scale_mv
    """

    // 3. Decimal256 (enable_decimal256 = true): high-scale DECIMAL(73, 6) >= 10^66 and
    // low-scale DECIMAL(73, 2) >= 10^72.
    sql """set enable_decimal256 = true;"""
    sql """DROP MATERIALIZED VIEW IF EXISTS test_ivm_decimal_avg_dec256_mv"""
    sql """DROP TABLE IF EXISTS test_ivm_decimal_avg_dec256_base"""
    sql """
        CREATE TABLE test_ivm_decimal_avg_dec256_base (
            id BIGINT NOT NULL,
            grp VARCHAR(20),
            v6 DECIMAL(73, 6) NULL,
            v2 DECIMAL(73, 2) NULL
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

    sql """
        INSERT INTO test_ivm_decimal_avg_dec256_base VALUES
            (1, 'd256', 1000000000000000000000000000000000000000000000000000000000000000000.000001, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (2, 'd256', 1000000000000000000000000000000000000000000000000000000000000000000.000001, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (3, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (4, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (5, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (6, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (7, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (8, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (9, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (10, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (11, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (12, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (13, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (14, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (15, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (16, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (17, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (18, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01)
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_decimal_avg_dec256_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        KEY(grp)
        DISTRIBUTED BY HASH(grp) BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS
        SELECT grp,
               SUM(v6) AS sum_v6,
               AVG(v6) AS avg_v6,
               SUM(v2) AS sum_v2,
               AVG(v2) AS avg_v2
        FROM test_ivm_decimal_avg_dec256_base
        GROUP BY grp
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_dec256_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_dec256_mv")

    sql """
        INSERT INTO test_ivm_decimal_avg_dec256_base VALUES
            (19, 'd256', 1000000000000000000000000000000000000000000000000000000000000000000.000000, 60000000000000000000000000000000000000000000000000000000000000000000000.01),
            (20, 'd256', NULL, 60000000000000000000000000000000000000000000000000000000000000000000000.01)
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_dec256_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_dec256_mv")

    order_qt_dec256_direct """
        SELECT grp, SUM(v6) AS sum_v6, AVG(v6) AS avg_v6, SUM(v2) AS sum_v2, AVG(v2) AS avg_v2
        FROM test_ivm_decimal_avg_dec256_base
        GROUP BY grp
    """
    order_qt_dec256_incremental """
        SELECT grp, sum_v6, avg_v6, sum_v2, avg_v2
        FROM test_ivm_decimal_avg_dec256_mv
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_decimal_avg_dec256_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("test_ivm_decimal_avg_dec256_mv")

    order_qt_dec256_complete """
        SELECT grp, sum_v6, avg_v6, sum_v2, avg_v2
        FROM test_ivm_decimal_avg_dec256_mv
    """
}
