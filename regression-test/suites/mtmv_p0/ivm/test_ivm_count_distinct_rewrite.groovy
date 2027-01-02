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

suite("test_ivm_count_distinct_rewrite") {
    sql """DROP MATERIALIZED VIEW IF EXISTS test_ivm_count_distinct_rewrite_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS test_ivm_count_distinct_rewrite_empty_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS test_ivm_count_distinct_rewrite_join_mv"""
    sql """DROP TABLE IF EXISTS test_ivm_count_distinct_rewrite_empty_t"""
    sql """DROP TABLE IF EXISTS test_ivm_count_distinct_rewrite_dim"""
    sql """DROP TABLE IF EXISTS test_ivm_count_distinct_rewrite_t"""

    sql """
        CREATE TABLE test_ivm_count_distinct_rewrite_t (
            id BIGINT NOT NULL,
            dt DATE,
            user_id BIGINT NOT NULL
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 2
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true"
        );
    """

    sql """
        INSERT INTO test_ivm_count_distinct_rewrite_t VALUES
            (1, '2026-01-01', 1),
            (2, '2026-01-01', 2),
            (3, '2026-01-01', 2),
            (4, '2026-01-01', 3),
            (5, '2026-01-02', 10),
            (6, '2026-01-02', 10),
            (7, '2026-01-02', 11),
            (8, '2026-01-03', 20);
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_count_distinct_rewrite_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS
        SELECT dt, COUNT(DISTINCT user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_t
        WHERE user_id >= 0
        GROUP BY dt;
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_count_distinct_rewrite_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("test_ivm_count_distinct_rewrite_mv")
    order_qt_count_distinct_complete """
        SELECT dt, uv
        FROM test_ivm_count_distinct_rewrite_mv
        ORDER BY dt, uv
    """
    order_qt_count_distinct_complete_source """
        SELECT dt, COUNT(DISTINCT user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_t
        WHERE user_id >= 0
        GROUP BY dt
        ORDER BY dt, uv
    """

    sql """
        INSERT INTO test_ivm_count_distinct_rewrite_t VALUES
            (9, '2026-01-01', 4),
            (10, '2026-01-02', 12),
            (11, '2026-01-04', 30),
            (12, '2026-01-04', 30);
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_count_distinct_rewrite_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_count_distinct_rewrite_mv")
    order_qt_count_distinct_incremental """
        SELECT dt, uv
        FROM test_ivm_count_distinct_rewrite_mv
        ORDER BY dt, uv
    """
    order_qt_count_distinct_incremental_source """
        SELECT dt, COUNT(DISTINCT user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_t
        WHERE user_id >= 0
        GROUP BY dt
        ORDER BY dt, uv
    """

    def showCreate = sql """SHOW CREATE MATERIALIZED VIEW test_ivm_count_distinct_rewrite_mv"""
    logger.info("count distinct rewrite show create: " + showCreate.toString())

    sql """
        CREATE TABLE test_ivm_count_distinct_rewrite_empty_t (
            id BIGINT NOT NULL,
            user_id BIGINT
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true"
        );
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_count_distinct_rewrite_empty_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS
        SELECT COUNT(DISTINCT user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_empty_t
        WHERE user_id >= 0;
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_count_distinct_rewrite_empty_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("test_ivm_count_distinct_rewrite_empty_mv")
    order_qt_count_distinct_empty_complete """
        SELECT uv
        FROM test_ivm_count_distinct_rewrite_empty_mv
        ORDER BY uv
    """
    order_qt_count_distinct_empty_complete_source """
        SELECT COUNT(DISTINCT user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_empty_t
        WHERE user_id >= 0
        ORDER BY uv
    """

    sql """INSERT INTO test_ivm_count_distinct_rewrite_empty_t VALUES (1, NULL)"""
    sql """REFRESH MATERIALIZED VIEW test_ivm_count_distinct_rewrite_empty_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_count_distinct_rewrite_empty_mv")
    order_qt_count_distinct_null_incremental """
        SELECT uv
        FROM test_ivm_count_distinct_rewrite_empty_mv
        ORDER BY uv
    """
    order_qt_count_distinct_null_incremental_source """
        SELECT COUNT(DISTINCT user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_empty_t
        WHERE user_id >= 0
        ORDER BY uv
    """

    sql """
        CREATE TABLE test_ivm_count_distinct_rewrite_dim (
            id BIGINT NOT NULL,
            region VARCHAR NOT NULL
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true"
        );
    """

    sql """
        INSERT INTO test_ivm_count_distinct_rewrite_dim VALUES
            (1, 'east'), (2, 'east'), (3, 'east'), (4, 'east'),
            (5, 'west'), (6, 'west'), (7, 'west'), (8, 'west');
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_count_distinct_rewrite_join_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS
        SELECT d.region, COUNT(DISTINCT t.user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_t AS t
        INNER JOIN test_ivm_count_distinct_rewrite_dim AS d ON t.id = d.id
        WHERE t.user_id >= 0
        GROUP BY d.region;
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_count_distinct_rewrite_join_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("test_ivm_count_distinct_rewrite_join_mv")
    order_qt_count_distinct_join_complete """
        SELECT region, uv
        FROM test_ivm_count_distinct_rewrite_join_mv
        ORDER BY region, uv
    """
    order_qt_count_distinct_join_complete_source """
        SELECT d.region, COUNT(DISTINCT t.user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_t AS t
        INNER JOIN test_ivm_count_distinct_rewrite_dim AS d ON t.id = d.id
        WHERE t.user_id >= 0
        GROUP BY d.region
        ORDER BY region, uv
    """

    sql """
        INSERT INTO test_ivm_count_distinct_rewrite_t VALUES
            (13, '2026-01-05', 40),
            (14, '2026-01-05', 41);
    """
    sql """
        INSERT INTO test_ivm_count_distinct_rewrite_dim VALUES
            (13, 'east'),
            (14, 'west');
    """

    sql """REFRESH MATERIALIZED VIEW test_ivm_count_distinct_rewrite_join_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("test_ivm_count_distinct_rewrite_join_mv")
    order_qt_count_distinct_join_incremental """
        SELECT region, uv
        FROM test_ivm_count_distinct_rewrite_join_mv
        ORDER BY region, uv
    """
    order_qt_count_distinct_join_incremental_source """
        SELECT d.region, COUNT(DISTINCT t.user_id) AS uv
        FROM test_ivm_count_distinct_rewrite_t AS t
        INNER JOIN test_ivm_count_distinct_rewrite_dim AS d ON t.id = d.id
        WHERE t.user_id >= 0
        GROUP BY d.region
        ORDER BY region, uv
    """

    test {
        sql """
            CREATE MATERIALIZED VIEW test_ivm_count_distinct_without_filter_mv
            BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
            DISTRIBUTED BY RANDOM BUCKETS 1
            PROPERTIES ("replication_num" = "1")
            AS
            SELECT dt, COUNT(DISTINCT user_id) AS uv
            FROM test_ivm_count_distinct_rewrite_t
            GROUP BY dt;
        """
        exception "Aggregate DISTINCT is not supported for IVM"
    }
}
