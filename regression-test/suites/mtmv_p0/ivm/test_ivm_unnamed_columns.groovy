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

suite("test_ivm_unnamed_columns") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    def assertLastTask = { mvName, expectedStatus, expectedMethod, expectedFallback ->
        def rows = sql_return_maparray """
            SELECT Status, IvmRefreshMethod, IvmFallbackReason
            FROM tasks('type'='mv')
            WHERE MvName = '${mvName}'
            ORDER BY CreateTime DESC
            LIMIT 1
        """
        assertEquals(1, rows.size())
        assertEquals(expectedStatus, rows[0].Status)
        assertEquals(expectedMethod, rows[0].IvmRefreshMethod)
        if (expectedFallback == null) {
            assertTrue(rows[0].IvmFallbackReason == null || rows[0].IvmFallbackReason == "\\N",
                    "expected no fallback reason, but got: " + rows[0].IvmFallbackReason)
        } else {
            assertEquals(expectedFallback, rows[0].IvmFallbackReason)
        }
    }

    def refreshComplete = { mvName ->
        sql """REFRESH MATERIALIZED VIEW ${mvName} COMPLETE"""
        waitingMTMVTaskFinishedByMvName(mvName)
        assertLastTask(mvName, "SUCCESS", "COMPLETE", null)
    }

    def refreshIncremental = { mvName ->
        sql """REFRESH MATERIALIZED VIEW ${mvName} INCREMENTAL"""
        waitingMTMVTaskFinishedByMvName(mvName)
        assertLastTask(mvName, "SUCCESS", "INCREMENTAL", null)
    }

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_agg_basic"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_agg_array"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_agg_bitmap"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_agg_shared"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_expr"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_dup_expr"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_expr_over_agg"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_star_expr"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_union_expr"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_auto"""
    sql """DROP TABLE IF EXISTS ivm_unnamed_base"""

    sql """
        CREATE TABLE ivm_unnamed_base (
            id INT NOT NULL,
            g INT,
            v INT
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
        INSERT INTO ivm_unnamed_base VALUES
            (1, 1, 10),
            (2, 1, 20),
            (3, 2, 30),
            (4, 2, NULL)
    """

    // 1. Unnamed aggregate columns (COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v))
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_agg_basic
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v)
        FROM ivm_unnamed_base
        GROUP BY g
    """

    // 2. Unnamed ARRAY_AGG
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_agg_array
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, ARRAY_AGG(v)
        FROM ivm_unnamed_base
        GROUP BY g
    """

    // 3. Unnamed BITMAP_UNION + BITMAP_UNION_COUNT sharing visible bitmap column
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_agg_bitmap
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, BITMAP_UNION(TO_BITMAP(v)), BITMAP_UNION_COUNT(TO_BITMAP(v))
        FROM ivm_unnamed_base
        GROUP BY g
    """

    // 4. Unnamed SUM + AVG sharing visible SUM column (verifies NULL semantics when non-NULL count drops to 0)
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_agg_shared
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, SUM(v), AVG(v)
        FROM ivm_unnamed_base
        GROUP BY g
    """

    // 5. Unnamed scalar expression
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_expr
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, v + 1
        FROM ivm_unnamed_base
    """

    // 6. Duplicate unnamed expressions (same expression text, distinct MV columns)
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_dup_expr
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, v + 1, v + 2, v + 1
        FROM ivm_unnamed_base
    """

    // 7. Unnamed expression over aggregate
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_expr_over_agg
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, SUM(v) * 100
        FROM ivm_unnamed_base
        GROUP BY g
    """

    // 8. SELECT *, unnamed expr
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_star_expr
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT *, v + 1
        FROM ivm_unnamed_base
    """

    // 9. UNION ALL with unnamed expressions (exercises freshPlan() ExprId regeneration + positional matching)
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_union_expr
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, v + 1 FROM ivm_unnamed_base WHERE g = 1
        UNION ALL
        SELECT id, v + 2 FROM ivm_unnamed_base WHERE g <> 1
    """

    // 10. REFRESH AUTO with unnamed aggregates (must stay INCREMENTAL, not fall back to COMPLETE)
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_auto
        BUILD DEFERRED REFRESH AUTO ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 2
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, SUM(v), COUNT(v)
        FROM ivm_unnamed_base
        GROUP BY g
    """

    // SHOW CREATE should preserve the original query SQL without injecting synthetic AS `__sum_1` aliases.
    def showCreateSum = sql_return_maparray """SHOW CREATE MATERIALIZED VIEW mv_unnamed_agg_shared"""
    assertFalse(showCreateSum[0]["Create Materialized View"].contains("AS `__sum_1`"))

    def allMvs = [
        "mv_unnamed_agg_basic",
        "mv_unnamed_agg_array",
        "mv_unnamed_agg_bitmap",
        "mv_unnamed_agg_shared",
        "mv_unnamed_expr",
        "mv_unnamed_dup_expr",
        "mv_unnamed_expr_over_agg",
        "mv_unnamed_star_expr",
        "mv_unnamed_union_expr",
        "mv_unnamed_auto"
    ]
    for (mv in allMvs) {
        refreshComplete(mv)
    }

    // Insert first so BITMAP_UNION (append-only aggregate) can verify incremental refresh without retractions.
    sql """INSERT INTO ivm_unnamed_base VALUES (5, 1, 50), (6, 3, 100)"""
    refreshIncremental("mv_unnamed_agg_bitmap")

    // Update and delete the only non-NULL row in group 2 so group 2 becomes all-NULL.
    sql """UPDATE ivm_unnamed_base SET v = 15 WHERE id = 1"""
    sql """DELETE FROM ivm_unnamed_base WHERE id = 3"""

    // Dry run on unnamed aggregate and unnamed expression must succeed before consuming streams.
    def dryRunAgg = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_agg_shared INCREMENTAL WITH DRY RUN"""
    assertTrue(dryRunAgg.size() > 0)
    assertTrue(dryRunAgg[0].containsKey("__sum_1"))
    assertTrue(dryRunAgg[0].containsKey("__avg_2"))

    def dryRunExpr = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_expr INCREMENTAL WITH DRY RUN"""
    assertTrue(dryRunExpr.size() > 0)
    assertTrue(dryRunExpr[0].containsKey("__add_1"))

    for (mv in allMvs) {
        if (mv == "mv_unnamed_agg_bitmap") {
            continue
        }
        if (mv == "mv_unnamed_auto") {
            sql """REFRESH MATERIALIZED VIEW mv_unnamed_auto AUTO"""
            waitingMTMVTaskFinishedByMvName("mv_unnamed_auto")
            assertLastTask("mv_unnamed_auto", "SUCCESS", "INCREMENTAL", null)
        } else {
            refreshIncremental(mv)
        }
    }

    order_qt_agg_basic """SELECT g, __count_1, __count_2, __sum_3, __avg_4, __min_5, __max_6 FROM mv_unnamed_agg_basic"""
    order_qt_agg_array """SELECT g, array_sort(__array_agg_1) FROM mv_unnamed_agg_array"""
    order_qt_agg_bitmap """SELECT g, bitmap_to_string(__bitmap_union_1), __bitmap_union_count_2 FROM mv_unnamed_agg_bitmap"""
    order_qt_agg_shared """SELECT g, __sum_1, __avg_2 FROM mv_unnamed_agg_shared"""
    order_qt_expr """SELECT id, __add_1 FROM mv_unnamed_expr"""
    order_qt_dup_expr """SELECT id, __add_1, __add_2, __add_3 FROM mv_unnamed_dup_expr"""
    order_qt_expr_over_agg """SELECT g, __multiply_1 FROM mv_unnamed_expr_over_agg"""
    order_qt_star_expr """SELECT id, g, v, __add_3 FROM mv_unnamed_star_expr"""
    order_qt_union_expr """SELECT id, `v + 1` FROM mv_unnamed_union_expr"""
    order_qt_auto """SELECT g, __sum_1, __count_2 FROM mv_unnamed_auto"""
}
