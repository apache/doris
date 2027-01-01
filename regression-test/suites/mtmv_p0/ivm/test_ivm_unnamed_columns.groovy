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

    def taskIdsOf = { mvName ->
        sql_return_maparray("""
            SELECT TaskId FROM tasks('type'='mv')
            WHERE MvDatabaseName = '${context.dbName}' AND MvName = '${mvName}'
        """).collect { it.TaskId.toString() } as Set
    }

    def assertLastTask = { mvName, Set<String> beforeTaskIds, expectedStatus, expectedMethod, expectedFallback ->
        def rows = sql_return_maparray """
            SELECT TaskId, Status, IvmRefreshMethod, IvmFallbackReason
            FROM tasks('type'='mv')
            WHERE MvDatabaseName = '${context.dbName}' AND MvName = '${mvName}'
            ORDER BY CreateTime DESC, CAST(TaskId AS BIGINT) DESC
        """
        def newRows = rows.findAll { !beforeTaskIds.contains(it.TaskId.toString()) }
        def task = !newRows.isEmpty() ? newRows[0] : (rows.isEmpty() ? null : rows[0])
        assertNotNull(task)
        assertEquals(expectedStatus, task.Status)
        assertEquals(expectedMethod, task.IvmRefreshMethod)
        if (expectedFallback == null) {
            assertTrue(task.IvmFallbackReason == null || task.IvmFallbackReason == "\\N",
                    "expected no fallback reason, but got: " + task.IvmFallbackReason)
        } else {
            assertEquals(expectedFallback, task.IvmFallbackReason)
        }
    }

    def refreshComplete = { mvName ->
        def before = taskIdsOf(mvName)
        sql """REFRESH MATERIALIZED VIEW ${mvName} COMPLETE"""
        waitingMTMVTaskFinishedByMvName(mvName)
        assertLastTask(mvName, before, "SUCCESS", "COMPLETE", null)
    }

    def refreshIncremental = { mvName ->
        def before = taskIdsOf(mvName)
        sql """REFRESH MATERIALIZED VIEW ${mvName} INCREMENTAL"""
        waitingMTMVTaskFinishedByMvName(mvName)
        assertLastTask(mvName, before, "SUCCESS", "INCREMENTAL", null)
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

    // Dry run on unnamed aggregate and unnamed expression must succeed before consuming streams,
    // and preview values must match what incremental refresh will write.
    def dryRunAgg = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_agg_shared INCREMENTAL WITH DRY RUN"""
    assertTrue(dryRunAgg.size() > 0)
    assertTrue(dryRunAgg[0].containsKey("__sum_1"))
    assertTrue(dryRunAgg[0].containsKey("__avg_2"))
    def dryRunAggGroup3 = dryRunAgg.find { it.g == 3 }
    assertNotNull(dryRunAggGroup3)
    assertEquals(100L, (dryRunAggGroup3.__sum_1 as Number).longValue())
    assertEquals(100.0d, (dryRunAggGroup3.__avg_2 as Number).doubleValue(), 1e-6d)

    def dryRunExpr = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_expr INCREMENTAL WITH DRY RUN"""
    assertTrue(dryRunExpr.size() > 0)
    assertTrue(dryRunExpr[0].containsKey("__add_1"))
    def dryRunExprId6 = dryRunExpr.find { it.id == 6 }
    assertNotNull(dryRunExprId6)
    assertEquals(101L, (dryRunExprId6.__add_1 as Number).longValue())

    for (mv in allMvs) {
        if (mv == "mv_unnamed_agg_bitmap") {
            continue
        }
        if (mv == "mv_unnamed_auto") {
            def beforeAuto = taskIdsOf("mv_unnamed_auto")
            sql """REFRESH MATERIALIZED VIEW mv_unnamed_auto AUTO"""
            waitingMTMVTaskFinishedByMvName("mv_unnamed_auto")
            assertLastTask("mv_unnamed_auto", beforeAuto, "SUCCESS", "INCREMENTAL", null)
        } else {
            refreshIncremental(mv)
        }
    }

    // Empty dry run after consuming the stream must keep the physical result schema and hidden columns.
    def readResultMeta = { String querySql ->
        def (rows, rsmd) = org.apache.doris.regression.util.JdbcUtils.executeToList(context.getConnection(), querySql)
        def labels = []
        def names = []
        def tables = []
        def types = []
        for (int i = 1; i <= rsmd.getColumnCount(); i++) {
            labels.add(rsmd.getColumnLabel(i))
            names.add(rsmd.getColumnName(i))
            tables.add(rsmd.getTableName(i))
            types.add(rsmd.getColumnTypeName(i))
        }
        return [rows: rows, labels: labels, names: names, tables: tables, types: types]
    }
    def emptyDryRun = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_expr INCREMENTAL WITH DRY RUN""")
    assertEquals(0, emptyDryRun.rows.size())
    assertEquals(["__DORIS_IVM_ROW_ID_COL__", "id", "__add_1", "__DORIS_SEQUENCE_COL__", "__DORIS_DELETE_SIGN__"],
            emptyDryRun.labels)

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

    // 11. Colliding raw aggregate labels: unnamed SUM(1) (__sum_1) and explicit SUM(2) AS 'SUM(1)'
    // must remain separate through aggregate target resolution and apply.
    sql """DROP TABLE IF EXISTS ivm_unnamed_agg_collide_base"""
    sql """
        CREATE TABLE ivm_unnamed_agg_collide_base (
            id INT,
            g INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_agg_collide_base VALUES (1, 10)"""

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_agg_collide"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_agg_collide
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, SUM(1), SUM(2) AS 'SUM(1)' FROM ivm_unnamed_agg_collide_base GROUP BY g;
    """
    refreshComplete("mv_unnamed_agg_collide")
    sql """INSERT INTO ivm_unnamed_agg_collide_base VALUES (2, 10)"""
    refreshIncremental("mv_unnamed_agg_collide")
    order_qt_agg_collide """SELECT g, __sum_1, `SUM(1)` FROM mv_unnamed_agg_collide"""

    // 12. Long unnamed expression (>256 chars) and string truncation coercion in dry run.
    sql """DROP TABLE IF EXISTS ivm_unnamed_str_base"""
    sql """
        CREATE TABLE ivm_unnamed_str_base (
            id INT,
            s STRING
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_str_base VALUES (1, 'hello')"""

    def longLiteral = "x" * 270
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_long_label"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_long_label
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, CONCAT(s, '${longLiteral}') FROM ivm_unnamed_str_base;
    """
    refreshComplete("mv_unnamed_long_label")

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_trunc_str"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_trunc_str
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT CAST(CONCAT(s, s) AS STRING), id FROM ivm_unnamed_str_base;
    """
    refreshComplete("mv_unnamed_trunc_str")

    sql """INSERT INTO ivm_unnamed_str_base VALUES (2, repeat('a', 40000))"""

    def dryRunLongLabel = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_long_label INCREMENTAL WITH DRY RUN"""
    assertEquals(1, dryRunLongLabel.size())
    assertEquals(2, (dryRunLongLabel[0].id as Number).intValue())
    assertTrue(dryRunLongLabel[0].containsKey("__concat_1"))
    refreshIncremental("mv_unnamed_long_label")

    def dryRunTrunc = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_trunc_str INCREMENTAL WITH DRY RUN"""
    assertEquals(1, dryRunTrunc.size())
    assertEquals(65533, (dryRunTrunc[0].__cast_0 as String).length())
    def dryRunNoAutoCastPopulated = readResultMeta(
            """REFRESH /*+ SET_VAR(enable_insert_value_auto_cast=false) */ MATERIALIZED VIEW mv_unnamed_trunc_str INCREMENTAL WITH DRY RUN""")
    assertEquals(1, dryRunNoAutoCastPopulated.rows.size())
    def castIdx = dryRunNoAutoCastPopulated.labels.indexOf("__cast_0")
    assertTrue(castIdx >= 0)
    assertEquals(80000, (dryRunNoAutoCastPopulated.rows[0][castIdx] as String).length())
    refreshIncremental("mv_unnamed_trunc_str")
    def dryRunNoAutoCastEmpty = readResultMeta(
            """REFRESH /*+ SET_VAR(enable_insert_value_auto_cast=false) */ MATERIALIZED VIEW mv_unnamed_trunc_str INCREMENTAL WITH DRY RUN""")
    assertEquals(0, dryRunNoAutoCastEmpty.rows.size())
    assertEquals(dryRunNoAutoCastPopulated.labels, dryRunNoAutoCastEmpty.labels)
    assertEquals(dryRunNoAutoCastPopulated.types, dryRunNoAutoCastEmpty.types)
    order_qt_trunc_str """SELECT id, length(__cast_0) FROM mv_unnamed_trunc_str"""

    // 13. Shared SUM/AVG with colliding COUNT(*) AS 'SUM(2)' label must keep AVG bound to SUM(2).
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_shared_collide"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_shared_collide
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, SUM(2), COUNT(*) AS 'SUM(2)', AVG(2) FROM ivm_unnamed_agg_collide_base GROUP BY g;
    """
    refreshComplete("mv_unnamed_shared_collide")
    sql """INSERT INTO ivm_unnamed_agg_collide_base VALUES (3, 10)"""
    refreshIncremental("mv_unnamed_shared_collide")
    order_qt_shared_collide """SELECT g, __sum_1, `SUM(2)`, __avg_3 FROM mv_unnamed_shared_collide"""

    // 14. Unnamed ARRAY_AGG over VARCHAR(8) widened to ARRAY<VARCHAR(65533)> through BindSink Cast.
    sql """DROP TABLE IF EXISTS ivm_unnamed_varchar_base"""
    sql """
        CREATE TABLE ivm_unnamed_varchar_base (
            id INT,
            g INT,
            s VARCHAR(8)
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_varchar_base VALUES (1, 1, 'a')"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_array_widen"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_array_widen
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT g, ARRAY_AGG(s) FROM ivm_unnamed_varchar_base GROUP BY g;
    """
    refreshComplete("mv_unnamed_array_widen")
    // EXPLAIN REFRESH immediately after COMPLETE (exhausted stream) must succeed.
    sql """EXPLAIN REFRESH MATERIALIZED VIEW mv_unnamed_array_widen INCREMENTAL"""
    sql """INSERT INTO ivm_unnamed_varchar_base VALUES (2, 1, 'b')"""
    refreshIncremental("mv_unnamed_array_widen")
    order_qt_array_widen """SELECT g, array_sort(__array_agg_1) FROM mv_unnamed_array_widen"""

    // 15. Unprojected grouping key named __sum_0 alongside unnamed SUM(v), AVG(v).
    sql """DROP TABLE IF EXISTS ivm_unnamed_key_sum_base"""
    sql """
        CREATE TABLE ivm_unnamed_key_sum_base (
            id INT,
            __sum_0 INT,
            v INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_key_sum_base VALUES (1, 7, 10)"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_key_sum"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_key_sum
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT SUM(v), AVG(v) FROM ivm_unnamed_key_sum_base GROUP BY __sum_0;
    """
    refreshComplete("mv_unnamed_key_sum")
    sql """INSERT INTO ivm_unnamed_key_sum_base VALUES (2, 7, 20)"""
    def dryRunKeySum = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_key_sum INCREMENTAL WITH DRY RUN"""
    assertEquals(1, dryRunKeySum.size())
    assertEquals(30L, (dryRunKeySum[0].__sum_0 as Number).longValue())
    assertEquals(15.0d, (dryRunKeySum[0].__avg_1 as Number).doubleValue(), 1e-6d)
    refreshIncremental("mv_unnamed_key_sum")
    order_qt_key_sum """SELECT __sum_0, __avg_1 FROM mv_unnamed_key_sum"""

    // 16. ivm_use_full_keys=true with two omitted same-named grouping keys from a join (l.g, r.g)
    // and unnamed COUNT(*): each hidden key must bind to its own delta grouping slot.
    sql """DROP TABLE IF EXISTS ivm_unnamed_join_l"""
    sql """DROP TABLE IF EXISTS ivm_unnamed_join_r"""
    sql """
        CREATE TABLE ivm_unnamed_join_l (
            id INT,
            j INT,
            g INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """
        CREATE TABLE ivm_unnamed_join_r (
            id INT,
            j INT,
            g INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_join_l VALUES (1, 5, 1)"""
    sql """INSERT INTO ivm_unnamed_join_r VALUES (10, 5, 2)"""

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_full_keys_join_agg"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_full_keys_join_agg
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "ivm_use_full_keys" = "true"
        )
        AS SELECT COUNT(*) FROM ivm_unnamed_join_l l JOIN ivm_unnamed_join_r r ON l.j = r.j GROUP BY l.g, r.g;
    """
    refreshComplete("mv_unnamed_full_keys_join_agg")
    sql """INSERT INTO ivm_unnamed_join_l VALUES (2, 5, 1)"""
    def dryRunFullKeysJoin = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_full_keys_join_agg INCREMENTAL WITH DRY RUN"""
    assertEquals(1, dryRunFullKeysJoin.size())
    assertEquals(2L, (dryRunFullKeysJoin[0].__count_0 as Number).longValue())
    refreshIncremental("mv_unnamed_full_keys_join_agg")
    order_qt_full_keys_join_agg """SELECT __count_0 FROM mv_unnamed_full_keys_join_agg"""

    // 17. Exhausted dry run must preserve original MySQL column names (org_name) for direct aliases.
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_alias_meta"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_alias_meta
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT id AS key_id, v AS payload FROM ivm_unnamed_base;
    """
    refreshComplete("mv_unnamed_alias_meta")
    sql """INSERT INTO ivm_unnamed_base VALUES (100, 1, 999)"""
    def aliasMetaPopulated = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_alias_meta INCREMENTAL WITH DRY RUN""")
    assertEquals(1, aliasMetaPopulated.rows.size())
    refreshIncremental("mv_unnamed_alias_meta")
    def aliasMetaEmpty = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_alias_meta INCREMENTAL WITH DRY RUN""")
    assertEquals(0, aliasMetaEmpty.rows.size())
    assertEquals(aliasMetaPopulated.labels, aliasMetaEmpty.labels)
    assertEquals(aliasMetaPopulated.names, aliasMetaEmpty.names)
    assertEquals(aliasMetaPopulated.types, aliasMetaEmpty.types)

    // 18. ivm_use_full_keys=true with swapped visible key aliases (a AS b, b AS a) and unnamed COUNT(*).
    sql """DROP TABLE IF EXISTS ivm_unnamed_swap_keys_base"""
    sql """
        CREATE TABLE ivm_unnamed_swap_keys_base (
            id INT,
            a INT,
            b INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_swap_keys_base VALUES (1, 10, 20)"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_swap_keys"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_swap_keys
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "ivm_use_full_keys" = "true"
        )
        AS SELECT a AS b, b AS a, COUNT(*) FROM ivm_unnamed_swap_keys_base GROUP BY a, b;
    """
    refreshComplete("mv_unnamed_swap_keys")
    sql """INSERT INTO ivm_unnamed_swap_keys_base VALUES (2, 10, 20)"""
    def dryRunSwapKeys = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_swap_keys INCREMENTAL WITH DRY RUN"""
    assertEquals(1, dryRunSwapKeys.size())
    assertEquals(2L, (dryRunSwapKeys[0].__count_2 as Number).longValue())
    refreshIncremental("mv_unnamed_swap_keys")
    order_qt_swap_keys """SELECT b, a, __count_2 FROM mv_unnamed_swap_keys"""

    // 19. Unnamed SUM over grouped CAST expression alongside colliding COUNT(*) AS 'sum(x)':
    // intermediate project rename must be carried to BindSink so SUM reads __sum_1, not COUNT(*).
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_cast_group_sum"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_cast_group_sum
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT CAST(g AS BIGINT) AS x, SUM(CAST(g AS BIGINT)), COUNT(*) AS 'sum(x)'
           FROM ivm_unnamed_agg_collide_base GROUP BY CAST(g AS BIGINT);
    """
    refreshComplete("mv_unnamed_cast_group_sum")
    sql """INSERT INTO ivm_unnamed_agg_collide_base VALUES (4, 10)"""
    def dryRunCastGroupSum = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_cast_group_sum INCREMENTAL WITH DRY RUN"""
    assertEquals(1, dryRunCastGroupSum.size())
    assertEquals(40L, (dryRunCastGroupSum[0].__sum_1 as Number).longValue())
    assertEquals(4L, (dryRunCastGroupSum[0].'sum(x)' as Number).longValue())
    refreshIncremental("mv_unnamed_cast_group_sum")
    order_qt_cast_group_sum """SELECT x, __sum_1, `sum(x)` FROM mv_unnamed_cast_group_sum"""

    // 20. Two-sided join delta (UnionAll) must preserve original MySQL org_name/org_table across consumption.
    sql """DROP TABLE IF EXISTS ivm_unnamed_join_meta_l"""
    sql """DROP TABLE IF EXISTS ivm_unnamed_join_meta_r"""
    sql """
        CREATE TABLE ivm_unnamed_join_meta_l (
            id INT,
            j INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """
        CREATE TABLE ivm_unnamed_join_meta_r (
            id INT,
            j INT,
            v INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_join_meta_l VALUES (1, 5)"""
    sql """INSERT INTO ivm_unnamed_join_meta_r VALUES (10, 5, 10)"""
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_join_meta"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_join_meta
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT l.id AS key_id, r.v + 1 FROM ivm_unnamed_join_meta_l l JOIN ivm_unnamed_join_meta_r r ON l.j = r.j;
    """
    refreshComplete("mv_unnamed_join_meta")
    sql """INSERT INTO ivm_unnamed_join_meta_l VALUES (2, 5)"""
    sql """INSERT INTO ivm_unnamed_join_meta_r VALUES (11, 5, 20)"""
    def joinMetaPopulated = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_join_meta INCREMENTAL WITH DRY RUN""")
    def keyIdIdx = joinMetaPopulated.labels.indexOf("key_id")
    def addIdx = joinMetaPopulated.labels.indexOf("__add_1")
    assertTrue(keyIdIdx >= 0 && addIdx >= 0)
    def joinDryRunPairs = joinMetaPopulated.rows.collect {
        [(it[keyIdIdx] as Number).intValue(), (it[addIdx] as Number).longValue()]
    }.sort { a, b -> a[0] <=> b[0] ?: a[1] <=> b[1] }
    assertEquals([[1, 21L], [2, 11L], [2, 21L]], joinDryRunPairs)
    refreshIncremental("mv_unnamed_join_meta")
    order_qt_join_meta """SELECT key_id, __add_1 FROM mv_unnamed_join_meta"""
    def joinMetaEmpty = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_join_meta INCREMENTAL WITH DRY RUN""")
    assertEquals(0, joinMetaEmpty.rows.size())
    assertEquals(joinMetaPopulated.labels, joinMetaEmpty.labels)
    assertEquals(joinMetaPopulated.names, joinMetaEmpty.names)
    assertEquals(joinMetaPopulated.tables, joinMetaEmpty.tables)
    assertEquals(joinMetaPopulated.types, joinMetaEmpty.types)

    // 21. Append-only DUP detail MV dry runs must align unnamed/long labels, apply target-column
    // truncation coercion, omit unique-key hidden columns, and preserve two-sided JOIN origin metadata.
    sql """DROP TABLE IF EXISTS ivm_unnamed_dup_l"""
    sql """DROP TABLE IF EXISTS ivm_unnamed_dup_r"""
    sql """
        CREATE TABLE ivm_unnamed_dup_l (
            id INT,
            j INT,
            v INT,
            s STRING
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true"
        );
    """
    sql """
        CREATE TABLE ivm_unnamed_dup_r (
            id INT,
            j INT,
            v INT
        ) DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true"
        );
    """
    sql """INSERT INTO ivm_unnamed_dup_l VALUES (1, 5, 10, 'hello')"""
    sql """INSERT INTO ivm_unnamed_dup_r VALUES (10, 5, 10)"""

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_dup_detail_expr"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_dup_detail_expr
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, v + 1, CONCAT(s, '${longLiteral}') FROM ivm_unnamed_dup_l;
    """
    refreshComplete("mv_unnamed_dup_detail_expr")

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_dup_detail_trunc"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_dup_detail_trunc
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT CAST(CONCAT(s, s) AS STRING), id FROM ivm_unnamed_dup_l;
    """
    refreshComplete("mv_unnamed_dup_detail_trunc")

    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_dup_detail_join"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_dup_detail_join
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT l.id AS key_id, r.v + 1 FROM ivm_unnamed_dup_l l JOIN ivm_unnamed_dup_r r ON l.j = r.j;
    """
    refreshComplete("mv_unnamed_dup_detail_join")

    sql """INSERT INTO ivm_unnamed_dup_l VALUES (2, 5, 20, repeat('b', 40000))"""
    sql """INSERT INTO ivm_unnamed_dup_r VALUES (11, 5, 20)"""

    def dupExprPopulated = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_dup_detail_expr INCREMENTAL WITH DRY RUN""")
    assertEquals(["id", "__add_1", "__concat_2"], dupExprPopulated.labels)
    assertEquals(1, dupExprPopulated.rows.size())
    assertEquals(2, (dupExprPopulated.rows[0][0] as Number).intValue())
    assertEquals(21L, (dupExprPopulated.rows[0][1] as Number).longValue())
    refreshIncremental("mv_unnamed_dup_detail_expr")
    def dupExprEmpty = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_dup_detail_expr INCREMENTAL WITH DRY RUN""")
    assertEquals(0, dupExprEmpty.rows.size())
    assertEquals(dupExprPopulated.labels, dupExprEmpty.labels)
    assertEquals(dupExprPopulated.names, dupExprEmpty.names)
    assertEquals(dupExprPopulated.tables, dupExprEmpty.tables)
    assertEquals(dupExprPopulated.types, dupExprEmpty.types)
    order_qt_dup_detail_expr """SELECT id, __add_1, length(__concat_2) FROM mv_unnamed_dup_detail_expr"""

    def dupTruncPopulated = sql_return_maparray """REFRESH MATERIALIZED VIEW mv_unnamed_dup_detail_trunc INCREMENTAL WITH DRY RUN"""
    assertEquals(1, dupTruncPopulated.size())
    assertEquals(65533, (dupTruncPopulated[0].__cast_0 as String).length())
    def dupTruncNoAutoCastPop = readResultMeta(
            """REFRESH /*+ SET_VAR(enable_insert_value_auto_cast=false) */ MATERIALIZED VIEW mv_unnamed_dup_detail_trunc INCREMENTAL WITH DRY RUN""")
    assertEquals(1, dupTruncNoAutoCastPop.rows.size())
    assertEquals(["__cast_0", "id"], dupTruncNoAutoCastPop.labels)
    assertEquals(80000, (dupTruncNoAutoCastPop.rows[0][0] as String).length())
    refreshIncremental("mv_unnamed_dup_detail_trunc")
    def dupTruncNoAutoCastEmpty = readResultMeta(
            """REFRESH /*+ SET_VAR(enable_insert_value_auto_cast=false) */ MATERIALIZED VIEW mv_unnamed_dup_detail_trunc INCREMENTAL WITH DRY RUN""")
    assertEquals(0, dupTruncNoAutoCastEmpty.rows.size())
    assertEquals(dupTruncNoAutoCastPop.labels, dupTruncNoAutoCastEmpty.labels)
    assertEquals(dupTruncNoAutoCastPop.types, dupTruncNoAutoCastEmpty.types)
    order_qt_dup_detail_trunc """SELECT id, length(__cast_0) FROM mv_unnamed_dup_detail_trunc"""

    def dupJoinPopulated = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_dup_detail_join INCREMENTAL WITH DRY RUN""")
    assertEquals(["key_id", "__add_1"], dupJoinPopulated.labels)
    def dupJoinPairs = dupJoinPopulated.rows.collect {
        [(it[0] as Number).intValue(), (it[1] as Number).longValue()]
    }.sort { a, b -> a[0] <=> b[0] ?: a[1] <=> b[1] }
    assertEquals([[1, 21L], [2, 11L], [2, 21L]], dupJoinPairs)
    refreshIncremental("mv_unnamed_dup_detail_join")
    def dupJoinEmpty = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_dup_detail_join INCREMENTAL WITH DRY RUN""")
    assertEquals(0, dupJoinEmpty.rows.size())
    assertEquals(dupJoinPopulated.labels, dupJoinEmpty.labels)
    assertEquals(dupJoinPopulated.names, dupJoinEmpty.names)
    assertEquals(dupJoinPopulated.tables, dupJoinEmpty.tables)
    assertEquals(dupJoinPopulated.types, dupJoinEmpty.types)
    order_qt_dup_detail_join """SELECT key_id, __add_1 FROM mv_unnamed_dup_detail_join"""

    // 22. One-arm UNION ALL dry run must keep normalized UNION empty origin metadata (matching empty dry run).
    sql """DROP MATERIALIZED VIEW IF EXISTS mv_unnamed_union_meta"""
    sql """
        CREATE MATERIALIZED VIEW mv_unnamed_union_meta
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT id AS key_id, j + 1 FROM ivm_unnamed_join_meta_l
           UNION ALL
           SELECT id AS key_id, j + 1 FROM ivm_unnamed_join_meta_r;
    """
    refreshComplete("mv_unnamed_union_meta")
    sql """INSERT INTO ivm_unnamed_join_meta_l VALUES (3, 7)"""
    def unionOneArmPopulated = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_union_meta INCREMENTAL WITH DRY RUN""")
    def unionKeyIdx = unionOneArmPopulated.labels.indexOf("key_id")
    def unionAddIdx = unionOneArmPopulated.labels.indexOf("j + 1")
    assertTrue(unionKeyIdx >= 0 && unionAddIdx >= 0)
    assertEquals("key_id", unionOneArmPopulated.names[unionKeyIdx])
    assertEquals("", unionOneArmPopulated.tables[unionKeyIdx])
    assertEquals(1, unionOneArmPopulated.rows.size())
    assertEquals(3, (unionOneArmPopulated.rows[0][unionKeyIdx] as Number).intValue())
    assertEquals(8L, (unionOneArmPopulated.rows[0][unionAddIdx] as Number).longValue())
    refreshIncremental("mv_unnamed_union_meta")
    def unionEmpty = readResultMeta("""REFRESH MATERIALIZED VIEW mv_unnamed_union_meta INCREMENTAL WITH DRY RUN""")
    assertEquals(0, unionEmpty.rows.size())
    assertEquals(unionOneArmPopulated.labels, unionEmpty.labels)
    assertEquals(unionOneArmPopulated.names, unionEmpty.names)
    assertEquals(unionOneArmPopulated.tables, unionEmpty.tables)
    assertEquals(unionOneArmPopulated.types, unionEmpty.types)
    order_qt_union_meta """SELECT key_id, `j + 1` FROM mv_unnamed_union_meta"""
}
