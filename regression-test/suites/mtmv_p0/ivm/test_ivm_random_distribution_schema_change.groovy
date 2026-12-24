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

suite("test_ivm_random_distribution_schema_change") {
    sql """SET enable_materialized_view_rewrite = false"""
    sql """SET enable_dml_materialized_view_rewrite = false"""

    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_rand_sc_det_mv"""
    sql """DROP MATERIALIZED VIEW IF EXISTS ivm_rand_sc_agg_mv"""
    sql """DROP TABLE IF EXISTS ivm_rand_sc_src"""

    sql """
        CREATE TABLE ivm_rand_sc_src (
            id INT NOT NULL,
            grp VARCHAR(16),
            txt VARCHAR(64),
            v INT
        ) UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """

    sql """
        INSERT INTO ivm_rand_sc_src VALUES
            (1, 'g1', 'hello doris', 10),
            (2, 'g1', 'doris two', 20),
            (3, 'g2', 'other text', 30)
    """

    // Detail IVM with DISTRIBUTED BY RANDOM (internally hash-distributed on hidden __DORIS_IVM_ROW_ID_COL__).
    sql """
        CREATE MATERIALIZED VIEW ivm_rand_sc_det_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT id, grp, txt, v FROM ivm_rand_sc_src
    """
    sql """REFRESH MATERIALIZED VIEW ivm_rand_sc_det_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("ivm_rand_sc_det_mv")

    // Aggregate IVM with DISTRIBUTED BY RANDOM.
    sql """
        CREATE MATERIALIZED VIEW ivm_rand_sc_agg_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL
        DISTRIBUTED BY RANDOM BUCKETS 1
        PROPERTIES ("replication_num" = "1")
        AS SELECT grp, COUNT(*) AS cnt, SUM(v) AS sv FROM ivm_rand_sc_src GROUP BY grp
    """
    sql """REFRESH MATERIALIZED VIEW ivm_rand_sc_agg_mv COMPLETE"""
    waitingMTMVTaskFinishedByMvName("ivm_rand_sc_agg_mv")

    // Heavy schema change: CREATE NGRAM_BF index on RANDOM-distributed detail IVM.
    sql """
        CREATE INDEX idx_ng ON ivm_rand_sc_det_mv (txt)
        USING NGRAM_BF PROPERTIES('gram_size' = '3', 'bf_size' = '256')
    """
    assertEquals("FINISHED", getAlterColumnFinalState("ivm_rand_sc_det_mv"))

    // Inverted index on RANDOM-distributed detail IVM (exercises updateBaseIndexSchema / rebuildDistributionInfo).
    // Enable enable_add_index_for_new_data for this statement so cloud mode also takes the light path.
    try {
        sql """SET enable_add_index_for_new_data = true"""
        sql """
            CREATE INDEX idx_inv ON ivm_rand_sc_det_mv (grp) USING INVERTED
        """
        assertEquals("FINISHED", getAlterColumnFinalState("ivm_rand_sc_det_mv"))
    } finally {
        sql """SET enable_add_index_for_new_data = false"""
    }

    // Heavy schema change: modify bloom_filter_columns on RANDOM-distributed aggregate IVM.
    sql """
        ALTER TABLE ivm_rand_sc_agg_mv SET ('bloom_filter_columns' = 'grp')
    """
    assertEquals("FINISHED", getAlterColumnFinalState("ivm_rand_sc_agg_mv"))

    // Apply UPDATE, DELETE, and INSERT on the base table, then run REFRESH INCREMENTAL.
    sql """UPDATE ivm_rand_sc_src SET txt = 'updated one', v = 100 WHERE id = 1"""
    sql """DELETE FROM ivm_rand_sc_src WHERE id = 2"""
    sql """INSERT INTO ivm_rand_sc_src VALUES (4, 'g2', 'new four', 40)"""

    sql """REFRESH MATERIALIZED VIEW ivm_rand_sc_det_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("ivm_rand_sc_det_mv")

    sql """REFRESH MATERIALIZED VIEW ivm_rand_sc_agg_mv INCREMENTAL"""
    waitingMTMVTaskFinishedByMvName("ivm_rand_sc_agg_mv")

    def detTasks = sql_return_maparray """
        SELECT Status, IvmRefreshMethod
        FROM tasks('type' = 'mv')
        WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'ivm_rand_sc_det_mv'
        ORDER BY CreateTime DESC LIMIT 1
    """
    assertEquals(1, detTasks.size())
    assertEquals("SUCCESS", detTasks[0].Status)
    assertEquals("INCREMENTAL", detTasks[0].IvmRefreshMethod)

    def aggTasks = sql_return_maparray """
        SELECT Status, IvmRefreshMethod
        FROM tasks('type' = 'mv')
        WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'ivm_rand_sc_agg_mv'
        ORDER BY CreateTime DESC LIMIT 1
    """
    assertEquals(1, aggTasks.size())
    assertEquals("SUCCESS", aggTasks[0].Status)
    assertEquals("INCREMENTAL", aggTasks[0].IvmRefreshMethod)

    def detInfos = sql_return_maparray """
        SELECT State, RefreshState, SyncWithBaseTables
        FROM mv_infos('database' = '${context.dbName}')
        WHERE Name = 'ivm_rand_sc_det_mv'
    """
    assertEquals(1, detInfos.size())
    assertEquals("NORMAL", detInfos[0].State)
    assertEquals("SUCCESS", detInfos[0].RefreshState)
    assertEquals(true, detInfos[0].SyncWithBaseTables)

    def aggInfos = sql_return_maparray """
        SELECT State, RefreshState, SyncWithBaseTables
        FROM mv_infos('database' = '${context.dbName}')
        WHERE Name = 'ivm_rand_sc_agg_mv'
    """
    assertEquals(1, aggInfos.size())
    assertEquals("NORMAL", aggInfos[0].State)
    assertEquals("SUCCESS", aggInfos[0].RefreshState)
    assertEquals(true, aggInfos[0].SyncWithBaseTables)

    // Verify no duplicate rows or surviving deleted rows in either MV or via transparent rewrite.
    sql """SET enable_materialized_view_rewrite = false"""
    order_qt_base_detail """SELECT id, grp, txt, v FROM ivm_rand_sc_src"""
    order_qt_mv_detail """SELECT id, grp, txt, v FROM ivm_rand_sc_det_mv"""
    order_qt_base_agg """SELECT grp, COUNT(*), SUM(v) FROM ivm_rand_sc_src GROUP BY grp"""
    order_qt_mv_agg """SELECT grp, cnt, sv FROM ivm_rand_sc_agg_mv"""

    sql """SET enable_materialized_view_rewrite = true"""
    mv_rewrite_success("SELECT grp, COUNT(*), SUM(v) FROM ivm_rand_sc_src GROUP BY grp", "ivm_rand_sc_agg_mv")
    order_qt_rewrite_detail """SELECT id, grp, txt, v FROM ivm_rand_sc_src"""
    order_qt_rewrite_agg """SELECT grp, COUNT(*), SUM(v) FROM ivm_rand_sc_src GROUP BY grp"""
}
