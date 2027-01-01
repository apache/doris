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

import org.apache.doris.regression.suite.ClusterOptions

suite("test_changelog_publish_recovery", "docker") {
    def options = new ClusterOptions()
    options.setFeNum(1)
    options.setBeNum(1)
    options.cloudMode = null
    options.enableDebugPoints()
    options.feConfigs += ['enable_feature_binlog=true', 'enable_feature_changelog=true', 'enable_table_stream=true']
    options.beConfigs += ['enable_feature_binlog=true', 'enable_feature_changelog=true', 'doris_scanner_row_bytes=1',
                          'calc_delete_bitmap_max_thread=4']

    docker(options) {
        sql "DROP STREAM IF EXISTS recovery_snapshot"
        sql "DROP TABLE IF EXISTS recovery_source"
        sql """CREATE TABLE recovery_source (k INT NOT NULL, v INT)
               UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
               PROPERTIES ("replication_num"="1", "disable_auto_compaction"="true",
                           "enable_unique_key_merge_on_write"="true", "changelog.enable"="true",
                           "changelog.need_historical_value"="true")"""
        int rows = 32768
        sql """INSERT INTO recovery_source SELECT number,10 FROM numbers("number"="${rows}")"""
        sql """CREATE STREAM recovery_snapshot ON TABLE recovery_source PROPERTIES ("show_initial_rows"="false")"""
        def totals = "count(*), count(distinct k), sum(k), min(v), max(v)"
        def initial = sql "SELECT ${totals} FROM recovery_source"
        def tablets = sql_return_maparray("SHOW TABLETS FROM recovery_source")
        def base = tablets.find { it.IsChangelog == "false" }
        def changelog = tablets.find { it.IsChangelog == "true" }
        def content = (0..<rows).collect { "${it},30" }.join("\n")
        def load = { boolean prepare ->
            def txnId
            streamLoad {
                table "recovery_source"
                if (prepare) {
                    set 'two_phase_commit', 'true'
                }
                set 'timeout', '300'
                socketTimeout 330000
                set 'column_separator', ','
                inputStream new ByteArrayInputStream(content.bytes)
                check { result, ex, start, end ->
                    if (ex != null) { throw ex }
                    def response = parseJson(result)
                    assertEquals("success", response.Status.toLowerCase())
                    assertEquals(rows, response.NumberLoadedRows)
                    txnId = response.TxnId
                }
            }
            return txnId
        }

        def points = GetDebugPoint()
        def visibleTso
        def publishConflicts = {
            points.disableDebugPointForAllBEs("MemTable.need_flush")
            // All live keys conflict at publish. Only key 0 loses its predecessor.
            sql """INSERT INTO recovery_source SELECT number,20 FROM numbers("number"="${rows}") WHERE number > 0"""
            sql "DELETE FROM recovery_source WHERE k=0"
            visibleTso = sql("""SELECT __DORIS_CHANGELOG_TSO__ FROM changelog("table"="recovery_source")
                                WHERE k=1 AND v=20""")[0][0]
            trigger_and_wait_compaction("recovery_source", "full", 120, [] as String[], [base.TabletId])
            awaitUntil(60) {
                sql("""SELECT count(*) FROM information_schema.rowsets WHERE tablet_id=${base.TabletId}
                       AND start_version < end_version AND rowset_num_rows=${rows - 1}""")[0][0] == 1
            }
        }

        def txn
        try {
            points.enableDebugPointForAllBEs("MemTable.need_flush")
            if (!isCloudMode()) {
                txn = load(true)
                publishConflicts()
                cluster.restartBackends(1)
                streamLoad {
                    table "recovery_source"
                    twoPhaseCommit true
                    set 'txn_id', txn.toString()
                    set 'txn_operation', 'commit'
                    inputStream new ByteArrayInputStream(new byte[0])
                    check { result, ex, start, end ->
                        if (ex != null) { throw ex }
                        assertEquals("success", parseJson(result).status.toLowerCase())
                    }
                }
            } else {
                // Cloud MOW rejects Stream Load 2PC. Block after flush, before the commit RPC.
                def block = "StreamLoadExecutor.commit_txn.block"
                def cacheMiss = "CloudTxnDeleteBitmapCache::get_tablet_txn_info.cache_miss"
                File beLog = new File(cluster.getAllBackends()[0].getLogFilePath())
                long offset = beLog.length()
                def logged = { String marker ->
                    if (!beLog.exists()) { return false }
                    new RandomAccessFile(beLog, "r").withCloseable { input ->
                        if (input.length() < offset) { offset = 0 }
                        input.seek(offset)
                        String line
                        while ((line = input.readLine()) != null) {
                            if (line.contains(marker)) { return true }
                        }
                        return false
                    }
                }
                def pending
                try {
                    points.enableDebugPointForAllBEs(block)
                    pending = thread { load(false) }
                    awaitUntil(60) {
                        if (pending.isDone()) {
                            throw new IllegalStateException("Load finished before commit barrier: ${pending.get()}")
                        }
                        logged("start debug block ${block}")
                    }
                    publishConflicts()
                    points.enableDebugPointForAllBEs(cacheMiss, [tablet_id: base.TabletId.toString()])
                    points.disableDebugPointForAllBEs(block)
                    txn = pending.get()
                    awaitUntil(60) {
                        logged("rebuilding evicted publish bitmap, txn_id=${txn}, tablet_id=${base.TabletId}")
                    }
                } finally {
                    points.disableDebugPointForAllBEs(block)
                    points.disableDebugPointForAllBEs(cacheMiss)
                    if (pending != null && !pending.isDone()) { pending.get() }
                }
            }
            awaitUntil(60) { sql("SELECT v FROM recovery_source WHERE k=0") == [[30]] }
        } finally {
            points.disableDebugPointForAllBEs("MemTable.need_flush")
        }

        assertEquals(initial, sql("SELECT ${totals} FROM recovery_snapshot@snapshot()"))
        def published = sql("""SELECT __DORIS_CHANGELOG_OP__, count(*), count(distinct __DORIS_CHANGELOG_LSN__),
                                      min(__DORIS_CHANGELOG_BEFORE_v__), max(__DORIS_CHANGELOG_BEFORE_v__),
                                      min(__DORIS_CHANGELOG_PREV_COMMIT_TSO__), max(__DORIS_CHANGELOG_PREV_COMMIT_TSO__)
                               FROM changelog("table"="recovery_source") WHERE v=30
                               GROUP BY __DORIS_CHANGELOG_OP__ ORDER BY __DORIS_CHANGELOG_OP__""")
        assertEquals([[0L, 1L, 1L, null, null, null, null],
                      [1L, rows - 1L, rows - 1L, 20, 20, visibleTso, visibleTso]], published)

        // Each input segment was rewritten by its publish worker. Both tablets
        // must contain the same original and transient segments.
        def physical = sql("""SELECT num_segments, rowset_num_rows FROM information_schema.rowsets
                              WHERE txn_id=${txn} AND tablet_id IN (${base.TabletId},${changelog.TabletId})
                              ORDER BY tablet_id""")
        assertEquals(2, physical.size())
        assertEquals(physical[0], physical[1])
        assertTrue(physical[0][0] >= 4)
        assertEquals(2L * rows, physical[0][1])
    }
}
