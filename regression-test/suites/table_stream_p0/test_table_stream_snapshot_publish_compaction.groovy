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

suite("test_table_stream_snapshot_publish_compaction", "nonConcurrent") {
    if (isCloudMode()) {
        return
    }

    ["control", "full", "fixed", "flexible", "remaining"].each { mode ->
        def base = "snapshot_publish_" + mode
        def stream = base + "_s"
        sql "DROP STREAM IF EXISTS ${stream}"
        sql "DROP TABLE IF EXISTS ${base}"
        sql """CREATE TABLE ${base} (k INT NOT NULL, v INT NULL, payload VARCHAR(24) NULL DEFAULT 'new',
                   INDEX inv_payload(payload) USING INVERTED PROPERTIES("parser"="english"))
               UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (
                   "replication_num"="1", "disable_auto_compaction"="true",
                   "enable_unique_key_skip_bitmap_column"="${mode == 'flexible'}",
                   "enable_unique_key_merge_on_write"="true",
                   "changelog.enable"="true", "changelog.need_historical_value"="true")"""
        sql "INSERT INTO ${base} VALUES (1,10,'error'),(2,NULL,NULL)"
        def tablet = sql_return_maparray("SHOW TABLETS FROM ${base}").find { it.IsChangelog == "false" }
        def compact = { type ->
            trigger_and_wait_compaction(base, type, 120, [] as String[], [tablet.TabletId])
        }
        if (mode == "remaining") {
            // Keep the original keys in the base rowset. Later compact only the newer rowsets.
            sql "INSERT INTO ${base} VALUES (3,3,'other')"
            compact("full")
            (4..9).each { k -> sql "INSERT INTO ${base} VALUES (${k},${k},'other')" }
        }
        sql """CREATE STREAM ${stream} ON TABLE ${base} PROPERTIES ("show_initial_rows"="false")"""
        def initial = sql "SELECT k,v,payload FROM ${base} ORDER BY k"
        assertEquals(sql("SELECT k FROM ${base} WHERE search('payload:error')"),
                sql("SELECT k FROM ${stream}@snapshot() WHERE search('payload:error')"))
        def indexCount = "SELECT COUNT(*) FROM ${stream}@snapshot() WHERE payload MATCH 'error'"
        def expectedCount = sql "SELECT COUNT(*) FROM ${base} WHERE payload MATCH 'error'"
        explain {
            sql indexCount
            contains("pushAggOp=COUNT_ON_INDEX")
        }
        assertEquals(expectedCount, sql(indexCount))
        def originalTso = sql("""SELECT __DORIS_CHANGELOG_TSO__ FROM changelog("table"="${base}")
                                 WHERE k=2""")[0][0]
        def txn
        streamLoad {
            table base
            set 'two_phase_commit', 'true'
            if (mode == "flexible") {
                set 'format', 'json'
                set 'read_json_by_line', 'true'
                set 'unique_key_update_mode', 'UPDATE_FLEXIBLE_COLUMNS'
                inputStream new ByteArrayInputStream('{"k":1,"v":30}\n{"k":2,"v":40}'.bytes)
            } else {
                set 'column_separator', ','
                if (mode == "fixed") {
                    set 'partial_columns', 'true'
                    set 'columns', 'k,v'
                    inputStream new ByteArrayInputStream("1,30\n2,40".bytes)
                } else {
                    inputStream new ByteArrayInputStream("1,30,new\n2,40,new".bytes)
                }
            }
            check { result, ex, start, end ->
                if (ex != null) { throw ex }
                def load = parseJson(result)
                assertEquals("success", load.Status.toLowerCase())
                assertEquals(2, load.NumberLoadedRows)
                txn = load.TxnId
            }
        }
        sql "DELETE FROM ${base} WHERE k=1"
        awaitUntil(60) { sql("SELECT k FROM ${base} WHERE k=1").isEmpty() }
        if (mode != "control") {
            compact(mode == "remaining" ? "cumulative" : "full")
            def (code, body, err) = curl("GET", tablet.MetaUrl)
            assertEquals(0, code)
            def rowsets = parseJson(body.trim()).rs_metas
            assertTrue(rowsets.any {
                it.start_version.toString().toLong() < it.end_version.toString().toLong() &&
                        (mode == "remaining" ? it.start_version.toString().toLong() > 0 :
                                it.num_rows.toString().toLong() == 1)
            })
        }
        streamLoad {
            table base
            twoPhaseCommit true
            set 'txn_id', txn.toString()
            set 'txn_operation', 'commit'
            inputStream new ByteArrayInputStream(new byte[0])
            check { result, ex, start, end ->
                if (ex != null) { throw ex }
                assertEquals("success", parseJson(result).status.toLowerCase())
            }
        }
        awaitUntil(60) { sql("SELECT v FROM ${base} WHERE k=1") == [[30]] }
        // The same stream now requires TSO filtering and a BEFORE image.
        explain {
            sql indexCount
            notContains("pushAggOp=COUNT_ON_INDEX")
        }
        assertEquals(expectedCount, sql(indexCount))
        assertEquals(initial, sql("SELECT k,v,payload FROM ${stream}@snapshot() ORDER BY k"))
        assertEquals([[1, 0L, null, null], [2, 1L, originalTso, null]], sql("""
                SELECT k, __DORIS_CHANGELOG_OP__, __DORIS_CHANGELOG_PREV_COMMIT_TSO__, __DORIS_CHANGELOG_BEFORE_v__
                FROM changelog("table"="${base}") WHERE v IN (30,40) ORDER BY k"""))
        if (mode == "full") {
            // k=2 is matched first and k=1 is reconciled later. The original and rewritten
            // physical rows must still have the same LSN for each key after sorting.
            sql "SET skip_delete_bitmap = true"
            try {
                def versions = sql """SELECT k, __DORIS_CHANGELOG_LSN__ FROM changelog("table"="${base}")
                                      WHERE v IN (30,40) ORDER BY k"""
                assertEquals([1, 1, 2, 2], versions.collect { it[0] })
                assertEquals(versions[0][1], versions[1][1])
                assertEquals(versions[2][1], versions[3][1])
                assertNotEquals(versions[0][1], versions[2][1])
            } finally {
                sql "SET skip_delete_bitmap = false"
            }
        }
        assertEquals([["new"]], sql("SELECT payload FROM ${base} WHERE k=1"))
    }
}
