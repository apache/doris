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

import org.awaitility.Awaitility

import java.util.concurrent.TimeUnit

// The meta service refuses an index change while a full compaction rewrites the same rowsets, so the
// change has to wait for the compaction to end.
suite("test_cloud_index_change_outlasts_compaction", "nonConcurrent") {
    if (!isCloudMode()) {
        return
    }

    def tableName = "test_cloud_index_change_outlasts_compaction"
    def blockCompaction = "CloudFullCompaction::execute_compact.block"

    sql "SET enable_add_index_for_new_data = true"
    sql "DROP TABLE IF EXISTS ${tableName} FORCE"
    sql """
        CREATE TABLE ${tableName} (
            k INT NOT NULL,
            note STRING,
            INDEX idx_k(k) USING INVERTED,
            INDEX idx_note(note) USING INVERTED PROPERTIES("parser" = "english")
        ) DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES(
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "inverted_index_storage_format" = "V3"
        )
    """
    for (int k = 1; k <= 5; ++k) {
        sql "INSERT INTO ${tableName} VALUES (${k}, 'engineer ${k}')"
    }

    def tablet = sql_return_maparray("SHOW TABLETS FROM ${tableName}")[0]
    def backend = sql_return_maparray("SHOW BACKENDS").find { it.BackendId == tablet.BackendId }
    def isCompactionRunning = {
        return !sql("""
            SELECT COMPACTION_ID FROM information_schema.be_compaction_tasks
            WHERE BACKEND_ID = ${tablet.BackendId} AND TABLET_ID = ${tablet.TabletId}
              AND COMPACTION_TYPE = 'full' AND STATUS = 'RUNNING'
        """).isEmpty()
    }
    def indexChangeState = {
        return sql_return_maparray("""
            SHOW BUILD INDEX WHERE TableName = "${tableName}" ORDER BY CreateTime DESC LIMIT 1
        """)[0].State
    }

    // FE lists the tasks that failed at least once.
    def failedTasks = {
        return sql("SHOW PROC '/tasks/ALTER_INVERTED_INDEX/${tablet.BackendId}'").collect { it[0] }
    }
    def earlierFailedTasks = failedTasks()

    GetDebugPoint().clearDebugPointsForAllBEs()
    try {
        GetDebugPoint().enableDebugPointForAllBEs(blockCompaction, [tablet_id: tablet.TabletId])
        def (code, out, err) =
                be_run_full_compaction(backend.Host, backend.HttpPort, tablet.TabletId)
        assertEquals(0, code, err)
        assertEquals("success", parseJson(out.trim()).status.toLowerCase())
        // A running compaction holds the tablet in the meta service.
        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS).until { isCompactionRunning() }

        sql "DROP INDEX idx_k ON ${tableName}"
        // The task waits in the backend, so FE does not have to send it again.
        for (int second = 0; second < 30; ++second) {
            assertNotEquals("CANCELLED", indexChangeState())
            assertEquals([], failedTasks() - earlierFailedTasks)
            sleep(1000)
        }
        assertTrue(isCompactionRunning())
        assertEquals("RUNNING", indexChangeState())
    } finally {
        GetDebugPoint().disableDebugPointForAllBEs(blockCompaction)
    }

    Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).until {
        def state = indexChangeState()
        assertNotEquals("CANCELLED", state)
        return state == "FINISHED"
    }
    // Both the compaction and the index change took effect.
    check_nested_index_file(backend.Host, backend.HttpPort, tablet.TabletId, 2, 1, "V3")
    assertEquals(5, sql("SELECT k FROM ${tableName} WHERE note MATCH 'engineer'").size())
}
