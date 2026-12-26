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

suite("test_be_compaction_tasks", "p0") {
    def tableName = "test_be_compaction_tasks_tbl"

    // Step 1: Setup - get backend info
    def backendId_to_backendIP = [:]
    def backendId_to_backendHttpPort = [:]
    getBackendIpHttpPort(backendId_to_backendIP, backendId_to_backendHttpPort)

    try {
        // Step 2: Create table with disable_auto_compaction
        sql """ DROP TABLE IF EXISTS ${tableName} """
        sql """
            CREATE TABLE IF NOT EXISTS ${tableName} (
                `id` INT NOT NULL,
                `name` VARCHAR(128) NOT NULL,
                `value` INT NOT NULL,
                `ts` DATETIME NOT NULL
            )
            DUPLICATE KEY(`id`)
            DISTRIBUTED BY HASH(`id`) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "disable_auto_compaction" = "true"
            )
        """

        // Step 3: Insert several batches of data to create multiple rowsets
        for (int i = 0; i < 5; i++) {
            sql """ INSERT INTO ${tableName} VALUES
                (${i * 10 + 1}, 'name_${i}_1', ${i * 100 + 1}, '2025-01-01 00:00:00'),
                (${i * 10 + 2}, 'name_${i}_2', ${i * 100 + 2}, '2025-01-01 00:00:01'),
                (${i * 10 + 3}, 'name_${i}_3', ${i * 100 + 3}, '2025-01-01 00:00:02'),
                (${i * 10 + 4}, 'name_${i}_4', ${i * 100 + 4}, '2025-01-01 00:00:03'),
                (${i * 10 + 5}, 'name_${i}_5', ${i * 100 + 5}, '2025-01-01 00:00:04')
            """
        }

        // Step 4: Basic query - verify system table returns valid results
        def basicResult = sql """ SELECT * FROM information_schema.be_compaction_tasks """
        logger.info("Basic query result rows: " + basicResult.size())
        // The table should be queryable (may or may not have rows depending on BE state)
        assertTrue(basicResult != null)

        // Step 5: DESC check - verify 38 columns
        def descResult = sql """ DESC information_schema.be_compaction_tasks """
        logger.info("DESC result rows: " + descResult.size())
        assertEquals(38, descResult.size())

        // Get tablet info for compaction trigger
        def tablets = sql_return_maparray """ show tablets from ${tableName}; """
        assertTrue(tablets.size() > 0)
        def tablet = tablets[0]
        String tablet_id = tablet.TabletId
        String backend_id = tablet.BackendId
        String backend_ip = backendId_to_backendIP[backend_id]
        String backend_http_port = backendId_to_backendHttpPort[backend_id]
        assertTrue(backend_ip != null && backend_http_port != null,
                "Backend address should exist for backend " + backend_id)

        // Step 6: A partition's visible version reaches the BE asynchronously.
        def tabletStatus = {
            def (code, out, err) = be_show_tablet_status(backend_ip, backend_http_port, tablet_id, 5, 2)
            assertEquals(0, code, "Failed to read tablet ${tablet_id}: ${err}")
            return parseJson(out.trim())
        }
        long lastReportTime = 0
        def reportTablet = {
            long now = System.currentTimeMillis()
            if (now - lastReportTime >= 5000) {
                be_report_tablet(backend_ip, backend_http_port.toInteger())
                lastReportTime = now
                logger.info("Requested tablet report for ${tablet_id} on backend ${backend_id} at ${now}")
            }
        }
        def beforeTrigger
        def trigger = {
            beforeTrigger = tabletStatus()
            def (code, out, err) = be_run_cumulative_compaction(backend_ip, backend_http_port, tablet_id)
            assertEquals(0, code, "Failed to trigger compaction: stdout=${out}, stderr=${err}")
            def triggerResult = parseJson(out.trim())
            String triggerStatus = triggerResult.status.toString()
            logger.info("Compaction request tablet=${tablet_id} backend=${backend_id} status=${triggerStatus}")
            if (triggerStatus.equalsIgnoreCase("success")) {
                return true
            }
            assertEquals("E-2000", triggerStatus,
                    "Unexpected compaction response: stdout=${out}, stderr=${err}")

            reportTablet()
            return false
        }
        Awaitility.await().atMost(120, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).until { trigger() }

        // Step 7: The HTTP handler returns success after two seconds even if preparation
        // has not finished. A later E-2000 leaves no task in the tracker.
        def fieldResult = []
        def taskId = null
        boolean accepted = true
        Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(1, TimeUnit.SECONDS).until {
            if (!accepted) {
                accepted = trigger()
                return false
            }
            fieldResult = sql_return_maparray """
                SELECT BACKEND_ID, COMPACTION_ID, TABLE_ID, PARTITION_ID, TABLET_ID,
                       COMPACTION_TYPE, STATUS, TRIGGER_METHOD, COMPACTION_SCORE,
                       SCHEDULED_TIME, START_TIME, END_TIME, ELAPSED_TIME_MS,
                       INPUT_ROWSETS_COUNT, INPUT_ROW_NUM, INPUT_DATA_SIZE,
                       INPUT_INDEX_SIZE, INPUT_TOTAL_SIZE, INPUT_SEGMENTS_NUM,
                       INPUT_VERSION_RANGE,
                       OUTPUT_ROW_NUM, OUTPUT_DATA_SIZE, OUTPUT_SEGMENTS_NUM, OUTPUT_VERSION,
                       IS_VERTICAL, STATUS_MSG
                FROM information_schema.be_compaction_tasks
                WHERE TABLET_ID = ${tablet_id}
                  AND BACKEND_ID = ${backend_id}
                  AND COMPACTION_TYPE = 'cumulative'
                ORDER BY COMPACTION_ID DESC
                LIMIT 1
            """
            if (fieldResult.isEmpty()) {
                def current = tabletStatus()
                def status = current["last cumulative status"]
                def failure = current["last cumulative failure time"]
                logger.info("Tracker poll tablet=${tablet_id} backend=${backend_id} missing, lastId=${taskId} " +
                        "status=${status} failure=${failure} success=${current['last cumulative success time']} " +
                        "scheduled=${current['last cumulative schedule time']} rowsets=${current.rowsets.size()}")
                // A prior refusal can remain visible while the next request is running.
                def changed = status != beforeTrigger["last cumulative status"] ||
                        failure != beforeTrigger["last cumulative failure time"]
                if (taskId == null && changed && status.startsWith("[E-2000]")) {
                    reportTablet()
                    accepted = false
                }
                return false
            }
            def task = fieldResult[0]
            logger.info("Tracker poll tablet=${tablet_id} backend=${backend_id} id=${task.COMPACTION_ID} " +
                    "method=${task.TRIGGER_METHOD} status=${task.STATUS} scheduled=${task.SCHEDULED_TIME} " +
                    "start=${task.START_TIME} end=${task.END_TIME}")
            if (taskId == null) {
                taskId = task.COMPACTION_ID
            } else {
                assertEquals(taskId, task.COMPACTION_ID, "Compaction changed for tablet ${tablet_id}")
            }
            return task.STATUS.toString() in ["FINISHED", "FAILED"]
        }
        logger.info("Field validation result: " + fieldResult)

        def record = fieldResult[0]
        assertEquals("FINISHED", record.STATUS.toString(),
                "Compaction failed for tablet ${tablet_id}: ${record.STATUS_MSG}")

        // Verify key fields are non-null and reasonable
        // Verify key fields are non-null
        assertTrue(record.BACKEND_ID != null && Long.parseLong(record.BACKEND_ID.toString()) > 0,
                "BACKEND_ID should be positive")
        assertTrue(record.COMPACTION_ID != null && Long.parseLong(record.COMPACTION_ID.toString()) > 0,
                "COMPACTION_ID should be positive")
        assertTrue(record.TABLE_ID != null && Long.parseLong(record.TABLE_ID.toString()) > 0,
                "TABLE_ID should be positive")
        assertTrue(record.TABLET_ID != null && record.TABLET_ID.toString() == tablet_id,
                "TABLET_ID should match")
        assertTrue(record.COMPACTION_TYPE != null && record.COMPACTION_TYPE.toString() == "cumulative",
                "COMPACTION_TYPE should be cumulative")
        assertTrue(record.STATUS != null && record.STATUS.toString() == "FINISHED",
                "STATUS should be FINISHED")
        assertTrue(record.SCHEDULED_TIME != null, "SCHEDULED_TIME should not be null")
        assertTrue(record.START_TIME != null, "START_TIME should not be null")
        assertTrue(record.END_TIME != null, "END_TIME should not be null")
        assertTrue(record.INPUT_DATA_SIZE != null && Long.parseLong(record.INPUT_DATA_SIZE.toString()) > 0,
                "INPUT_DATA_SIZE should be positive")
        assertTrue(record.INPUT_ROWSETS_COUNT != null && Long.parseLong(record.INPUT_ROWSETS_COUNT.toString()) > 0,
                "INPUT_ROWSETS_COUNT should be positive")
        assertTrue(record.INPUT_ROW_NUM != null && Long.parseLong(record.INPUT_ROW_NUM.toString()) > 0,
                "INPUT_ROW_NUM should be positive")
        assertTrue(record.OUTPUT_ROW_NUM != null && Long.parseLong(record.OUTPUT_ROW_NUM.toString()) >= 0,
                "OUTPUT_ROW_NUM should be non-negative")
        assertTrue(record.OUTPUT_DATA_SIZE != null && Long.parseLong(record.OUTPUT_DATA_SIZE.toString()) >= 0,
                "OUTPUT_DATA_SIZE should be non-negative")

        // Verify fields from Finding 2/3 fix: these were previously always 0
        assertTrue(record.INPUT_INDEX_SIZE != null && Long.parseLong(record.INPUT_INDEX_SIZE.toString()) >= 0,
                "INPUT_INDEX_SIZE should be non-negative")
        assertTrue(record.INPUT_TOTAL_SIZE != null && Long.parseLong(record.INPUT_TOTAL_SIZE.toString()) > 0,
                "INPUT_TOTAL_SIZE should be positive")
        assertTrue(record.INPUT_SEGMENTS_NUM != null && Long.parseLong(record.INPUT_SEGMENTS_NUM.toString()) > 0,
                "INPUT_SEGMENTS_NUM should be positive")
        assertTrue(record.INPUT_VERSION_RANGE != null && record.INPUT_VERSION_RANGE.toString().length() > 0,
                "INPUT_VERSION_RANGE should be non-empty, got: " + record.INPUT_VERSION_RANGE)
        assertTrue(record.COMPACTION_SCORE != null && Long.parseLong(record.COMPACTION_SCORE.toString()) >= 0,
                "COMPACTION_SCORE should be non-negative")

        // The duplicate-key table has no deletes. Check the recorded merge against the tablet.
        assertEquals(record.INPUT_ROW_NUM, record.OUTPUT_ROW_NUM)
        assertEquals(record.INPUT_VERSION_RANGE, record.OUTPUT_VERSION)
        assertTrue(Long.parseLong(record.OUTPUT_SEGMENTS_NUM.toString()) > 0, "Expected data in the compaction output")
        def rowsets = tabletStatus().rowsets
        assertTrue(rowsets.any { it.startsWith("${record.OUTPUT_VERSION} ${record.OUTPUT_SEGMENTS_NUM} DATA ") },
                "Missing output for compaction ${record.COMPACTION_ID} on tablet ${tablet_id}: ${rowsets}")

        // Step 8: TRIGGER_METHOD check - manual triggered should show 'MANUAL'
        assertTrue(record.TRIGGER_METHOD != null && record.TRIGGER_METHOD.toString() == "MANUAL",
                "TRIGGER_METHOD should be MANUAL for manually triggered compaction, got: " + record.TRIGGER_METHOD)

        // Step 9: Filter test - WHERE tablet_id = X AND status = 'FINISHED'
        def filterResult = sql """
            SELECT COUNT(*) FROM information_schema.be_compaction_tasks
            WHERE TABLET_ID = ${tablet_id} AND STATUS = 'FINISHED'
        """
        logger.info("Filter result (tablet_id + status): " + filterResult)
        assertTrue(filterResult[0][0] > 0, "Expected at least one record matching filter")

        // Step 10: Non-existent tablet - WHERE tablet_id = 999999999 returns empty
        def emptyResult = sql """
            SELECT * FROM information_schema.be_compaction_tasks
            WHERE TABLET_ID = 999999999
        """
        logger.info("Non-existent tablet result: " + emptyResult.size())
        assertEquals(0, emptyResult.size())

    } finally {
        // Step 11: Cleanup
        try_sql("DROP TABLE IF EXISTS ${tableName} FORCE")
    }
}
