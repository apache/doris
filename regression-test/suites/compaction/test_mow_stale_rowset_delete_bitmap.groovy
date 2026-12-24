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

import java.util.concurrent.atomic.AtomicBoolean;

// when move rowsets from stale to unused, the delete bitmap are not deleted
// when delete unused rowsets, the delete bitmap are deleted

suite("test_mow_stale_rowset_delete_bitmap", "nonConcurrent") {
    def testTable = "test_mow_stale_rowset_delete_bitmap"
    def backendId_to_backendIP = [:]
    def backendId_to_backendHttpPort = [:]
    def originalParams = [:]
    getBackendIpHttpPort(backendId_to_backendIP, backendId_to_backendHttpPort);

    def triggerCompaction = { tablet ->
        def compact_type = "cumulative"
        String tablet_id = tablet.TabletId
        String trigger_backend_id = tablet.BackendId
        def be_host = backendId_to_backendIP[trigger_backend_id]
        def be_http_port = backendId_to_backendHttpPort[trigger_backend_id]
        if (compact_type == "cumulative") {
            def (code_1, out_1, err_1) = be_run_cumulative_compaction(be_host, be_http_port, tablet_id)
            logger.info("Run compaction: code=" + code_1 + ", out=" + out_1 + ", err=" + err_1)
            assertEquals(code_1, 0)
            return out_1
        } else if (compact_type == "full") {
            def (code_2, out_2, err_2) = be_run_full_compaction(be_host, be_http_port, tablet_id)
            logger.info("Run compaction: code=" + code_2 + ", out=" + out_2 + ", err=" + err_2)
            assertEquals(code_2, 0)
            return out_2
        } else {
            assertFalse(True)
        }
    }

    def getTabletStatus = { tablet ->
        String tablet_id = tablet.TabletId
        String trigger_backend_id = tablet.BackendId
        def be_host = backendId_to_backendIP[trigger_backend_id]
        def be_http_port = backendId_to_backendHttpPort[trigger_backend_id]
        def (code, out) = be_show_tablet_status(be_host, be_http_port, tablet_id.toString())
        logger.info("Get tablet status:  =" + code + ", out=" + out)
        assertEquals(code, 0)
        def tabletStatus = parseJson(out.trim())
        return tabletStatus
    }

    def waitForCompaction = { tablet ->
        String tablet_id = tablet.TabletId
        String trigger_backend_id = tablet.BackendId
        def be_host = backendId_to_backendIP[trigger_backend_id]
        def be_http_port = backendId_to_backendHttpPort[trigger_backend_id]
        def running = true
        do {
            Thread.sleep(1000)
            def (code, out) = be_get_compaction_status(be_host, be_http_port, tablet_id.toString())
            logger.info("Get compaction status: code=" + code + ", out=" + out)
            assertEquals(code, 0)
            def compactionStatus = parseJson(out.trim())
            assertEquals("success", compactionStatus.status.toLowerCase())
            running = compactionStatus.run_status
        } while (running)
    }

    def getLocalDeleteBitmapStatus = { tablet ->
        String tablet_id = tablet.TabletId
        String trigger_backend_id = tablet.BackendId
        def be_host = backendId_to_backendIP[trigger_backend_id]
        def be_http_port = backendId_to_backendHttpPort[trigger_backend_id]
        return be_get_delete_bitmap(be_host, be_http_port, tablet_id, "local", true)
    }

    AtomicBoolean query_result = new AtomicBoolean(true)
    def query = {
        logger.info("query start")
        def results = sql_return_maparray """ select * from ${testTable}; """
        logger.info("query result: " + results)
        Set<String> keys = new HashSet<>()
        for (final def result in results) {
            if (keys.contains(result.k)) {
                logger.info("find duplicate key: " + result.k)
                query_result.set(false)
                break
            }
            keys.add(result.k)
        }
        logger.info("query finish. query_result: " + query_result.get())
    }

    sql """ DROP TABLE IF EXISTS ${testTable} """
    sql """
        create table ${testTable} (`k` int NOT NULL, `v` int NOT NULL)
        UNIQUE KEY(`k`)
        DISTRIBUTED BY HASH(`k`) BUCKETS 1
        PROPERTIES (
            "enable_unique_key_merge_on_write" = "true",
            "replication_allocation" = "tag.location.default: 1",
            "disable_auto_compaction" = "true"
        );
    """

    def tablets = sql_return_maparray """ show tablets from ${testTable}; """
    logger.info("tablets: " + tablets)
    def tablet = tablets[0]

    try {
        GetDebugPoint().clearDebugPointsForAllBEs()
        originalParams["tablet_rowset_stale_sweep_time_sec"] = get_be_param("tablet_rowset_stale_sweep_time_sec")
        set_be_param("tablet_rowset_stale_sweep_time_sec", "0")

        // write some data
        sql """ INSERT INTO ${testTable} VALUES (1,99); """
        sql """ INSERT INTO ${testTable} VALUES (2,99); """
        sql """ INSERT INTO ${testTable} VALUES (3,99); """
        sql """ INSERT INTO ${testTable} VALUES (4,99),(5,0); """
        sql """ INSERT INTO ${testTable} VALUES (5,99); """
        sql "sync"
        getTabletStatus(tablet)
        getLocalDeleteBitmapStatus(tablet)

        // trigger and block one query
        GetDebugPoint().enableDebugPointForAllBEs("NewOlapScanner::_init_tablet_reader_params.block")
        Thread query_thread = new Thread(() -> query())
        query_thread.start()
        sleep(100)

        // trigger compaction
        GetDebugPoint().enableDebugPointForAllBEs("CumulativeCompaction.modify_rowsets.delete_expired_stale_rowset")
        GetDebugPoint().enableDebugPointForAllBEs("Tablet.delete_expired_stale_rowset.start_delete_unused_rowset")
        assertTrue(triggerCompaction(tablet).contains("Success"))
        waitForCompaction(tablet)
        // wait for stale rowsets are deleted
        for (int i = 0; i < 10; i++) {
            def tablet_status = getTabletStatus(tablet)
            if (tablet_status["rowsets"].size() <= 2 && tablet_status["stale_rowsets"].size() == 0) {
                break
            }
            sleep(200)
        }
        getLocalDeleteBitmapStatus(tablet)

        // unblock the query
        GetDebugPoint().disableDebugPointForAllBEs("NewOlapScanner::_init_tablet_reader_params.block")
        query_thread.join()
        assertTrue(query_result.get(), "found duplicated keys")

        // wait for delete bitmap of unused rowsets are deleted
        GetDebugPoint().enableDebugPointForAllBEs("DeleteBitmapAction._handle_show_local_delete_bitmap_count.vacuum_stale_rowsets") // cloud
        GetDebugPoint().enableDebugPointForAllBEs("DeleteBitmapAction._handle_show_local_delete_bitmap_count.start_delete_unused_rowset") // local
        for (int i = 0; i < 20; i++) {
            def local_delete_bitmap_status = getLocalDeleteBitmapStatus(tablet)
            if (local_delete_bitmap_status["delete_bitmap_count"] == 0) {
                break
            }
            sleep(100)
        }
    } finally {
        set_original_be_param("tablet_rowset_stale_sweep_time_sec", originalParams["tablet_rowset_stale_sweep_time_sec"])
        GetDebugPoint().clearDebugPointsForAllBEs()
    }
}
