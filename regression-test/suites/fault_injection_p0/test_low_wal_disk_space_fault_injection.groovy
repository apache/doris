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

suite("test_low_wal_disk_space_fault_injection","nonConcurrent") {


    def tableName = "wal_test"
    sql """ DROP TABLE IF EXISTS ${tableName} """

    sql """
        CREATE TABLE IF NOT EXISTS ${tableName} (
            `k` int ,
            `v` int ,
        ) engine=olap
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(`k`) 
        BUCKETS 32 
        properties("replication_num" = "1")
        """

    GetDebugPoint().clearDebugPointsForAllBEs()

    sql """ set group_commit = async_mode; """
        try {
            GetDebugPoint().enableDebugPointForAllBEs("GroupCommitBlockSink._add_blocks.return_sync_mode")
                def t1 = []
                for (int i = 0; i < 20; i++) {
                    t1.add(Thread.startDaemon {
                        streamLoad {
                            table "${tableName}1"

                            set 'column_separator', ','
                            set 'compress_type', 'GZ'
                            set 'format', 'csv'
                            set 'group_commit', 'async_mode'
                            unset 'label'

                            file 'test_low_wal_disk_space_fault_injection.csv.gz'
                            time 600000 
                        }
                    })
                }
                t1.join()
        } catch (Exception e) {
            logger.info(e.getMessage())
            // make sure there is no exception.
            assertFalse(true)
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs("GroupCommitBlockSink._add_blocks.return_sync_mode")
        }

    // Both explicit sync and an async load downgraded to sync must see the commit error.
    def lowSpace = "LoadBlockQueue.has_enough_wal_disk_space.low_space"
    def finish = "LoadBlockQueue._finish_group_commit_load"
    [["sync_mode", "err_st"], ["async_mode", "commit_success_and_rpc_error"]].each { mode, fault ->
        try {
            GetDebugPoint().enableDebugPointForAllBEs(lowSpace)
            GetDebugPoint().enableDebugPointForAllBEs("${finish}.${fault}")
            streamLoad {
                table tableName
                set 'column_separator', ','
                set 'group_commit', mode
                unset 'label'
                inputText "1,2"
                check { result, exception, startTime, endTime ->
                    if (exception != null) {
                        throw exception
                    }
                    def json = parseJson(result)
                    assertEquals("Fail", json.Status)
                    assertTrue(json.Message.contains(fault), result)
                }
            }
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs("${finish}.${fault}")
            GetDebugPoint().disableDebugPointForAllBEs(lowSpace)
        }
    }
}
