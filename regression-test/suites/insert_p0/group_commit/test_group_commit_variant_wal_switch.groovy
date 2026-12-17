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
import static java.util.concurrent.TimeUnit.SECONDS

suite("test_group_commit_variant_wal_switch", "nonConcurrent") {
    def backendIPs = [:]
    def backendHttpPorts = [:]
    getBackendIpHttpPort(backendIPs, backendHttpPorts)
    def backendId = backendIPs.keySet().first()
    String stopReplay = "WalTable.replay_wals.stop"
    String failCommit = "LoadBlockQueue._finish_group_commit_load.load_error"
    def debug = GetDebugPoint()
    setFeConfigTemporary([enable_variant_v2: false]) {
        sql "DROP TABLE IF EXISTS test_group_commit_variant_wal_switch"
        sql """CREATE TABLE test_group_commit_variant_wal_switch (id INT, v VARIANT)
               DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
               PROPERTIES ("replication_num"="1", "group_commit_interval_ms"="1000")"""
        def load = { String rows ->
            long txn
            streamLoad {
                table "test_group_commit_variant_wal_switch"
                directToBe backendIPs[backendId], backendHttpPorts[backendId] as int
                set "format", "json"
                set "read_json_by_line", "true"
                set "group_commit", "async_mode"
                unset "label"
                inputStream new ByteArrayInputStream(rows.getBytes("UTF-8"))
                check { result, exception, start, end ->
                    assertNull(exception)
                    def response = parseJson(result)
                    assertEquals("Success", response.Status)
                    txn = response.TxnId as long
                }
            }
            return txn
        }
        debug.enableDebugPointForAllBEs(stopReplay)
        try {
            debug.enableDebugPointForAllBEs(failCommit, [execute: 1])
            try {
                long oldTxn = load('{"id":1,"v":{"a":10}}\n{"id":2,"v":null}\n')
                Awaitility.await().atMost(30, SECONDS).until {
                    (sql_return_maparray("SHOW TRANSACTION WHERE ID = ${oldTxn}"))[0].TransactionStatus == "ABORTED"
                }
                assertEquals(0L, sql("SELECT COUNT(*) FROM test_group_commit_variant_wal_switch")[0][0])
            } finally {
                debug.disableDebugPointForAllBEs(failCommit)
            }
            setFeConfigTemporary([enable_variant_v2: true]) {
                long newTxn = load('{"id":3,"v":{"a":30}}\n')
                Awaitility.await().atMost(30, SECONDS).until {
                    (sql_return_maparray("SHOW TRANSACTION WHERE ID = ${newTxn}"))[0].TransactionStatus == "VISIBLE"
                }
                assertEquals([[3, 30]], sql("SELECT id, CAST(v['a'] AS INT) FROM test_group_commit_variant_wal_switch ORDER BY id"))
                debug.disableDebugPointForAllBEs(stopReplay)
                Awaitility.await().atMost(90, SECONDS).pollInterval(1, SECONDS).until {
                    sql("SELECT id, CAST(v['a'] AS INT), CAST(v IS NULL AS INT) FROM test_group_commit_variant_wal_switch ORDER BY id") ==
                            [[1, 10, 0], [2, null, 1], [3, 30, 0]]
                }
            }
        } finally {
            debug.disableDebugPointForAllBEs(stopReplay)
        }
    }
}
