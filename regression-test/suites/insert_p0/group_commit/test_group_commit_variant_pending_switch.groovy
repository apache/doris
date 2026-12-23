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

suite("test_group_commit_variant_pending_switch", "nonConcurrent") {
    def backendIPs = [:]
    def backendHttpPorts = [:]
    getBackendIpHttpPort(backendIPs, backendHttpPorts)
    def backendId = backendIPs.keySet().first()
    def backend = (sql_return_maparray "SHOW BACKENDS").find { it.BackendId.toString() == backendId.toString() }
    def waitingTxn = new URL("http://${backend.Host}:${backend.BrpcPort}/vars/group_commit_test_waiting_txn")
    def point = "GroupCommitTable.wait_for_second_request"
    // A column of serialize type V1 executes as enable_variant_v2 says, so switching the config moves its
    // loads to another queue. A table with a column of serialize type V2 needs the config to stay true.
    for (def layouts : [[false, true], [true, false], [false, false], [true, true]]) {
        def (initiallyV2, nextV2) = layouts
        setFeConfigTemporary([enable_variant_v2: false]) {
            sql "DROP TABLE IF EXISTS test_group_commit_variant_pending_switch"
            sql """CREATE TABLE test_group_commit_variant_pending_switch (id INT, v VARIANT)
                   DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                   PROPERTIES ("replication_num"="1", "group_commit_interval_ms"="1000")"""
        }
        setFeConfigTemporary([enable_variant_v2: initiallyV2]) {
            def load = { int id ->
                def response
                streamLoad {
                    table "test_group_commit_variant_pending_switch"
                    directToBe backendIPs[backendId], backendHttpPorts[backendId] as int
                    set "format", "json"
                    set "group_commit", "async_mode"
                    unset "label"
                    inputStream new ByteArrayInputStream("""{"id":${id},"v":{"a":${id}}}""".getBytes("UTF-8"))
                    check { result, exception, start, end ->
                        assertNull(exception)
                        response = parseJson(result)
                        logger.info("load ${id}: ${response}")
                        assertEquals("Success", response.Status)
                    }
                }
                return response.TxnId
            }
            GetDebugPoint().enableDebugPointForAllBEs(point, [execute: 1])
            try {
                def first = thread { load(1) }
                Awaitility.await().atMost(20, SECONDS).ignoreExceptions().until {
                    waitingTxn.getText("UTF-8").contains("group_commit_test_waiting_txn")
                }
                setFeConfigTemporary([enable_variant_v2: nextV2]) {
                    def secondTxn = load(2)
                    def firstTxn = first.get(30, SECONDS)
                    if (initiallyV2 == nextV2) {
                        assertEquals(firstTxn, secondTxn)
                    } else {
                        assertNotEquals(firstTxn, secondTxn)
                    }
                    Awaitility.await().atMost(30, SECONDS).until {
                        sql("SELECT id, CAST(v['a'] AS INT) FROM test_group_commit_variant_pending_switch ORDER BY id") == [[1,1],[2,2]]
                    }
                }
            } finally {
                GetDebugPoint().disableDebugPointForAllBEs(point)
            }
        }
    }
}
