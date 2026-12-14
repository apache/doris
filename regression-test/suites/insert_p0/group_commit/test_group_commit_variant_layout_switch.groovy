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

suite("test_group_commit_variant_layout_switch", "nonConcurrent") {
    def backendIPs = [:]
    def backendHttpPorts = [:]
    getBackendIpHttpPort(backendIPs, backendHttpPorts)
    def backendId = backendIPs.keySet().first()
    String replayStop = "WalTable.replay_wals.stop"
    // A mixed transaction can eventually recover through WAL. Block that fallback so this
    // test proves that both original transactions commit successfully in each direction.
    GetDebugPoint().enableDebugPointForAllBEs(replayStop)
    try {
        for (boolean initiallyV2 : [false, true]) {
            setFeConfigTemporary([enable_variant_v2: initiallyV2]) {
                sql "DROP TABLE IF EXISTS test_group_commit_variant_layout_switch"
                // A table with a column of serialize type V2 needs enable_variant_v2 to stay true. Create a V1
                // column, whose execution follows the config, so the switch changes the execution of its loads.
                setFeConfigTemporary([enable_variant_v2: false]) {
                    // One bucket keeps both batches on the same tablet and exposes mixed appends.
                    sql """CREATE TABLE test_group_commit_variant_layout_switch (
                        id INT, v VARIANT, tail BIGINT
                    ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
                    PROPERTIES ("replication_num"="1", "group_commit_interval_ms"="10000",
                                "group_commit_data_bytes"="67108864")"""
                }
                def load = { String data ->
                    long txnId = 0
                    streamLoad {
                        table "test_group_commit_variant_layout_switch"
                        directToBe backendIPs[backendId], backendHttpPorts[backendId] as int
                        set "format", "json"
                        set "read_json_by_line", "true"
                        set "group_commit", "async_mode"
                        unset "label"
                        inputStream new ByteArrayInputStream(data.getBytes("UTF-8"))
                        time 10000
                        check { result, exception, startTime, endTime ->
                            assertNull(exception)
                            def response = parseJson(result)
                            assertEquals("Success", response.Status)
                            txnId = response.TxnId as long
                        }
                    }
                    return txnId
                }
                long before = load('{"id":1,"v":{"a":1,"arr":[1,null,3]},"tail":101}\n' +
                                   '{"id":2,"v":null,"tail":102}\n')
                setFeConfigTemporary([enable_variant_v2: !initiallyV2]) {
                    long after = load('{"id":3,"v":{"a":3,"obj":{"x":true}},"tail":103}\n' +
                                      '{"id":4,"v":{},"tail":104}\n')
                    assertNotEquals(before, after)
                    Awaitility.await().atMost(60, SECONDS).pollInterval(1, SECONDS).until {
                        return [before, after].every { txnId ->
                            def txn = sql_return_maparray "SHOW TRANSACTION WHERE ID = ${txnId}"
                            txn.size() == 1 && txn[0].TransactionStatus == "VISIBLE"
                        }
                    }
                    def projection = """SELECT id, CAST(v AS STRING), CAST(v['a'] AS INT),
                        v IS NULL, tail FROM test_group_commit_variant_layout_switch ORDER BY id"""
                    if (initiallyV2) {
                        qt_reverse projection
                    } else {
                        qt_forward projection
                    }
                }
            }
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllBEs(replayStop)
    }
}
