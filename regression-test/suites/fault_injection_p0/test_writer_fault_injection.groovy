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

import java.sql.SQLException

suite("test_writer_fault_injection", "nonConcurrent") {
    def originalMemtableOnSink = sql("show variables like 'enable_memtable_on_sink_node'")[0][1]
    sql "set enable_memtable_on_sink_node=false"
    try {
        sql """
            CREATE TABLE IF NOT EXISTS `test_writer_fault_injection_source` (
                `k0` boolean null comment "",
                `k1` tinyint(4) null comment "",
                `k2` smallint(6) null comment "",
                `k3` int(11) null comment "",
                `k4` bigint(20) null comment "",
                `k5` decimal(9, 3) null comment "",
                `k6` char(5) null comment "",
                `k10` date null comment "",
                `k11` datetime null comment "",
                `k7` varchar(20) null comment "",
                `k8` double max null comment "",
                `k9` float sum null comment "",
                `k12` string replace null comment "",
                `k13` largeint(40) replace null comment ""
            ) engine=olap
            DISTRIBUTED BY HASH(`k1`) BUCKETS 5 properties("replication_num" = "1")
            """
        sql """
            CREATE TABLE IF NOT EXISTS `test_writer_fault_injection_dest` (
                `k0` boolean null comment "",
                `k1` tinyint(4) null comment "",
                `k2` smallint(6) null comment "",
                `k3` int(11) null comment "",
                `k4` bigint(20) null comment "",
                `k5` decimal(9, 3) null comment "",
                `k6` char(5) null comment "",
                `k10` date null comment "",
                `k11` datetime null comment "",
                `k7` varchar(20) null comment "",
                `k8` double max null comment "",
                `k9` float sum null comment "",
                `k12` string replace_if_not_null null comment "",
                `k13` largeint(40) replace null comment ""
            ) engine=olap
            DISTRIBUTED BY HASH(`k1`) BUCKETS 5 properties("replication_num" = "1")
            """

        GetDebugPoint().clearDebugPointsForAllBEs()
        streamLoad {
            table "test_writer_fault_injection_source"
            db "regression_test_fault_injection_p0"
            set 'column_separator', ','
            file "baseall.txt"
        }

        def loadWithInjection = { injection, expectedMessages = [] ->
            try {
                GetDebugPoint().enableDebugPointForAllBEs(injection)
                test {
                    sql """insert into test_writer_fault_injection_dest
                           select * from test_writer_fault_injection_source where k1 <= 3"""
                    check { result, exception, startTime, endTime ->
                        assertTrue(exception instanceof SQLException,
                                "${injection}: expected INSERT to fail with a SQL error, got ${exception}")
                        logger.info("${injection}: ${exception.message}")
                        expectedMessages.each { expected ->
                            assertTrue(exception.message.contains(expected),
                                    "${injection}: expected '${expected}', got ${exception.message}")
                        }
                    }
                }
            } finally {
                sleep 1000 // wait some time for instance finish before disable injection
                GetDebugPoint().disableDebugPointForAllBEs(injection)
            }
        }

        // Both GC paths must propagate the injected cancellation reason to the client.
        def gcError = ["MEM_LIMIT_EXCEEDED", "injection_full_gc_fn"]
        loadWithInjection("VNodeChannel.close_wait_full_gc", gcError)
        loadWithInjection("VNodeChannel.try_send_and_fetch_status_full_gc", gcError)
        // Test VNodeChannel close_wait when cancelled
        loadWithInjection("VNodeChannel.close_wait.cancelled")
        // Test IndexChannel close_wait with timeout
        loadWithInjection("IndexChannel.close_wait.timeout")
        // Test VTabletWriter close with _close_status not ok
        loadWithInjection("VTabletWriter.close.close_status_not_ok")
        // Test IndexChannel check_each_node_channel_close with close_status not ok
        loadWithInjection("IndexChannel.check_each_node_channel_close.close_status_not_ok")
    } finally {
        sql "set enable_memtable_on_sink_node=${originalMemtableOnSink}"
    }
}
