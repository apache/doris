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

import org.apache.doris.regression.action.ProfileAction

suite("test_integer_cast_in_rf") {
    def probe = "rf_widen_probe"
    def build = "rf_widen_build"
    sql "set disable_join_reorder=true"
    sql "set enable_runtime_filter_prune=false"
    sql "set runtime_filter_wait_infinitely=true"
    sql "set runtime_filter_type='IN_OR_BLOOM_FILTER'"
    sql "set runtime_filter_max_in_num=100"
    sql "set parallel_pipeline_task_num=1"
    sql "set enable_sql_cache=false"
    sql "set enable_condition_cache=false"
    sql "set enable_profile=true"
    sql "set profile_level=2"

    sql "drop table if exists ${probe}"
    sql "drop table if exists ${build}"
    try {
        sql """
            create table ${probe} (id int null, v int) duplicate key(id)
            distributed by hash(id) buckets 1 properties("replication_num"="1")
        """
        sql """
            create table ${build} (id bigint null, flag int) duplicate key(id)
            distributed by hash(id) buckets 1 properties("replication_num"="1")
        """
        sql "insert into ${probe} select number,1 from numbers('number'='10000')"
        sql "insert into ${probe} values (null,1),(-2147483648,1),(-1,1),(2147483647,1)"
        sql """insert into ${build} values (null,1),(-2147483648,1),(-1,1),(7,1),(7,1),
                (9321,1),(2147483647,1),(-2147483649,2),(2147483648,2),(4294967296,2)"""
        sql "sync"

        def query = { String op, String condition ->
            sql """select count(*), sum(p.v) from ${probe} p join [broadcast] ${build} b
                   on p.id ${op} b.id where ${condition}"""
        }
        assertEquals([[7L, 7L]], query("<=>", "b.flag = 1"))
        assertEquals([[0L, null]], query("=", "b.flag = 2"))
        assertEquals([[3L, 3L]], query("=", "b.flag > 0 and p.id between 0 and 9999"))

        def probeKeys = { String filterType ->
            assertEquals([[6L, 6L]], query("=", "b.flag > 0"))
            def queryId = sql("select last_query_id()")[0][0]
            def profile = new ProfileAction(context).getProfile(queryId, ["KeyRanges:", "Info: Consumer:"])
            // The BIGINT build scan has its own full range. Inspect only the INT probe.
            def scan = profile.split(/OLAP_SCAN_OPERATOR\(/).find {
                it.contains("KeyRanges:") && it.readLines().first().contains("table_name=${probe}(")
            }
            assertNotNull(scan, "Missing probe scan for query ${queryId}")
            def consumer = scan.readLines().find { it.contains("Info: Consumer:") }
            assertNotNull(consumer, "Missing runtime filter for query ${queryId}")
            assertTrue(consumer.contains("type: ${filterType},") && consumer.contains("state: APPLIED"),
                    "Expected ${filterType} for query ${queryId}, got ${consumer}")
            def ranges = scan.readLines().find { it.contains("KeyRanges:") }
            return ranges.split("KeyRanges:", 2)[1].trim()
        }

        // Eight distinct non-null build values meet the limit. Three are outside INT.
        sql "set max_pushdown_conditions_per_column=8"
        def keys = probeKeys("IN_OR_BLOOM_FILTER(IN_FILTER)")
        assertEquals(5, keys.count("ScanKey="), keys)
        [-2147483648L, -1L, 7L, 9321L, 2147483647L].each { id ->
            assertTrue(keys.contains("[${id} : ${id}]"), keys)
        }

        // Check the original set size, before discarding out-of-range keys.
        def fullRange = "ScanKeys:ScanKey=[null : 2147483647]"
        sql "set max_pushdown_conditions_per_column=7"
        assertEquals(fullRange, probeKeys("IN_OR_BLOOM_FILTER(IN_FILTER)"))

        // Make pushdown eligible again so only the Bloom representation prevents point keys.
        sql "set max_pushdown_conditions_per_column=8"
        sql "set runtime_filter_max_in_num=2"
        assertEquals(fullRange, probeKeys("IN_OR_BLOOM_FILTER(BLOOM_FILTER)"))

        sql "set runtime_filter_max_in_num=100"
        sql "set runtime_filter_type='BLOOM_FILTER'"
        assertEquals(fullRange, probeKeys("BLOOM_FILTER"))
    } finally {
        sql "drop table if exists ${probe}"
        sql "drop table if exists ${build}"
    }
}
