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

        // Results alone cannot detect a full scan. Both out-of-range extremes and
        // 2^32 must be discarded, even though truncating them could match probe keys.
        assertEquals([[6L, 6L]], query("=", "b.flag > 0"))
        def queryId = sql("select last_query_id()")[0][0]
        def profile = new ProfileAction(context).getProfile(queryId, ["KeyRanges:"])
        def keys = profile.readLines().find { it.contains("KeyRanges:") && it.contains("[7 : 7]") }
        assertNotNull(keys, "Expected point scan keys for the INT probe, query ${queryId}")
        assertEquals(5, keys.count("ScanKey="))
        [-2147483648L, -1L, 7L, 9321L, 2147483647L].each { id ->
            assertTrue(keys.contains("[${id} : ${id}]"), keys)
        }

        sql "set max_pushdown_conditions_per_column=2"
        assertEquals([[6L, 6L]], query("=", "b.flag > 0"))
        sql "set runtime_filter_type='BLOOM_FILTER'"
        assertEquals([[6L, 6L]], query("=", "b.flag > 0"))
    } finally {
        sql "drop table if exists ${probe}"
        sql "drop table if exists ${build}"
    }
}
