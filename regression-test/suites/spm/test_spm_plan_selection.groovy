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

suite("test_spm_plan_selection", "spm") {
    sql "SET enable_spm_rewrite=true"
    sql "SET enable_sql_cache=false"
    sql "DROP TABLE IF EXISTS spm_plan_selection"
    sql """CREATE TABLE spm_plan_selection(k INT NULL, d DECIMAL(30,10))
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
           PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO spm_plan_selection VALUES (1,1),(2,2)"

    String plain = "SELECT sum(k+1) AS n FROM spm_plan_selection WHERE k=1 OR 1=0"
    def withHint = { setting -> plain.replace("SELECT", "SELECT /*+ SET_VAR(${setting}) */") }
    def withBaseline = { String query, Closure check ->
        def id = sql("""CREATE SESSION BASELINE PLAN "${query}" """)[0][0]
        try {
            def plan = sql("SHOW BASELINE PLANS WHERE id=${id}")[0][4].toString()
            assertTrue(plan.startsWith("/* SPM_FREEZE_V1 */"), plan)
            check(id)
        } finally {
            sql "DROP BASELINE PLAN ${id}"
        }
    }

    // Changing the disjunction to TRUE removes the filter in the caller. The frozen SQL
    // still filters out NULL keys, so its memo can satisfy a group absent from the caller.
    String grouped = withHint("required_group_ids='5'")
    withBaseline(grouped) {
        String changed = grouped.replace("1=0", "1=1")
        test {
            sql changed
            exception "Required group IDs not found in memo"
        }
        assertFalse(sql("EXPLAIN ${grouped}").toString().contains("SPM baseline hit:"))
    }
    String ranked = withHint("nth_optimized_plan=2")
    withBaseline(ranked) {
        assertFalse(sql("EXPLAIN ${ranked}").toString().contains("SPM baseline hit:"))
    }

    withBaseline(plain) { id ->
        try {
            sql "SET required_group_ids='1'"
            assertFalse(sql("EXPLAIN ${plain}").toString().contains("SPM baseline hit:"))
            sql "SET required_group_ids=''"
            sql "SET nth_optimized_plan=2"
            assertFalse(sql("EXPLAIN ${plain}").toString().contains("SPM baseline hit:"))
        } finally {
            sql "SET required_group_ids=''"
            sql "SET nth_optimized_plan=1"
        }
        assertTrue(sql("EXPLAIN ${plain}").toString().contains("SPM baseline hit: id=${id},"))
    }
}
