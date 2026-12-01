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

// Table creation changes FE configuration. Run this suite alone.
suite("test_nullable_state_planner_boundaries", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists state_boundary_input"
    sql "drop table if exists state_boundary_sink19"
    sql "drop table if exists state_boundary_stored19"
    sql "drop table if exists state_boundary_sink20"
    sql "drop table if exists state_boundary_stored21"
    sql """
        create table state_boundary_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // Two equal rows detect lost DISTINCT semantics. One NULL row distinguishes
    // an empty aggregate state from the outer SQL NULL in the conditional case.
    sql "insert into state_boundary_input values (1, 2), (1, 2), (2, null)"
    setFeConfigTemporary(["be_exec_version": 19]) {
        sql """
            create table state_boundary_sink19 (
                k int not null, was_null boolean replace not null,
                s agg_state<sum(bigint null)> generic
            ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
        sql """
            create table state_boundary_stored19 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
        sql "insert into state_boundary_stored19 select k, sum_state(v) from state_boundary_input"
    }
    setFeConfigTemporary(["be_exec_version": 20]) {
        sql """
            create table state_boundary_sink20 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    setFeConfigTemporary(["be_exec_version": 21]) {
        // Inline the eligible CTE before checking the sink cast. Renamed columns
        // must still refer to the same STATE producer. Both input rows contribute.
        sql """
            with c(q, st) as (select k, sum_state(v) from state_boundary_input)
            insert into state_boundary_sink19 select q, false, st from c
        """
        // DISTINCT must keep its original keys. Key 11 contributes 2 once, not 4.
        sql """
            insert into state_boundary_sink19
            select distinct k + 10, false, sum_state(v) from state_boundary_input
        """
        // Preserve outer SQL NULL through DISTINCT. COALESCE selects 7 only for
        // key 22. Replacing that NULL with an empty state would lose the fallback.
        sql """
            insert into state_boundary_sink19
            select k + 20, s is null, coalesce(s, sum_state(nullable(cast(7 as bigint))))
            from (select distinct k, if(k = 2, null, sum_state(v)) s from state_boundary_input) d
        """
        sql """
            with c as (select k, sum_combine(v) s from state_boundary_input group by k)
            insert into state_boundary_sink19 select k + 30, false, s from c
        """
        // UNION selects common codec 21. The sink must retain the legal direct
        // 19-to-20 cast for stored bytes and retarget only the fresh producer.
        // Key 1 receives stored SUM 4 and two fresh values of 2, so its result is 8.
        sql """
            insert into state_boundary_sink20
            select k, s from state_boundary_stored19
            union all select k, sum_state(v) from state_boundary_input
        """
        sql """
            create table state_boundary_stored21 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
        // Stored v21 bytes have no raw input to retarget. All three boundaries
        // must still reject a backward copy. Planning needs no rows in this table.
        for (String statement : [
            "with c as (select k,s from state_boundary_stored21) insert into state_boundary_sink20 select k,s from c",
            "insert into state_boundary_sink20 select distinct k,s from state_boundary_stored21",
            "insert into state_boundary_sink20 select k,s from state_boundary_stored21 union all select k,sum_state(v) from state_boundary_input"
        ]) {
            test {
                sql statement
                exception "cannot cast"
            }
        }
    }
    for (int queryVersion : [19, 20, 21]) {
        setFeConfigTemporary(["be_exec_version": queryVersion]) {
            quickRunTest("old_sink_${queryVersion}", """
                select k, was_null, sum_finalize(s) from state_boundary_sink19 order by k
            """)
            quickRunTest("compatible_sink_${queryVersion}", """
                select k, sum_finalize(s) from state_boundary_sink20 order by k
            """)
        }
    }
}
