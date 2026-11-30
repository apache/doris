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

// Table creation changes FE configuration. Do not run this suite concurrently.
suite("test_nullable_state_union_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists state_union_old"
    sql "drop table if exists state_union_new"
    setFeConfigTemporary(["be_exec_version": 20]) {
        sql """
            create table state_union_old (k int, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
        sql "insert into state_union_old values (1, sum_state(nullable(cast(2 as bigint))))"
    }
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table state_union_new (k int, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
        sql "insert into state_union_new values (1, sum_state(nullable(cast(3 as bigint))))"
        // A join cannot make a stored version 21 state safe for an old sink. Unlike
        // COMBINE, this slot has no raw-input producer that can emit version 20.
        test {
            sql """
                insert into state_union_old select a.k, a.s from state_union_new a
                join state_union_old d on a.k = d.k
            """
            exception "cannot cast agg_state"
        }
        // One state per table is enough. Both coercion modes must choose version 21,
        // regardless of input order. The old state contributes 2; the new state contributes 3.
        for (boolean mode : [false, true]) {
            setGlobalVarTemporary([enable_new_type_coercion_behavior: mode]) {
                quickRunTest("old_first_${mode}", """
                    select sum_merge(s) from (
                        select s from state_union_old union all select s from state_union_new
                    ) u order by 1
                """)
                // Conditional value branches also use common-type inference. They
                // must keep the chosen old value (2) and new value (3) readable.
                quickRunTest("conditional_${mode}", """
                    select sum_finalize(if(a.k = 1, a.s, b.s)),
                           sum_finalize(case when a.k = 2 then a.s else b.s end),
                           sum_finalize(coalesce(if(a.k = 1, null, a.s), b.s))
                    from state_union_old a cross join state_union_new b order by 1
                """)
                quickRunTest("new_first_${mode}", """
                    select sum_merge(s) from (
                        select s from state_union_new union all select s from state_union_old
                    ) u order by 1
                """)
            }
        }
    }
}
