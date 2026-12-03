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

// Two source rows are enough: one state stores 1 at version 18, the other
// stores 2 at version 21. All tested expressions read slots from these tables.
suite("test_nullable_pre19_stored_sum", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_sum_old18"
    sql "drop table if exists nullable_sum_new21"
    setFeConfigTemporary(["be_exec_version": 18]) {
        sql """create table nullable_sum_old18 (
            k int not null, s agg_state<sum(bigint null)> generic
        ) aggregate key(k) distributed by hash(k) buckets 1
        properties("replication_num"="1")"""
        sql "insert into nullable_sum_old18 values (1,sum_state(nullable(cast(1 as bigint))))"
    }
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """create table nullable_sum_new21 (
            k int not null, s agg_state<sum(bigint null)> generic
        ) aggregate key(k) distributed by hash(k) buckets 1
        properties("replication_num"="1")"""
        sql "insert into nullable_sum_new21 values (1,sum_state(nullable(cast(2 as bigint))))"
        // Both input orders must choose version 21. The merged value is 1 + 2.
        order_qt_union """select sum_merge(s) from (
            select s from nullable_sum_old18 union all select s from nullable_sum_new21
        ) u"""
        order_qt_union_reverse """select sum_merge(s) from (
            select s from nullable_sum_new21 union all select s from nullable_sum_old18
        ) u"""
        // The equality is true. The first CASE selects 1, and the second selects 2.
        // The third expression keeps outer SQL NULL separate from an empty state.
        order_qt_case """select
            sum_finalize(case when o.k=n.k then o.s else n.s end),
            sum_finalize(case when o.k=n.k then n.s else o.s end),
            (case when o.k=n.k then cast(null as agg_state<sum(bigint null)>) else o.s end) is null
            from nullable_sum_old18 o cross join nullable_sum_new21 n"""
        order_qt_cast """select sum_finalize(cast(s as agg_state<sum(bigint null)>))
            from nullable_sum_old18"""
        // Copy a stored value through strict sink coercion. A new key prevents
        // storage aggregation from hiding a wrong value behind the existing row.
        sql "insert into nullable_sum_new21 select k+1,s from nullable_sum_old18"
        qt_copy "select k,sum_finalize(s) from nullable_sum_new21 order by k"
        sql "insert into nullable_sum_old18 select k+2,s from nullable_sum_new21 where k=1"
        qt_copy_reverse "select k,sum_finalize(s) from nullable_sum_old18 order by k"
    }
}
