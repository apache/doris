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
suite("test_nullable_apply_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists apply_state_input"
    sql "drop table if exists apply_state_dim"
    sql "drop table if exists apply_state_stored21"
    sql """
        create table apply_state_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    sql """
        create table apply_state_dim (k int not null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // Two input rows distinguish a valid state from a NULL-only state. A single
    // dimension row makes the scalar threshold 3 and matches only input k=2
    // when the subquery is correlated by dim.k = input.k + 1.
    sql "insert into apply_state_input values (1, 2), (2, null)"
    sql "insert into apply_state_dim values (3)"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table apply_state_stored21 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    for (int sinkVersion : [20, 19]) {
        sql "drop table if exists apply_state_sink_${sinkVersion}"
        setFeConfigTemporary(["be_exec_version": sinkVersion]) {
            sql """
                create table apply_state_sink_${sinkVersion} (
                    k int not null, was_null boolean replace not null, s agg_state<sum(bigint null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // This is the reported failure. Apply must expose the left COMBINE
            // producer before strict codec validation. Both keys are below 3.
            sql """
                insert into apply_state_sink_${sinkVersion}
                select q.k, false, q.s
                from (select k, sum_combine(v) s from apply_state_input group by k) q
                where q.k < (select max(k) from apply_state_dim)
            """
            // The right scalar result is NULL for k=1, so that row must be removed.
            // Key 12 retains an empty state, which is not an outer SQL NULL.
            sql """
                insert into apply_state_sink_${sinkVersion}
                select q.k + 10, q.s is null, q.s
                from (select k, sum_state(v) s from apply_state_input) q
                where q.k < (select max(d.k) from apply_state_dim d where d.k = q.k + 1)
            """
            // IF creates an outer SQL NULL for k=2. The forwarded target-codec
            // slot must remain NULL, so COALESCE still selects 7 for key 22.
            sql """
                insert into apply_state_sink_${sinkVersion}
                select q.k + 20, q.s is null, coalesce(q.s, sum_state(nullable(cast(7 as bigint))))
                from (select k, if(k = 2, null, sum_state(v)) s from apply_state_input) q
                where q.k < (select max(k) from apply_state_dim)
            """
            // A scalar subquery with no rows returns NULL. Neither input row may survive.
            sql """
                insert into apply_state_sink_${sinkVersion}
                select q.k + 30, false, q.s
                from (select k, sum_combine(v) s from apply_state_input group by k) q
                where q.k < (select k from apply_state_dim where k < 0)
            """
            // Other Apply forms forward the same left slots. IN and EXISTS keep
            // only k=2; NOT EXISTS keeps k=1. OR needs the mark result and keeps both.
            for (def filterCase : [
                [40, "q.k + 1 in (select k from apply_state_dim)"],
                [50, "exists (select 1 from apply_state_dim d where d.k = q.k + 1)"],
                [60, "not exists (select 1 from apply_state_dim d where d.k = q.k + 1)"],
                [70, "q.k = 1 or q.k + 1 in (select k from apply_state_dim)"]
            ]) {
                sql """
                    insert into apply_state_sink_${sinkVersion}
                    select q.k + ${filterCase[0]}, false, q.s
                    from (select k, sum_combine(v) s from apply_state_input group by k) q
                    where ${filterCase[1]}
                """
            }
            // A stored v21 slot has no raw-input producer to retarget. Apply must
            // not make its backward cast legal. Planning needs no stored rows.
            test {
                sql """
                    insert into apply_state_sink_${sinkVersion}
                    select q.k, false, q.s from apply_state_stored21 q
                    where q.k < (select max(k) from apply_state_dim)
                """
                exception "cannot cast"
            }
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                quickRunTest("stored_${sinkVersion}_${queryVersion}", """
                    select k, was_null, sum_finalize(s) from apply_state_sink_${sinkVersion} order by k
                """)
            }
        }
    }
}
