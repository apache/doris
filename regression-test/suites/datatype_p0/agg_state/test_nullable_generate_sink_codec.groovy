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
suite("test_nullable_generate_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists generate_state_input"
    sql "drop table if exists generate_state_stored21"
    sql """
        create table generate_state_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // Two rows cover a valid value and a NULL-only state. Each generator emits
    // 'a' and 'b', so SUM_MERGE must see 2 + 2 for key 1, not just one value of 2.
    sql "insert into generate_state_input values (1, 2), (2, null)"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table generate_state_stored21 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    for (int sinkVersion : [19, 20]) {
        sql "drop table if exists generate_state_sink_${sinkVersion}"
        setFeConfigTemporary(["be_exec_version": sinkVersion]) {
            sql """
                create table generate_state_sink_${sinkVersion} (
                    k int not null, part varchar(1) null, was_null boolean replace not null,
                    s agg_state<sum(bigint null)> generic
                ) aggregate key(k, part) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // Keep the generated column in the sink key. Its values and row count
            // must stay unchanged when the forwarded state uses the older codec.
            sql """
                insert into generate_state_sink_${sinkVersion}
                select q.k, x, false, q.s
                from (select k, sum_state(v) s from generate_state_input) q
                lateral view explode_split('a,b', ',') lv as x
            """
            sql """
                insert into generate_state_sink_${sinkVersion}
                select q.k + 10, x, false, q.s
                from (select k, sum_combine(v) s from generate_state_input group by k) q
                lateral view explode_split('a,b', ',') lv as x
            """
            // The NULL-only state above is not SQL NULL. This IF deliberately
            // produces SQL NULL for key 2. COALESCE must use 7 in each generated row.
            sql """
                insert into generate_state_sink_${sinkVersion}
                select q.k + 20, x, q.s is null, coalesce(q.s, sum_state(nullable(cast(7 as bigint))))
                from (select k, if(k = 2, null, sum_state(v)) s from generate_state_input) q
                lateral view explode_split('a,b', ',') lv as x
            """
            // A normal empty generator emits no rows. Its outer form emits one
            // row with x=NULL and retains the child state, including its NULL flag.
            for (String suffix : ["", "_outer"]) {
                int keyOffset = suffix.isEmpty() ? 30 : 40
                sql """
                    insert into generate_state_sink_${sinkVersion}
                    select q.k + ${keyOffset}, x, false, q.s
                    from (select k, sum_state(v) s from generate_state_input) q
                    lateral view explode_split${suffix}(cast(null as string), ',') lv as x
                """
            }
            // A stored v21 slot has no raw-input producer. Generate must not
            // make this backward cast legal. Planning needs no stored rows.
            test {
                sql """
                    insert into generate_state_sink_${sinkVersion}
                    select q.k, x, false, q.s from generate_state_stored21 q
                    lateral view explode_split('a,b', ',') lv as x
                """
                exception "cannot cast"
            }
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                quickRunTest("rows_${sinkVersion}_${queryVersion}", """
                    select k, part, was_null, sum_finalize(s)
                    from generate_state_sink_${sinkVersion} order by k, part
                """)
                quickRunTest("merged_${sinkVersion}_${queryVersion}", """
                    select k, count(*), sum_merge(s)
                    from generate_state_sink_${sinkVersion} group by k order by k
                """)
            }
        }
    }
}
