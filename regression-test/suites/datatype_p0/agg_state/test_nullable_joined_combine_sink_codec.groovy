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
suite("test_nullable_joined_combine_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists joined_combine_input"
    sql "drop table if exists joined_combine_dim"
    sql "drop table if exists joined_combine_sink"
    sql """
        create table joined_combine_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    sql """
        create table joined_combine_dim (k int not null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // These five input rows distinguish three results: a valid state, an empty
    // non-NULL state, and an outer SQL NULL from an unmatched join row.
    sql "insert into joined_combine_input values (1, 2), (2, null)"
    sql "insert into joined_combine_dim values (1), (2), (3)"
    setFeConfigTemporary(["be_exec_version": 19]) {
        sql """
            create table joined_combine_sink (
                k int not null, was_null boolean replace not null, s agg_state<sum(bigint null)> generic
            ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    setFeConfigTemporary(["be_exec_version": 21]) {
        // The direct INNER JOIN is the reported trigger. The projection above JOIN
        // must reach the COMBINE producer in its left child before cast validation.
        sql """
            insert into joined_combine_sink
            select a.k, a.s is null, a.s
            from (select k, sum_combine(v) s from joined_combine_input group by k) a
            join joined_combine_dim d on a.k = d.k
        """
        // IF and CASE add another projection above JOIN. COALESCE supplies a stored
        // state only for an outer SQL NULL. It must not replace an empty state.
        def wrappers = ["a.s", "if(d.k > 0, a.s, null)", "case when d.k > 0 then a.s end"]
        wrappers.eachWithIndex { expression, index ->
            sql """
                insert into joined_combine_sink
                select k + ${(index + 1) * 10}, s is null,
                       coalesce(s, sum_state(nullable(cast(7 as bigint))))
                from (
                    select d.k, ${expression} s from joined_combine_dim d
                    left join (select k, sum_combine(v) s from joined_combine_input group by k) a
                    on a.k = d.k order by d.k limit 3
                ) j
            """
        }
    }
    for (int version : [19, 21]) {
        setFeConfigTemporary(["be_exec_version": version]) {
            // Matched groups finalize to 2 and NULL. Only the unmatched row selects 7
            // and has was_null=true. Stored AGG_STATE columns themselves are NOT NULL.
            quickRunTest("joined_values_${version}", """
                select k, was_null, sum_finalize(s) from joined_combine_sink order by k
            """, true)
        }
    }
}
