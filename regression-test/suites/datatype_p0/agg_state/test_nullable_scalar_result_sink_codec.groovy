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

// Table codec changes require exclusive FE configuration access.
suite("test_nullable_scalar_result_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists codec_scalar_result_input"
    sql "drop table if exists codec_scalar_result_stored21"
    sql """
        create table codec_scalar_result_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // One valid value and one NULL are enough to distinguish value and empty states.
    sql "insert into codec_scalar_result_input values (1, 2), (2, null)"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table codec_scalar_result_stored21 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    for (int sinkVersion : [20, 19]) {
        sql "drop table if exists codec_scalar_result_sink_${sinkVersion}"
        setFeConfigTemporary(["be_exec_version": sinkVersion]) {
            sql """
                create table codec_scalar_result_sink_${sinkVersion} (
                    k int not null, n bigint sum not null, was_null boolean replace not null,
                    s agg_state<sum(bigint null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // LIMIT keeps the reported scalar shape. k=1 selects one known value.
            sql """
                insert into codec_scalar_result_sink_${sinkVersion}
                select d.k, 1, false, coalesce(
                    (select sum_state(v) from codec_scalar_result_input where k = 1 limit 1),
                    sum_state(nullable(cast(0 as bigint))))
                from codec_scalar_result_input d where d.k = 1
            """
            // A NULL-only state is not SQL NULL. An empty subquery is SQL NULL.
            // Read both the original result and the converted result from one Apply.
            for (def scalarCase : [[10, "k = 2"], [20, "k < 0"]]) {
                sql """
                    insert into codec_scalar_result_sink_${sinkVersion}
                    select k + ${scalarCase[0]}, 1, s is null,
                           coalesce(s, sum_state(nullable(cast(7 as bigint))))
                    from (select d.k,
                        (select sum_state(v) from codec_scalar_result_input
                         where ${scalarCase[1]} limit 1) s
                        from codec_scalar_result_input d where d.k = 1) q
                """
            }
            // Correlated scalar results must retain their row check and NULL extension.
            for (int delta : [0, 100]) {
                sql """
                    insert into codec_scalar_result_sink_${sinkVersion}
                    select k + 30 + ${delta}, 1, s is null,
                           coalesce(s, sum_state(nullable(cast(7 as bigint))))
                    from (select d.k,
                        (select sum_state(v) from codec_scalar_result_input i where i.k = d.k + ${delta}) s
                        from codec_scalar_result_input d where d.k = 1) q
                """
            }
            // Extra internal codec outputs must not permit a multi-column SQL subquery.
            test {
                sql "select (select k, v from codec_scalar_result_input limit 1)"
                exception "Multiple columns returned by subquery"
            }
            // Keeping more internal outputs must not remove the scalar row check.
            test {
                sql """
                    insert into codec_scalar_result_sink_${sinkVersion}
                    select d.k, 1, false, coalesce(
                        (select sum_state(v) from codec_scalar_result_input),
                        sum_state(nullable(cast(0 as bigint))))
                    from codec_scalar_result_input d where d.k = 1
                """
                exception "Expected EQ 1"
            }
            test {
                sql """
                    insert into codec_scalar_result_sink_${sinkVersion}
                    select d.k, 1, false, coalesce(
                        (select sum_state(i.v) from codec_scalar_result_input i
                         where if(i.k = 2, 1, i.k) = d.k),
                        sum_state(nullable(cast(0 as bigint))))
                    from codec_scalar_result_input d where d.k = 1
                """
                exception "correlate scalar subquery must return only 1 row"
            }
            test {
                sql """
                    insert into codec_scalar_result_sink_${sinkVersion}
                    select d.k, 1, false, coalesce(
                        (select s from codec_scalar_result_stored21 limit 1),
                        sum_state(nullable(cast(0 as bigint))))
                    from codec_scalar_result_input d where d.k = 1
                """
                exception "cannot cast"
            }
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                quickRunTest("stored_${sinkVersion}_${queryVersion}", """
                    select k, n, was_null, sum_finalize(s) from codec_scalar_result_sink_${sinkVersion} order by k
                """)
            }
        }
    }
}
