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
suite("test_nullable_grouping_sets_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists codec_grouping_sets_input"
    sql "drop table if exists codec_grouping_sets_stored21"
    sql """
        create table codec_grouping_sets_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // One valid value and one NULL are enough to distinguish value and empty states.
    sql "insert into codec_grouping_sets_input values (1, 2), (2, null)"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table codec_grouping_sets_stored21 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    for (int sinkVersion : [20, 19]) {
        sql "drop table if exists codec_grouping_sets_sink_${sinkVersion}"
        setFeConfigTemporary(["be_exec_version": sinkVersion]) {
            sql """
                create table codec_grouping_sets_sink_${sinkVersion} (
                    k int not null, n bigint sum not null, was_null boolean replace not null,
                    s agg_state<sum(bigint null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // Two state values produce two detail groups. The grand-total key is
            // SQL NULL, so its fallback must be 7 rather than any input state.
            for (def groupingCase : [
                [0, "grouping sets ((s), ())"],
                [10, "grouping sets ((s), (s), ())"],
                [20, "rollup(s)"],
                [30, "cube(s)"]
            ]) {
                sql """
                    insert into codec_grouping_sets_sink_${sinkVersion}
                    select grouping(s) + ${groupingCase[0]}, 1, s is null,
                           coalesce(s, sum_state(nullable(cast(7 as bigint))))
                    from (select sum_state(v) s from codec_grouping_sets_input) q
                    group by ${groupingCase[1]}
                """
            }
            // A stored-state CAST is valid at this boundary. Keep the source rows unchanged.
            sql """explain
                insert into codec_grouping_sets_sink_${sinkVersion}
                select grouping(s), 1, s is null,
                       coalesce(s, sum_state(nullable(cast(7 as bigint))))
                from codec_grouping_sets_stored21 group by grouping sets ((s), ())
            """
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                quickRunTest("stored_${sinkVersion}_${queryVersion}", """
                    select k, n, was_null, sum_finalize(s) from codec_grouping_sets_sink_${sinkVersion} order by k
                """)
            }
        }
    }
}
