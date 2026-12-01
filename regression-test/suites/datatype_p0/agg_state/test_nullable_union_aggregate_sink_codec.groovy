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
suite("test_nullable_union_aggregate_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists codec_union_aggregate_input"
    sql "drop table if exists codec_union_aggregate_stored21"
    sql """
        create table codec_union_aggregate_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // One valid value and one NULL are enough to distinguish value and empty states.
    sql "insert into codec_union_aggregate_input values (1, 2), (2, null)"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table codec_union_aggregate_stored21 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    for (int sinkVersion : [20, 19]) {
        sql "drop table if exists codec_union_aggregate_sink_${sinkVersion}"
        setFeConfigTemporary(["be_exec_version": sinkVersion]) {
            sql """
                create table codec_union_aggregate_sink_${sinkVersion} (
                    k int not null, n bigint sum not null, was_null boolean replace not null,
                    s agg_state<sum(bigint null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // UNION must retain its aggregate operation and select the target codec
            // at the raw STATE producer. The second group contains only NULL.
            sql """
                insert into codec_union_aggregate_sink_${sinkVersion}
                select k, 1, false, sum_union(sum_state(v))
                from codec_union_aggregate_input group by k
            """
            // A projected input and a second UNION must trace the same raw values.
            sql """
                insert into codec_union_aggregate_sink_${sinkVersion}
                select k + 10, 1, false, sum_union(s) from (
                    select k, sum_union(sum_state(v)) s from codec_union_aggregate_input group by k
                ) q group by k
            """
            // Outer SQL NULL is ignored by UNION. This still produces an empty state.
            sql """
                insert into codec_union_aggregate_sink_${sinkVersion}
                select k + 20, 1, false, sum_union(if(k = 2, null, sum_state(v)))
                from codec_union_aggregate_input group by k
            """
            test {
                sql """
                    insert into codec_union_aggregate_sink_${sinkVersion}
                    select k, 1, false, sum_union(s) from codec_union_aggregate_stored21 group by k
                """
                exception "cannot cast"
            }
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                quickRunTest("stored_${sinkVersion}_${queryVersion}", """
                    select k, n, was_null, sum_finalize(s) from codec_union_aggregate_sink_${sinkVersion} order by k
                """)
            }
        }
    }
}
