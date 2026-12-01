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

// Codec configuration changes require exclusive FE access.
suite("test_nullable_set_operation_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists codec_set_input"
    sql "drop table if exists codec_set_stored21"
    sql """
        create table codec_set_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // Four rows cover a duplicate, an overlapping value, and NULL. The sets of
    // v and v+1 are {1,2,NULL} and {2,3,NULL}. Their intersection is {2,NULL};
    // their difference is {1}. A duplicate must not reach the aggregate sink twice.
    sql "insert into codec_set_input values (1,1), (1,1), (1,2), (1,null)"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table codec_set_stored21 (k int not null, s agg_state<sum(bigint null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
        sql "insert into codec_set_stored21 values (1, sum_state(nullable(cast(2 as bigint))))"
    }
    for (int sinkVersion : [19, 20]) {
        sql "drop table if exists codec_set_sink_${sinkVersion}"
        setFeConfigTemporary(["be_exec_version": sinkVersion]) {
            sql """
                create table codec_set_sink_${sinkVersion} (
                    k int not null, n bigint sum not null, was_null boolean replace not null,
                    s agg_state<sum(bigint null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            int baseKey = 0
            for (boolean outerNull : [false, true]) {
                String leftState = outerNull ? "if(v is null, null, sum_state(v))" : "sum_state(v)"
                String rightState = outerNull ? "if(v is null, null, sum_state(v + 1))" : "sum_state(v + 1)"
                for (String operation : ["intersect", "except"]) {
                    baseKey += 10
                    // FINALIZE reads the original state. The old sink reads a separate
                    // codec payload. COALESCE returns 7 only for an outer SQL NULL;
                    // an internal NULL-only SUM state must still finalize to NULL.
                    sql """
                        insert into codec_set_sink_${sinkVersion}
                        select ${baseKey} + ifnull(cast(sum_finalize(s) as int), 0), 1, s is null,
                               coalesce(s, sum_state(nullable(cast(7 as bigint))))
                        from (
                            select k, ${leftState} s from codec_set_input
                            ${operation}
                            select k, ${rightState} s from codec_set_input
                        ) q
                    """
                }
            }
            for (String operation : ["intersect", "except"]) {
                int caseKey = operation == "intersect" ? 70 : 80
                // SQL NULL is different from a non-NULL state whose final value is
                // NULL. Only the left branch below emits SQL NULL. INTERSECT keeps
                // {2}; EXCEPT keeps {1,SQL NULL}, with the latter replaced by 7.
                // Keep default runtime filters enabled. The resulting semi join
                // must not create an unsupported AGG_STATE filter for its state key.
                sql """
                    insert into codec_set_sink_${sinkVersion}
                    select ${caseKey} + ifnull(cast(sum_finalize(s) as int),0), 1, s is null,
                           coalesce(s, sum_state(nullable(cast(7 as bigint))))
                    from (
                        select k, if(v is null,null,sum_state(v)) s from codec_set_input
                        ${operation}
                        select k, sum_state(v+1) s from codec_set_input
                    ) q
                """
                caseKey += 20
                // Right-side stored states only test membership. Their codec must
                // remain 21. Only the fresh left producer supplies the sink payload.
                sql """
                    insert into codec_set_sink_${sinkVersion}
                    select ${caseKey} + ifnull(cast(sum_finalize(s) as int),0), 1, s is null, s from (
                        select k, sum_state(v) s from codec_set_input
                        ${operation}
                        select k, s from codec_set_stored21
                    ) q
                """
            }
            // Three branches check nested set operations. Removing {2} from the
            // intersection leaves only the internal NULL state, not SQL NULL.
            sql """
                insert into codec_set_sink_${sinkVersion}
                select 50, 1, s is null, s from (
                    (select k, sum_state(v) s from codec_set_input
                     intersect select k, sum_state(v+1) s from codec_set_input)
                    except select k, sum_state(v) s from codec_set_input where v=2
                ) q
            """
            for (String operation : ["intersect", "except"]) {
                // A stored v21 state has no raw producer that can select the old
                // codec. Matching set keys must not hide that incompatible copy.
                test {
                    sql """
                        insert into codec_set_sink_${sinkVersion}
                        select k, 1, false, s from codec_set_stored21
                        ${operation}
                        select k, 1, false, sum_state(v) from codec_set_input
                    """
                    exception "cannot cast agg_state"
                }
                // An empty right side removes all intersection rows and keeps all
                // distinct left difference rows. This adds {1,2,NULL} only for EXCEPT.
                sql """
                    insert into codec_set_sink_${sinkVersion}
                    select 60 + ifnull(cast(sum_finalize(s) as int),0), 1, s is null, s from (
                        select k, sum_state(v) s from codec_set_input
                        ${operation}
                        select k, sum_state(v) s from codec_set_input where k<0
                    ) q
                """
            }
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                quickRunTest("stored_${sinkVersion}_${queryVersion}", """
                    select k, n, was_null, sum_finalize(s)
                    from codec_set_sink_${sinkVersion} order by k
                """)
            }
        }
    }
}
