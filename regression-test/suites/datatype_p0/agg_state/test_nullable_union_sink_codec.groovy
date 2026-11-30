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
suite("test_nullable_union_sink_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists union_codec_input"
    sql """
        create table union_codec_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // Two rows distinguish a valid input from an empty, non-NULL aggregate state.
    // Both UNION branches read these rows. Their different values expose a wrong
    // branch mapping. Repeated keys expose a lost UNION ALL row.
    sql "insert into union_codec_input values (1, 2), (2, null)"
    for (int storedVersion : [19, 20]) {
        sql "drop table if exists union_codec_sink_${storedVersion}"
        setFeConfigTemporary(["be_exec_version": storedVersion]) {
            sql """
                create table union_codec_sink_${storedVersion} (
                    k int not null, was_null boolean replace not null,
                    s agg_state<sum(bigint null)> generic,
                    b agg_state<bitmap_intersect(bitmap null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
            """
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // A sink cast above UNION ALL must reach each STATE producer before
            // cast validation. Each stored group receives one row from each branch.
            sql """
                insert into union_codec_sink_${storedVersion}
                select k, false, sum_state(v), bitmap_intersect_state(cast(null as bitmap))
                from union_codec_input
                union all
                select k, false, sum_state(v + 1), bitmap_intersect_state(cast(null as bitmap))
                from union_codec_input
            """
            // COMBINE is below an aggregate in each branch. It needs the same target
            // codec. No stored bytes can be converted by changing only their type.
            sql """
                insert into union_codec_sink_${storedVersion}
                select k + 10, false, sum_combine(v), bitmap_intersect_combine(cast(null as bitmap))
                from union_codec_input group by k
                union all
                select k + 10, false, sum_combine(v + 1), bitmap_intersect_combine(cast(null as bitmap))
                from union_codec_input group by k
            """
            // The first branch returns an outer SQL NULL for k=1. COALESCE must
            // select 7 only for that row. The empty state for k=2 remains non-NULL.
            // A constant branch also checks UNION's separate constant-row mapping.
            sql """
                insert into union_codec_sink_${storedVersion}
                select k + 20, s is null, coalesce(s, sum_state(nullable(cast(7 as bigint)))),
                       bitmap_intersect_state(cast(null as bitmap))
                from (
                    select k, if(k = 1, null, sum_state(v)) s from union_codec_input
                    union all
                    select 3, sum_state(nullable(cast(4 as bigint)))
                ) u order by k limit 3
            """
            // A stored legacy branch can share UNION with a fresh v21 producer.
            // The common type adds a forward cast, but the old sink needs the
            // original stored bytes. Key 31 receives 5 from storage and 3 from input.
            sql """
                insert into union_codec_sink_${storedVersion}
                select k + 30, was_null, s, b from union_codec_sink_${storedVersion} where k <= 2
                union all
                select k + 30, false, sum_state(v + 1), bitmap_intersect_state(cast(null as bitmap))
                from union_codec_input
            """
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                // Expected sums: 5, NULL, 5, NULL, 7, NULL, 4, 8, NULL. Only key 21 has
                // was_null=true. Every empty Bitmap state must use legacy 010100.
                // Its bytes are 0 and 1, so JDBC's UTF-8 conversion preserves them.
                quickRunTest("union_sink_${storedVersion}_read_${queryVersion}", """
                    select k, b, was_null, sum_finalize(s),
                           bitmap_to_string(bitmap_intersect_finalize(b))
                    from union_codec_sink_${storedVersion} order by k
                """, true, row -> [row[0], row[1].getBytes("UTF-8").encodeHex().toString()] + row.drop(2))
            }
        }
    }
    sql "drop table if exists union_codec_new_states"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table union_codec_new_states (
                k int not null, s agg_state<sum(bigint null)> generic
            ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
        // A stored v21 state has no raw input producer. It must still fail even
        // when the other UNION branch has a fresh STATE that can use the old codec.
        // Planning is enough for this negative check. The source needs no rows.
        for (int storedVersion : [19, 20]) {
            test {
                sql """
                    insert into union_codec_sink_${storedVersion} (k, was_null, s, b)
                    select k, false, s, bitmap_intersect_state(cast(null as bitmap))
                    from union_codec_new_states
                    union all
                    select k, false, sum_state(v), bitmap_intersect_state(cast(null as bitmap))
                    from union_codec_input
                """
                exception "cannot cast"
            }
        }
    }
}
