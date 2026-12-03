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

// This suite changes the FE codec version. Each helper restores its old value.
suite("test_nullable_state_cast_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists codec_cast_source"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table codec_cast_source (
                k int not null,
                s agg_state<sum(bigint null)> generic,
                b agg_state<bitmap_intersect(bitmap null)> generic
            ) aggregate key(k) distributed by hash(k) buckets 1
            properties("replication_num"="1")
        """
        // Three rows distinguish no input, a real empty set, and {7}.
        // SUM also covers an empty state, zero and one nonzero value.
        sql """
            insert into codec_cast_source values
            (1, sum_state(cast(null as bigint)), bitmap_intersect_state(cast(null as bitmap))),
            (2, sum_state(nullable(cast(0 as bigint))), bitmap_intersect_state(nullable(bitmap_empty()))),
            (3, sum_state(nullable(cast(7 as bigint))), bitmap_intersect_state(nullable(to_bitmap(7))))
        """
        // A no-input state is the identity for intersection in the new codec.
        qt_new_marker_identity """
            select bitmap_to_string(bitmap_intersect_merge(b)) from codec_cast_source where k in (1,3)
        """
    }
    def bitmapHex = { row ->
        // Inspect only the no-input and empty-set states. Their legacy bytes are
        // 01 01 00 under both Bitmap serializers and survive JDBC's UTF-8 conversion.
        // Nonempty bytes depend on bitmap_serialize_version; check their values below.
        def bytes = row[1] == null ? null : row[1].getBytes("UTF-8").encodeHex().toString()
        [row[0], bytes] + row.drop(2)
    }
    for (int targetVersion : [19, 20]) {
        sql "drop table if exists codec_cast_sink"
        setFeConfigTemporary(["be_exec_version": targetVersion]) {
            sql """
                create table codec_cast_sink (
                    k int not null,
                    s agg_state<sum(bigint null)> generic,
                    b agg_state<bitmap_intersect(bitmap null)> generic
                ) aggregate key(k) distributed by hash(k) buckets 1
                properties("replication_num"="1")
            """
            // Both expressions read stored version-21 slots. No raw producer can
            // be retargeted. NULL hides the no-input row but must remain SQL NULL.
            quickRunTest("outer_null_${targetVersion}", """
                select k,
                       sum_finalize(cast(if(k=1,null,s) as agg_state<sum(bigint null)>)),
                       cast(if(k=1,null,b) as agg_state<bitmap_intersect(bitmap null)>) is null,
                       bitmap_to_string(bitmap_intersect_finalize(coalesce(
                           cast(if(k=1,null,b) as agg_state<bitmap_intersect(bitmap null)>),
                           bitmap_intersect_state(nullable(to_bitmap(9))))))
                from codec_cast_source order by k
            """)
        }
        setFeConfigTemporary(["be_exec_version": 21]) {
            // Two consumers keep this CTE materialized with the default threshold.
            // ANY_VALUE exercises the cached signature path. The sink CAST must
            // keep the producer's version 21 and expose version 19/20 at its output.
            sql """
                with c as (select k,any_value(s) s,any_value(b) b from codec_cast_source group by k)
                insert into codec_cast_sink
                select a.k,a.s,a.b from c a join c b on a.k=b.k
            """
            // Merge first, then convert the result. The no-input marker and {7}
            // produce {7}. Converting the inputs to old empty Bitmaps before the
            // merge would produce the wrong empty result. No extra input is needed.
            sql """
                insert into codec_cast_sink
                select 4,sum_union(s),bitmap_intersect_union(b)
                from codec_cast_source where k in (1,3)
            """
        }
        for (int queryVersion : [19, 20, 21]) {
            setFeConfigTemporary(["be_exec_version": queryVersion]) {
                quickRunTest("stored_${targetVersion}_${queryVersion}", """
                    select k,if(k<=2,b,null),sum_finalize(s),bitmap_to_string(bitmap_intersect_finalize(b))
                    from codec_cast_sink order by k
                """, true, bitmapHex)
            }
        }
        // The old codec cannot retain the no-input distinction. Its converted
        // empty Bitmap intersects with {7} to give the empty set. This is the
        // target format's behavior, not the new marker's identity behavior.
        quickRunTest("legacy_empty_${targetVersion}", """
            select bitmap_to_string(bitmap_intersect_merge(b)) from codec_cast_sink where k in (1,3)
        """)
    }
}
