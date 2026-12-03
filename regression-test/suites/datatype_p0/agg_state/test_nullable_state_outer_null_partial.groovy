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

// The query intermediate must distinguish no input from a real empty Bitmap.
suite("test_nullable_state_outer_null_partial", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_state_outer_null_partial"
    sql """
        create table nullable_state_outer_null_partial (g int not null, p bigint not null)
        duplicate key(g) distributed by hash(p) buckets 2
        properties("replication_num"="1")
    """
    // Two rows share one group: the first produces SQL NULL, the second {7}.
    // NON_NULLABLE fixes the original Bitmap argument's signature. The only
    // nullable layer is the CASE result around AGG_STATE.
    sql "insert into nullable_state_outer_null_partial values (1,0),(1,7)"
    def state = "case when p=0 then null else bitmap_intersect_state(non_nullable(to_bitmap(p))) end"
    setFeConfigTemporary(["be_exec_version": 21]) {
        for (int phase : [1,2]) {
            sql "set agg_phase=${phase}"
            // A one-byte pre-aggregation budget forces streaming partials without
            // a large data set. Only the streaming operator uses this small limit.
            sql "set enable_spill=true"
            sql "set spill_streaming_agg_mem_limit=1"
            quickRunTest("merge_${phase}", """
                select g,bitmap_to_string(bitmap_intersect_merge(${state}))
                from nullable_state_outer_null_partial group by g order by g
            """)
            quickRunTest("union_${phase}", """
                select g,bitmap_to_string(bitmap_intersect_finalize(bitmap_intersect_union(${state})))
                from nullable_state_outer_null_partial group by g order by g
            """)
            // A real empty set must still remove {7}. Use the same two input rows.
            quickRunTest("empty_set_${phase}", """
                select g,bitmap_to_string(bitmap_intersect_merge(bitmap_intersect_state(
                    non_nullable(if(p=0,bitmap_empty(),to_bitmap(p))))))
                from nullable_state_outer_null_partial group by g order by g
            """)
        }
    }
    for (int version : [19,20]) {
        setFeConfigTemporary(["be_exec_version": version]) {
            // Old BEs reject outer nullable AGG_STATE. Keep that rejection while
            // old query codecs are in use; they cannot carry the new partial flag.
            for (String function : ["bitmap_intersect_merge", "bitmap_intersect_union"]) {
                test {
                    sql "select g,${function}(${state}) from nullable_state_outer_null_partial group by g"
                    exception "Outer nullable AGG_STATE input requires be_exec_version >= 21"
                }
            }
        }
    }

}
