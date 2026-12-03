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

// Two input rows distinguish outer SQL NULL from a valid state. One stored SUM
// row models the legacy logical codec used after an FE upgrade.
suite("test_nullable_state_codec_boundaries", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_codec_input"
    sql """create table nullable_codec_input (k int not null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")"""
    sql "insert into nullable_codec_input values (0),(7)"

    setFeConfigTemporary(["be_exec_version": 21]) {
        for (int phase : [1, 2]) {
            sql "set agg_phase=${phase}"
            // Finalize each group before a separate MERGE. A NULL-only group
            // must not become a real empty Bitmap and remove the other group's 7.
            quickRunTest("finalized_union_${phase}", """
                select bitmap_to_string(bitmap_intersect_merge(s)) from (
                    select bitmap_intersect_union(case when k=0 then null
                        else bitmap_intersect_state(non_nullable(to_bitmap(k))) end) s
                    from nullable_codec_input group by k
                ) u
            """)
            quickRunTest("union_nulls_${phase}", """
                select k, s is null from (
                    select k,bitmap_intersect_union(case when k=0 then null
                        else bitmap_intersect_state(non_nullable(to_bitmap(k))) end) s
                    from nullable_codec_input group by k
                ) u order by k
            """)
            // Use the same rows, but make the first state a real empty Bitmap.
            // Its intersection with {7} must remain empty.
            quickRunTest("union_empty_bitmap_${phase}", """
                select bitmap_to_string(bitmap_intersect_merge(s)) from (
                    select bitmap_intersect_union(bitmap_intersect_state(non_nullable(
                        if(k=0,bitmap_empty(),to_bitmap(k))))) s
                    from nullable_codec_input group by k
                ) u
            """)
        }
    }

    sql "drop table if exists nullable_codec_inner_sum"
    // Prepare the same logical codec that a catalog without beExecVersion uses
    // after the upgrade. The query itself runs entirely at version 21.
    setFeConfigTemporary(["be_exec_version": 20]) {
        sql """create table nullable_codec_inner_sum (k int not null, s agg_state<sum(bigint not null)> generic)
            aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")"""
        // One stored state is sufficient for the nested-codec mismatch.
        sql "insert into nullable_codec_inner_sum values (7,sum_state(cast(7 as bigint)))"
    }
    setFeConfigTemporary(["be_exec_version": 21]) {
        // Both outer ANY_VALUE states use 21; only their inner SUM codecs differ.
        qt_nested_sum """
            select sum_finalize(any_value_finalize(s)) v from (
                select any_value_state(s) s from nullable_codec_inner_sum
                union all
                select any_value_state(sum_state(cast(3 as bigint))) s
            ) u order by v
        """
    }
}
