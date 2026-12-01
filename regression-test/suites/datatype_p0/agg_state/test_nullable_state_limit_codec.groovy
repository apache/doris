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

// The config blocks restore the FE version. Run this suite without concurrent suites.
suite("test_nullable_state_limit_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_state_limit_input"
    sql "drop table if exists nullable_state_limit_sink"
    sql """
        create table nullable_state_limit_input (k int not null, v bigint null)
        duplicate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
    """
    // One input row is sufficient. The valid SUM input checks the value. The NULL
    // Bitmap argument distinguishes the old empty-bitmap bytes from the new marker.
    sql "insert into nullable_state_limit_input values (1, 2)"
    setFeConfigTemporary(["be_exec_version": 19]) {
        sql """
            create table nullable_state_limit_sink (
                k int not null,
                sum_was_null boolean replace not null,
                bitmap_was_null boolean replace not null,
                s agg_state<sum(bigint null)> generic,
                b agg_state<bitmap_intersect(bitmap null)> generic
            ) aggregate key(k) distributed by hash(k) buckets 1 properties("replication_num"="1")
        """
    }
    setFeConfigTemporary(["be_exec_version": 21]) {
        // LIMIT puts a plan node between the sink cast and the scalar STATE projection.
        // Before the fix, this INSERT fails strict cast validation before it writes a row.
        sql """
            insert into nullable_state_limit_sink
            select k, false, false, sum_state(v), bitmap_intersect_state(cast(null as bitmap))
            from nullable_state_limit_input limit 1
        """
        // AGG_STATE storage columns are NOT NULL. Record each expression's outer
        // NULL, then select a state of 7 before writing, as in the COMBINE tests.
        // If codec conversion replaces SQL NULL with an empty state, COALESCE will
        // skip the fallback. The stored SUM or Bitmap value will then differ from 7.
        sql """
            insert into nullable_state_limit_sink
            select k + 1, if(k = 0, sum_state(v), null) is null,
                   (case when k = 0 then bitmap_intersect_state(cast(null as bitmap)) end) is null,
                   coalesce(if(k = 0, sum_state(v), null), sum_state(nullable(cast(7 as bigint)))),
                   coalesce(case when k = 0 then bitmap_intersect_state(cast(null as bitmap)) end,
                            bitmap_intersect_state(nullable(to_bitmap(7))))
            from nullable_state_limit_input where k > 0 order by k limit 1
        """
        // COALESCE must select the fallback state after its first branch returns NULL.
        // Its Bitmap fallback has no input and must use the sink's old bytes 010100.
        sql """
            insert into nullable_state_limit_sink
            select k + 2, false, false, coalesce(if(k = 0, sum_state(v), null), sum_state(v)),
                   coalesce(case when k = 0 then bitmap_intersect_state(cast(null as bitmap)) end,
                            bitmap_intersect_state(cast(null as bitmap)))
            from nullable_state_limit_input order by k limit 1
        """
    }
    def bitmapBytesToHex = { row ->
        // Only empty states reach this converter. Their bytes are 0 and 1,
        // so JDBC's UTF-8 conversion preserves their raw storage bytes.
        [row[0], row[1].getBytes("UTF-8").encodeHex().toString()] + row.drop(2)
    }
    for (int queryVersion : [19, 20, 21]) {
        setFeConfigTemporary(["be_exec_version": queryVersion]) {
            // Keep the exact byte check for both NULL-only rows. Their legacy
            // encoding is 010100; a wrong v21 no-input marker would be 00.
            quickRunTest("stored_codec_${queryVersion}", """
                select k, b, sum_was_null, sum_finalize(s), bitmap_was_null,
                       bitmap_to_string(bitmap_intersect_finalize(b))
                from nullable_state_limit_sink where k in (1, 3) order by k
            """, true, bitmapBytesToHex)
            // The valid fallback is {7}. With enable_set_in_bitmap_value=true,
            // it can use SET bytes; with false, it can use SINGLE32 bytes. Both
            // represent the same value. Check the value and outer SQL NULL flags
            // without making this test depend on the BE's Bitmap representation.
            quickRunTest("fallback_values_${queryVersion}", """
                select k, sum_was_null, sum_finalize(s), bitmap_was_null,
                       bitmap_to_string(bitmap_intersect_finalize(b))
                from nullable_state_limit_sink where k = 2 order by k
            """)
        }
    }
}
