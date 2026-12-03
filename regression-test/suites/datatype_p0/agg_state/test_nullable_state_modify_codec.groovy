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

// A same-signature MODIFY must not select a new storage codec from the FE config.
suite("test_nullable_state_modify_codec", "nonConcurrent") {
    context.reconnectToMasterFe()
    sql "set enable_agg_state=true"
    sql "drop table if exists nullable_state_modify_codec"
    setFeConfigTemporary(["be_exec_version": 21]) {
        sql """
            create table nullable_state_modify_codec (
                k int not null,
                b agg_state<bitmap_intersect(bitmap null)> generic not null
            ) aggregate key(k) distributed by hash(k) buckets 1
            properties("replication_num"="1")
        """
        // Two different keys retain the two states in storage. No input is an
        // intersection identity. A real empty Bitmap would remove the singleton.
        sql """insert into nullable_state_modify_codec values
            (1,bitmap_intersect_state(cast(null as bitmap))),
            (2,bitmap_intersect_state(nullable(to_bitmap(7))))"""
    }
    def checkStoredStates = { label ->
        quickRunTest("${label}_identity", """
            select bitmap_to_string(bitmap_intersect_merge(b)) from nullable_state_modify_codec
        """)
        // Only inspect the one-byte no-input marker. Nonempty Bitmap bytes depend
        // on bitmap_serialize_version and are not a portable test expectation.
        quickRunTest("${label}_marker", "select b from nullable_state_modify_codec where k=1", false,
                { row -> [row[0].getBytes("UTF-8").encodeHex().toString()] })
    }
    checkStoredStates("before")
    setFeConfigTemporary(["be_exec_version": 20]) {
        // Changing the comment can create a schema job. That job must copy the
        // original codec, not execute a lossy version-21-to-20 state CAST.
        sql """alter table nullable_state_modify_codec modify column
            b agg_state<bitmap_intersect(bitmap null)> generic not null comment 'same codec'"""
        waitForSchemaChangeDone {
            sql "show alter table column where TableName='nullable_state_modify_codec' order by CreateTime desc limit 1"
            time 120
        }
        checkStoredStates("after")
    }
}
