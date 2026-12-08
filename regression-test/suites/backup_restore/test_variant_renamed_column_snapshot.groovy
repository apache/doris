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

suite("test_variant_renamed_column_snapshot", "nonConcurrent") {
    def runCase = {
        def name = "variant_renamed_column_snapshot"
        def snapshot = "variant_renamed_${UUID.randomUUID().toString().replace('-', '')}"
        sql "drop table if exists ${name}"
        sql "drop table if exists ${name}_original"
        sql """create table ${name}(id int, v variant) duplicate key(id)
               distributed by hash(id) buckets 1 properties("replication_num"="1",
               "light_schema_change"="true","variant_escape_dots_in_keys"="true")"""
        sql """insert into ${name} values (1,cast('{"a.b":1,"a":{"b":2},"a%2Eb":3,"":4}' as json)),(2,null)"""
        sql "alter table ${name} rename column v payload"
        def verify = {
            def rows = sql """select id, payload, cast(payload['a.b'] as int),
                    cast(payload['a']['b'] as int), cast(payload['a%2Eb'] as int),
                    cast(payload[''] as int) from ${name} order by id"""
            assertEquals(2, rows.size())
            assertEquals(["a.b":1, a:[b:2], "a%2Eb":3, "":4],
                         new groovy.json.JsonSlurper().parseText(rows[0][1]))
            assertEquals([1, 1, 2, 3, 4], [rows[0][0]] + rows[0][2..5])
            assertEquals([2, null, null, null, null, null], rows[1])
        }
        verify()
        def syncer = getSyncer()
        sql """backup snapshot ${context.dbName}.${snapshot} to `__keep_on_local__`
               on (${name}) properties("type"="full")"""
        syncer.waitSnapshotFinish()
        assertTrue(syncer.getSnapshot(snapshot, name))
        sql "alter table ${name} rename ${name}_original"
        assertTrue(syncer.restoreSnapshot())
        syncer.waitAllRestoreFinish()
        verify()
    }
    setFeConfigTemporary([enable_variant_v2: true, enable_variant_escape_dots_in_keys: true]) { runCase() }
}
