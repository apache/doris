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

suite("test_variant_seal_load_rollback", "nonConcurrent") {
    setFeConfigTemporary([enable_variant_v2: true]) {
        String tableName = "test_variant_seal_load_rollback"
        String point = "VariantMetadataBuilder.seal.reject_allocation"
        String key = "seal_" + UUID.randomUUID().toString().replace("-", "")
        sql "set group_commit='off_mode'"
        sql "drop table if exists ${tableName}"
        sql """create table ${tableName}(id int, v variant) duplicate key(id)
               distributed by hash(id) buckets 1 properties("replication_num"="1")"""
        sql """insert into ${tableName} values (1,parse_to_variant('{"seed":1}'))"""
        def rows = { sql("select id, cast(v as string) from ${tableName} order by id") }
        def committed = rows()
        assertEquals(1, committed.size())
        def backends = {
            sql_return_maparray("show backends").findAll { it.Alive.toString() == "true" }
                    .collectEntries { [(it.BackendId): it.LastStartTime] }
        }
        def live = backends()
        assertFalse(live.isEmpty())
        String payload = """{"id":2,"payload":{"${key}":11}}
        {"id":3,"payload":{"${key}":12}}"""
        long failedTxn = -1
        def load = { shouldFail ->
            streamLoad {
                table tableName
                set "format", "json"
                set "read_json_by_line", "true"
                set "jsonpaths", '["$.id","$.payload"]'
                set "columns", "id,raw,v=parse_to_variant(raw)"
                set "strict_mode", "true"
                set "max_filter_ratio", "0"
                inputStream new ByteArrayInputStream(payload.getBytes("UTF-8"))
                check { result, exception, start, end ->
                    if (exception != null) { throw exception }
                    def info = parseJson(result)
                    if (shouldFail) {
                        failedTxn = info.TxnId as long
                        assertTrue(failedTxn > 0)
                        assertEquals("fail", info.Status.toLowerCase())
                        assertTrue(info.Message.contains("test allocation rejected while sealing Variant metadata"), info.Message)
                    } else {
                        assertEquals("success", info.Status.toLowerCase())
                        assertEquals(2, info.NumberLoadedRows)
                        assertEquals(0, info.NumberFilteredRows)
                    }
                }
            }
        }
        try {
            GetDebugPoint().enableDebugPointForAllBEs(point, [key: key, timeout: "120"])
            load(true)
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs(point)
        }
        awaitUntil(30) {
            def txn = sql_return_maparray "show transaction from ${context.dbName} where id = ${failedTxn}"
            txn.size() == 1 && txn[0].TransactionStatus == "ABORTED"
        }
        assertEquals(committed, rows())
        assertEquals(live, backends())
        load(false)
        def result = rows()
        assertEquals([1, 2, 3], result.collect { it[0] })
        assertEquals(committed[0], result[0])
        assertEquals([[(key):11], [(key):12]], result[1..2].collect { parseJson(it[1]) })
    }
}
