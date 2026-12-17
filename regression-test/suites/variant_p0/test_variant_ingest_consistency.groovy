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

import com.mysql.cj.jdbc.StatementImpl

suite("test_variant_ingest_consistency", "p0,nonConcurrent") {
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "SET group_commit = 'off_mode'"
        sql "SET debug_variant_enable_doc_mode = false"
        sql "DROP TABLE IF EXISTS variant_ingest_consistency"
        sql """CREATE TABLE variant_ingest_consistency (
            id INT NOT NULL, v VARIANT<PROPERTIES("variant_max_subcolumns_count"="1",
                "variant_enable_nested_group"="false")>
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1", "variant_escape_dots_in_keys"="false")"""

        sql """INSERT INTO variant_ingest_consistency
            SELECT id, parse_to_variant(raw) FROM (
                SELECT 1 AS id, '{"a":{"c":1},"hot":10}' AS raw
                UNION ALL
                SELECT 2 AS id, '{"a":{"c":2},"hot":20}' AS raw
            ) batch"""

        for (def maxFilterRatio : ["0", "0.5"]) {
            streamLoad {
                table "variant_ingest_consistency"
                set "format", "json"
                set "read_json_by_line", "true"
                set "jsonpaths", '["$.id","$.payload"]'
                set "columns", "id,raw,v=parse_to_variant(raw)"
                set "strict_mode", "true"
                set "max_filter_ratio", maxFilterRatio
                file "variant_ingest_consistency.json"
                check { result, exception, startTime, endTime ->
                    if (exception != null) {
                        throw exception
                    }
                    def loaded = parseJson(result)
                    assertEquals(3, loaded.NumberTotalRows)
                    assertEquals(1, loaded.NumberFilteredRows)
                    if (maxFilterRatio == "0") {
                        assertEquals("fail", loaded.Status.toLowerCase())
                    } else {
                        assertEquals("success", loaded.Status.toLowerCase())
                        assertEquals(2, loaded.NumberLoadedRows)
                    }
                }
            }
            sql "SYNC"
            qt_stream_load_visibility """SELECT id, v['a']['c'], v['hot']
                FROM variant_ingest_consistency ORDER BY id"""
        }

        sql "SET group_commit = 'sync_mode'"
        prepareStatement("""INSERT INTO variant_ingest_consistency VALUES
            (5, parse_to_variant('{"a":{"c":1},"hot":10}')),
            (6, parse_to_variant('{"a":{"c":2},"hot":20}'))""").withCloseable { stmt ->
            stmt.executeUpdate()
            assertTrue(((StatementImpl) stmt).results.getServerInfo().contains("'label':'group_commit_"))
        }
        sql "SYNC"
        qt_all_ingested_rows """SELECT id, CAST(v AS STRING), v['a']['c'], v['hot']
            FROM variant_ingest_consistency ORDER BY id"""
    }
}
