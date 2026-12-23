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

import org.awaitility.Awaitility
import java.util.concurrent.TimeUnit

suite("test_variant_values_index_mow_publish_conflict", "p0,nonConcurrent") {
    // The local tablet metadata endpoint exposes the rowsets and their segment counts.
    if (isCloudMode()) {
        return
    }
    setFeConfigTemporary([enable_variant_v2: true]) {
        sql "SET debug_variant_enable_nested_group=false"
        sql "SET debug_variant_enable_doc_mode=false"
        sql "SET enable_sql_cache=false"
        sql "SET enable_query_cache=false"
        sql "SET enable_condition_cache=false"
        sql "SET enable_match_without_inverted_index=false"
        def tableName = "vvi_mow_publish"
        def dbName = context.config.getDbNameByFile(context.file)
        sql "DROP TABLE IF EXISTS ${tableName}"
        sql """CREATE TABLE ${tableName}(id INT, a INT, b INT, v VARIANT,
            INDEX values_idx(v) USING INVERTED PROPERTIES("variant_index_scope"="values","parser"="english"))
            UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES("replication_num"="1","disable_auto_compaction"="true",
                       "enable_unique_key_merge_on_write"="true",
                       "inverted_index_storage_format"="SNII","variant_escape_dots_in_keys"="false")"""
        sql """INSERT INTO ${tableName} VALUES(1,0,0,parse_to_variant('{"s":"initial"}'))"""

        def prepare = { String field, int value, String token ->
            long txnId
            streamLoad {
                table tableName
                set "format", "csv"
                set "column_separator", "|"
                set "columns", "id,${field},raw_v,v=parse_to_variant(raw_v)"
                set "partial_columns", "true"
                set "strict_mode", "false"
                set "two_phase_commit", "true"
                inputText """1|${value}|{"s":"${token}"}
"""
                time 10000
                check { response, ex, start, end ->
                    assertNull(ex)
                    def result = parseJson(response)
                    assertEquals("Success", result.Status, response)
                    assertEquals(1L, result.NumberLoadedRows.toLong())
                    txnId = result.TxnId.toLong()
                }
            }
            txnId
        }
        def commit = { long txnId ->
            streamLoad {
                table tableName
                set "txn_id", txnId.toString()
                set "txn_operation", "commit"
                twoPhaseCommit true
                inputText ""
                time 10000
                check { response, ex, start, end ->
                    assertNull(ex)
                    assertEquals("success", parseJson(response).status.toLowerCase(), response)
                }
            }
            Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).until {
                sql_return_maparray("SHOW TRANSACTION FROM ${dbName} WHERE ID = ${txnId}")[0]
                        .TransactionStatus == "VISIBLE"
            }
        }

        // Both loads flush before either is visible. The second publish has to merge a from
        // the first rowset with b and v from the second rowset and write a replacement segment.
        long first = prepare("a", 10, "first")
        long second = prepare("b", 20, "second")
        commit(first)
        commit(second)
        assertEquals([[10, 20]], sql("SELECT a,b FROM ${tableName} WHERE v MATCH_ANY 'second'"))
        assertEquals([], sql("SELECT id FROM ${tableName} WHERE v MATCH_ANY 'first'"))

        def tablet = sql_return_maparray("SHOW TABLETS FROM ${tableName}")[0]
        def (code, out, err) = curl("GET", tablet.MetaUrl + "?byte_to_base64=true")
        assertEquals(0, code, err)
        def rewritten = parseJson(out).rs_metas.find { it.txn_id?.toLong() == second }
        assertNotNull(rewritten, "rowset for transaction ${second}")
        assertEquals(2L, rewritten.num_segments.toLong())
    }
}
