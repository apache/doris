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

suite("test_table_stream_history_topn_sequence") {
    sql "DROP STREAM IF EXISTS history_topn_stream"
    sql "DROP TABLE IF EXISTS history_topn_base"
    sql """CREATE TABLE history_topn_base (k INT, score INT, payload VARCHAR(32))
           UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (
               "replication_num"="1", "enable_unique_key_merge_on_write"="true",
               "store_row_column"="true", "disable_auto_compaction"="true", "changelog.enable"="true")"""
    sql "INSERT INTO history_topn_base VALUES (1, 20, 'first')"
    sql "INSERT INTO history_topn_base VALUES (2, 10, 'second')"
    awaitUntil(60) { sql("SELECT COUNT(*) FROM history_topn_base")[0][0] == 2 }
    sql """CREATE STREAM history_topn_stream ON TABLE history_topn_base
           PROPERTIES ("type"="append_only", "show_initial_rows"="true")"""

    // The full scan provides the published sequence of each row without a TopN fetch.
    def history = sql """SELECT __DORIS_STREAM_SEQUENCE_COL__, payload FROM history_topn_stream ORDER BY score"""
    assertEquals(2, history.size())
    assertTrue(history[1][0] > 0 && history[0][0] > history[1][0])

    def topN = """SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=1024) */
                  __DORIS_STREAM_SEQUENCE_COL__ AS seq, payload FROM history_topn_stream ORDER BY score LIMIT 1"""
    explain {
        sql topN
        contains("MaterializeNode")
    }
    assertEquals([history[0]], sql(topN))
}
