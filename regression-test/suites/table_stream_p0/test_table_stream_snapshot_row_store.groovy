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

suite("test_table_stream_snapshot_row_store", "nonConcurrent") {
    // A row written before ADD COLUMN lacks both UIDs. A newer explicit NULL
    // must stay NULL when a lazy TopN fetches the same columns.
    sql "DROP STREAM IF EXISTS snapshot_defaults_stream"
    sql "DROP TABLE IF EXISTS snapshot_defaults_base"
    sql """CREATE TABLE snapshot_defaults_base (k INT, score INT, v VARCHAR(32))
           DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (
               "replication_num"="1", "changelog.enable"="true", "light_schema_change"="true",
               "store_row_column"="true", "disable_auto_compaction"="true")"""
    sql "INSERT INTO snapshot_defaults_base VALUES (1,10,'one'),(3,30,'three')"
    sql "ALTER TABLE snapshot_defaults_base ADD COLUMN payload VARCHAR(32) NULL DEFAULT 'new'"
    sql "ALTER TABLE snapshot_defaults_base ADD COLUMN blank VARCHAR(32) NULL DEFAULT ''"
    sql "INSERT INTO snapshot_defaults_base VALUES (2,20,'two',NULL,NULL)"
    awaitUntil(60) { sql("SELECT count(*) FROM snapshot_defaults_base")[0][0] == 3 }
    sql """CREATE STREAM snapshot_defaults_stream ON TABLE snapshot_defaults_base
           PROPERTIES ("type"="append_only", "show_initial_rows"="false")"""
    def lazy = """SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=1024) */
                  k,payload,blank FROM snapshot_defaults_stream@snapshot() ORDER BY score LIMIT 2"""
    explain {
        sql lazy
        contains("MaterializeNode")
    }
    def eager = sql "SELECT k,payload,blank FROM snapshot_defaults_base WHERE score <= 20 ORDER BY score"
    assertEquals(eager, sql(lazy))

    if (isCloudMode()) {
        return
    }

    // Two commits share a physical rowset after compaction. The row-store BEFORE
    // lookup must read the surviving key's own TSO from the hidden column.
    sql "DROP STREAM IF EXISTS snapshot_prev_tso_rowstore_stream"
    sql "DROP TABLE IF EXISTS snapshot_prev_tso_rowstore"
    sql """CREATE TABLE snapshot_prev_tso_rowstore (k INT NOT NULL, v VARCHAR(32))
           UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (
           "replication_num"="1", "enable_unique_key_merge_on_write"="true",
           "store_row_column"="true", "disable_auto_compaction"="true",
           "changelog.enable"="true", "changelog.need_historical_value"="true")"""
    sql "INSERT INTO snapshot_prev_tso_rowstore VALUES (1,'old')"
    sql """CREATE STREAM snapshot_prev_tso_rowstore_stream ON TABLE snapshot_prev_tso_rowstore
           PROPERTIES ("type"="min_delta","show_initial_rows"="false")"""
    sql "INSERT INTO snapshot_prev_tso_rowstore VALUES (2,'later')"
    def commits = sql """SELECT k, __DORIS_CHANGELOG_TSO__ FROM changelog("table"="snapshot_prev_tso_rowstore")
                         ORDER BY k"""
    assertEquals(2, commits.size())
    assertTrue(commits[0][1] < commits[1][1])
    def baseTablets = sql_return_maparray("SHOW TABLETS FROM snapshot_prev_tso_rowstore").findAll {
        it.IsChangelog == "false"
    }
    assertEquals(1, baseTablets.size())
    def base = baseTablets[0]
    trigger_and_wait_compaction("snapshot_prev_tso_rowstore", "full", 120, [] as String[], [base.TabletId])
    def (code, body, err) = curl("GET", base.MetaUrl)
    assertEquals(0, code)
    assertTrue(parseJson(body.trim()).rs_metas.any {
        it.start_version.toString().toLong() < it.end_version.toString().toLong() &&
                it.num_rows.toString().toLong() == 2
    })
    sql "INSERT INTO snapshot_prev_tso_rowstore VALUES (1,'updated')"
    assertEquals([[commits[0][1], 'old']], sql("""
        SELECT __DORIS_CHANGELOG_PREV_COMMIT_TSO__, __DORIS_CHANGELOG_BEFORE_v__
        FROM changelog("table"="snapshot_prev_tso_rowstore") WHERE k=1 AND v='updated'
    """))
    assertEquals([[1,'old']], sql("SELECT k,v FROM snapshot_prev_tso_rowstore_stream@snapshot() ORDER BY k"))
}
