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

suite("test_table_stream_snapshot_prev_commit_tso", "nonConcurrent") {
    sql "DROP STREAM IF EXISTS snapshot_prev_tso_txn"
    sql "DROP STREAM IF EXISTS snapshot_prev_tso_stream"
    sql "DROP TABLE IF EXISTS snapshot_prev_tso_base"
    sql """
        CREATE TABLE snapshot_prev_tso_base (k INT NOT NULL, amount INT NULL, note VARCHAR(40) NULL)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true",
                    "changelog.enable"="true", "changelog.need_historical_value"="true",
                    "disable_auto_compaction"="true")
    """
    sql "INSERT INTO snapshot_prev_tso_base VALUES (1,150,'first'), (2,NULL,NULL), (3,300,'stable')"
    awaitUntil(60) { sql("SELECT COUNT(*) FROM snapshot_prev_tso_base")[0][0] == 3 }
    def initial = sql "SELECT k, amount, note FROM snapshot_prev_tso_base ORDER BY k"
    def filtered = sql "SELECT k FROM snapshot_prev_tso_base WHERE amount > 100 ORDER BY k"
    def currentTso = {
        sql "SET show_hidden_columns = true"
        try {
            return sql("SELECT __DORIS_COMMIT_TSO_COL__ FROM snapshot_prev_tso_base WHERE k=1")[0][0]
        } finally {
            sql "SET show_hidden_columns = false"
        }
    }
    def initialTso = currentTso()
    sql """CREATE STREAM snapshot_prev_tso_stream ON TABLE snapshot_prev_tso_base
           PROPERTIES ("type"="append_only","show_initial_rows"="false")"""

    sql "INSERT INTO snapshot_prev_tso_base VALUES (1,50,'second'), (4,400,'new')"
    awaitUntil(60) { sql("SELECT amount FROM snapshot_prev_tso_base WHERE k=1")[0][0] == 50 }
    def secondTso = currentTso()
    sql "DELETE FROM snapshot_prev_tso_base WHERE k=2"
    sql "INSERT INTO snapshot_prev_tso_base VALUES (1,150,'first')"
    awaitUntil(60) {
        sql("SELECT COUNT(*) FROM snapshot_prev_tso_base WHERE k=2 OR (k=1 AND amount=50)")[0][0] == 0
    }

    // The old MIN_DELTA path can cancel the 150 -> 50 -> 150 cycle.
    def snapshot = { sql "SELECT k, amount, note FROM snapshot_prev_tso_stream@snapshot() ORDER BY k" }
    assertEquals(initial, snapshot())
    assertEquals(filtered, sql("SELECT k FROM snapshot_prev_tso_stream@snapshot() WHERE amount > 100 ORDER BY k"))
    assertEquals(initial.size(), sql("SELECT COUNT(*) FROM snapshot_prev_tso_stream@snapshot()")[0][0] as int)
    def recorded = sql """
        SELECT __DORIS_CHANGELOG_PREV_COMMIT_TSO__ FROM changelog("table"="snapshot_prev_tso_base")
        WHERE k=1 AND __DORIS_CHANGELOG_TSO__ > ${initialTso} ORDER BY __DORIS_CHANGELOG_TSO__
    """
    assertEquals([[initialTso], [secondTso]], recorded)

    // The saved values and TSO come from the live row even when all business values are NULL.
    def removed = sql """
        SELECT __DORIS_CHANGELOG_PREV_COMMIT_TSO__ FROM changelog("table"="snapshot_prev_tso_base")
        WHERE k=2 AND __DORIS_CHANGELOG_TSO__ > ${initialTso}
    """
    assertEquals([[initialTso]], removed)

    sql "INSERT INTO snapshot_prev_tso_base VALUES (2,250,'reinserted')"
    awaitUntil(60) { sql("SELECT amount FROM snapshot_prev_tso_base WHERE k=2") == [[250]] }
    def newLives = sql """
        SELECT k, __DORIS_CHANGELOG_PREV_COMMIT_TSO__ FROM changelog("table"="snapshot_prev_tso_base")
        WHERE (k=2 AND amount=250) OR (k=4 AND amount=400) ORDER BY k
    """
    assertEquals([[2, null], [4, null]], newLives)
    assertEquals(initial, snapshot())

    // Separate INSERT SELECT statements create two subtransactions at one commit TSO.
    def txnBaseline = sql "SELECT k, amount FROM snapshot_prev_tso_base ORDER BY k"
    def txnStart = currentTso()
    sql """CREATE STREAM snapshot_prev_tso_txn ON TABLE snapshot_prev_tso_base
           PROPERTIES ("type"="detail","show_initial_rows"="false")"""
    sql "BEGIN"
    sql "INSERT INTO snapshot_prev_tso_base SELECT 1, 700, 'intermediate'"
    sql "INSERT INTO snapshot_prev_tso_base SELECT 1, 800, 'final'"
    sql "COMMIT"
    awaitUntil(60) { sql("SELECT amount FROM snapshot_prev_tso_base WHERE k=1")[0][0] == 800 }
    def txnEnd = currentTso()
    def sameTxn = sql """
        SELECT __DORIS_CHANGELOG_PREV_COMMIT_TSO__, __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_BEFORE_amount__
        FROM changelog("table"="snapshot_prev_tso_base")
        WHERE k=1 AND __DORIS_CHANGELOG_TSO__ > ${txnStart} ORDER BY amount
    """
    assertEquals([[txnStart, txnEnd, 150], [null, txnEnd, 700]], sameTxn)
    assertEquals(txnBaseline, sql("SELECT k, amount FROM snapshot_prev_tso_txn@snapshot() ORDER BY k"))
    def detail = sql """SELECT __DORIS_STREAM_SEQUENCE_COL__, amount FROM snapshot_prev_tso_txn
                        WHERE k=1 ORDER BY amount"""
    assertEquals([[txnEnd, 150], [txnEnd, 700], [txnEnd, 700], [txnEnd, 800]], detail)

    if (!isCloudMode()) {
        setBeConfigTemporary([
            changelog_compaction_goal_size_mbytes: 0,
            changelog_compaction_file_count_threshold: 2,
            changelog_compaction_wait_timesec_after_visible: 0
        ]) {
            trigger_and_wait_compaction("snapshot_prev_tso_base", "cumulative")
            assertEquals(initial, snapshot())
        }
    }

    // Without history, repeating an existing key and inserting a new key both
    // produce APPEND records. Only a caught-up snapshot can read the base directly.
    sql "DROP STREAM IF EXISTS snapshot_keys_stream"
    sql "DROP TABLE IF EXISTS snapshot_keys"
    sql """CREATE TABLE snapshot_keys (k INT NOT NULL)
           UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES (
               "replication_num"="1", "enable_unique_key_merge_on_write"="true",
               "changelog.enable"="true", "changelog.need_historical_value"="false")"""
    sql "INSERT INTO snapshot_keys VALUES (1)"
    awaitUntil(60) { sql("SELECT COUNT(*) FROM snapshot_keys")[0][0] == 1 }
    sql """CREATE STREAM snapshot_keys_stream ON TABLE snapshot_keys
           PROPERTIES ("type"="append_only","show_initial_rows"="false")"""
    def keys = "SELECT k FROM snapshot_keys_stream@snapshot() ORDER BY k"
    assertEquals(sql("SELECT k FROM snapshot_keys ORDER BY k"), sql(keys))
    sql "INSERT INTO snapshot_keys VALUES (2)"
    awaitUntil(60) { sql("SELECT COUNT(*) FROM snapshot_keys")[0][0] == 2 }
    test {
        sql keys
        exception "changelog.need_historical_value=true"
    }
}
