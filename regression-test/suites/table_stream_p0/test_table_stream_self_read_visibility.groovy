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

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_table_stream_self_read_visibility", "nonConcurrent") {
    if (isCloudMode()) {
        return
    }
    def blockVisible = "DatabaseTransactionMgr.finishTransaction.block_visible"
    sql "DROP STREAM IF EXISTS stream_self_read"
    sql "DROP TABLE IF EXISTS stream_self_read_input"
    sql "DROP TABLE IF EXISTS stream_self_read_target"
    sql """
        CREATE TABLE stream_self_read_input (id INT NOT NULL, amount INT NOT NULL)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "changelog.enable"="true")
    """
    sql """
        CREATE TABLE stream_self_read_target (id INT NOT NULL, amount BIGINT NOT NULL)
        UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true")
    """
    sql """
        CREATE STREAM stream_self_read ON TABLE stream_self_read_input
        PROPERTIES ("type"="append_only", "show_initial_rows"="false")
    """
    def consume = """
        INSERT INTO stream_self_read_target
        SELECT d.id, COALESCE(t.amount, 0) + d.amount
        FROM (SELECT id, SUM(amount) AS amount FROM stream_self_read GROUP BY id) d
        LEFT JOIN stream_self_read_target t ON d.id = t.id
    """
    sql "INSERT INTO stream_self_read_input VALUES (1, 10)"
    sql consume
    quickTest("initial_total", "SELECT amount FROM stream_self_read_target", "SELECT 10")

    sql "INSERT INTO stream_self_read_input VALUES (1, 5)"
    sql "SET insert_visible_timeout_ms = 3000"
    sql "SET insert_visible_timeout_return_mode = 'committed'"
    try {
        GetDebugPoint().enableDebugPointForAllFEs(blockVisible, [value: "stream_self_read_target"])
        // The insert commits its offset even though the target publish is blocked.
        sql consume
        quickTest("target_still_at_baseline", "SELECT amount FROM stream_self_read_target", "SELECT 10")
        sql "INSERT INTO stream_self_read_input VALUES (1, 7)"
        test {
            sql consume
            exception "with committed data that is not visible yet"
        }
        quickTest("rejected_insert_keeps_pending_change", "SELECT SUM(amount) FROM stream_self_read", "SELECT 7")
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(blockVisible)
    }

    Awaitility.await().atMost(60, SECONDS).pollInterval(1, SECONDS).until {
        sql("SELECT amount FROM stream_self_read_target") == [[15L]]
    }
    sql consume
    quickTest("retry_keeps_both_changes",
            "SELECT amount FROM stream_self_read_target",
            "SELECT SUM(amount) FROM stream_self_read_input")
}
