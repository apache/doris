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

import java.util.concurrent.TimeUnit
import org.awaitility.Awaitility

suite("test_changelog_rollup_schema_change", "nonConcurrent") {
    def waitForRollupDone = { String tblName ->
        Awaitility.await().atMost(120, TimeUnit.SECONDS).pollDelay(200, TimeUnit.MILLISECONDS).until({
            def res = sql """SHOW ALTER TABLE ROLLUP WHERE TableName = '${tblName}' ORDER BY CreateTime DESC LIMIT 1"""
            if (res.size() > 0 && res[0][8] == "FINISHED") {
                sleep(1000)
                return true
            }
            return false
        })
    }

    // 1. DROP COLUMN FROM <rollup> must keep base changelog schema aligned with base table.
    sql "DROP STREAM IF EXISTS test_changelog_rollup_drop_col_stream FORCE"
    sql "DROP STREAM IF EXISTS test_changelog_rollup_snap_stream FORCE"
    sql "DROP TABLE IF EXISTS test_changelog_rollup_drop_col FORCE"

    sql """
        CREATE TABLE test_changelog_rollup_drop_col (
            k1 INT,
            k2 INT,
            v1 INT,
            v2 VARCHAR(32)
        )
        UNIQUE KEY(k1, k2)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "disable_auto_compaction" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """

    sql """
        CREATE STREAM test_changelog_rollup_drop_col_stream
        ON TABLE test_changelog_rollup_drop_col
        PROPERTIES ('type' = 'detail')
    """

    sql "INSERT INTO test_changelog_rollup_drop_col VALUES (1, 100, 10, 'a'), (2, 200, 20, 'b')"
    sql """
        CREATE STREAM test_changelog_rollup_snap_stream
        ON TABLE test_changelog_rollup_drop_col
        PROPERTIES ('type' = 'detail')
    """
    sql "ALTER TABLE test_changelog_rollup_drop_col ADD ROLLUP r_sc1(k2, k1, v1, v2)"
    waitForRollupDone("test_changelog_rollup_drop_col")

    sql "ALTER TABLE test_changelog_rollup_drop_col DROP COLUMN v2 FROM r_sc1"
    qt_desc_after_drop_rollup "DESC test_changelog_rollup_drop_col ALL"

    // Base writes (INSERT / UPDATE / DELETE) and stream/changelog reads must continue to work.
    sql "INSERT INTO test_changelog_rollup_drop_col VALUES (5, 500, 50, 'e')"
    sql "UPDATE test_changelog_rollup_drop_col SET v1 = 11, v2 = 'a2' WHERE k1 = 1 AND k2 = 100"
    sql "DELETE FROM test_changelog_rollup_drop_col WHERE k1 = 2 AND k2 = 200"
    sql "sync"

    order_qt_base_after_drop_rollup "SELECT k1, k2, v1, v2 FROM test_changelog_rollup_drop_col"
    order_qt_stream_after_drop_rollup """
        SELECT k1, k2, v1, v2, __DORIS_STREAM_CHANGE_TYPE_COL__
        FROM test_changelog_rollup_drop_col_stream
    """
    order_qt_stream_snapshot_after_drop_rollup """
        SELECT k1, k2, v1, v2
        FROM test_changelog_rollup_snap_stream@snapshot()
    """
    qt_changelog_tvf_after_drop_rollup """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1,
               k2,
               v1,
               v2,
               __DORIS_CHANGELOG_BEFORE_v1__,
               __DORIS_CHANGELOG_BEFORE_v2__
        FROM changelog("table" = "test_changelog_rollup_drop_col")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    test {
        sql "ALTER TABLE test_changelog_rollup_drop_col ADD COLUMN v2 VARCHAR(32)"
        exception "Can not add column which already exists in base table: v2"
    }

    // Dropping v2 from base table afterwards (now that r_sc1 no longer contains v2) must succeed.
    sql "ALTER TABLE test_changelog_rollup_drop_col DROP COLUMN v2"
    sql "INSERT INTO test_changelog_rollup_drop_col VALUES (6, 600, 60)"
    sql "sync"

    qt_changelog_tvf_after_drop_base """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1,
               k2,
               v1,
               __DORIS_CHANGELOG_BEFORE_v1__
        FROM changelog("table" = "test_changelog_rollup_drop_col")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    // 2. Single-statement ADD COLUMN / ADD COLUMN (...) across multiple rollups and atomic multi-clause DROP.
    sql "DROP TABLE IF EXISTS test_changelog_multi_rollup_sc FORCE"
    sql """
        CREATE TABLE test_changelog_multi_rollup_sc (
            k1 INT,
            k2 INT,
            k3 INT,
            v1 INT
        )
        UNIQUE KEY(k1, k2, k3)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        ROLLUP (
            r1(k2, k1, k3, v1),
            r2(k3, k1, k2, v1)
        )
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "disable_auto_compaction" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """

    sql "INSERT INTO test_changelog_multi_rollup_sc VALUES (1, 10, 100, 1000)"
    sql "ALTER TABLE test_changelog_multi_rollup_sc ADD COLUMN v2 INT TO r1, ADD COLUMN v2 INT TO r2"
    sql """
        ALTER TABLE test_changelog_multi_rollup_sc
        ADD COLUMN (v3 INT, v4 VARCHAR(16)) TO r1,
        ADD COLUMN (v3 INT, v5 INT) TO r2
    """
    order_qt_desc_multi_rollup_add "DESC test_changelog_multi_rollup_sc ALL"

    sql "INSERT INTO test_changelog_multi_rollup_sc VALUES (2, 20, 200, 2000, 22, 23, 'x', 25)"
    sql "UPDATE test_changelog_multi_rollup_sc SET v2 = 12, v3 = 13, v4 = 'y', v5 = 15 WHERE k1 = 1 AND k2 = 10 AND k3 = 100"
    sql "sync"

    qt_changelog_multi_rollup_add """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1, k2, k3,
               v1, v2, v3, v4, v5,
               __DORIS_CHANGELOG_BEFORE_v1__,
               __DORIS_CHANGELOG_BEFORE_v2__,
               __DORIS_CHANGELOG_BEFORE_v3__,
               __DORIS_CHANGELOG_BEFORE_v4__,
               __DORIS_CHANGELOG_BEFORE_v5__
        FROM changelog("table" = "test_changelog_multi_rollup_sc")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    test {
        sql "ALTER TABLE test_changelog_multi_rollup_sc ADD COLUMN v6 INT TO r1, ADD COLUMN v6 INT TO r1"
        exception "Repeatedly add column: v6"
    }

    test {
        sql "ALTER TABLE test_changelog_multi_rollup_sc ADD COLUMN v7 INT TO r1, ADD COLUMN v7 VARCHAR(16) TO r2"
        exception "Repeatedly add same column with different definition: v7"
    }

    sql "ALTER TABLE test_changelog_multi_rollup_sc DROP COLUMN v2 FROM r1, DROP COLUMN v2 FROM r2, DROP COLUMN v2"
    sql "INSERT INTO test_changelog_multi_rollup_sc VALUES (3, 30, 300, 3000, 33, 'z', 35)"
    sql "sync"

    qt_changelog_multi_rollup_atomic_drop """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1, k2, k3,
               v1, v3, v4, v5,
               __DORIS_CHANGELOG_BEFORE_v1__,
               __DORIS_CHANGELOG_BEFORE_v3__,
               __DORIS_CHANGELOG_BEFORE_v4__,
               __DORIS_CHANGELOG_BEFORE_v5__
        FROM changelog("table" = "test_changelog_multi_rollup_sc")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    // 3. Direct DDL against internal changelog index must be rejected (both historical=false and true).
    test {
        sql "ALTER TABLE test_changelog_multi_rollup_sc DROP COLUMN v3 FROM `changelog(test_changelog_multi_rollup_sc)`"
        exception "Cannot alter internal changelog index"
    }
    test {
        sql "ALTER TABLE test_changelog_multi_rollup_sc ADD COLUMN v9 INT TO `changelog(test_changelog_multi_rollup_sc)`"
        exception "Cannot alter internal changelog index"
    }

    sql "DROP TABLE IF EXISTS test_changelog_reject_direct_no_hist FORCE"
    sql """
        CREATE TABLE test_changelog_reject_direct_no_hist (
            k1 INT,
            v1 INT,
            v2 VARCHAR(32)
        )
        UNIQUE KEY(k1)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "false"
        )
    """
    test {
        sql "ALTER TABLE test_changelog_reject_direct_no_hist DROP COLUMN v2 FROM `changelog(test_changelog_reject_direct_no_hist)`"
        exception "Cannot alter internal changelog index"
    }
    sql "INSERT INTO test_changelog_reject_direct_no_hist VALUES (1, 10, 'ok')"
    sql "sync"
    order_qt_no_hist_after_rejected_ddl "SELECT k1, v1, v2 FROM test_changelog_reject_direct_no_hist"

    // 4. Case-insensitive duplicate ADD COLUMN across rollups (single & batch) and secondary index preservation.
    sql "DROP TABLE IF EXISTS test_changelog_rollup_idx_case FORCE"
    sql """
        CREATE TABLE test_changelog_rollup_idx_case (
            k1 INT,
            k2 INT,
            k3 INT,
            v1 INT,
            v2 VARCHAR(32),
            INDEX idx_v2 (v2) USING INVERTED
        )
        UNIQUE KEY(k1, k2, k3)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        ROLLUP (
            r1(k2, k1, k3, v1, v2),
            r2(k3, k1, k2, v1, v2)
        )
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "disable_auto_compaction" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql "ALTER TABLE test_changelog_rollup_idx_case DROP COLUMN v2 FROM r1, DROP COLUMN v2 FROM r2"
    qt_show_index_after_rollup_drop "SHOW INDEX FROM test_changelog_rollup_idx_case"

    sql "ALTER TABLE test_changelog_rollup_idx_case ADD COLUMN v_case INT TO r1, ADD COLUMN V_CASE INT TO r2"
    sql "ALTER TABLE test_changelog_rollup_idx_case ADD COLUMN (v_batch INT, v_b1 INT) TO r1, ADD COLUMN (V_BATCH INT, v_b2 INT) TO r2"
    sql "INSERT INTO test_changelog_rollup_idx_case VALUES (1, 10, 100, 1000, 'abc', 11, 22, 33, 44)"
    sql "UPDATE test_changelog_rollup_idx_case SET v2 = 'xyz', v_case = 12 WHERE k1 = 1 AND k2 = 10 AND k3 = 100"
    sql "sync"
    qt_changelog_idx_case_tvf """
        SELECT __DORIS_CHANGELOG_OP__ AS op,
               k1, k2, k3, v1, v2, v_case, v_batch, v_b1, v_b2,
               __DORIS_CHANGELOG_BEFORE_v2__, __DORIS_CHANGELOG_BEFORE_v_case__
        FROM changelog("table" = "test_changelog_rollup_idx_case")
        ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
    """

    // 5. A heavy schema change on a rollup must preserve base indexes and clear rollup-only stale index metadata.
    sql "DROP TABLE IF EXISTS test_heavy_rollup_idx FORCE"
    sql """
        CREATE TABLE test_heavy_rollup_idx (
            k1 INT,
            k2 INT,
            v1 INT,
            INDEX idx_k2 (k2) USING INVERTED
        )
        DUPLICATE KEY(k1, k2)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        ROLLUP (
            r1(k2, k1, v1)
        )
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true"
        )
    """
    sql "INSERT INTO test_heavy_rollup_idx VALUES (1, 10, 100), (2, 20, 200)"
    sql "ALTER TABLE test_heavy_rollup_idx ADD COLUMN v2 INT TO r1"
    sql "ALTER TABLE test_heavy_rollup_idx DROP COLUMN k2 FROM r1"
    Awaitility.await().atMost(120, TimeUnit.SECONDS).pollDelay(200, TimeUnit.MILLISECONDS).until({
        def res = sql """
            SHOW ALTER TABLE COLUMN
            WHERE TableName = 'test_heavy_rollup_idx'
            ORDER BY CreateTime DESC
            LIMIT 1
        """
        return res.size() > 0 && res[0][9] == "FINISHED"
    })

    sql "INSERT INTO test_heavy_rollup_idx VALUES (3, 30, 300, 33)"
    order_qt_heavy_rollup_base_data """
        SELECT k1, k2, v1, v2 FROM test_heavy_rollup_idx ORDER BY k1
    """
    order_qt_heavy_rollup_base_index """
        SELECT COUNT(*)
        FROM information_schema.statistics
        WHERE table_schema = DATABASE()
          AND table_name = 'test_heavy_rollup_idx'
          AND index_name = 'idx_k2'
    """
}
