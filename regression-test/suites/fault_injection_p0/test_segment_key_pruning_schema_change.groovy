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

suite("test_segment_key_pruning_schema_change", "nonConcurrent") {
    sql "SET enable_parallel_scan = false"
    sql "SET enable_sql_cache = false"
    // These small fixtures intentionally keep one tablet and the old rowset: their bounds
    // must survive a linked schema change rather than be replaced by compaction.
    def readRowset = { String table ->
        def tablet = sql_return_maparray("SHOW TABLETS FROM ${table}")[0]
        if (isCloudMode()) {
            return syncAndWaitCloudRowsetMeta(tablet, 2)
        }
        def (code, out, err) = curl("GET", tablet.MetaUrl)
        assertEquals(0, code)
        return parseJson(out.trim()).rs_metas.find { it.num_rows == 1 }
    }
    setBeConfigTemporary([enable_aggregate_non_mow_key_bounds: false]) {
        sql "DROP TABLE IF EXISTS test_segment_key_pruning_linked_drop"
        sql """
            CREATE TABLE test_segment_key_pruning_linked_drop (
                a VARCHAR(20) NOT NULL, b INT NOT NULL, v INT
            ) DUPLICATE KEY(a, b)
            DISTRIBUTED BY HASH(a) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "light_schema_change" = "true",
                        "disable_auto_compaction" = "true")
        """
        sql "INSERT INTO test_segment_key_pruning_linked_drop VALUES ('a', 1, 7)"
        sql "SYNC"
        def beforeDrop = readRowset("test_segment_key_pruning_linked_drop")
        assertFalse(beforeDrop.segments_key_bounds_aggregated ?: false)
        sql "ALTER TABLE test_segment_key_pruning_linked_drop DROP COLUMN b"
        waitForSchemaChangeDone {
            sql "SHOW ALTER TABLE COLUMN WHERE TableName = 'test_segment_key_pruning_linked_drop' ORDER BY CreateTime DESC LIMIT 1"
            time 120
        }
        def afterDrop = readRowset("test_segment_key_pruning_linked_drop")
        if (!isCloudMode()) {
            assertEquals(beforeDrop.segments_key_bounds, afterDrop.segments_key_bounds,
                         "linked DROP must preserve the old encoded bounds")
            assertEquals(["a", "v"], afterDrop.tablet_schema.column.collect { it.name })
        }
        [false, true].each { enabled ->
            setBeConfigTemporary([enable_segment_key_range_pruning: enabled]) {
                quickTest("${enabled ? 'on' : 'off'}_linked_drop", """
                    SELECT a, v FROM test_segment_key_pruning_linked_drop
                    WHERE a <= 'a' ORDER BY a, v
                """, true)
            }
        }

        sql "DROP TABLE IF EXISTS test_segment_key_pruning_linked_add"
        sql """
            CREATE TABLE test_segment_key_pruning_linked_add (
                k1 INT NOT NULL, k2 INT NOT NULL, k3 INT NOT NULL, k4 INT NOT NULL, v INT
            ) DUPLICATE KEY(k1, k2, k3, k4)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "light_schema_change" = "true",
                        "disable_auto_compaction" = "true")
        """
        sql "INSERT INTO test_segment_key_pruning_linked_add VALUES (1, 2, 3, 100, 7)"
        sql "SYNC"
        def beforeAdd = readRowset("test_segment_key_pruning_linked_add")
        sql "ALTER TABLE test_segment_key_pruning_linked_add ADD COLUMN k_new INT KEY NOT NULL DEFAULT '0' AFTER k3"
        waitForSchemaChangeDone {
            sql "SHOW ALTER TABLE COLUMN WHERE TableName = 'test_segment_key_pruning_linked_add' ORDER BY CreateTime DESC LIMIT 1"
            time 120
        }
        def afterAdd = readRowset("test_segment_key_pruning_linked_add")
        if (!isCloudMode()) {
            assertEquals(beforeAdd.segments_key_bounds, afterAdd.segments_key_bounds,
                         "linked ADD must preserve the old encoded bounds")
            assertEquals(["k1", "k2", "k3", "k_new", "k4", "v"],
                         afterAdd.tablet_schema.column.collect { it.name })
        }
        [false, true].each { enabled ->
            setBeConfigTemporary([enable_segment_key_range_pruning: enabled]) {
                quickTest("${enabled ? 'on' : 'off'}_linked_add", """
                    SELECT k1, k2, k3, k_new, k4, v FROM test_segment_key_pruning_linked_add
                    WHERE k1 = 1 AND k2 = 2 AND k3 = 3 AND k_new = 0 ORDER BY k4, v
                """, true)
            }
        }
    }

    sql "DROP TABLE IF EXISTS test_segment_key_pruning_mow_add"
    sql """
        CREATE TABLE test_segment_key_pruning_mow_add (
            k1 INT NOT NULL, k2 INT NOT NULL, k3 INT NOT NULL, k4 INT NOT NULL, v INT
        ) UNIQUE KEY(k1, k2, k3, k4)
        DISTRIBUTED BY HASH(k1) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "enable_unique_key_merge_on_write" = "true",
                    "disable_auto_compaction" = "true")
    """
    sql "INSERT INTO test_segment_key_pruning_mow_add VALUES (1, 2, 3, 100, 7)"
    sql "ALTER TABLE test_segment_key_pruning_mow_add ADD COLUMN k_new INT KEY NOT NULL DEFAULT '0' AFTER k3"
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE TableName = 'test_segment_key_pruning_mow_add' ORDER BY CreateTime DESC LIMIT 1"
        time 120
    }
    [false, true].each { enabled ->
        setBeConfigTemporary([enable_segment_key_range_pruning: enabled]) {
            quickTest("${enabled ? 'on' : 'off'}_mow_add", """
                SELECT k1, k2, k3, k_new, k4, v FROM test_segment_key_pruning_mow_add
                WHERE k1 = 1 AND k2 = 2 AND k3 = 3 AND k_new = 0 ORDER BY k4, v
            """, true)
        }
    }
}
