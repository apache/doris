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

import org.apache.doris.regression.action.ProfileAction

import java.util.regex.Pattern

// After a light schema change, the tablet keeps its old schema until the next load. A DELETE before
// that load creates an empty rowset with the newest schema version, and compaction takes its schema
// from that rowset. So the rowset must carry the table's current indexes and bloom filter columns.
suite("test_delete_after_light_schema_change") {
    def timeout = 60000

    // A bloom filter must survive DELETE and compaction.
    sql "DROP TABLE IF EXISTS test_delete_keeps_bloom_filter"
    sql """
        CREATE TABLE test_delete_keeps_bloom_filter (k INT, v INT)
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "bloom_filter_columns" = "v")
    """
    sql "INSERT INTO test_delete_keeps_bloom_filter VALUES (1, 1), (2, 0)"
    sql "INSERT INTO test_delete_keeps_bloom_filter VALUES (3, 100), (4, 200)"
    sql "ALTER TABLE test_delete_keeps_bloom_filter ADD COLUMN c INT"
    wait_for_last_col_change_finish("test_delete_keeps_bloom_filter", timeout)
    sql "DELETE FROM test_delete_keeps_bloom_filter WHERE k = 1"
    trigger_and_wait_compaction("test_delete_keeps_bloom_filter", "full")
    order_qt_bloom_filter "SELECT k, v, c FROM test_delete_keeps_bloom_filter"
    // The zone map [0, 200] cannot skip 50, so only the bloom filter removes the 3 rows.
    def token = UUID.randomUUID().toString()
    sql "SET enable_profile = true"
    sql """/* ${token} */ SELECT /*+ SET_VAR(enable_sql_cache = false) */ k
           FROM test_delete_keeps_bloom_filter WHERE v = 50"""
    def profileText = new ProfileAction(context).getProfileBySql(token, ["RowsBloomFilterFiltered"])
    def matcher = Pattern.compile("RowsBloomFilterFiltered:\\s+(\\d+)").matcher(profileText)
    assertTrue(matcher.find(), "RowsBloomFilterFiltered has no value: ${profileText}")
    assertEquals(3, matcher.group(1).toInteger())

    if (isCloudMode()) {
        return // The cases below read the index files of a local tablet.
    }

    def backendIps = [:]
    def backendHttpPorts = [:]
    getBackendIpHttpPort(backendIps, backendHttpPorts)

    // Each index has one tablet. Select the requested rollup explicitly.
    def indexIdsInFiles = { String table, String rollup = null ->
        def tablets = sql_return_maparray("SHOW TABLETS FROM ${table}")
        def tablet = rollup == null ? tablets[0] : tablets.find {
            sql_return_maparray("SHOW TABLET ${it.TabletId}")[0].IndexName == rollup
        }
        assertNotNull(tablet)
        def (code, out, err) = be_show_nested_index_file(
                backendIps[tablet.BackendId], backendHttpPorts[tablet.BackendId], tablet.TabletId)
        logger.info("index files of ${table}: code=${code}, out=${out}, err=${err}")
        def json = parseJson(out.trim())
        if (json.status == "E-6003") {
            return [] as Set // no index file
        }
        return json.rowsets*.segments.flatten()*.indices.flatten()*.index_id as Set
    }

    // An index that BUILD INDEX added must survive DELETE and compaction.
    sql "DROP TABLE IF EXISTS test_delete_after_build_index"
    sql """
        CREATE TABLE test_delete_after_build_index (k INT, v VARCHAR(50))
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "inverted_index_storage_format" = "V3")
    """
    sql "INSERT INTO test_delete_after_build_index VALUES (1, 'apple pie'), (2, 'banana split')"
    sql "INSERT INTO test_delete_after_build_index VALUES (3, 'apple tart'), (4, 'cherry')"
    sql """ALTER TABLE test_delete_after_build_index
           ADD INDEX idx_v (v) USING INVERTED PROPERTIES ("parser" = "english")"""
    wait_for_last_col_change_finish("test_delete_after_build_index", timeout)
    sql "BUILD INDEX idx_v ON test_delete_after_build_index"
    wait_for_last_build_index_finish("test_delete_after_build_index", timeout)
    assertEquals(1, indexIdsInFiles("test_delete_after_build_index").size())

    sql "DELETE FROM test_delete_after_build_index WHERE k = 1"
    trigger_and_wait_compaction("test_delete_after_build_index", "full")

    assertEquals(1, indexIdsInFiles("test_delete_after_build_index").size())
    // The query fails if any segment lacks the index.
    order_qt_match_after_build """
        SELECT /*+ SET_VAR(enable_match_without_inverted_index = false) */ k, v
        FROM test_delete_after_build_index WHERE v MATCH 'apple'
    """

    // An index that DROP INDEX removed must not come back.
    sql "DROP TABLE IF EXISTS test_delete_after_drop_index"
    sql """
        CREATE TABLE test_delete_after_drop_index (
            k INT, v VARCHAR(50), INDEX idx_old (v) USING INVERTED PROPERTIES ("parser" = "english")
        )
        DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "inverted_index_storage_format" = "V3")
    """
    sql "INSERT INTO test_delete_after_drop_index VALUES (1, 'apple pie'), (2, 'banana split')"
    sql "INSERT INTO test_delete_after_drop_index VALUES (3, 'apple tart'), (4, 'cherry')"
    def oldIndexIds = indexIdsInFiles("test_delete_after_drop_index")
    assertEquals(1, oldIndexIds.size())

    sql "DROP INDEX idx_old ON test_delete_after_drop_index"
    wait_for_last_build_index_finish("test_delete_after_drop_index", timeout)
    assertEquals(0, indexIdsInFiles("test_delete_after_drop_index").size())

    sql "DELETE FROM test_delete_after_drop_index WHERE k = 1"
    trigger_and_wait_compaction("test_delete_after_drop_index", "full")
    assertEquals(0, indexIdsInFiles("test_delete_after_drop_index").size())

    // A new index on the same column must be the only one after BUILD INDEX and compaction.
    sql """ALTER TABLE test_delete_after_drop_index
           ADD INDEX idx_new (v) USING INVERTED PROPERTIES ("parser" = "standard")"""
    wait_for_last_col_change_finish("test_delete_after_drop_index", timeout)
    sql "BUILD INDEX idx_new ON test_delete_after_drop_index"
    wait_for_last_build_index_finish("test_delete_after_drop_index", timeout)
    sql "DELETE FROM test_delete_after_drop_index WHERE k = 2"
    trigger_and_wait_compaction("test_delete_after_drop_index", "full")
    def newIndexIds = indexIdsInFiles("test_delete_after_drop_index")
    assertEquals(1, newIndexIds.size())
    assertTrue(newIndexIds.disjoint(oldIndexIds))
    order_qt_match_after_drop """
        SELECT /*+ SET_VAR(enable_match_without_inverted_index = false) */ k, v
        FROM test_delete_after_drop_index WHERE v MATCH 'apple'
    """

    // A rollup created after ADD COLUMN starts at schema version 0. A load uses the base
    // version, so stamping DELETE with the rollup version would tie the load after DROP.
    sql "DROP TABLE IF EXISTS test_delete_rollup_version"
    sql """
        CREATE TABLE test_delete_rollup_version (k INT, x INT, v VARCHAR(50))
        DUPLICATE KEY(k, x) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                    "inverted_index_storage_format" = "V3")
    """
    sql "ALTER TABLE test_delete_rollup_version ADD COLUMN extra INT"
    wait_for_last_col_change_finish("test_delete_rollup_version", timeout)
    sql "ALTER TABLE test_delete_rollup_version ADD ROLLUP r1 (x, k, v)"
    waitForSchemaChangeDone {
        sql """SHOW ALTER TABLE ROLLUP WHERE TableName = 'test_delete_rollup_version'
               ORDER BY CreateTime DESC LIMIT 1"""
        time 60
    }
    sql "ALTER TABLE test_delete_rollup_version ADD INDEX idx_v (v) USING INVERTED"
    wait_for_last_col_change_finish("test_delete_rollup_version", timeout)
    sql "INSERT INTO test_delete_rollup_version (k, x, v) VALUES (1, 1, 'apple'), (2, 2, 'banana')"
    sql "INSERT INTO test_delete_rollup_version (k, x, v) VALUES (3, 3, 'cherry'), (4, 4, 'date')"
    assertEquals(1, indexIdsInFiles("test_delete_rollup_version", "r1").size())

    sql "DROP INDEX idx_v ON test_delete_rollup_version"
    wait_for_last_build_index_finish("test_delete_rollup_version", timeout)
    sql "DELETE FROM test_delete_rollup_version WHERE k = 1"
    trigger_and_wait_compaction("test_delete_rollup_version", "full")
    assertEquals(0, indexIdsInFiles("test_delete_rollup_version", "r1").size())
}
