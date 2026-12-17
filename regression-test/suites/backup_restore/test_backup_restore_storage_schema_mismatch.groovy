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

// Restoring into an existing table without atomic restore attaches the backup data files to the local table
// metadata, so column unique ids and secondary index ids of both tables must be the same.
suite("test_backup_restore_storage_schema_mismatch", "backup_restore") {
    if (isCloudMode()) {
        // Restoring a snapshot kept on local is not supported in cloud mode.
        return
    }
    String dbName = "test_backup_restore_storage_schema_mismatch_db"
    sql "CREATE DATABASE IF NOT EXISTS ${dbName}"
    sql "USE ${dbName}"

    def syncer = getSyncer()
    syncer.context.db = dbName
    String colSnapshot = "br_storage_schema_col_snap_" + UUID.randomUUID().toString().replace("-", "")
    String idxSnapshot = "br_storage_schema_idx_snap_" + UUID.randomUUID().toString().replace("-", "")

    // 1. Column unique id mismatch: after dropping tmp, v keeps column unique id 2 in the backup.
    sql "DROP TABLE IF EXISTS br_storage_schema_col FORCE"
    sql """
        CREATE TABLE br_storage_schema_col (k INT, tmp INT, v STRING)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "light_schema_change" = "true")
    """
    sql "INSERT INTO br_storage_schema_col VALUES (1, 10, 'apple'), (2, 20, 'banana')"
    sql "ALTER TABLE br_storage_schema_col DROP COLUMN tmp"
    sql """BACKUP SNAPSHOT ${dbName}.${colSnapshot} TO `__keep_on_local__`
        ON (br_storage_schema_col) PROPERTIES ("type" = "full")"""
    syncer.waitSnapshotFinish()

    // A table created by hand has the same logical schema, but v gets column unique id 1.
    sql "DROP TABLE br_storage_schema_col FORCE"
    sql """
        CREATE TABLE br_storage_schema_col (k INT, v STRING)
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "light_schema_change" = "true")
    """
    assertTrue(syncer.getSnapshot(colSnapshot, "br_storage_schema_col"))
    assertTrue(syncer.restoreSnapshot())
    syncer.waitRestoreError(dbName, "already exist but with different schema")

    // Restoring after dropping the hand-made table creates it from the backup.
    sql "DROP TABLE br_storage_schema_col FORCE"
    assertTrue(syncer.getSnapshot(colSnapshot, "br_storage_schema_col"))
    assertTrue(syncer.restoreSnapshot())
    syncer.waitAllRestoreFinish(dbName)
    def restoreRows = sql_return_maparray "SHOW RESTORE FROM ${dbName}"
    assertEquals("FINISHED", restoreRows.last().State)
    order_qt_col "SELECT * FROM br_storage_schema_col"

    // 2. Secondary index id mismatch: a table created by hand allocates a new id for idx_v.
    sql "DROP TABLE IF EXISTS br_storage_schema_idx FORCE"
    sql """
        CREATE TABLE br_storage_schema_idx (
            k INT,
            v STRING,
            INDEX idx_v (v) USING INVERTED PROPERTIES ("parser" = "english")
        )
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO br_storage_schema_idx VALUES (1, 'hello world'), (2, 'apache doris')"
    sql """BACKUP SNAPSHOT ${dbName}.${idxSnapshot} TO `__keep_on_local__`
        ON (br_storage_schema_idx) PROPERTIES ("type" = "full")"""
    syncer.waitSnapshotFinish()

    sql "DROP TABLE br_storage_schema_idx FORCE"
    sql """
        CREATE TABLE br_storage_schema_idx (
            k INT,
            v STRING,
            INDEX idx_v (v) USING INVERTED PROPERTIES ("parser" = "english")
        )
        DUPLICATE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    assertTrue(syncer.getSnapshot(idxSnapshot, "br_storage_schema_idx"))
    assertTrue(syncer.restoreSnapshot())
    syncer.waitRestoreError(dbName, "already exist but with different schema")

    sql "DROP TABLE br_storage_schema_idx FORCE"
    assertTrue(syncer.getSnapshot(idxSnapshot, "br_storage_schema_idx"))
    assertTrue(syncer.restoreSnapshot())
    syncer.waitAllRestoreFinish(dbName)
    restoreRows = sql_return_maparray "SHOW RESTORE FROM ${dbName}"
    assertEquals("FINISHED", restoreRows.last().State)
    // MATCH must be pushed down to the inverted index; enable_common_expr_pushdown is fuzzed in branch-4.1.
    sql "SET enable_common_expr_pushdown = true"
    sql "SET enable_match_without_inverted_index = false"
    sql "SET enable_fallback_on_missing_inverted_index = false"
    order_qt_idx "SELECT * FROM br_storage_schema_idx WHERE v MATCH_ANY 'hello doris'"

    // The restored table keeps the ids of the backup, so restoring into it again is allowed.
    sql "TRUNCATE TABLE br_storage_schema_idx"
    assertTrue(syncer.getSnapshot(idxSnapshot, "br_storage_schema_idx"))
    assertTrue(syncer.restoreSnapshot())
    syncer.waitAllRestoreFinish(dbName)
    restoreRows = sql_return_maparray "SHOW RESTORE FROM ${dbName}"
    assertEquals("FINISHED", restoreRows.last().State)
    order_qt_idx_again "SELECT * FROM br_storage_schema_idx WHERE v MATCH_ANY 'hello doris'"
}
