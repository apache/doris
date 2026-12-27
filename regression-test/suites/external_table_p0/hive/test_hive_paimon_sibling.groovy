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

suite("test_hive_paimon_sibling", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableHiveTest"))
            || !"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }

    String host = context.config.otherConfigs.get("externalEnvIp")
    String hms = context.config.otherConfigs.get("hive3HmsPort")
    String hdfs = context.config.otherConfigs.get("hive3HdfsPort")
    String common = """
        'hive.metastore.uris' = 'thrift://${host}:${hms}',
        'fs.defaultFS' = 'hdfs://${host}:${hdfs}',
        'warehouse' = 'hdfs://${host}:${hdfs}/user/hive/warehouse'
    """
    sql "DROP CATALOG IF EXISTS hive_paimon_gateway"
    sql "DROP CATALOG IF EXISTS hive_paimon_reference"
    sql "DROP CATALOG IF EXISTS hive_paimon_default"
    sql "DROP CATALOG IF EXISTS hive_paimon_fresh"
    sql """CREATE CATALOG hive_paimon_reference PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', ${common})"""
    sql """CREATE CATALOG hive_paimon_gateway PROPERTIES (
            'type'='hms', 'paimon.catalog.type'='filesystem', ${common})"""

    // Existing Hive catalogs need no extra Paimon settings.
    sql """CREATE CATALOG hive_paimon_default PROPERTIES (
            'type'='hms', 'hive.metastore.uris'='thrift://${host}:${hms}')"""

    sql """CREATE CATALOG hive_paimon_fresh PROPERTIES (
            'type'='hms', 'meta.cache.paimon.table.ttl-second'='0', ${common})"""

    // Both catalogs see the same HMS registration. Start with a table created outside the gateway.
    sql "SWITCH hive_paimon_reference"
    sql "CREATE DATABASE IF NOT EXISTS hive_paimon_sibling_db"
    sql "USE hive_paimon_sibling_db"
    sql "DROP TABLE IF EXISTS events"
    sql """CREATE TABLE events (id INT, name STRING, amount DECIMAL(10,2), region STRING)
           ENGINE=paimon PARTITION BY (region) () PROPERTIES ('file.format'='parquet')"""
    sql "INSERT INTO events VALUES (1, 'alice', 95.50, 'east'), (2, NULL, 87.00, 'west')"
    sql "INSERT INTO events VALUES (3, 'charlie', 92.30, 'east'), (4, 'diana', NULL, 'north')"

    sql "SWITCH hive_paimon_gateway"
    sql "USE hive_paimon_sibling_db"
    String reference = "hive_paimon_reference.hive_paimon_sibling_db.events"
    def compare = { String statement ->
        def expected = sql(statement.replace("events", reference))
        def actual = sql(statement)
        assertEquals(expected, actual, statement)
    }

    qt_no_warehouse """SELECT id, name FROM hive_paimon_default.hive_paimon_sibling_db.events ORDER BY id"""
    compare("DESC events")
    compare("SHOW PARTITIONS FROM events")
    compare("SHOW CREATE TABLE events")
    String ddl = sql("SHOW CREATE TABLE events")[0][1]
    assertTrue(ddl.toLowerCase().contains("engine=paimon"), ddl)
    assertTrue(ddl.contains("file.format"), ddl)
    // A shared planning bug can make both catalogs agree on the same incomplete result.
    checkPaimonReaders { check ->
        check("SELECT id,name,region FROM events WHERE region='east' ORDER BY id",
                [[1,"alice","east"],[3,"charlie","east"]])
        check("SELECT id,name FROM events FOR VERSION AS OF 1 ORDER BY id", [[1,"alice"],[2,null]])
        check("SELECT id FROM events@incr('startSnapshotId'=1,'endSnapshotId'=2) ORDER BY id", [[3],[4]])
        check("SELECT id FROM events WHERE amount IS NULL OR name IS NULL ORDER BY id", [[2],[4]])
    }
    for (boolean jni : [false, true]) {
        sql "SET force_jni_scanner=${jni}"
        String query = "SELECT id, name, amount, region FROM events ORDER BY id"
        String plan = sql("EXPLAIN VERBOSE ${query}").collect { it[0] }.join("\n")
        assertTrue(plan.contains("SplitStat [type=" + (jni ? "JNI" : "NATIVE")), plan)
        compare(query)
        "qt_reader_${jni}" query
        compare("SELECT id FROM events WHERE region='east' AND CAST(id AS STRING)='3' ORDER BY id")
        compare("SELECT id, name FROM events FOR VERSION AS OF 1 ORDER BY id")
        compare("SELECT id FROM events@options('scan.snapshot-id'='1') ORDER BY id")
        compare("SELECT id FROM events@incr('startSnapshotId'=1, 'endSnapshotId'=2) ORDER BY id")
    }
    sql "SET force_jni_scanner=false"
    compare("SELECT id, __paimon_file_path, __paimon_row_index FROM events ORDER BY id")
    qt_main "SELECT id FROM events@branch(main) ORDER BY id"
    test {
        sql "SELECT * FROM events@tag(no_such_tag)"
        exception "can't find snapshot by tag: no_such_tag"
    }
    test {
        sql "SELECT * FROM events@branch(no_such_branch)"
        exception "can't find branch: no_such_branch"
    }
    test {
        sql "SELECT * FROM events FOR VERSION AS OF 77"
        exception "can't find snapshot by id: 77"
    }
    test {
        sql "SELECT * FROM events@options('doris.internal.paimon.options'='true')"
        exception "Unsupported Paimon query option"
    }
    qt_at_version "SELECT id, name FROM events FOR VERSION AS OF 1 ORDER BY id"
    qt_incremental "SELECT id FROM events@incr('startSnapshotId'=1, 'endSnapshotId'=2) ORDER BY id"
    qt_options "SELECT id FROM events@options('scan.snapshot-id'='1') ORDER BY id"
    qt_snapshots "SELECT snapshot_id, commit_kind FROM events\$snapshots ORDER BY snapshot_id"
    compare("SELECT schema_id FROM events\$schemas ORDER BY schema_id")
    compare("SELECT snapshot_id, total_record_count FROM events\$snapshots ORDER BY snapshot_id")
    compare("SELECT COUNT(*) FROM events\$files")
    compare("SELECT COUNT(*) FROM events\$partitions")
    compare("SELECT COUNT(*) FROM events\$audit_log")

    // Cross the catalog boundary in both directions after warming metadata.
    sql "INSERT INTO ${reference} (region, id) VALUES ('east', 5)"
    sql "REFRESH TABLE events"
    qt_after_refresh "SELECT id, name, amount FROM events WHERE region='east' ORDER BY id"
    sql "INSERT INTO events (region, amount, name, id) VALUES ('south', 86.50, 'erin', 6)"
    sql "REFRESH TABLE ${reference}"
    compare("SELECT * FROM events ORDER BY id")
    // Warming the no-cache gateway before an ALTER through a different catalog must not hide the new column.
    sql "DESC hive_paimon_fresh.hive_paimon_sibling_db.events"
    sql "ALTER TABLE events ADD COLUMN score BIGINT"
    qt_uncached_schema "DESC hive_paimon_fresh.hive_paimon_sibling_db.events"
    sql "INSERT INTO events VALUES (7, 'greg', 77.00, 'east', 100)"
    sql "REFRESH TABLE ${reference}"
    compare("DESC events")
    qt_after_alter "SELECT id, score FROM events ORDER BY id"
    qt_old_schema "SELECT * FROM events FOR VERSION AS OF 1 ORDER BY id"

    // No explicit engine still creates a Hive table. A single statement must keep both owners.
    sql "DROP TABLE IF EXISTS labels"
    sql "CREATE TABLE labels (id INT, label STRING) PROPERTIES ('file_format'='parquet')"
    sql "INSERT INTO labels VALUES (1, 'a'), (3, 'c'), (7, 'g')"
    qt_mixed """SELECT e.id, e.name, l.label FROM events e JOIN labels l ON e.id=l.id ORDER BY e.id"""

    sql "DROP TABLE IF EXISTS keyed"
    sql """CREATE TABLE keyed (id INT NOT NULL, v STRING, items ARRAY<INT>) ENGINE=paimon
           PROPERTIES ('primary-key'='id', 'bucket'='2', 'file.format'='orc')"""
    sql "INSERT INTO keyed VALUES (1, 'old', [1,2]), (2, 'unchanged', NULL)"
    sql "INSERT INTO keyed VALUES (1, 'new', [3,4])"
    qt_keyed "SELECT id, v, items[1] FROM keyed ORDER BY id"
    sql "INSERT OVERWRITE TABLE keyed SELECT 3, 'replaced', [5,6]"
    qt_overwrite "SELECT id, v, items[2] FROM keyed ORDER BY id"
    test {
        sql "INSERT INTO keyed PARTITION(p1) VALUES (4, 'invalid', NULL)"
        exception "Paimon tables do not support PARTITION name lists"
    }
    test {
        sql "CREATE TABLE invalid_distribution (id INT) ENGINE=paimon DISTRIBUTED BY HASH(id) BUCKETS 2"
        exception "Paimon doesn't support"
    }

    // Row changes must choose the same transaction and writer as INSERT, including MERGE's two paths.
    sql "DROP TABLE IF EXISTS row_dml_check"
    sql """CREATE TABLE row_dml_check (id INT NOT NULL, v INT) ENGINE=paimon
           PROPERTIES ('primary-key'='id', 'bucket'='2')"""
    sql "INSERT INTO row_dml_check VALUES (1,10),(2,20),(3,30)"
    sql "UPDATE row_dml_check SET v=v+1 WHERE id=1"
    qt_updated "SELECT * FROM row_dml_check ORDER BY id"
    sql "DELETE FROM row_dml_check WHERE id=2"
    qt_deleted "SELECT * FROM row_dml_check ORDER BY id"
    sql """MERGE INTO row_dml_check t USING (SELECT 3 AS id, 33 AS v UNION ALL SELECT 4, 44) s
           ON t.id=s.id WHEN MATCHED THEN UPDATE SET t.v=s.v
           WHEN NOT MATCHED THEN INSERT (id,v) VALUES (s.id,s.v)"""
    qt_merged "SELECT * FROM row_dml_check ORDER BY id"
    sql "REFRESH DATABASE hive_paimon_reference.hive_paimon_sibling_db"
    qt_reference """SELECT * FROM hive_paimon_reference.hive_paimon_sibling_db.row_dml_check ORDER BY id"""

    String user = "hive_paimon_sibling_reader"
    String password = "Read_Only_8723"
    sql "DROP USER IF EXISTS '${user}'@'%'"
    sql "CREATE USER '${user}'@'%' IDENTIFIED BY '${password}'"
    try {
        if (isCloudMode()) {
            String cluster = sql("SHOW CLUSTERS")[0][0]
            sql "GRANT USAGE_PRIV ON CLUSTER `${cluster}` TO '${user}'@'%'"
        }
        // The regression harness selects its internal database before running the user query.
        sql "CREATE DATABASE IF NOT EXISTS internal.regression_test"
        sql "GRANT SELECT_PRIV ON internal.regression_test.* TO '${user}'@'%'"
        sql "GRANT SELECT_PRIV ON hive_paimon_gateway.hive_paimon_sibling_db.labels TO '${user}'@'%'"
        connect(user, password, context.config.jdbcUrl) {
            test {
                sql "SELECT * FROM hive_paimon_gateway.hive_paimon_sibling_db.events\$snapshots"
                exception "denied"
            }
        }
        sql "GRANT SELECT_PRIV ON hive_paimon_gateway.hive_paimon_sibling_db.events TO '${user}'@'%'"
        connect(user, password, context.config.jdbcUrl) {
            qt_authorized """SELECT snapshot_id FROM hive_paimon_gateway.hive_paimon_sibling_db.events\$snapshots
                            WHERE snapshot_id <= 2 ORDER BY snapshot_id"""
        }
    } finally {
        sql "DROP USER '${user}'@'%'"
    }
}
