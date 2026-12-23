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

suite("test_hive_catalog_paimon_read_parity", "p0,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }

    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def mixed = "mixed_${suffix}"
    def dedicated = "dedicated_${suffix}"
    def db = "hms_parity_${suffix}"
    def catalogs = [dedicated, mixed]
    def connection = """
        'hive.metastore.uris'='thrift://${host}:${hmsPort}',
        'warehouse'='s3://warehouse/wh', 'location-in-properties'='true',
        'fs.s3.support'='true', 's3.endpoint'='http://${host}:${minioPort}',
        's3.region'='us-east-1', 's3.access_key'='admin', 's3.secret_key'='password',
        's3.path.style.access'='true', 'use_path_style'='true'
    """
    def physical = "physical_${suffix}"
    def batch = "paimon.table-option.read.batch-size"
    def saved = ["force_jni_scanner", "enable_paimon_rust_reader", "enable_file_scanner_v2",
                 "enable_profile"].collectEntries { [(it): sql("SELECT @@${it}")[0][0]] }
    def refresh = { name -> catalogs.each { sql "REFRESH TABLE ${it}.${db}.${name}" } }
    def writeDb = "${dedicated}.${db}"
    boolean created = false
    try {
        test {
            sql "CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${connection}, '${batch}'='0')"
            exception "read.batch-size"
        }
        sql """CREATE CATALOG ${dedicated} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', ${connection}, '${batch}'='1024')"""
        sql "CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${connection}, '${batch}'='1024')"
        // Spark's filesystem catalog can create tags and branches on the same physical tables.
        sql "CREATE DATABASE ${writeDb} PROPERTIES ('location'='s3://warehouse/wh/${db}.db')"
        created = true
        sql "SET enable_paimon_rust_reader=false"
        sql "SET force_jni_scanner=false"

        sql """CREATE TABLE ${writeDb}.events (id INT, region STRING) ENGINE=paimon
               PARTITION BY (region) () PROPERTIES ('metastore.partitioned-table'='false',
               'file.format'='parquet', 'partition.default-name'='missing_region')"""
        sql """INSERT INTO ${writeDb}.events VALUES
               (1,'east'), (1,'east'), (2,'west'), (3,'north/south=1'), (4,NULL)"""
        def expectedEast = sql("SELECT id FROM ${writeDb}.events WHERE region='east' ORDER BY id")
        assertEquals(2, expectedEast.size())
        [false, true].each { forceJni ->
            sql "SET force_jni_scanner=${forceJni}"
            catalogs.each { catalog ->
                def scan = "SELECT id FROM ${catalog}.${db}.events WHERE region='east' ORDER BY id"
                explain {
                    verbose true
                    sql scan
                    check { plan ->
                        def splits = plan =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
                        return splits.find() && splits.group(2).toInteger() > 0
                                && splits.group(1) == (forceJni ? "0" : splits.group(2))
                    }
                }
                assertEquals(expectedEast, sql(scan))
            }
        }
        sql "SET force_jni_scanner=false"
        def expected = sql("SELECT DISTINCT region FROM ${writeDb}.events ORDER BY region")
        assertEquals(4, expected.size())
        def allPartitions = sql("SHOW PARTITIONS FROM ${writeDb}.events")
        assertEquals(expected.size(), allPartitions.size())
        catalogs.each { catalog ->
            def table = "${catalog}.${db}.events"
            def args = "'catalog'='${catalog}', 'database'='${db}', 'table'='events'"
            assertEquals(expected, sql("SELECT region FROM partition_values(${args}) ORDER BY region"))
            assertEquals(allPartitions.collect { [it[0]] }, sql("SELECT * FROM partitions(${args}) ORDER BY 1"))
            assertEquals(allPartitions, sql("SHOW PARTITIONS FROM ${table}"))
            def east = allPartitions.findAll { it[0] == "region=east" }
            assertEquals(1, east.size())
            assertEquals(5, east[0].size())
            assertEquals(east, sql("SHOW PARTITIONS FROM ${table} WHERE PartitionName='region=east'"))
            assertEquals(east, sql("SHOW PARTITIONS FROM ${table} WHERE PartitionName LIKE 'region=e%'"))
            assertEquals([], sql("SHOW PARTITIONS FROM ${table} WHERE PartitionName='region=absent'"))
            assertEquals([allPartitions[-2]], sql("""SHOW PARTITIONS FROM ${table}
                    ORDER BY PartitionName DESC LIMIT 1 OFFSET 1"""))
            test {
                sql "SHOW PARTITIONS FROM ${table} WHERE State='NORMAL'"
                exception "Only PartitionName"
            }
            test {
                sql "ANALYZE TABLE ${table} PARTITION (`region=east`) WITH FULL WITH SYNC"
                exception "Partition-level ANALYZE is not supported for Paimon tables"
            }
            test {
                sql "ALTER CATALOG ${catalog} SET PROPERTIES ('${batch}'='0')"
                exception "read.batch-size"
            }
            assertEquals(expected, sql("SELECT DISTINCT region FROM ${table} ORDER BY region"))
        }
        assertEquals(sql("SELECT region, COUNT(*) FROM ${writeDb}.events GROUP BY region ORDER BY region"),
                sql("SELECT region, COUNT(*) FROM ${mixed}.${db}.events GROUP BY region ORDER BY region"))

        sql """CREATE TABLE ${writeDb}.history (id INT, payload STRING) ENGINE=paimon
               PROPERTIES ('file.format'='parquet')"""
        sql "INSERT INTO ${writeDb}.history VALUES (1, 'first')"
        def first = sql("SELECT id, payload FROM ${writeDb}.history ORDER BY id")
        assertEquals(1, first.size())
        def snapshot = sql("SELECT MAX(snapshot_id) FROM ${writeDb}.history\$snapshots")[0][0]
        spark_paimon_multi """
            CALL paimon.sys.create_tag(table => '${db}.history', tag => 'baseline', snapshot => ${snapshot});
            CALL paimon.sys.create_branch('${db}.history', 'audit', 'baseline');
        """
        def millis = spark_paimon("""
            SELECT unix_millis(CAST(convert_timezone('UTC', current_timezone(), commit_time) AS TIMESTAMP))
            FROM paimon.${db}.`history\$snapshots` WHERE snapshot_id=${snapshot}
        """)[0][0]
        sql "ALTER TABLE ${writeDb}.history ADD COLUMN extra INT NULL"
        sql "INSERT INTO ${writeDb}.history VALUES (2, 'second', 42)"
        refresh("history")
        def latest = sql("SELECT id, payload, extra FROM ${writeDb}.history ORDER BY id")
        assertEquals(first.size() + 1, latest.size())
        [false, true].each { forceJni ->
            sql "SET force_jni_scanner=${forceJni}"
            catalogs.each { catalog ->
                def table = "${catalog}.${db}.history"
                ["FOR VERSION AS OF ${snapshot}", "FOR TIME AS OF ${millis}", "@tag(baseline)",
                 "@branch(audit)", "@options('scan.snapshot-id'='${snapshot}')"].each { selector ->
                    assertEquals(first, sql("SELECT * FROM ${table} ${selector} ORDER BY id"))
                }
                def old = "(SELECT * FROM ${table} FOR VERSION AS OF ${snapshot}) o"
                def now = "(SELECT * FROM ${table}) n"
                ["${old} JOIN ${now}", "${now} JOIN ${old}"].each { relations ->
                    assertEquals(first, sql("""SELECT o.id, o.payload FROM ${relations}
                            ON o.id=n.id WHERE n.extra IS NULL ORDER BY o.id"""))
                }
                test {
                    sql "SELECT * FROM ${table}@options('read.batch-size'='0')"
                    exception "read.batch-size"
                }
                assertEquals(latest, sql("SELECT * FROM ${table} ORDER BY id"))
            }
        }
        assertEquals(latest, sql("""SELECT m.id, d.payload, m.extra FROM ${mixed}.${db}.history m
                JOIN ${writeDb}.history d ON m.id=d.id ORDER BY m.id"""))

        // The physical option is invalid. A plain read needs the catalog override even without @options.
        spark_paimon """ALTER TABLE paimon.${db}.history SET TBLPROPERTIES ('read.batch-size'='0')"""
        refresh("history")
        sql "CREATE CATALOG ${physical} PROPERTIES ('type'='hms', ${connection})"
        test {
            sql "SELECT id FROM ${physical}.${db}.history ORDER BY id"
            exception "read.batch-size"
        }
        catalogs.each { catalog ->
            def table = "${catalog}.${db}.history"
            assertEquals(latest, sql("SELECT * FROM ${table} ORDER BY id"))
            sql "ALTER CATALOG ${catalog} SET PROPERTIES ('${batch}'='2048')"
            assertEquals(latest, sql("SELECT * FROM ${table}@options('read.batch-size'='4096') ORDER BY id"))
        }

        sql """CREATE TABLE ${writeDb}.nested_events
               (id INT, payload ARRAY<INT>, event_time DATETIME(6)) ENGINE=paimon
               PROPERTIES ('file.format'='parquet')"""
        sql """INSERT INTO ${writeDb}.nested_events VALUES
               (1, [1, NULL, 3], '2026-01-02 03:04:05.123456'), (2, NULL, NULL)"""
        refresh("nested_events")
        def projection = "id, payload[1], payload[2], CAST(event_time AS STRING)"
        sql "SET force_jni_scanner=false"
        def nested = sql("SELECT ${projection} FROM ${writeDb}.nested_events ORDER BY id")
        [false, true].each { forceJni ->
            sql "SET force_jni_scanner=${forceJni}"
            catalogs.each { catalog ->
                assertEquals(nested, sql("SELECT ${projection} FROM ${catalog}.${db}.nested_events ORDER BY id"))
            }
        }

        // A PK merge and a delete must be visible through both entry points.
        sql """CREATE TABLE ${writeDb}.changes (id INT NOT NULL, v INT) ENGINE=paimon
               PROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='parquet',
                           'deletion-vectors.enabled'='true')"""
        sql "INSERT INTO ${writeDb}.changes VALUES (1, 10), (2, 20)"
        sql "INSERT INTO ${writeDb}.changes VALUES (1, 11)"
        sql "DELETE FROM ${writeDb}.changes WHERE id=2"
        refresh("changes")
        def sparkRows = spark_paimon("SELECT id, v FROM paimon.${db}.changes ORDER BY id")
        assertEquals(1, sparkRows.size())
        sql "SET enable_file_scanner_v2=true"
        sql "SET enable_profile=true"
        def profiles = new ProfileAction(context)
        catalogs.each { catalog ->
            def query = "SELECT id, v FROM ${catalog}.${db}.changes ORDER BY id"
            sql "SET force_jni_scanner=true"
            sql "SET enable_paimon_rust_reader=false"
            assertEquals(sparkRows.toString(), sql(query).toString())
            // PK splits with multiple runs or retracts may legitimately fall back to JNI.
            // Use the append table to prove Rust ran, independently of compaction timing.
            def appendScan = "SELECT id FROM ${catalog}.${db}.events ORDER BY id"
            def baseline = sql(appendScan)
            sql "SET enable_paimon_rust_reader=true"
            assertEquals(sparkRows.toString(), sql(query).toString())
            assertEquals(baseline, sql(appendScan))
            def queryId = sql("SELECT last_query_id()")[0][0].toString()
            def profile = profiles.getProfile(queryId, ["PaimonRustReader", "Profile Completion State: COMPLETE"])
            assertTrue(profile.contains("PaimonRustReader"))
        }
    } finally {
        try {
            saved.each { key, value -> sql "SET ${key}=${value}" }
            if (created) {
                ["events", "history", "nested_events", "changes"].each { sql "DROP TABLE IF EXISTS ${writeDb}.${it}" }
                sql "DROP DATABASE IF EXISTS ${writeDb}"
            }
        } finally {
            (catalogs + [physical]).each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
