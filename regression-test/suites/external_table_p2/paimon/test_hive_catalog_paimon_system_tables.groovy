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

suite("test_hive_catalog_paimon_system_tables", "p2,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def hdfsPort = context.config.otherConfigs.get("hive3HdfsPort")
    def fs = "hdfs://${host}:${hdfsPort}"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def writer = "paimon_sys_writer_${suffix}"
    def mixed = "paimon_sys_mixed_${suffix}"
    def db = "paimon_sys_${suffix}"
    def user = "paimon_sys_reader_${suffix}"
    def dedicatedTable = "${writer}.${db}.events"
    def table = "${mixed}.${db}.events"
    def connection = "'hive.metastore.uris'='thrift://${host}:${hmsPort}', 'fs.defaultFS'='${fs}'"
    def sys = { base, name -> "${base}\$${name}" }
    def metadataTables = ["manifests", "snapshots", "options", "schemas", "partitions", "buckets", "files", "tags",
                          "branches", "consumers", "aggregation_fields", "statistics", "table_indexes"]
    def dataTables = ["ro", "audit_log", "binlog"]
    def allSystemTables = metadataTables + dataTables
    def orderedRows = { statement -> sql(statement).collect { it.toString() }.sort() }
    boolean databaseCreated = false

    try {
        sql """CREATE CATALOG ${writer} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', 'warehouse'='${fs}/user/hive/warehouse', ${connection})"""
        sql "CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${connection})"
        sql "CREATE DATABASE ${writer}.${db}"
        databaseCreated = true
        sql """CREATE TABLE ${dedicatedTable} (id INT, region STRING, payload STRING)
               ENGINE=paimon PARTITION BY (region) ()"""
        sql "INSERT INTO ${dedicatedTable} VALUES (1, 'east', 'first')"
        assertEquals([[1L]], sql("SELECT snapshot_id FROM ${sys(table, 'snapshots')}"))
        sql "INSERT INTO ${dedicatedTable} VALUES (2, 'west', 'second'), (3, 'east', 'third')"
        sql "REFRESH DATABASE ${mixed}.${db}"

        metadataTables.each { name ->
            def source = sys(dedicatedTable, name)
            def target = sys(table, name)
            assertEquals(sql("DESC ${source}"), sql("DESC ${target}"), "Schema for ${name}".toString())
            assertEquals(orderedRows("SELECT * FROM ${source}"), orderedRows("SELECT * FROM ${target}"),
                    "Rows for ${name}".toString())
        }
        sql "SET enable_paimon_rust_reader=false"
        [false, true].each { forceJni ->
            sql "SET force_jni_scanner=${forceJni}"
            dataTables.each { name ->
                def source = sys(dedicatedTable, name)
                def target = sys(table, name)
                assertEquals(sql("DESC ${source}"), sql("DESC ${target}"), "Schema for ${name}".toString())
                def expected = orderedRows("SELECT * FROM ${source}")
                assertEquals(3, expected.size(), "Row count for ${name}".toString())
                assertEquals(expected, orderedRows("SELECT * FROM ${target}"), "Rows for ${name}".toString())
            }
        }

        assertEquals([[1, "east", null], [2, "west", null], [3, "east", null]], sql("""
            SELECT id[1], region[1], region[2] FROM ${sys(table, "binlog")} ORDER BY id[1]"""))
        def snapshots = sys(table, "snapshots")
        def range = "@incr('startSnapshotId'=1,'endSnapshotId'=2)"
        assertEquals([[2L, 0L]], sql("SELECT snapshot_id, schema_id FROM ${snapshots} WHERE snapshot_id > 1"))
        assertEquals([[2L, 2]], sql("""SELECT s.snapshot_id, p.id FROM ${snapshots} s JOIN ${table} p
                                      ON s.snapshot_id=p.id WHERE p.region='west'"""))
        assertEquals([[1]], sql("SELECT id FROM ${table} FOR VERSION AS OF 1"))
        assertEquals([[2], [3]], sql("SELECT id FROM ${table} ${range} ORDER BY id"))
        assertEquals([[2], [3]], sql("SELECT id FROM ${sys(table, 'ro')} ${range} ORDER BY id"))
        assertEquals([[3L]], sql("SELECT CAST(SUM(record_count) AS BIGINT) FROM ${sys(table, 'partitions')} ${range}"))
        assertEquals([[0L]], sql("""SELECT COUNT(*) FROM ${sys(table, 'table_indexes')}
                                    @options('scan.snapshot-id'='1')"""))
        ["files", "buckets", "snapshots"].each { name ->
            test {
                sql "SELECT COUNT(*) FROM ${sys(table, name)} @options('scan.snapshot-id'='1')"
                exception "does not support OPTIONS"
            }
        }
        test {
            sql "SELECT COUNT(*) FROM ${sys(table, 'files')} ${range}"
            exception "does not support INCR"
        }
        test {
            sql "SELECT * FROM ${snapshots} FOR VERSION AS OF 1"
            exception "Paimon system tables do not support time travel"
        }
        test {
            sql "SELECT * FROM ${table} FOR VERSION AS OF 99"
            exception "99"
        }
        test {
            sql "SELECT * FROM ${sys(table, 'unknown_suffix')}"
            exception "unknown_suffix"
        }

        sql "CREATE USER '${user}'@'%'"
        sql "GRANT SELECT_PRIV ON internal.regression_test.* TO '${user}'@'%'"
        connect(user, "", context.config.jdbcUrl) {
            allSystemTables.each { name ->
                test {
                    sql "SELECT * FROM ${sys(table, name)}"
                    exception "denied"
                }
            }
        }
        sql "GRANT SELECT_PRIV ON ${table} TO '${user}'@'%'"
        connect(user, "", context.config.jdbcUrl) {
            allSystemTables.each { name -> sql "SELECT * FROM ${sys(table, name)}" }
        }
        sql "REVOKE SELECT_PRIV ON ${table} FROM '${user}'@'%'"
        connect(user, "", context.config.jdbcUrl) {
            test {
                sql "SELECT * FROM ${snapshots}"
                exception "denied"
            }
        }

        sql "INSERT INTO ${dedicatedTable} VALUES (4, 'west', 'fourth')"
        sql "REFRESH CATALOG ${mixed}"
        assertEquals([[1L], [2L], [3L]], sql("SELECT snapshot_id FROM ${snapshots} ORDER BY snapshot_id"))
    } finally {
        try {
            sql "DROP USER IF EXISTS '${user}'@'%'"
            if (databaseCreated) {
                sql "DROP TABLE IF EXISTS ${dedicatedTable}"
                sql "DROP DATABASE IF EXISTS ${writer}.${db}"
            }
        } finally {
            [mixed, writer].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
