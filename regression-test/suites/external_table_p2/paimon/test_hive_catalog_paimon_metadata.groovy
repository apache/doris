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

suite("test_hive_catalog_paimon_metadata", "p2,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def hdfsPort = context.config.otherConfigs.get("hive3HdfsPort")
    def fs = "hdfs://${host}:${hdfsPort}"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def writer = "paimon_meta_writer_${suffix}"
    def mixed = "paimon_meta_reader_${suffix}"
    def db = "paimon_meta_${suffix}"
    def location = "${fs}/user/hive/warehouse/${db}_custom"
    def writeDb = "${writer}.${db}"
    String name = "events_${suffix}"
    def upperName = name.toUpperCase(Locale.ROOT)
    def writeTable = "${writeDb}.${name}"
    def connection = "'hive.metastore.uris'='thrift://${host}:${hmsPort}', 'fs.defaultFS'='${fs}'"
    boolean databaseCreated = false
    try {
        sql """CREATE CATALOG ${writer} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', ${connection}, 'warehouse'='${fs}/user/hive/warehouse')"""
        sql "CREATE DATABASE ${writeDb} PROPERTIES ('location'='${location}')"
        databaseCreated = true
        sql """CREATE TABLE ${writeTable} (
            id BIGINT NOT NULL COMMENT 'row identifier', payload STRING, event_time DATETIME
        ) ENGINE=paimon PROPERTIES ('primary-key'='id', 'bucket'='1')"""
        [0, 1, 2].each { mode ->
            def reader = "${mixed}_${mode}"
            def readDb = "${reader}.${db}"
            def table = "${readDb}.${name}"
            sql """CREATE CATALOG ${reader} PROPERTIES (
                'type'='hms', ${connection}, 'only_test_lower_case_table_names'='${mode}')"""
            assertTrue(sql("SHOW DATABASES FROM ${reader}").any { it[0] == db })
            assertEquals([[name]], sql("SHOW TABLES FROM ${readDb}"))
            assertEquals([[name]], sql("SHOW TABLES FROM ${readDb} LIKE '${name}'"))
            assertTrue(sql("SHOW CREATE DATABASE ${readDb}")[0][1].contains(location))
            def ddl = sql("SHOW CREATE TABLE ${table}")[0][1]
            assertTrue(ddl.contains("${location}/${name}"))
            assertTrue(ddl.contains("org.apache.paimon.hive.mapred.PaimonInputFormat"))
            assertTrue(ddl.contains("row identifier"))

            // Both catalog types expose the same Paimon nullability for each SQL metadata path.
            def checkColumns = { names ->
                def columns = sql("DESC ${writeTable}").collectEntries { [(it[0]): it[2].toUpperCase()] }
                assertEquals(names, columns.keySet().toList())
                assertEquals(columns, sql("DESC ${table}").collectEntries { [(it[0]): it[2].toUpperCase()] })
                [false, true].each { full ->
                    def command = full ? "SHOW FULL COLUMNS" : "SHOW COLUMNS"
                    int nullIndex = full ? 3 : 2
                    assertEquals(columns, sql("${command} FROM ${table}").collectEntries { [(it[0]): it[nullIndex]] })
                    assertEquals([id: columns["id"]], sql("${command} FROM ${table} LIKE 'id'")
                            .collectEntries { [(it[0]): it[nullIndex]] })
                    ["NO", "YES"].each { nullable ->
                        assertEquals(columns.findAll { column, flag -> flag == nullable },
                                sql("${command} FROM ${table} WHERE `Null`='${nullable}'")
                                        .collectEntries { [(it[0]): it[nullIndex]] })
                    }
                }
                assertEquals(columns, sql("""
                    SELECT COLUMN_NAME, IS_NULLABLE FROM ${reader}.information_schema.columns
                    WHERE TABLE_SCHEMA IN ('${db}', '${readDb}') AND TABLE_NAME='${name}'""")
                        .collectEntries { [(it[0]): it[1]] })
            }
            def initialColumns = ["id", "payload", "event_time"]
            checkColumns(mode == 0 ? initialColumns : initialColumns + ["extra"])
            if (mode == 0) {
                assertEquals([], sql("SELECT id FROM ${table}"))
                test {
                    sql "SELECT id FROM ${readDb}.${upperName}"
                    exception "does not exist"
                }
                sql "INSERT INTO ${writeTable} VALUES (1, 'first', NULL)"
                sql "REFRESH TABLE ${table}"
                assertEquals([[1L, "first"]], sql("SELECT id, payload FROM ${table} WHERE event_time IS NULL"))
                def snapshots = sql("SELECT snapshot_id FROM ${table}\$snapshots ORDER BY snapshot_id")
                sql "ALTER TABLE ${writeTable} ADD COLUMN extra STRING NULL"
                sql "REFRESH TABLE ${writeTable}"
                sql "REFRESH TABLE ${table}"
                checkColumns(initialColumns + ["extra"])
                assertEquals(snapshots, sql("SELECT snapshot_id FROM ${table}\$snapshots ORDER BY snapshot_id"))
            } else {
                assertEquals([[1L, "first"]], sql("SELECT ID, PAYLOAD FROM ${readDb}.${upperName}"))
            }
        }
    } finally {
        try {
            if (databaseCreated) {
                sql "DROP TABLE IF EXISTS ${writeTable}"
                sql "DROP DATABASE IF EXISTS ${writeDb}"
            }
        } finally {
            [0, 1, 2].each { mode -> sql "DROP CATALOG IF EXISTS ${mixed}_${mode}" }
            sql "DROP CATALOG IF EXISTS ${writer}"
        }
    }
}
