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

suite("test_hive_catalog_paimon_cache", "p2,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def hdfsPort = context.config.otherConfigs.get("hive3HdfsPort")
    def fs = "hdfs://${host}:${hdfsPort}"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def writer = "paimon_cache_writer_${suffix}"
    def mixed = "paimon_cache_reader_${suffix}"
    def db = "paimon_cache_${suffix}"
    def writeDb = "${writer}.${db}"
    def readDb = "${mixed}.${db}"
    def ttl = "meta.cache.paimon.table.ttl-second"
    def connection = "'type'='hms', 'hive.metastore.uris'='thrift://${host}:${hmsPort}', 'fs.defaultFS'='${fs}'"
    def selectIds = { name -> sql("SELECT id FROM ${readDb}.${name} ORDER BY id") }
    def checkBudget = {
        def entries = sql("""
            SELECT entry_name, max_weight, estimated_weight, catalog_max_weight, weight_reject_count
            FROM internal.information_schema.catalog_meta_cache_statistics
            WHERE catalog_name='${mixed}' AND engine_name='paimon' AND weight_bounded=true
              AND entry_name IN ('table', 'snapshot')""")
        assertEquals(["snapshot", "table"], entries.collect { it[0] }.sort())
        entries.each { row ->
            assertTrue((row[1] as long) > 0L)
            assertTrue((row[2] as long) > 0L)
            assertEquals(128L * 1024 * 1024, row[3] as long)
            assertEquals(0L, row[4] as long)
        }
    }
    boolean databaseCreated = false
    try {
        test {
            sql "CREATE CATALOG ${mixed} PROPERTIES (${connection}, '${ttl}'='-2')"
            exception "must be >= -1"
        }
        sql """CREATE CATALOG ${writer} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms',
            'hive.metastore.uris'='thrift://${host}:${hmsPort}', 'fs.defaultFS'='${fs}',
            'warehouse'='${fs}/user/hive/warehouse')"""
        sql "CREATE CATALOG ${mixed} PROPERTIES (${connection}, '${ttl}'='600', 'meta.cache.max-weight'='128MB')"
        sql "CREATE DATABASE ${writeDb}"
        databaseCreated = true
        ["events", "control"].each { name ->
            sql "CREATE TABLE ${writeDb}.${name} (id INT) ENGINE=paimon"
            sql "INSERT INTO ${writeDb}.${name} VALUES (1)"
        }
        ["events", "control"].each { name ->
            assertEquals([[1]], selectIds(name))
            sql "INSERT INTO ${writeDb}.${name} VALUES (2)"
            assertEquals([[1]], selectIds(name))
        }
        checkBudget()

        sql "REFRESH TABLE ${readDb}.events"
        assertEquals([[1], [2]], selectIds("events"))
        assertEquals([[1]], selectIds("control"))
        checkBudget()
        sql "REFRESH DATABASE ${readDb}"
        assertEquals([[1], [2]], selectIds("control"))
        assertEquals([[1], [2]], selectIds("events"))

        test {
            sql "ALTER CATALOG ${mixed} SET PROPERTIES ('${ttl}'='-2')"
            exception "must be >= -1"
        }
        sql "INSERT INTO ${writeDb}.events VALUES (3)"
        assertEquals([[1], [2]], selectIds("events"))
        sql "ALTER CATALOG ${mixed} SET PROPERTIES ('${ttl}'='0')"
        assertEquals([[1], [2], [3]], selectIds("events"))
        sql "INSERT INTO ${writeDb}.events VALUES (4)"
        assertEquals([[1], [2], [3], [4]], selectIds("events"))

        sql "DROP TABLE ${writeDb}.events"
        sql "CREATE TABLE ${writeDb}.events (id INT, new_col STRING) ENGINE=paimon"
        sql "INSERT INTO ${writeDb}.events VALUES (9, 'new table')"
        sql "REFRESH TABLE ${readDb}.events"
        assertEquals([[9, "new table"]], sql("SELECT id, new_col FROM ${readDb}.events"))
        assertEquals([[1L]], sql("SELECT snapshot_id FROM ${readDb}.events\$snapshots"))

        // A name can be rebound to a different format without changing the HMS catalog.
        sql "DROP TABLE ${writeDb}.events"
        sql "REFRESH DATABASE ${readDb}"
        sql "CREATE TABLE ${readDb}.events (hive_id INT) ENGINE=hive PROPERTIES ('file_format'='parquet')"
        try {
            sql "INSERT INTO ${readDb}.events VALUES (10)"
            sql "REFRESH TABLE ${readDb}.events"
            assertEquals([[10]], sql("SELECT hive_id FROM ${readDb}.events"))
        } finally {
            sql "DROP TABLE IF EXISTS ${readDb}.events"
        }
        sql "REFRESH DATABASE ${writeDb}"
        sql """CREATE TABLE ${writeDb}.events (id INT, region STRING) ENGINE=paimon
               PARTITION BY (region) () PROPERTIES ('metastore.partitioned-table'='true')"""
        sql "INSERT INTO ${writeDb}.events VALUES (11,'north'), (12,'south')"
        sql "REFRESH DATABASE ${readDb}"
        assertEquals(sql("SELECT id FROM ${writeDb}.events ORDER BY id"), selectIds("events"))
        assertEquals(sql("SHOW PARTITIONS FROM ${writeDb}.events"), sql("SHOW PARTITIONS FROM ${readDb}.events"))
        assertEquals(sql("SELECT DISTINCT region FROM ${writeDb}.events ORDER BY region"),
                sql("""SELECT region FROM partition_values('catalog'='${mixed}', 'database'='${db}',
                        'table'='events') ORDER BY region"""))
    } finally {
        try {
            if (databaseCreated) {
                ["events", "control"].each { sql "DROP TABLE IF EXISTS ${writeDb}.${it}" }
                sql "DROP DATABASE IF EXISTS ${writeDb}"
            }
        } finally {
            [mixed, writer].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
