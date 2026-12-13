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

suite("test_hive_catalog_paimon_partition_events", "p2,external,paimon,hive") {
    if (!["enableHiveTest", "enablePaimonTest"].every {
        "true".equalsIgnoreCase(context.config.otherConfigs.get(it))
    }) {
        return
    }

    setHivePrefix("hive3")
    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def fs = "hdfs://${host}:${context.config.otherConfigs.get('hive3HdfsPort')}"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def mixed = "event_reader_${suffix}"
    def writer = "event_writer_${suffix}"
    def files = "event_files_${suffix}"
    def db = "paimon_events_${suffix}"
    def warehouse = "${fs}/user/hive/warehouse"
    def hms = "'hive.metastore.uris'='thrift://${host}:${hmsPort}', 'fs.defaultFS'='${fs}'"
    def read = "${mixed}.${db}.events"
    def write = "${writer}.${db}.events"
    def physical = "${files}.${db}.events"
    def rows = { table -> sql("SELECT id, region FROM ${table} ORDER BY id") }
    boolean created = false
    try {
        sql """CREATE CATALOG ${writer} PROPERTIES ('type'='paimon', 'paimon.catalog.type'='hms',
               'warehouse'='${warehouse}', ${hms})"""
        sql """CREATE CATALOG ${files} PROPERTIES ('type'='paimon', 'paimon.catalog.type'='filesystem',
               'warehouse'='${warehouse}', 'fs.defaultFS'='${fs}')"""
        sql "CREATE DATABASE ${writer}.${db} PROPERTIES ('location'='${warehouse}/${db}.db')"
        created = true
        sql """CREATE TABLE ${write} (id INT, region STRING) ENGINE=paimon PARTITION BY (region) ()
               PROPERTIES ('metastore.partitioned-table'='true')"""
        sql "INSERT INTO ${write} VALUES (1, 'east')"
        sql """CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${hms},
               'hive.enable_hms_events_incremental_sync'='true', 'meta.cache.paimon.table.ttl-second'='600')"""
        // The first event poll refreshes the entire catalog. Wait for a change to an already
        // cached table list before warming the snapshot so that refresh cannot satisfy the test.
        def hasMarker = { sql("SHOW TABLES FROM ${mixed}.${db}").any { it[0] == "event_marker" } }
        assertFalse(hasMarker())
        hive_docker "CREATE TABLE ${db}.event_marker (id INT) STORED AS PARQUET;"
        long firstPoll = System.nanoTime() + 60000000000L
        while (!hasMarker() && System.nanoTime() < firstPoll) {
            sleep(1000)
        }
        assertTrue(hasMarker())
        def previous = rows(physical)
        assertEquals(1, previous.size())
        assertEquals(previous, rows(read))
        def firstSnapshot = previous

        // Commit through the filesystem so no HMS table event can invalidate the reader.
        // The metadata-only probe partition never contains Paimon data.
        def probe = "${warehouse}/${db}.db/probe"
        def notifications = [
            "ADD PARTITION (region='probe') LOCATION '${probe}/a'",
            "PARTITION (region='probe') SET LOCATION '${probe}/b'",
            "DROP PARTITION (region='probe')"
        ]
        notifications.eachWithIndex { clause, i ->
            sql "INSERT INTO ${physical} VALUES (${i + 2}, 'west')"
            def expected = rows(physical)
            assertEquals(previous.size() + 1, expected.size())
            assertEquals(previous, rows(read))
            hive_docker "ALTER TABLE ${db}.events ${clause};"
            long deadline = System.nanoTime() + 60000000000L
            def observed = rows(read)
            while (observed != expected && System.nanoTime() < deadline) {
                sleep(1000)
                observed = rows(read)
            }
            assertEquals(expected, observed, clause.toString())
            assertEquals(firstSnapshot, rows("${read} FOR VERSION AS OF 1"))
            assertEquals(sql("SHOW PARTITIONS FROM ${physical}"), sql("SHOW PARTITIONS FROM ${read}"))
            previous = expected
        }
    } finally {
        try {
            if (created) {
                hive_docker "DROP TABLE IF EXISTS ${db}.event_marker;"
                sql "DROP TABLE IF EXISTS ${write}"
                sql "DROP DATABASE IF EXISTS ${writer}.${db}"
            }
        } finally {
            [mixed, files, writer].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
