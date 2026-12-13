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

suite("test_hive_catalog_paimon_tables", "p2,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def hdfsPort = context.config.otherConfigs.get("hive3HdfsPort")
    def fs = "hdfs://${host}:${hdfsPort}"
    def properties = """
        'hive.metastore.uris' = 'thrift://${host}:${hmsPort}',
        'fs.defaultFS' = '${fs}'
    """
    def warehouse = "'warehouse' = '${fs}/user/hive/warehouse'"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def mixed = "hms_paimon_mixed_${suffix}"
    def writer = "hms_paimon_writer_${suffix}"
    def iceberg = "hms_paimon_iceberg_${suffix}"
    def db = "test_hive_catalog_paimon_tables_${suffix}"
    def pk = "${writer}.${db}.pk_events"
    def events = "${mixed}.${db}.pk_events"
    def facts = "${mixed}.${db}.facts"
    def dimension = "${iceberg}.${db}.dimension"
    def append = "${writer}.${db}.append_events"
    def databaseCreated = false
    try {
        sql "CREATE CATALOG ${writer} PROPERTIES ('type'='paimon','paimon.catalog.type'='hms',${warehouse},${properties})"
        sql "CREATE CATALOG ${mixed} PROPERTIES ('type'='hms',${properties})"
        sql "CREATE CATALOG ${iceberg} PROPERTIES ('type'='iceberg','iceberg.catalog.type'='hms',${warehouse},${properties})"
        sql "CREATE DATABASE ${writer}.${db}"
        databaseCreated = true
        sql """CREATE TABLE ${pk} (id INT NOT NULL, payload STRING) ENGINE=paimon
               PROPERTIES ('primary-key'='id', 'bucket'='1')"""
        sql """CREATE TABLE ${append} (id INT, region STRING) ENGINE=paimon PARTITION BY (region) ()
               PROPERTIES ('metastore.partitioned-table'='false')"""
        sql "INSERT INTO ${pk} VALUES (1, 'old'), (2, 'other')"
        sql "INSERT INTO ${pk} VALUES (1, 'new')"
        sql "INSERT INTO ${append} VALUES (1,'east'), (2,'west'), (3,'east')"
        sql "CREATE TABLE ${facts} (id INT) ENGINE=hive PROPERTIES ('file_format'='parquet')"
        sql "INSERT INTO ${facts} VALUES (1)"
        sql "CREATE TABLE ${dimension} (id INT) ENGINE=iceberg"
        sql "INSERT INTO ${dimension} VALUES (1)"
        sql "REFRESH DATABASE ${mixed}.${db}"

        sql "SET enable_paimon_rust_reader=false"
        [false, true].each { forceJni ->
            sql "SET force_jni_scanner=${forceJni}"
            assertEquals([[1, "new"], [2, "other"]], sql("SELECT * FROM ${events} ORDER BY id"))
            assertEquals([[1, "old"], [2, "other"]],
                    sql("SELECT * FROM ${events} FOR VERSION AS OF 1 ORDER BY id"))
            def east = "SELECT id FROM ${mixed}.${db}.append_events WHERE region='east' ORDER BY id"
            explain {
                verbose true
                sql east
                check { plan ->
                    def splits = plan =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
                    return splits.find() && splits.group(2).toInteger() > 0
                            && splits.group(1) == (forceJni ? "0" : splits.group(2))
                }
            }
            assertEquals([[1], [3]], sql(east))
        }
        assertEquals([["new"]], sql("""SELECT p.payload FROM ${events} p JOIN ${facts} h ON p.id=h.id
                                      JOIN ${mixed}.${db}.dimension i ON p.id=i.id"""))
        assertEquals([[2L]], sql("SELECT MAX(snapshot_id) FROM ${events}\$snapshots"))

        def mixedAppend = "${mixed}.${db}.append_events"
        def dedicatedPartitions = sql("SHOW PARTITIONS FROM ${append}")
        assertEquals(2, dedicatedPartitions.size())
        assertEquals(dedicatedPartitions, sql("SHOW PARTITIONS FROM ${mixedAppend}"))

        def partitionAnalyze = sql("SHOW GLOBAL VARIABLES LIKE 'enable_partition_analyze'")[0][1]
        try {
            sql "SET GLOBAL enable_partition_analyze = true"
            sql "ANALYZE TABLE ${mixedAppend} (id) WITH FULL WITH SYNC"
            def stats = sql("SHOW COLUMN STATS ${mixedAppend} (id)")
            assertEquals(1, stats.size())
            assertEquals(3, new BigDecimal(stats[0][2].toString()).intValueExact())
        } finally {
            sql "SET GLOBAL enable_partition_analyze = ${partitionAnalyze}"
        }

        test {
            sql "DROP DATABASE ${mixed}.${db} FORCE"
            exception "Paimon tables are read-only in a Hive catalog"
        }
        assertEquals([[1]], sql("SELECT id FROM ${facts}"))
        sql "REFRESH DATABASE ${mixed}.${db}"
        assertEquals([[1]], sql("SELECT id FROM ${facts}"))

        sql "ALTER TABLE ${append} ADD COLUMN extra INT NULL"
        sql "INSERT INTO ${append} (id, region, extra) VALUES (4, 'east', 42)"
        sql "REFRESH TABLE ${mixed}.${db}.append_events"
        assertEquals([[1, null], [3, null], [4, 42]], sql("""SELECT id, extra FROM ${mixed}.${db}.append_events
                                                            WHERE region='east' ORDER BY id"""))
        sql "INSERT INTO ${facts} SELECT id FROM ${events} WHERE id=2"
        assertEquals(sql("SELECT id FROM ${pk} ORDER BY id"), sql("SELECT id FROM ${facts} ORDER BY id"))
        def beforeSchema = sql("DESC ${pk}")
        def beforeSnapshots = sql("SELECT snapshot_id FROM ${pk}\$snapshots ORDER BY snapshot_id")
        test {
            sql "INSERT OVERWRITE TABLE ${events} VALUES (3, 'invalid')"
            exception "Paimon tables are read-only in a Hive catalog"
        }
        test {
            sql "DELETE FROM ${events} WHERE id=1"
            exception "Paimon tables are read-only in a Hive catalog"
        }
        test {
            sql "UPDATE ${events} SET payload='invalid' WHERE id=1"
            exception "Paimon tables are read-only in a Hive catalog"
        }
        test {
            sql "ALTER TABLE ${events} ADD COLUMN forbidden INT NULL"
            exception "Paimon tables are read-only in a Hive catalog"
        }
        test {
            sql "INSERT INTO ${events} VALUES (3, 'invalid')"
            exception "Paimon tables are read-only in a Hive catalog"
        }
        ["TRUNCATE TABLE", "DROP TABLE"].each { operation ->
            test {
                sql "${operation} ${events}"
                exception "Paimon tables are read-only in a Hive catalog"
            }
        }
        sql "REFRESH TABLE ${pk}"
        assertEquals(beforeSchema, sql("DESC ${pk}"))
        assertEquals(beforeSnapshots, sql("SELECT snapshot_id FROM ${pk}\$snapshots ORDER BY snapshot_id"))
        assertEquals([[1, "new"], [2, "other"]], sql("SELECT * FROM ${pk} ORDER BY id"))
    } finally {
        try {
            if (databaseCreated) {
                [dimension, facts, pk, append].each { sql "DROP TABLE IF EXISTS ${it}" }
                sql "DROP DATABASE IF EXISTS ${writer}.${db}"
            }
        } finally {
            [iceberg, mixed, writer].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
