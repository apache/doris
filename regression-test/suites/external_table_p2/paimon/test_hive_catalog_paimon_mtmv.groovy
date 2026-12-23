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

import groovy.json.JsonSlurper

suite("test_hive_catalog_paimon_mtmv", "p2,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def hmsPort = context.config.otherConfigs.get("hive3HmsPort")
    def hdfsPort = context.config.otherConfigs.get("hive3HdfsPort")
    def fs = "hdfs://${host}:${hdfsPort}"
    def suffix = UUID.randomUUID().toString().replace("-", "")
    def writer = "paimon_mv_writer_${suffix}"
    def mixed = "paimon_mv_reader_${suffix}"
    def db = "paimon_mv_${suffix}"
    def mv = "paimon_mv_${suffix}"
    def source = "${mixed}.${db}.events"
    def target = "${writer}.${db}.events"
    def connection = "'hive.metastore.uris'='thrift://${host}:${hmsPort}', 'fs.defaultFS'='${fs}'"
    def sums = {
        sql("SELECT CAST(day AS STRING), total FROM ${mv} ORDER BY day")
    }
    boolean databaseCreated = false
    try {
        sql """CREATE CATALOG ${writer} PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', ${connection}, 'warehouse'='${fs}/user/hive/warehouse')"""
        sql "CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${connection})"
        sql "CREATE DATABASE ${writer}.${db}"
        databaseCreated = true
        sql "CREATE TABLE ${target} (day DATE NOT NULL, amount INT) ENGINE=paimon PARTITION BY (day) ()"
        sql "INSERT INTO ${target} VALUES ('2026-01-01', 10), ('2026-01-02', 20)"
        sql """CREATE MATERIALIZED VIEW ${mv} BUILD DEFERRED REFRESH AUTO ON MANUAL
            PARTITION BY (day) DISTRIBUTED BY RANDOM BUCKETS 1
            PROPERTIES ('replication_num'='1')
            AS SELECT day, SUM(amount) AS total FROM ${source} GROUP BY day"""
        sql "REFRESH MATERIALIZED VIEW ${mv} COMPLETE"
        waitingMTMVTaskFinishedByMvName(mv)
        assertEquals([["2026-01-01", 10L], ["2026-01-02", 20L]], sums())
        assertEquals(2, sql("SHOW PARTITIONS FROM ${mv}").size())

        sql "INSERT INTO ${target} VALUES ('2026-01-02', 5), ('2026-01-03', 30)"
        sql "REFRESH TABLE ${source}"
        sql "REFRESH MATERIALIZED VIEW ${mv} AUTO"
        waitingMTMVTaskFinishedByMvName(mv)
        assertEquals([["2026-01-01", 10L], ["2026-01-02", 25L], ["2026-01-03", 30L]], sums())
        assertEquals(3, sql("SHOW PARTITIONS FROM ${mv}").size())
        def task = sql("""SELECT RefreshMode, NeedRefreshPartitions FROM tasks('type'='mv')
                          WHERE MvName='${mv}' ORDER BY CreateTime DESC LIMIT 1""")[0]
        assertEquals("PARTIAL", task[0])
        assertEquals(2, new JsonSlurper().parseText(task[1]).size())
    } finally {
        try {
            sql "DROP MATERIALIZED VIEW IF EXISTS ${mv}"
            if (databaseCreated) {
                sql "DROP TABLE IF EXISTS ${target}"
                sql "DROP DATABASE IF EXISTS ${writer}.${db}"
            }
        } finally {
            [mixed, writer].each { sql "DROP CATALOG IF EXISTS ${it}" }
        }
    }
}
