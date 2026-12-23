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


import org.awaitility.Awaitility

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_streaming_postgres_job", "p0,external,pg,external_docker,external_docker_pg,nondatalake") {
    def jobName = "test_streaming_postgres_job_name"
    def currentDb = (sql "select database()")[0][0]
    def table1 = "user_info_pg_normal1"
    def table2 = "user_info_pg_normal2"
    def pgDB = "postgres"
    def pgSchema = "cdc_test"
    def pgUser = "postgres"
    def pgPassword = "123456"

    sql """DROP JOB IF EXISTS where jobname = '${jobName}'"""
    sql """drop table if exists ${currentDb}.${table1} force"""
    sql """drop table if exists ${currentDb}.${table2} force"""

    // Pre-create table2
    sql """
        CREATE TABLE IF NOT EXISTS ${currentDb}.${table2} (
            `name` varchar(200) NULL,
            `age` int NULL
        ) ENGINE=OLAP
        UNIQUE KEY(`name`)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(`name`) BUCKETS AUTO
        PROPERTIES ("replication_allocation" = "tag.location.default: 1");
    """

    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String pg_port = context.config.otherConfigs.get("pg_14_port");
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        String s3_endpoint = getS3Endpoint()
        String bucket = getS3BucketName()
        String driver_url = "https://${bucket}.${s3_endpoint}/regression/jdbc_driver/postgresql-42.5.0.jar"

        def waitForScannedRows = { long expected ->
            Awaitility.await().pollInSameThread().atMost(300, SECONDS).pollInterval(1, SECONDS).until {
                def rows = sql """SELECT LoadStatistic, Status FROM jobs("type"="insert") WHERE Name='${jobName}'"""
                rows.size() == 1 && rows[0][1] == "RUNNING" && parseJson(rows[0][0]).scannedRows >= expected
            }
        }

        // create test
        connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
            // sql """CREATE SCHEMA IF NOT EXISTS ${pgSchema}"""
            sql """DROP TABLE IF EXISTS ${pgDB}.${pgSchema}.${table1}"""
            sql """DROP TABLE IF EXISTS ${pgDB}.${pgSchema}.${table2}"""
            sql """CREATE TABLE ${pgDB}.${pgSchema}.${table1} (
                  "name" varchar(200),
                  "age" int2,
                  PRIMARY KEY ("name")
                )"""
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table1} (name, age) VALUES ('A1', 1);"""
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table1} (name, age) VALUES ('B1', 2);"""
            sql """CREATE TABLE ${pgDB}.${pgSchema}.${table2} (
                  "name" varchar(200),
                  "age" int2,
                  PRIMARY KEY ("name")
                )"""
            // mock snapshot data
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table2} (name, age) VALUES ('A2', 1);"""
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table2} (name, age) VALUES ('B2', 2);"""

            // Decoy table whose name differs from table1 by a single char that JDBC LIKE
            // matches via `_`. Different column shape (weight) so any schema leak surfaces
            // as a Duplicate-column error on CREATE TABLE or a stray `weight` column.
            sql """DROP TABLE IF EXISTS ${pgDB}.${pgSchema}.userXinfo_pg_normal1"""
            sql """CREATE TABLE ${pgDB}.${pgSchema}.userXinfo_pg_normal1 (
                  "name" varchar(200),
                  "weight" float8,
                  PRIMARY KEY ("name")
                )"""
            sql """INSERT INTO ${pgDB}.${pgSchema}.userXinfo_pg_normal1 (name, weight) VALUES ('decoy1', 1.5);"""

            // Decoy schema whose name differs from pgSchema (cdc_test) by a single char that
            // JDBC LIKE matches via `_`. A same-named table with a different column shape
            // (height) lives inside, so any schema-level LIKE leak surfaces as a stray
            // `height` column or a Duplicate-column error.
            sql """DROP SCHEMA IF EXISTS cdcXtest CASCADE"""
            sql """CREATE SCHEMA cdcXtest"""
            sql """CREATE TABLE ${pgDB}.cdcXtest.${table1} (
                  "name" varchar(200),
                  "height" float8,
                  PRIMARY KEY ("name")
                )"""
            sql """INSERT INTO ${pgDB}.cdcXtest.${table1} (name, height) VALUES ('schema_decoy', 9.9);"""
        }

        sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM POSTGRES (
                    "jdbc_url" = "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "org.postgresql.Driver",
                    "user" = "${pgUser}",
                    "password" = "${pgPassword}",
                    "database" = "${pgDB}",
                    "schema" = "${pgSchema}",
                    "include_tables" = "${table1},${table2}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
        def showAllTables = sql """ show tables from ${currentDb}"""
        log.info("showAllTables: " + showAllTables)
        // check table created
        def showTables = sql """ show tables from ${currentDb} like '${table1}'; """
        assert showTables.size() == 1
        def showTables2 = sql """ show tables from ${currentDb} like '${table2}'; """
        assert showTables2.size() == 1
        // check table schema correct
        def showTbl1 = sql """show create table ${currentDb}.${table1}"""
        def createTalInfo = showTbl1[0][1];
        assert createTalInfo.contains("`name` varchar(65533)");
        assert createTalInfo.contains("`age` smallint");
        assert createTalInfo.contains("UNIQUE KEY(`name`)");
        assert createTalInfo.contains("DISTRIBUTED BY HASH(`name`) BUCKETS AUTO");
        // Guard: decoy table userXinfo_pg_normal1 must not leak its `weight` column.
        assert !createTalInfo.contains("`weight`");
        // Guard: decoy schema cdcXtest must not leak its `height` column either.
        assert !createTalInfo.contains("`height`");

        // check job running
        try {
            Awaitility.await().atMost(300, SECONDS)
                    .pollInterval(1, SECONDS).until(
                    {
                        def jobSuccendCount = sql """ select SucceedTaskCount from jobs("type"="insert") where Name = '${jobName}' and ExecuteType='STREAMING' """
                        log.info("jobSuccendCount: " + jobSuccendCount)
                        // check job status and succeed task count larger than 2
                        jobSuccendCount.size() == 1 && '2' <= jobSuccendCount.get(0).get(0)
                    }
            )
        } catch (Exception ex){
            def showjob = sql """select * from jobs("type"="insert") where Name='${jobName}'"""
            def showtask = sql """select * from tasks("type"="insert") where JobName='${jobName}'"""
            log.info("show job: " + showjob)
            log.info("show task: " + showtask)
            throw ex;
        }

        // check snapshot data
        qt_select_snapshot_table1 """ SELECT * FROM ${table1} order by name asc """
        qt_select_snapshot_table2 """ SELECT * FROM ${table2} order by name asc """

        // mock incremental into
        connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table1} (name,age) VALUES ('Doris',18);"""
            def xminResult = sql """SELECT xmin, xmax , * FROM ${pgSchema}.${table1} WHERE name = 'Doris'; """
            log.info("xminResult: " + xminResult)
            sql """UPDATE ${pgDB}.${pgSchema}.${table1} SET age = 10 WHERE name = 'B1';"""
            sql """DELETE FROM ${pgDB}.${pgSchema}.${table1} WHERE name = 'A1';"""
        }

        waitForScannedRows(7)

        // check incremental data
        qt_select_binlog_table1 """ SELECT * FROM ${table1} order by name asc """

        def jobInfo = sql """
        select loadStatistic, status from jobs("type"="insert") where Name='${jobName}'
        """
        log.info("jobInfo: " + jobInfo)
        def loadStat = parseJson(jobInfo.get(0).get(0))
        assert loadStat.scannedRows == 7
        assert loadStat.loadBytes == 341
        assert jobInfo.get(0).get(1) == "RUNNING"

        // mock incremental into again
        connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table1} (name,age) VALUES ('Apache',40);"""
            def xminResult1 = sql """SELECT xmin, xmax , * FROM ${pgSchema}.${table1} WHERE name = 'Apache'; """
            log.info("xminResult1: " + xminResult1)
        }

        waitForScannedRows(8)

        // check incremental data
        qt_select_next_binlog_table1 """ SELECT * FROM ${table1} order by name asc """

        // Keep the rollback and its committed marker on the same source connection.
        def expectedAfterRollback = connect("${pgUser}", "${pgPassword}",
                "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
            sql "BEGIN"
            try {
                sql """INSERT INTO ${pgSchema}.${table1} VALUES ('rolled_back', 99)"""
                sql """UPDATE ${pgSchema}.${table1} SET age=99 WHERE name='B1'"""
                sql """DELETE FROM ${pgSchema}.${table1} WHERE name='Doris'"""
            } finally {
                sql "ROLLBACK"
            }
            sql """INSERT INTO ${pgSchema}.${table1} VALUES ('AfterRollback', 50)"""
            sql """SELECT name, age FROM ${pgSchema}.${table1} ORDER BY name"""
        }
        Awaitility.await().pollInSameThread().atMost(300, SECONDS).pollInterval(1, SECONDS).until {
            sql("SELECT name, age FROM ${currentDb}.${table1} ORDER BY name") == expectedAfterRollback
        }
        order_qt_after_rollback "SELECT name, age FROM ${currentDb}.${table1} ORDER BY name"

        sql """
            DROP JOB IF EXISTS where jobname =  '${jobName}'
        """

        def jobCountRsp = sql """select count(1) from jobs("type"="insert")  where Name ='${jobName}'"""
        assert jobCountRsp.get(0).get(0) == 0
    }
}
