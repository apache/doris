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

suite("test_streaming_mysql_job_create_alter", "p0,external,mysql,external_docker,external_docker_mysql,nondatalake") {
    def jobName = "test_streaming_mysql_job_create_alter"
    def currentDb = (sql "select database()")[0][0]
    def table1 = "create_alter_user_info"
    def mysqlDb = "test_cdc_db"

    sql """DROP JOB IF EXISTS where jobname = '${jobName}'"""
    sql """drop table if exists ${currentDb}.${table1} force"""

    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String mysql_port = context.config.otherConfigs.get("mysql_57_port");
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        String s3_endpoint = getS3Endpoint()
        String bucket = getS3BucketName()
        String driver_url = "https://${bucket}.${s3_endpoint}/regression/jdbc_driver/mysql-connector-j-8.4.0.jar"

        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}",
                    "schema_change_behavior" = "pause"
                )
                TO DATABASE ${currentDb}
            """
            exception "Invalid value for key 'schema_change_behavior': pause"
        }

        // unexcepted source properties
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial1"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "Invalid value for key 'offset': initial1"
        }

        // unexcepted target properties
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}",
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties1.replication_num" = "1"
                )
            """
            exception "Not support target properties key table.create.properties1.replication_num"
        }

        // load.* keys outside the allow-list are silently dropped at runtime; reject at CREATE time
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}",
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "load.where" = "age > 0"
                )
            """
            exception "Unsupported load property: 'load.where'"
        }

        //error jdbc url format
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc1:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "Connector/J cannot handle a connection string"
        }

        // error jdbc url format
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root12345",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "SQL state 28000"
        }

        // no exist db or tables
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root12345",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "SQL state 28000"
        }

        // Non-existent database is rejected when opening the source connection.
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "noexistdb",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "SQL state 42000"
        }

        // no match table
        test {
            sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "noexisttable", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "Source table does not exist or is inaccessible: noexisttable"
        }

        connect("root", "123456", "jdbc:mysql://${externalEnvIp}:${mysql_port}") {
            sql """CREATE DATABASE IF NOT EXISTS ${mysqlDb}"""
            sql """DROP TABLE IF EXISTS ${mysqlDb}.${table1}"""
            sql """CREATE TABLE ${mysqlDb}.${table1} (
                  `name` varchar(200) NOT NULL,
                  `age` int DEFAULT NULL,
                  PRIMARY KEY (`name`)
                ) ENGINE=InnoDB"""
            sql """INSERT INTO ${mysqlDb}.${table1} (name, age) VALUES ('A1', 1);"""
            sql """INSERT INTO ${mysqlDb}.${table1} (name, age) VALUES ('B1', 2);"""
            sql """DROP TABLE IF EXISTS ${mysqlDb}.create_alter_added_user_info"""
            sql """CREATE TABLE ${mysqlDb}.create_alter_added_user_info LIKE ${mysqlDb}.${table1}"""
        }

        // internal pass-through property "__source_subtype" should be accepted in job properties
        sql """CREATE JOB ${jobName}
                PROPERTIES (
                    "__source_subtype" = "aws_aurora_mysql"
                )
                ON STREAMING
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}",
                    "offset" = "initial",
                    "schema_change_behavior" = "evolve"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """

        // check job running
        try {
            Awaitility.await().atMost(300, SECONDS)
                    .pollInterval(1, SECONDS).until(
                    {
                        def jobSuccendCount = sql """ select SucceedTaskCount from jobs("type"="insert") where Name = '${jobName}' and ExecuteType='STREAMING' """
                        log.info("jobSuccendCount: " + jobSuccendCount)
                        // check job status and succeed task count larger than 1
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

        def jobInfo = sql """
        select status from jobs("type"="insert") where Name='${jobName}'
        """
        log.info("jobInfo: " + jobInfo)
        assert jobInfo.get(0).get(0) == "RUNNING"

        test {
            sql """ALTER JOB ${jobName} FROM MYSQL ("schema_change_behavior" = "ignore")
                TO DATABASE ${currentDb}"""
            exception "Only PAUSED job can be altered"
        }

        // alter job
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://xxx:xxx",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "Only PAUSED job can be altered"
        }

        sql "PAUSE JOB where jobname =  '${jobName}'";
        def jobInfo2 = sql """
        select status from jobs("type"="insert") where Name='${jobName}'
        """
        log.info("jobInfo: " + jobInfo2)
        assert jobInfo2.get(0).get(0) == "PAUSED"

        test {
            sql """ALTER JOB ${jobName} FROM MYSQL ("schema_change_behavior" = "pause")
                TO DATABASE ${currentDb}"""
            exception "Invalid value for key 'schema_change_behavior': pause"
        }
        for (String behavior : ["ignore", "evolve"]) {
            sql """ALTER JOB ${jobName} FROM MYSQL ("schema_change_behavior" = "${behavior}")
                TO DATABASE ${currentDb}"""
            def executeSql = (sql """SELECT ExecuteSql FROM jobs("type"="insert") WHERE Name='${jobName}'""")[0][0]
            assert executeSql.contains("'schema_change_behavior'='${behavior}'")
        }

        // alter jdbc url
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://127.0.0.1:4456",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "The jdbc_url property cannot be modified in ALTER JOB"
        }

        // alter database
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "updatedatabase",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb} (
                  "table.create.properties.replication_num" = "1"
                )
            """
            exception "The database property cannot be modified in ALTER JOB"
        }

        // Table-set and offset changes must use separate ALTER statements.
        test {
            sql """ALTER JOB ${jobName}
                PROPERTIES ("offset" = '{"file":"mysql-bin.000001","pos":"4"}')
                FROM MYSQL (
                    "include_tables" = "${table1},create_alter_added_user_info"
                )
                TO DATABASE ${currentDb}
            """
            exception "Cannot alter include_tables and offset together"
        }

        // alter exclude tables
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "exclude_tables" = "xxxx"
                )
                TO DATABASE ${currentDb}
            """
            exception "The exclude_tables property cannot be modified in ALTER JOB"
        }

        // alter schema (PG-only source identity; MySQL does not use it, but the
        // from-to check is source-type agnostic and must reject any schema change)
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "schema" = "any_schema"
                )
                TO DATABASE ${currentDb}
            """
            exception "The schema property cannot be modified in ALTER JOB"
        }

        // New parallelism applies to subsequent task dispatch, while the new split size applies
        // only to splits generated after ALTER. Existing persisted split boundaries stay unchanged.
        sql """ALTER JOB ${jobName}
            FROM MYSQL (
                "snapshot_parallelism" = "4",
                "snapshot_split_size" = "2048"
            )
            TO DATABASE ${currentDb}
        """
        def alteredSnapshotProperties = sql """
            select ExecuteSql from jobs("type"="insert") where Name='${jobName}'
        """
        assert alteredSnapshotProperties.get(0).get(0).contains("'snapshot_parallelism'='4'")
        assert alteredSnapshotProperties.get(0).get(0).contains("'snapshot_split_size'='2048'")

        // table.<tbl>.exclude_columns is cached in DebeziumJsonDeserializer; reject
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "table.${table1}.exclude_columns" = "age"
                )
                TO DATABASE ${currentDb}
            """
            exception "table.${table1}.exclude_columns property cannot be modified in ALTER JOB"
        }

        // table.<tbl>.target_table is cached in DebeziumJsonDeserializer; reject
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "table.${table1}.target_table" = "renamed_target"
                )
                TO DATABASE ${currentDb}
            """
            exception "table.${table1}.target_table property cannot be modified in ALTER JOB"
        }

        // unexcept properties
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "xxx" = "xxx"
                )
                TO DATABASE ${currentDb}
            """
            exception "Unexpected key"
        }

        // update source type
        test {
            sql """ALTER JOB ${jobName}
                FROM POSTGRES (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE ${currentDb}
            """
            exception "source type can't be modified"
        }

        // unexcept properties
        test {
            sql """ALTER JOB ${jobName}
                FROM MYSQL (
                    "jdbc_url" = "jdbc:mysql://${externalEnvIp}:${mysql_port}",
                    "driver_url" = "${driver_url}",
                    "driver_class" = "com.mysql.cj.jdbc.Driver",
                    "user" = "root",
                    "password" = "123456",
                    "database" = "${mysqlDb}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial"
                )
                TO DATABASE update_database
            """
            exception "target database can't be modified"
        }

        def jobInfoOrigin = sql """
        select CurrentOffset,LoadStatistic from jobs("type"="insert") where Name='${jobName}'
        """
        log.info("jobInfoOrigin: " + jobInfoOrigin)

        // alter job properties with internal pass-through property
        sql """ALTER JOB ${jobName}
               PROPERTIES(
                "max_interval" = "5",
                "__source_subtype" = "aws_rds_mysql"
               ) """

        sql "RESUME JOB where jobname =  '${jobName}'";

        // check job running
        try {
            Awaitility.await().atMost(300, SECONDS)
                    .pollInterval(1, SECONDS).until(
                    {
                        def jobStatus = sql """ select status from jobs("type"="insert") where Name = '${jobName}' and ExecuteType='STREAMING' """
                        log.info("jobStatus: " + jobStatus)
                        // check job status and succeed task count larger than 1
                        jobStatus.size() == 1 && 'RUNNING' == jobStatus.get(0).get(0)
                    }
            )
        } catch (Exception ex){
            def showjob = sql """select * from jobs("type"="insert") where Name='${jobName}'"""
            def showtask = sql """select * from tasks("type"="insert") where JobName='${jobName}'"""
            log.info("show job: " + showjob)
            log.info("show task: " + showtask)
            throw ex;
        }

        def jobInfoCurrent = sql """
        select CurrentOffset,LoadStatistic,Properties,ExecuteSql from jobs("type"="insert") where Name='${jobName}'
        """
        log.info("jobInfoCurrent: " + jobInfoCurrent)
        assert jobInfoCurrent.get(0).get(0) == jobInfoOrigin.get(0).get(0)
        assert jobInfoCurrent.get(0).get(1) == jobInfoOrigin.get(0).get(1)
        assert jobInfoCurrent.get(0).get(2).contains("\"max_interval\":\"5\"")
        assert jobInfoCurrent.get(0).get(2).contains("\"__source_subtype\":\"aws_rds_mysql\"")

        sql """
            DROP JOB IF EXISTS where jobname =  '${jobName}'
        """
        def jobCountRsp = sql """select count(1) from jobs("type"="insert")  where Name ='${jobName}'"""
        assert jobCountRsp.get(0).get(0) == 0
    }
}
