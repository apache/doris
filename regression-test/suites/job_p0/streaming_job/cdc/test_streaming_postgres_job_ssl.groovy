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


import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpHandler
import com.sun.net.httpserver.HttpServer
import org.awaitility.Awaitility

import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.URI

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_streaming_postgres_job_ssl", "p0,external,pg,external_docker,external_docker_pg,nondatalake") {
    def jobName = "test_streaming_postgres_job_name_ssl"
    def currentDb = (sql "select database()")[0][0]
    def table1 = "user_info_pg_normal1_ssl"
    def pgDB = "postgres"
    def pgSchema = "cdc_test"
    def pgUser = "postgres"
    def pgPassword = "123456"

    sql """DROP JOB IF EXISTS where jobname = '${jobName}'"""
    sql """drop table if exists ${currentDb}.${table1} force"""
    sql "DROP JOB IF EXISTS WHERE jobname='postgres_ssl_tvf_job'"
    sql "DROP TABLE IF EXISTS postgres_ssl_tvf_rows FORCE"


    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String pg_port = context.config.otherConfigs.get("pg_14_port");
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")

        // create test
        connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
            // sql """CREATE SCHEMA IF NOT EXISTS ${pgSchema}"""
            def sslInfo = sql """SHOW ssl"""
            log.info("sslInfo: " + sslInfo)
            sql """DROP TABLE IF EXISTS ${pgDB}.${pgSchema}.${table1}"""
            sql """CREATE TABLE ${pgDB}.${pgSchema}.${table1} (
                  "name" varchar(200),
                  "age" int2,
                  PRIMARY KEY ("name")
                )"""
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table1} (name, age) VALUES ('A1', 1);"""
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table1} (name, age) VALUES ('B1', 2);"""
        }

        try {
            sql """DROP FILE "ca.pem" FROM ${currentDb} PROPERTIES ("catalog" = "streaming_job")"""
        } catch (Exception ignored) {
            // ignore
        }

        byte[] caBytes = new File(context.dataPath, "root.crt").bytes
        String certificateHost = context.config.otherConfigs.get("httpTvfHost")?.trim()
        if (!certificateHost) {
            certificateHost = InetAddress.getLocalHost().getHostAddress()
        }
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", 0), 0)
        server.createContext("/root.crt", { HttpExchange exchange ->
            try {
                if (exchange.requestURI.path != "/root.crt") {
                    exchange.sendResponseHeaders(404, -1)
                    return
                }
                if (exchange.requestMethod != "HEAD" && exchange.requestMethod != "GET") {
                    exchange.sendResponseHeaders(405, -1)
                    return
                }
                exchange.responseHeaders.set("Content-Length", Integer.toString(caBytes.length))
                boolean head = exchange.requestMethod == "HEAD"
                exchange.sendResponseHeaders(200, head ? -1 : caBytes.length)
                if (!head) {
                    exchange.responseBody.withCloseable { output -> output.write(caBytes) }
                }
            } finally {
                exchange.close()
            }
        } as HttpHandler)
        String certificateUrl = new URI("http", null, certificateHost, server.address.port,
                "/root.crt", null, null).toString()
        server.start()
        try {
            sql """CREATE FILE "ca.pem"
                IN ${currentDb}
                PROPERTIES
                (
                    "url" = "${certificateUrl}",
                    "catalog" = "streaming_job"
                )
            """
        } finally {
            server.stop(0)
        }

        sql """CREATE JOB ${jobName}
                ON STREAMING
                FROM POSTGRES (
                    "jdbc_url" = "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}",
                    "user" = "${pgUser}",
                    "password" = "${pgPassword}",
                    "database" = "${pgDB}",
                    "schema" = "${pgSchema}",
                    "include_tables" = "${table1}", 
                    "offset" = "initial",
                    "ssl_mode" = "verify-ca",
                    "ssl_rootcert" = "FILE:ca.pem"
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

        // mock incremental into
        connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
            sql """INSERT INTO ${pgDB}.${pgSchema}.${table1} (name,age) VALUES ('Doris',18);"""
            def xminResult = sql """SELECT xmin, xmax , * FROM ${pgSchema}.${table1} WHERE name = 'Doris'; """
            log.info("xminResult: " + xminResult)
            sql """UPDATE ${pgDB}.${pgSchema}.${table1} SET age = 10 WHERE name = 'B1';"""
            sql """DELETE FROM ${pgDB}.${pgSchema}.${table1} WHERE name = 'A1';"""
        }

        Awaitility.await().atMost(180, SECONDS).pollInterval(2, SECONDS).until({
            def rows = sql """SELECT name,age FROM ${table1} ORDER BY name"""
            rows.size() == 2 && rows[0][0] == 'B1' && rows[0][1] == 10
                    && rows[1][0] == 'Doris' && rows[1][1] == 18
        })

        // check incremental data
        qt_select_binlog_table1 """ SELECT * FROM ${table1} order by name asc """

        def jobInfo = sql """
        select loadStatistic, status from jobs("type"="insert") where Name='${jobName}'
        """
        log.info("jobInfo: " + jobInfo)
        def loadStat = parseJson(jobInfo.get(0).get(0))
        assert loadStat.scannedRows == 5
        assert loadStat.loadBytes == 246
        assert jobInfo.get(0).get(1) == "RUNNING"

        sql """CREATE TABLE postgres_ssl_tvf_rows (name VARCHAR(600), age INT)
                DUPLICATE KEY(name) DISTRIBUTED BY HASH(name) BUCKETS 1
                PROPERTIES ("replication_num"="1")"""
        try {
            sql """CREATE JOB postgres_ssl_tvf_job PROPERTIES ("max_interval"="5") ON STREAMING DO
                    INSERT INTO postgres_ssl_tvf_rows SELECT name,age FROM cdc_stream("type"="postgres", "jdbc_url"="jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}",
                        "user"="${pgUser}", "password"="${pgPassword}", "database"="${pgDB}",
                        "schema"="${pgSchema}", "table"="${table1}", "offset"="initial",
                        "ssl_mode"="verify-ca", "ssl_rootcert"="FILE:ca.pem")"""
            Awaitility.await().atMost(300, SECONDS).pollInterval(2, SECONDS).until({
                (sql "SELECT COUNT(*) FROM postgres_ssl_tvf_rows")[0][0] == 2
            })
            qt_ssl_job_snapshot "SELECT name,age FROM postgres_ssl_tvf_rows ORDER BY name"
            sql "PAUSE JOB WHERE jobname='postgres_ssl_tvf_job'"
            Awaitility.await().atMost(60, SECONDS).pollInterval(1, SECONDS).until({
                (sql """SELECT Status FROM jobs("type"="insert") WHERE Name='postgres_ssl_tvf_job'""")[0][0] == 'PAUSED'
            })
            connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
                sql "INSERT INTO ${pgSchema}.${table1}(name,age) VALUES ('SSLResume',27)"
            }
            sql "RESUME JOB WHERE jobname='postgres_ssl_tvf_job'"
            Awaitility.await().atMost(180, SECONDS).pollInterval(2, SECONDS).until({
                (sql "SELECT COUNT(*) FROM postgres_ssl_tvf_rows WHERE name='SSLResume' AND age=27")[0][0] == 1
            })
            qt_ssl_job_resumed "SELECT name,age FROM postgres_ssl_tvf_rows ORDER BY name"
        } finally {
            sql "DROP JOB IF EXISTS WHERE jobname='postgres_ssl_tvf_job'"
        }

        String standaloneResource = "ssl_tvf_" + UUID.randomUUID().toString().replace("-", "")
        def standaloneOffset
        try {
            connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
                sql "CREATE PUBLICATION ${standaloneResource} FOR TABLE ${pgSchema}.${table1}"
                def position = sql """SELECT (lsn - '0/0'::pg_lsn)::text
                        FROM pg_create_logical_replication_slot('${standaloneResource}','pgoutput')"""
                standaloneOffset = """{"lsn":"${position[0][0]}"}"""
                sql "INSERT INTO ${pgSchema}.${table1}(name,age) VALUES ('SSLStandalone',28)"
            }
            qt_ssl_standalone_tvf """SELECT name,age FROM cdc_stream("type"="postgres",
                    "jdbc_url"="jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}",
                    "user"="${pgUser}", "password"="${pgPassword}", "database"="${pgDB}",
                    "schema"="${pgSchema}", "table"="${table1}", "offset"='${standaloneOffset}',
                    "slot_name"="${standaloneResource}", "publication_name"="${standaloneResource}",
                    "ssl_mode"="verify-ca", "ssl_rootcert"="FILE:ca.pem") ORDER BY name"""
        } finally {
            connect("${pgUser}", "${pgPassword}", "jdbc:postgresql://${externalEnvIp}:${pg_port}/${pgDB}") {
                sql """SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                        WHERE slot_name='${standaloneResource}'"""
                sql "DROP PUBLICATION IF EXISTS ${standaloneResource}"
            }
        }

        sql """
            DROP JOB IF EXISTS where jobname =  '${jobName}'
        """

        try {
            sql """DROP FILE "ca.pem" FROM ${currentDb} PROPERTIES ("catalog" = "streaming_job")"""
        } catch (Exception ignored) {
            // ignore
        }

        def jobCountRsp = sql """select count(1) from jobs("type"="insert")  where Name ='${jobName}'"""
        assert jobCountRsp.get(0).get(0) == 0
    }
}
