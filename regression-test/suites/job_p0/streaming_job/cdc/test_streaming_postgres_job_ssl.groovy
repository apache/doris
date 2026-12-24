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
import java.net.NetworkInterface
import java.net.URI
import java.net.UnknownHostException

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


    String enabled = context.config.otherConfigs.get("enableJdbcTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        String pg_port = context.config.otherConfigs.get("pg_14_port");
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        String s3_endpoint = getS3Endpoint()
        String bucket = getS3BucketName()
        String driver_url = "https://${bucket}.${s3_endpoint}/regression/jdbc_driver/postgresql-42.5.0.jar"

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
            // The database host may be separate from the regression runner serving the CA.
            InetAddress externalAddress = InetAddress.getByName(externalEnvIp)
            boolean local = !externalAddress.isLoopbackAddress() && !externalAddress.isAnyLocalAddress()
                    && NetworkInterface.getByInetAddress(externalAddress) != null
            try {
                certificateHost = local ? externalAddress.hostAddress : InetAddress.localHost.hostAddress
            } catch (UnknownHostException ignored) {
                log.warn("Cannot resolve runner hostname, using 127.0.0.1. Set httpTvfHost for a remote FE.")
                certificateHost = "127.0.0.1"
            }
        }
        HttpHandler caHandler = { HttpExchange exchange ->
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
        }
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", 0), 0)
        try {
            server.createContext("/root.crt", caHandler)
            server.start()
            String certificateUrl = new URI("http", null, certificateHost, server.address.port,
                    "/root.crt", null, null).toString()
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
                    "driver_url" = "${driver_url}",
                    "driver_class" = "org.postgresql.Driver",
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

        // Snapshot rows can be visible before the first task commits its offset.
        try {
            Awaitility.await().atMost(300, SECONDS).pollInterval(1, SECONDS).until({
                def committed = sql """SELECT 1 FROM jobs("type"="insert")
                        WHERE Name='${jobName}' AND SucceedTaskCount > 0"""
                !committed.isEmpty() && (sql "SELECT COUNT(*) FROM ${table1}")[0][0] == 2
            })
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

        Awaitility.await().atMost(180, SECONDS).pollInterval(2, SECONDS).untilAsserted {
            def rows = sql """SELECT name, age FROM ${table1} ORDER BY name"""
            assert rows == [['B1', 10], ['Doris', 18]] : "Last observed rows: ${rows}"

            // Rows can be visible before commit_offset updates the job statistics.
            def jobInfo = (sql """SELECT loadStatistic, status FROM jobs("type"="insert")
                    WHERE Name='${jobName}'""")[0]
            def loadStat = parseJson(jobInfo[0])
            assert loadStat.scannedRows == 5
            assert loadStat.loadBytes == 246
            assert jobInfo[1] == "RUNNING"
        }

        // check incremental data
        qt_select_binlog_table1 """ SELECT * FROM ${table1} order by name asc """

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
