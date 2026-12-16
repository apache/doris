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
import org.awaitility.Awaitility

import static java.util.concurrent.TimeUnit.SECONDS

suite("test_streaming_mysql_job_parallel", "p0,external,mysql,external_docker,external_docker_mysql,nondatalake") {
    if (!context.config.otherConfigs.get("enableJdbcTest")?.equalsIgnoreCase("true")) {
        return
    }
    def job = "test_streaming_mysql_job_parallel"
    def targetDb = (sql "SELECT DATABASE()")[0][0]
    def host = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("mysql_57_port")
    def url = "jdbc:mysql://${host}:${port}"
    def driver = "https://${getS3BucketName()}.${getS3Endpoint()}/regression/jdbc_driver/mysql-connector-j-8.4.0.jar"
    def source = "test_cdc_db.mysql_parallel_rows"
    def noise = "test_cdc_db.mysql_parallel_noise"
    def jobInfo = """FROM jobs("type"="insert") WHERE Name='${job}'"""
    def waitUntil = { Closure done ->
        Awaitility.await().atMost(180, SECONDS).pollInterval(1, SECONDS).until(done)
    }
    // Sample after each write so another transaction cannot satisfy the wait before our DML commits.
    def waitForCommit = { List afterWrite ->
        waitUntil {
            def position = (sql "SELECT CurrentOffset ${jobInfo}")[0][0] as String
            if (!position?.startsWith("{")) {
                return false
            }
            def offset = new JsonSlurper().parseText(position)
            offset.file != null && offset.pos != null &&
                    (offset.file > afterWrite[0] ||
                            (offset.file == afterWrite[0] && (offset.pos as long) >= (afterWrite[1] as long)))
        }
    }
    def changeOptions = { int threads, int capacity, boolean filter ->
        sql "PAUSE JOB WHERE jobname = '${job}'"
        waitUntil {
            (sql "SELECT Status ${jobInfo}")[0][0] == "PAUSED" &&
                    (sql """SELECT COUNT(*) FROM tasks("type"="insert")
                            WHERE JobName='${job}' AND Status='RUNNING'""")[0][0] == 0
        }
        sql """ALTER JOB ${job} FROM MYSQL (
                  "event_parser_threads" = "${threads}",
                  "event_parser_queue_capacity" = "${capacity}",
                  "parse_only_included_tables" = "${filter}"
               ) TO DATABASE ${targetDb}"""
        waitUntil {
            def statement = (sql "SELECT ExecuteSql ${jobInfo}")[0][0]
            statement.contains("'event_parser_threads'='${threads}'") &&
                    statement.contains("'event_parser_queue_capacity'='${capacity}'") &&
                    statement.contains("'parse_only_included_tables'='${filter}'")
        }
    }

    sql "DROP JOB IF EXISTS WHERE jobname = '${job}'"
    sql "DROP TABLE IF EXISTS mysql_parallel_rows FORCE"
    connect("root", "123456", url) {
        sql "CREATE DATABASE IF NOT EXISTS test_cdc_db"
        sql "DROP TABLE IF EXISTS ${source}, ${noise}"
        sql "CREATE TABLE ${source} (id INT PRIMARY KEY, v INT)"
        sql "CREATE TABLE ${noise} (id INT PRIMARY KEY, payload JSON)"
        sql "INSERT INTO ${source} VALUES (0, 0)"
    }

    sql """CREATE JOB ${job} PROPERTIES ("max_interval" = "3") ON STREAMING
           FROM MYSQL (
               "jdbc_url" = "${url}", "driver_url" = "${driver}",
               "driver_class" = "com.mysql.cj.jdbc.Driver",
               "user" = "root", "password" = "123456",
               "database" = "test_cdc_db", "include_tables" = "mysql_parallel_rows",
               "offset" = "latest"
           ) TO DATABASE ${targetDb} ("table.create.properties.replication_num" = "1")"""
    try {
        waitUntil { ((sql "SELECT SucceedTaskCount ${jobInfo}")[0][0] as long) > 0 }
        List afterWrite
        connect("root", "123456", url) {
            sql "INSERT INTO ${source} VALUES (1, 10)"
            afterWrite = (sql "SHOW MASTER STATUS")[0]
        }
        waitForCommit(afterWrite)
        order_qt_default "SELECT id, v FROM mysql_parallel_rows"

        // Writes while paused must survive a reader rebuild. Row 0 must stay outside the latest start.
        changeOptions(4, 32, true)
        connect("root", "123456", url) {
            sql("INSERT INTO ${source} VALUES " + (2..64).collect { "(${it}, ${it})" }.join(","))
            sql "INSERT INTO ${noise} VALUES (99, JSON_OBJECT('v', 42))"
            sql "UPDATE ${source} SET v=v+100 WHERE id > 0"
            sql "DELETE FROM ${source} WHERE MOD(id, 4)=0 AND id>0"
            afterWrite = (sql "SHOW MASTER STATUS")[0]
        }
        sql "RESUME JOB WHERE jobname = '${job}'"
        waitForCommit(afterWrite)
        order_qt_parallel """SELECT COUNT(*), MIN(id), MAX(id), SUM(v),
                SUM(IF(MOD(id, 4)=0 OR v != IF(id=1, 110, id+100), 1, 0)) FROM mysql_parallel_rows"""
        order_qt_excluded """SELECT COUNT(*) FROM information_schema.tables
                WHERE table_schema='${targetDb}' AND table_name='mysql_parallel_noise'"""

        changeOptions(1, 256, false)
        connect("root", "123456", url) {
            sql "UPDATE ${source} SET v=999 WHERE id=1"
            afterWrite = (sql "SHOW MASTER STATUS")[0]
        }
        sql "RESUME JOB WHERE jobname = '${job}'"
        waitForCommit(afterWrite)
        order_qt_serial "SELECT COUNT(*), SUM(v), MAX(IF(id=1, v, NULL)) FROM mysql_parallel_rows"
    } finally {
        sql "DROP JOB IF EXISTS WHERE jobname = '${job}'"
    }
}
