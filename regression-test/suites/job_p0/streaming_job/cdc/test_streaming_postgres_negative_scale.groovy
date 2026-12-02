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

suite("test_streaming_postgres_negative_scale", "p0,external,pg,external_docker,external_docker_pg,nondatalake") {
    if (!context.config.otherConfigs.get("enableJdbcTest")?.equalsIgnoreCase("true")) {
        return
    }
    def host = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("pg_16_port")
            ?: context.config.otherConfigs.get("pg_15_port") ?: context.config.otherConfigs.get("pg_14_port")
    def jdbcUrl = "jdbc:postgresql://${host}:${port}/postgres"
    int version
    connect("postgres", "123456", jdbcUrl) {
        version = (sql "SHOW server_version_num")[0][0].toString().toInteger()
    }
    if (version < 150000) {
        log.info("Skipping negative numeric scale: PostgreSQL 15 or later is required")
        return
    }
    def currentDb = (sql "SELECT DATABASE()")[0][0]
    sql "DROP JOB IF EXISTS WHERE jobname='pg_negative_scale_job'"
    sql "DROP TABLE IF EXISTS cdc_negative_scale_pg FORCE"
    sql "DROP TABLE IF EXISTS cdc_negative_scale_pg_tvf FORCE"
    connect("postgres", "123456", jdbcUrl) {
        sql "CREATE SCHEMA IF NOT EXISTS cdc_test"
        sql "DROP TABLE IF EXISTS cdc_test.cdc_negative_scale_pg"
        sql "CREATE TABLE cdc_test.cdc_negative_scale_pg(id INT PRIMARY KEY, amount NUMERIC(8,-2))"
        sql "INSERT INTO cdc_test.cdc_negative_scale_pg VALUES(1,12345),(2,-12345)"
    }
    def waitFor = { Closure predicate ->
        Awaitility.await().atMost(300, SECONDS).pollInterval(2, SECONDS).until(predicate)
    }
    try {
        sql """CREATE JOB pg_negative_scale_job PROPERTIES ("max_interval"="5") ON STREAMING
                FROM POSTGRES ("jdbc_url"="${jdbcUrl}", "user"="postgres", "password"="123456",
                    "database"="postgres", "schema"="cdc_test", "include_tables"="cdc_negative_scale_pg",
                    "offset"="initial")
                TO DATABASE ${currentDb} ("table.create.properties.replication_num"="1")"""
        waitFor { (sql "SELECT COUNT(*) FROM cdc_negative_scale_pg")[0][0] == 2 }
        qt_initial_type """SELECT column_name,lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_negative_scale_pg'
                  AND column_name='amount'"""
        qt_snapshot "SELECT id,amount FROM cdc_negative_scale_pg ORDER BY id"
        sql """CREATE TABLE cdc_negative_scale_pg_tvf PROPERTIES ("replication_num"="1") AS
                SELECT * FROM cdc_stream("type"="postgres", "jdbc_url"="${jdbcUrl}",
                    "user"="postgres", "password"="123456", "database"="postgres", "schema"="cdc_test",
                    "table"="cdc_negative_scale_pg", "offset"="initial")"""
        qt_tvf_type """SELECT column_name,lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_negative_scale_pg_tvf'
                  AND column_name='amount'"""
        qt_tvf_snapshot "SELECT id,amount FROM cdc_negative_scale_pg_tvf ORDER BY id"
        connect("postgres", "123456", jdbcUrl) {
            sql "ALTER TABLE cdc_test.cdc_negative_scale_pg ADD COLUMN added_amount NUMERIC(8,-2)"
            sql "INSERT INTO cdc_test.cdc_negative_scale_pg VALUES(3,98765,98765)"
        }
        waitFor { (sql "SELECT COUNT(*) FROM cdc_negative_scale_pg WHERE id=3")[0][0] == 1 }
        qt_added_type """SELECT column_name,lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_negative_scale_pg'
                  AND column_name='added_amount'"""
        qt_incremental "SELECT id,amount,added_amount FROM cdc_negative_scale_pg ORDER BY id"
    } finally {
        sql "DROP JOB IF EXISTS WHERE jobname='pg_negative_scale_job'"
    }
}
