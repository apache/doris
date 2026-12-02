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

suite("test_streaming_mysql_type_contract", "p0,external,mysql,external_docker,external_docker_mysql,nondatalake") {
    if (!context.config.otherConfigs.get("enableJdbcTest")?.equalsIgnoreCase("true")) {
        return
    }
    def currentDb = (sql "SELECT DATABASE()")[0][0]
    def host = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("mysql_57_port")
    def jdbcUrl = "jdbc:mysql://${host}:${port}"
    sql "DROP JOB IF EXISTS WHERE jobname='mysql_type_contract_job'"
    sql "DROP TABLE IF EXISTS cdc_type_contract_mysql FORCE"
    sql "DROP TABLE IF EXISTS cdc_type_contract_mysql_tvf FORCE"
    connect("root", "123456", jdbcUrl) {
        sql "CREATE DATABASE IF NOT EXISTS test_cdc_db"
        sql "DROP TABLE IF EXISTS test_cdc_db.cdc_type_contract_mysql"
        sql "DROP TABLE IF EXISTS test_cdc_db.cdcXtypeXcontractXmysql"
        sql """CREATE TABLE test_cdc_db.cdc_type_contract_mysql (
                id INT PRIMARY KEY, doc JSON, amount DECIMAL(20,6),
                event_time DATETIME(6), unsigned_value BIGINT UNSIGNED)"""
        // JDBC '_' patterns must not mix columns from this other table into the schema.
        sql "CREATE TABLE test_cdc_db.cdcXtypeXcontractXmysql (alien INT PRIMARY KEY)"
        sql """INSERT INTO test_cdc_db.cdc_type_contract_mysql VALUES
                (1,'{"v":1}',12345678901234.123456,'2026-01-02 03:04:05.123456',18446744073709551615)"""
    }
    def waitFor = { Closure predicate ->
        Awaitility.await().atMost(300, SECONDS).pollInterval(2, SECONDS).until(predicate)
    }
    try {
        sql """CREATE JOB mysql_type_contract_job PROPERTIES ("max_interval"="5") ON STREAMING
                FROM MYSQL ("jdbc_url"="${jdbcUrl}", "user"="root", "password"="123456",
                    "database"="test_cdc_db", "include_tables"=" cdc_type_contract_mysql ", "offset"="initial")
                TO DATABASE ${currentDb} ("table.create.properties.replication_num"="1")"""
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_mysql")[0][0] == 1 }
        qt_initial_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_mysql'
                ORDER BY ordinal_position"""
        qt_snapshot_values """SELECT id, json_extract_int(doc,'\$.v'), CAST(amount AS STRING),
                CAST(event_time AS STRING), CAST(unsigned_value AS STRING)
                FROM cdc_type_contract_mysql ORDER BY id"""

        // CTAS materializes the TVF's analyzed types as well as its snapshot values.
        sql """CREATE TABLE cdc_type_contract_mysql_tvf PROPERTIES ("replication_num"="1") AS
                SELECT * FROM cdc_stream("type"="mysql", "jdbc_url"="${jdbcUrl}",
                    "user"="root", "password"="123456", "database"="test_cdc_db",
                    "table"=" cdc_type_contract_mysql ", "offset"="initial")"""
        qt_tvf_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_mysql_tvf'
                ORDER BY ordinal_position"""
        qt_tvf_values """SELECT id, json_extract_int(doc,'\$.v'), CAST(amount AS STRING),
                CAST(event_time AS STRING), CAST(unsigned_value AS STRING)
                FROM cdc_type_contract_mysql_tvf ORDER BY id"""

        connect("root", "123456", jdbcUrl) {
            sql """ALTER TABLE test_cdc_db.cdc_type_contract_mysql
                    ADD COLUMN added_doc JSON, ADD COLUMN added_amount DECIMAL(20,6),
                    ADD COLUMN added_event_time DATETIME(6), ADD COLUMN added_unsigned_value BIGINT UNSIGNED"""
            sql """INSERT INTO test_cdc_db.cdc_type_contract_mysql VALUES
                    (2,'{"v":2}',-2.500000,'2026-02-03 04:05:06.654321',18446744073709551614,
                     '{"v":2}',-2.500000,'2026-02-03 04:05:06.654321',18446744073709551614)"""
        }
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_mysql WHERE id=2")[0][0] == 1 }
        qt_added_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_mysql'
                  AND column_name LIKE 'added_%' ORDER BY column_name"""
        qt_incremental_values """SELECT id, json_extract_int(doc,'\$.v'), CAST(amount AS STRING),
                CAST(event_time AS STRING), CAST(unsigned_value AS STRING),
                json_extract_int(added_doc,'\$.v'), CAST(added_amount AS STRING),
                CAST(added_event_time AS STRING), CAST(added_unsigned_value AS STRING)
                FROM cdc_type_contract_mysql ORDER BY id"""
    } finally {
        sql "DROP JOB IF EXISTS WHERE jobname='mysql_type_contract_job'"
    }
}
