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
    sql "DROP JOB IF EXISTS WHERE jobname='mysql_type_contract_tvf_job'"
    sql "DROP TABLE IF EXISTS cdc_type_contract_mysql_tvf FORCE"
    connect("root", "123456", jdbcUrl) {
        sql "CREATE DATABASE IF NOT EXISTS test_cdc_db"
        sql "DROP TABLE IF EXISTS test_cdc_db.cdc_type_contract_mysql"
        sql "DROP TABLE IF EXISTS test_cdc_db.cdcXtypeXcontractXmysql"
        sql """CREATE TABLE test_cdc_db.cdc_type_contract_mysql (
                id INT PRIMARY KEY, doc JSON, amount DECIMAL(20,6),
                event_time DATETIME(6), unsigned_value BIGINT UNSIGNED,
                p38 DECIMAL(38,6), p39 DECIMAL(39,6), small_p39 DECIMAL(39,10), u37 DECIMAL(37,6) UNSIGNED,
                u38 DECIMAL(38,6) UNSIGNED, time_default DATETIME,
                c85 CHAR(85) CHARACTER SET utf8mb4, c86 CHAR(86) CHARACTER SET utf8mb4,
                v21844 VARCHAR(21844), v21845 VARCHAR(21845), flag TINYINT(1)) DEFAULT CHARSET=latin1"""
        // JDBC '_' patterns must not mix columns from this other table into the schema.
        sql "CREATE TABLE test_cdc_db.cdcXtypeXcontractXmysql (alien INT PRIMARY KEY)"
        sql """INSERT INTO test_cdc_db.cdc_type_contract_mysql(id,doc,amount,event_time,unsigned_value) VALUES
                (1,'{"v":1}',12345678901234.123456,'2026-01-02 03:04:05.123456',18446744073709551615)"""
        sql """UPDATE test_cdc_db.cdc_type_contract_mysql SET
                p38=99999999999999999999999999999999.999999,
                p39=999999999999999999999999999999999.999999, small_p39=0.0000000001,
                u37=9999999999999999999999999999999.999999,
                u38=99999999999999999999999999999999.999999,
                time_default='2026-01-02 03:04:05',c85=REPEAT('中',85),c86=REPEAT('文',86),
                v21844=REPEAT('x',21844),v21845=REPEAT('y',21845),flag=1 WHERE id=1"""
    }
    def waitFor = { Closure predicate ->
        Awaitility.await().atMost(300, SECONDS).pollInterval(2, SECONDS).until(predicate)
    }
    try {
        sql """CREATE JOB mysql_type_contract_job PROPERTIES ("max_interval"="5") ON STREAMING
                FROM MYSQL ("jdbc_url"="${jdbcUrl}/?tinyInt1isBit=true", "user"="root", "password"="123456",
                    "database"="test_cdc_db", "include_tables"=" cdc_type_contract_mysql ", "offset"="initial")
                TO DATABASE ${currentDb} ("table.create.properties.replication_num"="1")"""
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_mysql")[0][0] == 1 }
        qt_initial_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_mysql'
                ORDER BY ordinal_position"""
        // Compare decimals as text because the regression framework uses numeric tolerance.
        qt_snapshot_values """SELECT id, json_extract_int(doc,'\$.v'), CAST(amount AS STRING),
                CAST(event_time AS STRING), unsigned_value, flag
                FROM cdc_type_contract_mysql ORDER BY id"""

        qt_snapshot_boundaries """SELECT
                p38=CAST('99999999999999999999999999999999.999999' AS DECIMAL(38,6)),
                p39='999999999999999999999999999999999.999999', small_p39='0.0000000001',
                u37=CAST('9999999999999999999999999999999.999999' AS DECIMAL(38,6)),
                u38='99999999999999999999999999999999.999999',CAST(time_default AS STRING),
                char_length(c85),length(c85),char_length(c86),length(c86),
                char_length(v21844),v21845=REPEAT('y',21845)
                FROM cdc_type_contract_mysql WHERE id=1"""

        // Analyze TVF types with CTAS; job-driven TVF supplies the snapshot split metadata.
        sql """CREATE TABLE cdc_type_contract_mysql_tvf PROPERTIES ("replication_num"="1") AS
                SELECT * FROM cdc_stream("type"="mysql", "jdbc_url"="${jdbcUrl}",
                    "user"="root", "password"="123456", "database"="test_cdc_db",
                    "table"=" cdc_type_contract_mysql ", "offset"="latest") LIMIT 0"""
        sql """CREATE JOB mysql_type_contract_tvf_job PROPERTIES ("max_interval"="5") ON STREAMING DO
                INSERT INTO cdc_type_contract_mysql_tvf SELECT * FROM cdc_stream("type"="mysql", "jdbc_url"="${jdbcUrl}",
                    "user"="root", "password"="123456", "database"="test_cdc_db",
                    "table"=" cdc_type_contract_mysql ", "offset"="initial")"""
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_mysql_tvf")[0][0] == 1 }
        qt_tvf_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_mysql_tvf'
                ORDER BY ordinal_position"""
        qt_tvf_values """SELECT id, json_extract_int(doc,'\$.v'), CAST(amount AS STRING),
                CAST(event_time AS STRING), unsigned_value, flag
                FROM cdc_type_contract_mysql_tvf ORDER BY id"""
        waitFor {
            def offset = (sql """SELECT currentOffset FROM jobs("type"="insert")
                    WHERE Name='mysql_type_contract_tvf_job'""")[0][0]
            offset != null && offset.toString().contains("binlog-split")
        }
        connect("root", "123456", jdbcUrl) {
            sql """INSERT INTO test_cdc_db.cdc_type_contract_mysql
                    (id,doc,amount,event_time,unsigned_value,p39,time_default) VALUES
                    (10,'{"v":10}',-2.500000,'2026-02-03 04:05:06.654321',18446744073709551614,
                     -999999999999999999999999999999999.999999,'2026-02-03 04:05:06')"""
        }
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_mysql_tvf WHERE id=10")[0][0] == 1 }
        qt_tvf_incremental_values """SELECT id,json_extract_int(doc,'\$.v'),CAST(amount AS STRING),
                CAST(event_time AS STRING),unsigned_value,
                p39='-999999999999999999999999999999999.999999',CAST(time_default AS STRING)
                FROM cdc_type_contract_mysql_tvf WHERE id=10 ORDER BY id"""
        sql "DROP JOB WHERE jobname='mysql_type_contract_tvf_job'"

        connect("root", "123456", jdbcUrl) {
            sql """ALTER TABLE test_cdc_db.cdc_type_contract_mysql
                    ADD COLUMN added_doc JSON, ADD COLUMN added_amount DECIMAL(20,6),
                    ADD COLUMN added_event_time DATETIME(6), ADD COLUMN added_unsigned_value BIGINT UNSIGNED,
                    ADD COLUMN added_p38 DECIMAL(38,6), ADD COLUMN added_p39 DECIMAL(39,6),
                    ADD COLUMN added_small_p39 DECIMAL(39,10), ADD COLUMN added_time_default DATETIME,
                    ADD COLUMN added_flag TINYINT(1), ADD COLUMN added_tiny_u TINYINT(1) UNSIGNED"""
            sql """INSERT INTO test_cdc_db.cdc_type_contract_mysql
                    (id,doc,amount,event_time,unsigned_value,added_doc,added_amount,added_event_time,added_unsigned_value,
                     added_p38,added_p39,small_p39,added_small_p39,added_time_default,added_flag,added_tiny_u) VALUES
                    (2,'{"v":2}',-2.500000,'2026-02-03 04:05:06.654321',18446744073709551614,
                     '{"v":2}',-2.500000,'2026-02-03 04:05:06.654321',18446744073709551614,
                     -99999999999999999999999999999999.999999,
                     -999999999999999999999999999999999.999999,-0.0000000001,-0.0000000001,
                     '2026-02-03 04:05:06',0,255)"""
        }
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_mysql WHERE id=2")[0][0] == 1 }
        qt_added_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_mysql'
                  AND column_name LIKE 'added_%' ORDER BY column_name"""
        qt_incremental_values """SELECT id, json_extract_int(doc,'\$.v'), CAST(amount AS STRING),
                CAST(event_time AS STRING), unsigned_value,
                json_extract_int(added_doc,'\$.v'), CAST(added_amount AS STRING),
                CAST(added_event_time AS STRING), added_unsigned_value, added_flag, added_tiny_u
                FROM cdc_type_contract_mysql WHERE id IN (1,2) ORDER BY id"""
        qt_incremental_boundaries """SELECT
                added_p38=CAST('-99999999999999999999999999999999.999999' AS DECIMAL(38,6)),
                added_p39='-999999999999999999999999999999999.999999',CAST(added_time_default AS STRING),
                small_p39='-0.0000000001',added_small_p39='-0.0000000001'
                FROM cdc_type_contract_mysql WHERE id=2"""
    } finally {
        sql "DROP JOB IF EXISTS WHERE jobname='mysql_type_contract_tvf_job'"
        sql "DROP JOB IF EXISTS WHERE jobname='mysql_type_contract_job'"
    }
}
