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

suite("test_streaming_postgres_type_contract", "p0,external,pg,external_docker,external_docker_pg,nondatalake") {
    if (!context.config.otherConfigs.get("enableJdbcTest")?.equalsIgnoreCase("true")) {
        return
    }
    def currentDb = (sql "SELECT DATABASE()")[0][0]
    def host = context.config.otherConfigs.get("externalEnvIp")
    def port = context.config.otherConfigs.get("pg_14_port")
    def jdbcUrl = "jdbc:postgresql://${host}:${port}/postgres"
    sql "DROP JOB IF EXISTS WHERE jobname='pg_type_contract_job'"
    sql "DROP TABLE IF EXISTS cdc_type_contract_pg FORCE"
    sql "DROP JOB IF EXISTS WHERE jobname='pg_type_contract_tvf_job'"
    sql "DROP TABLE IF EXISTS cdc_type_contract_pg_tvf FORCE"
    connect("postgres", "123456", jdbcUrl) {
        sql "CREATE SCHEMA IF NOT EXISTS cdc_test"
        sql "DROP TABLE IF EXISTS cdc_test.cdc_type_contract_pg"
        sql """CREATE TABLE cdc_test.cdc_type_contract_pg (id INT PRIMARY KEY, identifier UUID,
                doc JSONB, amount NUMERIC(20,6) NOT NULL, unbounded NUMERIC NOT NULL, numbers NUMERIC[], event_time TIMESTAMP(6),
                p38 NUMERIC(38,6), p39 NUMERIC(39,6), time_default TIMESTAMP, json_items JSONB[])"""
        sql """INSERT INTO cdc_test.cdc_type_contract_pg(id,identifier,doc,amount,unbounded,numbers,event_time) VALUES
                (1,'11111111-2222-3333-4444-555555555555','{"v":1}',1.234567,
                 12345678901234567890.123456789,ARRAY[1.25,NULL,NULL,-2.5]::numeric[],'2026-01-02 03:04:05.123456'),
                (2,NULL,NULL,'NaN','NaN',ARRAY[1.25,'NaN',NULL,-2.5]::numeric[],NULL),
                (3,NULL,NULL,'NaN','Infinity',ARRAY[1.25,'Infinity',NULL,-2.5]::numeric[],NULL),
                (4,NULL,NULL,'NaN','-Infinity',ARRAY[1.25,'-Infinity',NULL,-2.5]::numeric[],NULL)"""
        sql """UPDATE cdc_test.cdc_type_contract_pg SET
                p38=99999999999999999999999999999999.999999,
                p39=999999999999999999999999999999999.999999,
                time_default='2026-01-02 03:04:05.123456',
                json_items=ARRAY['{"v":1}'::jsonb,'null'::jsonb,NULL] WHERE id=1"""
        sql "UPDATE cdc_test.cdc_type_contract_pg SET json_items=ARRAY[]::jsonb[] WHERE id=2"
        sql "UPDATE cdc_test.cdc_type_contract_pg SET json_items=ARRAY[NULL]::jsonb[] WHERE id=4"
    }
    def waitFor = { Closure predicate ->
        Awaitility.await().atMost(300, SECONDS).pollInterval(2, SECONDS).until(predicate)
    }
    try {
        sql """CREATE JOB pg_type_contract_job PROPERTIES ("max_interval"="5") ON STREAMING
                FROM POSTGRES ("jdbc_url"="${jdbcUrl}", "user"="postgres", "password"="123456",
                    "database"="postgres", "schema"="cdc_test", "include_tables"=" cdc_type_contract_pg ",
                    "offset"="initial")
                TO DATABASE ${currentDb} ("table.create.properties.replication_num"="1")"""
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_pg")[0][0] == 4 }
        qt_initial_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_pg' ORDER BY ordinal_position"""
        qt_snapshot_values """SELECT id,identifier,json_extract_int(doc,'\$.v'),CAST(amount AS STRING),`unbounded`,
                size(numbers),numbers[1],CAST(numbers[2] IS NULL AS INT),CAST(numbers[3] IS NULL AS INT),numbers[4],
                CAST(event_time AS STRING) FROM cdc_type_contract_pg ORDER BY id"""
        qt_numeric_nullability """SELECT column_name,is_nullable FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_pg'
                  AND column_name IN ('amount','unbounded') ORDER BY column_name"""
        qt_snapshot_boundaries """SELECT
                CAST(p38=CAST('99999999999999999999999999999999.999999' AS DECIMAL(38,6)) AS INT),
                CAST(p39='999999999999999999999999999999999.999999' AS INT),CAST(time_default AS STRING)
                FROM cdc_type_contract_pg WHERE id=1"""
        qt_snapshot_array_boundaries """SELECT id,size(json_items),
                CAST(json_items[1] IS NULL AS INT),CAST(json_items[2]='null' AS INT),
                CAST(json_items[3] IS NULL AS INT) FROM cdc_type_contract_pg ORDER BY id"""
        sql """CREATE TABLE cdc_type_contract_pg_tvf PROPERTIES ("replication_num"="1") AS
                SELECT * FROM cdc_stream("type"="postgres", "jdbc_url"="${jdbcUrl}",
                    "user"="postgres", "password"="123456", "database"="postgres", "schema"="cdc_test",
                    "table"=" cdc_type_contract_pg ", "offset"="latest") LIMIT 0"""
        sql """CREATE JOB pg_type_contract_tvf_job PROPERTIES ("max_interval"="5") ON STREAMING DO
                INSERT INTO cdc_type_contract_pg_tvf SELECT * FROM cdc_stream("type"="postgres", "jdbc_url"="${jdbcUrl}",
                    "user"="postgres", "password"="123456", "database"="postgres", "schema"="cdc_test",
                    "table"=" cdc_type_contract_pg ", "offset"="initial")"""
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_pg_tvf")[0][0] == 4 }
        sql "DROP JOB WHERE jobname='pg_type_contract_tvf_job'"
        qt_tvf_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_pg_tvf' ORDER BY ordinal_position"""
        qt_tvf_values """SELECT id,identifier,json_extract_int(doc,'\$.v'),CAST(amount AS STRING),`unbounded`,
                size(numbers),numbers[1],CAST(numbers[2] IS NULL AS INT),CAST(numbers[3] IS NULL AS INT),numbers[4],
                CAST(event_time AS STRING) FROM cdc_type_contract_pg_tvf ORDER BY id"""
        connect("postgres", "123456", jdbcUrl) {
            sql """ALTER TABLE cdc_test.cdc_type_contract_pg ADD COLUMN added_identifier UUID,
                    ADD COLUMN added_doc JSONB, ADD COLUMN added_amount NUMERIC(20,6),
                    ADD COLUMN added_unbounded NUMERIC, ADD COLUMN added_numbers NUMERIC[],
                    ADD COLUMN added_event_time TIMESTAMP(6), ADD COLUMN added_p38 NUMERIC(38,6),
                    ADD COLUMN added_p39 NUMERIC(39,6), ADD COLUMN added_time_default TIMESTAMP"""
            sql """INSERT INTO cdc_test.cdc_type_contract_pg
                    (id,identifier,doc,amount,unbounded,numbers,event_time,
                     added_identifier,added_doc,added_amount,added_unbounded,added_numbers,added_event_time,
                     p38,p39,time_default,json_items,added_p38,added_p39,added_time_default)
                    SELECT id+4,identifier,doc,amount,unbounded,numbers,event_time,
                           identifier,doc,amount,unbounded,numbers,event_time,
                           -p38,-p39,time_default,json_items,-p38,-p39,time_default
                    FROM cdc_test.cdc_type_contract_pg WHERE id<=4"""
        }
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_pg WHERE id>=5")[0][0] == 4 }
        qt_added_types """SELECT column_name, lower(column_type) FROM information_schema.columns
                WHERE table_schema='${currentDb}' AND table_name='cdc_type_contract_pg'
                  AND column_name LIKE 'added_%' ORDER BY column_name"""
        qt_incremental_values """SELECT id,added_identifier,json_extract_int(added_doc,'\$.v'),
                CAST(added_amount AS STRING),added_unbounded,size(added_numbers),added_numbers[1],
                CAST(added_numbers[2] IS NULL AS INT),CAST(added_numbers[3] IS NULL AS INT),added_numbers[4],
                CAST(added_event_time AS STRING) FROM cdc_type_contract_pg WHERE id>=5 ORDER BY id"""
        qt_incremental_boundaries """SELECT
                CAST(added_p38=CAST('-99999999999999999999999999999999.999999' AS DECIMAL(38,6)) AS INT),
                CAST(added_p39='-999999999999999999999999999999999.999999' AS INT),CAST(added_time_default AS STRING)
                FROM cdc_type_contract_pg WHERE id=5"""
        qt_incremental_array_boundaries """SELECT id,size(json_items),
                CAST(json_items[1] IS NULL AS INT),CAST(json_items[2]='null' AS INT),
                CAST(json_items[3] IS NULL AS INT) FROM cdc_type_contract_pg WHERE id BETWEEN 5 AND 8 ORDER BY id"""
        // A finite row after special values must not be blocked by an earlier decoding failure.
        connect("postgres", "123456", jdbcUrl) {
            sql """INSERT INTO cdc_test.cdc_type_contract_pg(id,amount,unbounded,numbers,added_unbounded,added_numbers)
                    VALUES(9,9.125,9.125,ARRAY[9.125,NULL]::numeric[],9.125,ARRAY[9.125,NULL]::numeric[])"""
        }
        waitFor { (sql "SELECT COUNT(*) FROM cdc_type_contract_pg WHERE id=9")[0][0] == 1 }
        qt_after_special_values """SELECT id,`unbounded`,numbers[1],CAST(numbers[2] IS NULL AS INT),
                added_unbounded,added_numbers[1],CAST(added_numbers[2] IS NULL AS INT)
                FROM cdc_type_contract_pg WHERE id=9"""
    } finally {
        sql "DROP JOB IF EXISTS WHERE jobname='pg_type_contract_tvf_job'"
        sql "DROP JOB IF EXISTS WHERE jobname='pg_type_contract_job'"
    }
}
