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

suite("test_paimon_rust_memory_pool", "p0,external,paimon") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.test_paimon_rust_memory_pool_db;
        DROP TABLE IF EXISTS paimon.test_paimon_rust_memory_pool_db.memory_rows;
        CREATE TABLE paimon.test_paimon_rust_memory_pool_db.memory_rows (
            id BIGINT, payload STRING
        ) USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        INSERT INTO paimon.test_paimon_rust_memory_pool_db.memory_rows
            SELECT id, concat(lpad(cast(id AS STRING), 6, '0'), repeat('x', 194))
            FROM range(100000) DISTRIBUTE BY 0;
        DROP TABLE IF EXISTS paimon.test_paimon_rust_memory_pool_db.parallel_memory_rows;
        CREATE TABLE paimon.test_paimon_rust_memory_pool_db.parallel_memory_rows (
            id BIGINT, payload STRING
        ) USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        SET spark.sql.adaptive.enabled=false;
        SET spark.sql.shuffle.partitions=4;
        INSERT INTO paimon.test_paimon_rust_memory_pool_db.parallel_memory_rows
            SELECT id, payload FROM paimon.test_paimon_rust_memory_pool_db.memory_rows
            DISTRIBUTE BY id;
    """

    sql "DROP CATALOG IF EXISTS test_paimon_rust_memory_pool"
    sql """
        CREATE CATALOG test_paimon_rust_memory_pool PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='s3://warehouse/wh',
            's3.endpoint'='http://${externalEnvIp}:${minioPort}',
            's3.access_key'='admin',
            's3.secret_key'='password',
            's3.region'='us-east-1',
            'use_path_style'='true'
        )
    """

    def originalLimit = sql("select @@exec_mem_limit")[0][0]
    def originalRust = sql("select @@enable_paimon_rust_reader")[0][0]
    def originalJni = sql("select @@force_jni_scanner")[0][0]
    def originalTasks = sql("select @@parallel_pipeline_task_num")[0][0]
    def originalReserve = sql("select @@enable_reserve_memory")[0][0]
    try {
        sql "SWITCH test_paimon_rust_memory_pool"
        sql "USE test_paimon_rust_memory_pool_db"
        sql "SET force_jni_scanner=false"
        sql "SET enable_paimon_rust_reader=true"
        sql "SET parallel_pipeline_task_num=1"
        sql "SET enable_reserve_memory=false"
        sql "SET exec_mem_limit=268435456"
        qt_full "SELECT count(id), sum(length(payload)) FROM memory_rows"
        sql "SET exec_mem_limit=8388608"
        test {
            sql "SELECT sum(length(payload)) FROM memory_rows"
            exception "external memory pool refused"
        }
        sql "SET exec_mem_limit=268435456"
        qt_after_failure "SELECT count(id), sum(length(payload)) FROM memory_rows"
        sql "SET parallel_pipeline_task_num=4"
        qt_parallel "SELECT count(id), sum(length(payload)) FROM parallel_memory_rows"
    } finally {
        sql "SET exec_mem_limit=${originalLimit}"
        sql "SET enable_paimon_rust_reader=${originalRust}"
        sql "SET force_jni_scanner=${originalJni}"
        sql "SET parallel_pipeline_task_num=${originalTasks}"
        sql "SET enable_reserve_memory=${originalReserve}"
    }
}
