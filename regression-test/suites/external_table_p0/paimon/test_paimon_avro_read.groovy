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

suite("test_paimon_avro_read", "p0,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        logger.info("disable paimon test")
        return
    }
    String database = "doris_paimon_avro_read"
    String catalog = "paimon_avro_read_catalog"
    String host = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String warehouse = context.config.otherConfigs.get("paimonWarehouse") ?: "s3://warehouse/wh"
    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.${database};
        DROP TABLE IF EXISTS paimon.${database}.avro_primary_key;
        CREATE TABLE paimon.${database}.avro_primary_key (id INT, value STRING, rk STRING)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1',
            'file.format'='avro', 'rowkind.field'='rk');
        INSERT INTO paimon.${database}.avro_primary_key VALUES
            (1,'old','+I'),(2,'becomes-null','+I'),(3,'deleted','+I');
        INSERT INTO paimon.${database}.avro_primary_key VALUES
            (1,'updated','+I'),(2,NULL,'+I'),(3,'deleted','-D');
        DROP TABLE IF EXISTS paimon.${database}.avro_tracked;
        CREATE TABLE paimon.${database}.avro_tracked (item INT, score INT, region INT)
        USING paimon PARTITIONED BY (region) TBLPROPERTIES ('bucket'='-1','file.format'='avro',
            'row-tracking.enabled'='true','write-only'='true');
        INSERT INTO paimon.${database}.avro_tracked VALUES (7,10,2);
        UPDATE paimon.${database}.avro_tracked SET score=25 WHERE item=7 AND region=2;
        DROP TABLE IF EXISTS paimon.${database}.avro_append;
        CREATE TABLE paimon.${database}.avro_append (
            id INT, event_at TIMESTAMP_NTZ, attrs MAP<INT, STRING>, nums ARRAY<INT>, amount DECIMAL(10,2))
        USING paimon TBLPROPERTIES ('bucket'='-1','file.format'='avro');
        INSERT INTO paimon.${database}.avro_append VALUES
            (1,CAST('1969-12-31 23:59:59.123456' AS TIMESTAMP_NTZ),map(7,'seven'),array(1,2),12.34),
            (2,NULL,NULL,NULL,NULL);
        ALTER TABLE paimon.${database}.avro_append ADD COLUMNS (extra STRING);
        INSERT INTO paimon.${database}.avro_append VALUES
            (3,CAST('2024-02-29 03:04:05.654321' AS TIMESTAMP_NTZ),map(7,'next'),array(3,NULL),-0.01,'new');
    """
    sql "DROP CATALOG IF EXISTS ${catalog}"
    sql """CREATE CATALOG ${catalog} PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='${warehouse}',
        's3.endpoint'='http://${host}:${minioPort}', 's3.access_key'='admin',
        's3.secret_key'='password', 's3.path.style.access'='true')"""
    try {
        sql "SWITCH ${catalog}"
        sql "USE ${database}"
        sql "SET enable_file_scanner_v2 = true"
        sql "SET enable_paimon_rust_reader = false"
        sql "SET enable_sql_cache = false"
        sql "SET force_jni_scanner = false"
        // Splits that still require a merge must not expose obsolete primary-key records.
        order_qt_merged "SELECT value,id FROM avro_primary_key ORDER BY id"
        qt_count "SELECT COUNT(*),COUNT(value) FROM avro_primary_key"
        order_qt_filtered "SELECT id FROM avro_primary_key WHERE value IS NULL ORDER BY id"
        order_qt_topn "SELECT id,value FROM avro_primary_key ORDER BY id DESC LIMIT 1"

        String rows = """SELECT id, CAST(event_at AS STRING), attrs[7], nums[2], amount, extra
                         FROM avro_append ORDER BY id"""
        def assertRoute = { boolean nativeRead, String query = rows ->
            def plan = sql("EXPLAIN VERBOSE ${query}").collect { it[0] }.join("\n")
            def splits = plan =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
            assertTrue(splits.find(), plan)
            int total = splits.group(2).toInteger()
            assertTrue(total > 0, plan)
            assertEquals(nativeRead ? total : 0, splits.group(1).toInteger())
        }
        String updated = "SELECT score, item, region FROM avro_tracked"
        assertRoute(true, updated)
        assertEquals([[25, 7, 2]], sql(updated))
        for (String zone : ["+00:00", "+08:00"]) {
            sql "SET time_zone = '${zone}'"
            sql "SET force_jni_scanner = true"
            assertRoute(false)
            def baseline = sql(rows)
            sql "SET force_jni_scanner = false"
            assertRoute(true)
            def actual = sql(rows)
            assertEquals(3, actual.size())
            assertEquals(baseline, actual)
            assertEquals("1969-12-31 23:59:59.123456", actual[0][1])
            assertEquals("seven", actual[0][2])
            assertEquals(null, actual[0][5])
            assertEquals("new", actual[2][5])
            check_sqls_result_equal """SELECT id FROM avro_append WHERE extra IS NULL AND amount > 0
                    ORDER BY id LIMIT 1""", "SELECT 1"
            check_sqls_result_equal "SELECT COUNT(*), COUNT(amount), COUNT(extra) FROM avro_append",
                    "SELECT 3, 2, 1"
        }
        check_sqls_result_equal """SELECT COUNT(*), COUNT(DISTINCT `__paimon_file_path`) >= 2,
                MIN(`__paimon_row_index`) FROM avro_append""", "SELECT 3, TRUE, 0"
    } finally {
        sql "UNSET VARIABLE time_zone"
        sql "SWITCH internal"
        sql "DROP CATALOG IF EXISTS ${catalog}"
    }
}
