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

import org.apache.doris.regression.action.ProfileAction

suite("test_paimon_rust_bitmap64_dv", "p0,external") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }
    String endpoint = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("iceberg_minio_port")
    def originalRust = sql("SELECT @@enable_paimon_rust_reader")[0][0]
    def originalV2 = sql("SELECT @@enable_file_scanner_v2")[0][0]
    def originalJni = sql("SELECT @@force_jni_scanner")[0][0]
    def originalProfile = sql("SELECT @@enable_profile")[0][0]
    def rustPoint = "PaimonScan.testRustReader.test_paimon_rust_bitmap64_dv"
    try {
        GetDebugPoint().enableDebugPointForAllFEs(rustPoint, [timeout: 600])
        sql "DROP CATALOG IF EXISTS test_paimon_rust_bitmap64_dv"
        sql """CREATE CATALOG test_paimon_rust_bitmap64_dv PROPERTIES (
                'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
                's3.endpoint'='http://${endpoint}:${port}', 's3.region'='us-east-1',
                's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true')"""
        sql "SWITCH test_paimon_rust_bitmap64_dv"
        sql "CREATE DATABASE IF NOT EXISTS bitmap64_dv_db"
        sql "USE bitmap64_dv_db"
        sql "DROP TABLE IF EXISTS deleted_rows"
        sql """CREATE TABLE deleted_rows (id INT NOT NULL, payload INT)
                ENGINE=paimon PROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='parquet',
                    'deletion-vectors.enabled'='true', 'deletion-vectors.bitmap64'='true')"""
        sql "INSERT INTO deleted_rows VALUES (1, 10), (2, 20), (3, NULL), (4, 40)"
        sql "DELETE FROM deleted_rows WHERE id = 2"
        assertEquals("true", sql("""SELECT value FROM `deleted_rows\$options`
                WHERE `key` = 'deletion-vectors.bitmap64'""")[0][0])
        // A rewritten data file would let a broken DV decoder pass this test.
        assertFalse(sql("""SELECT row_count FROM `deleted_rows\$table_indexes`
                WHERE index_type = 'DELETION_VECTORS' AND row_count > 0""").isEmpty(),
                "DELETE must leave a physical bitmap64 deletion vector")
        sql "SET enable_profile=true"
        sql "SET enable_file_scanner_v2=true"
        checkPaimonReaders { check ->
            check("SELECT id,payload FROM deleted_rows ORDER BY id", [[1,10],[3,null],[4,40]],
                    ["parquet"], ["rust"])
            check("SELECT payload FROM deleted_rows WHERE id=2", [])
            check("SELECT id FROM deleted_rows WHERE payload=20 OR payload IS NULL", [[3]])
            check("SELECT id FROM deleted_rows ORDER BY id LIMIT 1 OFFSET 1", [[3]])
            for (boolean pushDown : [false, true]) {
                sql "set enable_push_down_no_group_agg=${pushDown}"
                check("SELECT count(*) FROM deleted_rows", [[3]])
                check("SELECT count(payload) FROM deleted_rows", [[2]])
                check("SELECT count(*) FROM deleted_rows WHERE id=2", [[0]])
            }
        }
        def profiles = new ProfileAction(context)
        for (int rust : [0, 1]) {
            sql "SET enable_paimon_rust_reader=${rust}"
            sql "SET force_jni_scanner=${rust == 0}"
            "order_qt_bitmap64_rows_${rust}" "SELECT id, payload FROM deleted_rows ORDER BY id"
            String queryId = sql("SELECT last_query_id()")[0][0].toString()
            def required = ["FileScannerV2", "Profile Completion State: COMPLETE"]
            if (rust == 1) {
                required.add("PaimonRustReader")
            } else {
                // Native Parquet also lacks the Rust marker; prove this control actually uses JNI.
                required.add("PaimonJniReadBatchCalls")
            }
            String profile = profiles.getProfile(queryId, required)
            assertEquals(rust == 1, profile.contains("PaimonRustReader"))
            "qt_bitmap64_counts_${rust}" "SELECT count(*), count(payload), sum(id) FROM deleted_rows"
            "order_qt_bitmap64_null_${rust}" "SELECT id FROM deleted_rows WHERE payload IS NULL"
            "order_qt_bitmap64_filter_${rust}" """SELECT id, payload FROM deleted_rows
                    WHERE id >= 2 AND (payload IS NULL OR payload >= 20) ORDER BY id LIMIT 1"""
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(rustPoint)
        sql "SET enable_paimon_rust_reader=${originalRust}"
        sql "SET enable_file_scanner_v2=${originalV2}"
        sql "SET force_jni_scanner=${originalJni}"
        sql "SET enable_profile=${originalProfile}"
    }
}
