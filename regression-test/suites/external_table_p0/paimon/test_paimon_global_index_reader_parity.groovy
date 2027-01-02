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

suite("test_paimon_global_index_reader_parity", "p0,external") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }
    String endpoint = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("iceberg_minio_port")
    def originalRust = sql("SELECT @@enable_paimon_rust_reader")[0][0]
    def originalWriter = sql("SELECT @@enable_paimon_rust_writer")[0][0]
    def originalV2 = sql("SELECT @@enable_file_scanner_v2")[0][0]
    def originalJni = sql("SELECT @@force_jni_scanner")[0][0]
    def originalProfile = sql("SELECT @@enable_profile")[0][0]
    try {
        spark_paimon_multi """
            CREATE DATABASE IF NOT EXISTS paimon.global_index_coverage_db;
            DROP TABLE IF EXISTS paimon.global_index_coverage_db.indexed_values;
            CREATE TABLE paimon.global_index_coverage_db.indexed_values (
                id INT, tag STRING, payload STRING
            ) USING paimon TBLPROPERTIES (
                'bucket'='-1', 'file.format'='parquet', 'row-tracking.enabled'='true',
                'data-evolution.enabled'='true', 'scalar-index.search-mode'='full');
            INSERT INTO paimon.global_index_coverage_db.indexed_values VALUES
                (10, 'blue', 'first'), (20, 'green', 'second'), (30, NULL, 'third');
            CALL paimon.sys.create_global_index(table=>'global_index_coverage_db.indexed_values',
                index_column=>'id', index_type=>'btree');
            CALL paimon.sys.create_global_index(table=>'global_index_coverage_db.indexed_values',
                index_column=>'tag', index_type=>'bitmap');
        """
        String indexedSnapshot = spark_paimon("""SELECT MAX(snapshot_id)
                FROM paimon.global_index_coverage_db.`indexed_values\$snapshots`""")[0][0].toString()
        // Index construction is independent of append. FULL mode must keep this uncovered match.
        spark_paimon """INSERT INTO paimon.global_index_coverage_db.indexed_values
                VALUES (10, 'blue', 'unindexed'), (40, 'green', NULL)"""
        sql "DROP CATALOG IF EXISTS test_paimon_global_index_reader_parity"
        sql """CREATE CATALOG test_paimon_global_index_reader_parity PROPERTIES (
                'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
                's3.endpoint'='http://${endpoint}:${port}', 's3.region'='us-east-1',
                's3.access_key'='admin', 's3.secret_key'='password', 'use_path_style'='true')"""
        sql "SWITCH test_paimon_global_index_reader_parity"
        sql "USE global_index_coverage_db"
        assertEquals(["bitmap", "btree"], sql("""SELECT DISTINCT index_type
                FROM `indexed_values\$table_indexes`
                WHERE index_type IN ('btree', 'bitmap') AND row_count > 0 ORDER BY index_type""")
                .collect { it[0] }, "both global indexes must have persisted entries")
        sql "SET enable_profile=true"
        sql "SET enable_file_scanner_v2=true"
        sql "SET force_jni_scanner=false"
        def profiles = new ProfileAction(context)
        // Forwarded INSERTs report their writer profile on the leader. SELECTs stay on the connected FE.
        def writerProfiles = new ProfileAction(context, new InetSocketAddress(getMasterIp(), getMasterPort()))
        def verifyProfile = { boolean rust, boolean jni = false ->
            String queryId = sql("SELECT last_query_id()")[0][0].toString()
            def required = ["FileScannerV2", "Profile Completion State: COMPLETE"]
            if (rust) {
                required.add("PaimonRustReader")
            }
            if (jni) {
                required.add("PaimonJniReadBatchCalls")
            }
            if (!rust && !jni) {
                required.add("ParquetReader")
            }
            String profile = profiles.getProfile(queryId, required)
            assertEquals(rust, profile.contains("PaimonRustReader"))
            if (rust) {
                assertFalse(profile.contains("PaimonJniReadBatchCalls"), profile)
            }
        }
        checkPaimonReaders { check ->
            // Index keys need not appear in the output. FULL also returns uncovered rows.
            check("SELECT payload FROM indexed_values WHERE tag='green' ORDER BY payload NULLS LAST",
                    [["second"],[null]], ["jni"], ["rust"])
            check("SELECT id,payload FROM indexed_values WHERE id=20 OR tag='blue' ORDER BY id,payload",
                    [[10,"first"],[10,"unindexed"],[20,"second"]])
            check("SELECT id FROM indexed_values WHERE tag='green' AND payload IS NULL", [[40]])
            check("""SELECT payload FROM indexed_values FOR VERSION AS OF ${indexedSnapshot}
                    WHERE id=10""", [["first"]], ["jni"], ["rust"])
        }
        for (int rust : [0, 1]) {
            sql "SET enable_paimon_rust_reader=${rust}"
            "order_qt_global_scan_${rust}" "SELECT id, tag, payload FROM indexed_values ORDER BY id, payload"
            verifyProfile(false)
            ["btree": "id = 10", "range": "id >= 20", "bitmap": "tag = 'blue'",
             "null": "tag IS NULL", "in": "id IN (10, 40)",
             "residual_and": "id = 10 AND payload = 'unindexed'",
             "residual_or": "id = 20 OR payload = 'unindexed'"].each { label, predicate ->
                "order_qt_global_${label}_${rust}" """SELECT id, tag, payload FROM indexed_values
                        WHERE ${predicate} ORDER BY id, payload"""
                // Resolved row ranges must reach Rust intact, including uncovered rows in FULL mode.
                if (label in ["btree", "bitmap"]) {
                    verifyProfile(rust == 1, rust == 0)
                    explain {
                        sql "SELECT id, tag, payload FROM indexed_values WHERE ${predicate}"
                        contains "paimonNativeReadSplits=0/"
                    }
                }
            }
            "order_qt_global_snapshot_${rust}" """SELECT id, tag, payload
                    FROM indexed_values FOR VERSION AS OF ${indexedSnapshot}
                    WHERE id = 10 ORDER BY id, payload"""
            verifyProfile(rust == 1, rust == 0)
            explain {
                sql """SELECT id, tag, payload FROM indexed_values
                        FOR VERSION AS OF ${indexedSnapshot} WHERE id = 10"""
                contains "paimonNativeReadSplits=0/"
            }
            // This option is persisted table metadata, outside Doris's query-option allowlist.
            spark_paimon """ALTER TABLE paimon.global_index_coverage_db.indexed_values
                    SET TBLPROPERTIES ('global-index.query-in-reader.enabled'='true')"""
            sql "REFRESH TABLE indexed_values"
            assertEquals("true", sql("""SELECT value FROM `indexed_values\$options`
                    WHERE `key` = 'global-index.query-in-reader.enabled'""")[0][0])
            "order_qt_global_deferred_${rust}" """SELECT id, tag, payload FROM indexed_values
                    WHERE id = 10 ORDER BY id, payload"""
            verifyProfile(false, true)
            assertEquals([["first"],["unindexed"]], sql("""SELECT payload FROM indexed_values
                    WHERE id=10 ORDER BY payload"""))
            verifyProfile(false, true)
            "order_qt_global_deferred_residual_${rust}" """SELECT id, tag, payload FROM indexed_values
                    WHERE id = 10 AND payload = 'unindexed' ORDER BY id, payload"""
            verifyProfile(false, true)
            spark_paimon """ALTER TABLE paimon.global_index_coverage_db.indexed_values
                    SET TBLPROPERTIES ('global-index.query-in-reader.enabled'='false')"""
            sql "REFRESH TABLE indexed_values"
        }
        sql "SET enable_paimon_rust_writer=true"
        sql "INSERT INTO indexed_values SELECT 50, 'blue', 'doris-jni'"
        String writeQueryId = sql("SELECT last_query_id()")[0][0].toString()
        writerProfiles.getProfile(writeQueryId, ["PaimonWriteBackend: Java JNI",
                "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"])
        order_qt_global_after_doris_write """SELECT id, tag, payload FROM indexed_values
                WHERE tag = 'blue' ORDER BY id, payload"""
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT id, tag, payload FROM paimon.global_index_coverage_db.indexed_values
                        WHERE tag = 'blue' ORDER BY id, payload"""),
                sql("SELECT id, tag, payload FROM indexed_values WHERE tag = 'blue' ORDER BY id, payload"))
    } finally {
        sql "SET enable_paimon_rust_reader=${originalRust}"
        sql "SET enable_paimon_rust_writer=${originalWriter}"
        sql "SET enable_file_scanner_v2=${originalV2}"
        sql "SET force_jni_scanner=${originalJni}"
        sql "SET enable_profile=${originalProfile}"
    }
}
