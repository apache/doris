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

// Paimon rust reader under FileScannerV2: enable_paimon_rust_reader=true must work with
// the default enable_file_scanner_v2=true (before the v2 port, a rust split was rejected by
// FileScannerV2::is_supported and the reader was only reachable with v2 disabled).
import org.apache.doris.regression.action.ProfileAction

suite("test_paimon_rust_reader_v2", "p0,external,nonConcurrent") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disabled paimon test")
        return
    }

    String catalogName = "test_paimon_rust_reader_v2"
    String fixtureDatabase = "test_paimon_rust_reader_v2_db"
    boolean fixtureCreated = false
    String hdfsPort = context.config.otherConfigs.get("hive2HdfsPort")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")

    // Capture the settings this suite overrides before the try block, so the
    // finally block can restore them even when the try body failed midway:
    // a def inside the try body is out of scope in finally, and interpolating
    // it there would throw and mask the original failure (the sibling suites
    // declare the captures outside the try for the same reason).
    def originalRust = sql("select @@enable_paimon_rust_reader")[0][0]
    def originalForceJni = sql("select @@force_jni_scanner")[0][0]
    def originalV2 = sql("select @@enable_file_scanner_v2")[0][0]
    def originalEnableProfile = sql("select @@enable_profile")[0][0]

    try {
        sql "set enable_profile=true"
        def profileAction = new ProfileAction(context)
        def profileTextOf = { String query ->
            sql(query)
            def queryId = sql("select last_query_id()")[0][0]
            profileAction.getProfile(queryId.toString(), ["FileScannerV2", "Profile Completion State: COMPLETE"])
        }

        sql """drop catalog if exists ${catalogName}"""
        sql """create catalog if not exists ${catalogName} properties (
            'paimon.allow-unsafe-writes' = 'true',
            "type" = "paimon",
            "paimon.catalog.type" = "filesystem",
            "warehouse" = "hdfs://${externalEnvIp}:${hdfsPort}/user/doris/paimon1"
        );"""

        sql """switch ${catalogName}"""
        sql "DROP DATABASE IF EXISTS ${fixtureDatabase} FORCE"
        sql "CREATE DATABASE ${fixtureDatabase}"
        fixtureCreated = true
        // Exercise a current Parquet schema alongside the preinstalled schema without a version.
        sql """CREATE TABLE ${fixtureDatabase}.rust_scan (id INT, v INT) ENGINE=paimon
            PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
        sql "INSERT INTO ${fixtureDatabase}.rust_scan VALUES (1,11), (2,22), (3,NULL)"
        // Keep both L0 files for merge-on-read. The physical deletion-vector fixtures below
        // instead cover compacted inputs with row positions to skip.
        def histories = [:]
        for (String fmt : ["parquet", "orc"]) {
            for (String engine : ["deduplicate", "partial-update", "aggregation"]) {
                String name = "${fixtureDatabase}.mor_${fmt}_${engine.replace('-', '_')}"
                String sum = engine == "aggregation" ? ", 'fields.v.aggregate-function'='sum'" : ""
                sql """CREATE TABLE ${name} (id INT NOT NULL, v INT NULL) ENGINE=paimon PROPERTIES (
                        'primary-key'='id', 'bucket'='1', 'file.format'='${fmt}', 'write-only'='true',
                        'merge-engine'='${engine}', 'deletion-vectors.enabled'='true',
                        'deletion-vectors.merge-on-read'='true' ${sum})"""
                sql "INSERT INTO ${name} VALUES (1,10),(2,20),(3,NULL)"
                sql "ALTER TABLE ${name} MODIFY COLUMN v BIGINT NULL"
                sql "ALTER TABLE ${name} ADD COLUMN flag INT NULL"
                sql "INSERT INTO ${name} VALUES (1,3,5),(2,NULL,6),(4,4294967297,NULL)"
                histories[name] = engine
            }
        }
        checkPaimonReaders { check ->
            histories.each { table, engine ->
                def updated = engine == "aggregation" ? 13 : 3
                def retainsValue = engine != "deduplicate"
                check("select id,v from ${table} for version as of 1 order by id", [[1,10],[2,20],[3,null]])
                check("select id,v,flag from ${table} order by id",
                        [[1,updated,5],[2,retainsValue ? 20 : null,6],[3,null,null],[4,4294967297L,null]], ["jni"], ["rust"])
                check("select id from ${table} where v=${updated} and flag=5", [[1]], ["jni"], ["rust"])
                check("select id from ${table} where v=10", [])
                check("select id from ${table} where v=20 and flag=6", retainsValue ? [[2]] : [])
                check("select id from ${table} where v is null order by id", retainsValue ? [[3]] : [[2],[3]])
                check("select v from ${table} order by id limit 1 offset 1", [[retainsValue ? 20 : null]])
                check("select id from ${table} where flag in (4294967301,6)", [[2]])
                check("select id from ${table} where flag < 2147483648 order by id", [[1],[2]])
                check("select id from ${table} where flag is null order by id", [[3],[4]])
                check("select count(*),count(v),max(v) from ${table}", [[4,retainsValue ? 3 : 2,4294967297L]])
            }
        }
        sql """use db1"""
        checkPaimonDeletionVectorFixtures()
        // FileScannerV2 is the default; make the intent of this suite explicit.
        sql """set enable_file_scanner_v2=true"""

        def legacyQuery = "select c1 from complex_all order by c1"
        def testQueries = [
                "select id,v from ${fixtureDatabase}.rust_scan order by id",
                // This current schema exercises actual Rust predicate pushdown under V2.
                "select id,v from ${fixtureDatabase}.rust_scan where id >= 2 order by id",
                legacyQuery,
                """select c1 from complex_all where c1 >= 2 order by c1""",
                """select * from all_table order by c1""",
                """select * from all_table_with_parquet where c13 like '13%' order by c1""",
                """select * from complex_tab order by c1""",
                """select c3['a_test'], c3['b_test'], c3['bbb'], c3['ccc'] from complex_tab order by c3['a_test'], c3['b_test']""",
                """select array_max(c2) c from complex_tab order by c""",
                """select c20[0] c from complex_all order by c""",
                // ORDER BY keeps the JNI/rust differential deterministic: the two
                // readers may return the same rows in different valid file/batch
                // order, and the suite compares the result lists as strings.
                """select * from deletion_vector_orc order by id""",
                """select * from deletion_vector_parquet order by id""",
                // count(*) exercises the table-level metadata count path of the v2 leaf reader.
                """select count(*) from append_table""",
                """select count(*) from merge_on_read_table""",
                """select count(*) from deletion_vector_parquet""",
                // count(*) with a filter must fall back to the real rust scan.
                """select count(*) from all_table where c1 >= 2""",
                // Full scans of the count-suite tables exercise merge-on-read and
                // deletion-vector batches through the v2 leaf reader.
                """select * from append_table order by product_id""",
                """select * from merge_on_read_table order by product_id""",
                """select * from deletion_vector_parquet order by id"""
        ]

        // Pin the baseline to JNI even for raw-convertible splits.
        sql """set force_jni_scanner=true"""
        sql """set enable_paimon_rust_reader=false"""
        def jniResults = testQueries.collect { query -> sql(query) }
        assertFalse(profileTextOf(testQueries[0]).contains("PaimonRustReader"))
        assertFalse(profileTextOf(legacyQuery).contains("PaimonRustReader"))

        // Enabling Rust keeps ordinary Parquet reads on the native reader by default.
        sql """set force_jni_scanner=false"""
        sql """set enable_paimon_rust_reader=true"""
        explain {
            sql(testQueries[0])
            contains "paimonNativeReadSplits="
            notContains "paimonNativeReadSplits=0/"
        }
        assertTrue(profileTextOf(testQueries[0]).contains("ParquetReader"),
                "the default Rust-enabled scan must open native Parquet")
        try (def point = paimonRustReaderPoint(catalogName)) {
            def rustResults = testQueries.collect { query -> sql(query) }
            // Equal rows are insufficient: an eligibility fallback can run JNI in both legs.
            assertTrue(profileTextOf(testQueries[0]).contains("PaimonRustReader"),
                    "enabled leg must reach the FileScannerV2 Rust reader")

            // The SDK restores historical defaults when the schema omits its version.
            assertTrue(profileTextOf(legacyQuery).contains("PaimonRustReader"),
                    "the legacy schema must exercise the Rust reader")
            assertEquals([[1,11], [2,22], [3,null]].toString(), rustResults[0].toString())
            for (int i = 0; i < testQueries.size(); i++) {
                assertEquals(jniResults[i].toString(), rustResults[i].toString())
            }

            // The deprecated scanner option must not disable a selected Rust reader.
            sql """set enable_file_scanner_v2=false"""
            sql """set force_jni_scanner=false"""
            def compatibilityResults = testQueries.collect { query -> sql(query) }
            for (int i = 0; i < testQueries.size(); i++) {
                assertEquals(rustResults[i].toString(), compatibilityResults[i].toString())
            }
            assertTrue(profileTextOf(testQueries[0]).contains("PaimonRustReader"),
                    "the deprecated scanner option must not disable Rust reads")
        }
    } finally {
        sql "set enable_profile=${originalEnableProfile}"
        sql """set enable_paimon_rust_reader=${originalRust}"""
        sql """set force_jni_scanner=${originalForceJni}"""
        sql """set enable_file_scanner_v2=${originalV2}"""
        if (fixtureCreated) {
            sql "DROP DATABASE IF EXISTS ${catalogName}.${fixtureDatabase} FORCE"
        }
        sql """drop catalog if exists ${catalogName}"""
    }
}
