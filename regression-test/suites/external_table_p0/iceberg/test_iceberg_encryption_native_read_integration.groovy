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
import java.util.concurrent.Callable

suite("test_iceberg_encryption_native_read_integration", "p0,external,nonConcurrent") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergEncryptionNativeRead"))) {
        return
    }
    assertTrue("true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest")),
            "Enabled native encryption regression requires enableIcebergTest=true")
    withIcebergEncryptionCluster { String fixtureJdbcUrl, Closure restartFrontend ->
    String host = context.config.otherConfigs.get("externalEnvIp")
    String hms = context.config.otherConfigs.get("iceberg_encryption_metastore_port")
    String fixturePort = context.config.otherConfigs.get("iceberg_encryption_fixture_port")
    String minio = context.config.otherConfigs.get("iceberg_minio_port")
    def fixture = { String path, String method ->
        def connection = (HttpURLConnection) new URL("http://${host}:${fixturePort}${path}").openConnection()
        connection.setRequestMethod(method)
        connection.setConnectTimeout(10000)
        connection.setReadTimeout(180000)
        try {
            assertEquals(200, connection.responseCode, "Encryption reference operation failed")
            return connection.inputStream.withCloseable { new JsonSlurper().parse(it) }
        } finally {
            connection.disconnect()
        }
    }
    fixture("/kms/fault/clear", "POST")
    assertTrue(fixture("/reset", "POST").created)
    assertTrue(fixture("/native-deletes/reset", "POST").created)
    assertTrue(fixture("/encrypted-avro/reset", "POST").created)
    def avro = fixture("/encrypted-avro/verify", "GET")
    assertEquals(16, avro.tables)
    assertEquals([1, 3, 4, 6, 8], avro.rows)
    assertTrue(avro.independentFileKeys)
    def reference = fixture("/verify", "GET")
    assertEquals(reference.snapshots, reference.sparkSnapshots)
    assertTrue(reference.encryptedManifests)
    assertTrue(reference.encryptedManifestLists)
    def deletes = fixture("/native-deletes/verify", "GET")
    assertEquals(16, deletes.tables)
    assertEquals([1, 3, 4, 6, 8], deletes.rows)
    assertTrue(deletes.independentFileKeys)
    assertTrue(fixture("/encrypted-dv/reset", "POST").created)
    def vectors = fixture("/encrypted-dv/verify", "GET")
    assertEquals(14, vectors.tables.size())
    assertTrue(vectors.independentFileKeys)
    assertTrue(vectors.sharedEncryptedPuffin)
    assertTrue(fixture("/pme-variants/reset", "POST").created)
    def variants = fixture("/pme-variants/verify", "GET")
    assertEquals(8, variants.tables.size())
    assertTrue(variants.independentColumnKeys)
    assertTrue(fixture("/pme-evolution/reset", "POST").created)
    def evolution = fixture("/pme-evolution/verify", "GET")
    assertEquals([3, 4], evolution.versions)
    assertTrue(evolution.fieldIdsPreserved)
    assertTrue(fixture("/kms-rotation/reset", "POST").created)
    def rotation = fixture("/kms-rotation/verify", "GET")
    assertEquals(3, rotation.generations)
    assertTrue(rotation.oldKeyNegativeControls)
    assertTrue(rotation.failedPreparationUnchanged)
    assertTrue(rotation.staleCasRolledBack)
    def metadataReference = fixture("/metadata/verify", "GET")
    assertEquals(2, metadataReference.tables.size())
    assertTrue(fixture("/benchmark/reset", "POST").created)
    def benchmark = fixture("/benchmark/verify", "GET")
    assertEquals(1048576, benchmark.rows)
    assertEquals(4, benchmark.files)
    assertTrue(benchmark.independentFileKeys)
    fixture("/kms/access/allow", "POST")

    def expectedResults = [:]
    def checkStableQuery = { String tag, String query ->
        def actual = sql query
        if (!expectedResults.containsKey(tag)) {
            // Record each deterministic result once; all catalog/cache/planning variants must agree.
            quickTest(tag, query)
            expectedResults[tag] = actual
        } else {
            assertEquals(expectedResults[tag], actual, "Query variants differ for ${tag}")
        }
    }

    def variables = ["enable_file_scanner_v2", "enable_external_table_batch_mode", "num_files_in_batch_mode",
                     "enable_count_push_down_for_external_table", "enable_parquet_file_page_cache",
                     "enable_parquet_filter_by_min_max", "enable_parquet_filter_by_bloom_filter", "enable_profile",
                     "ignore_iceberg_dangling_delete", "enable_sql_cache", "enable_hive_sql_cache"]
    def sessionSettings = { (sql "SELECT ${variables.collect { '@@' + it }.join(', ')}")[0] }
    def applySettings = { values ->
        for (int index = 0; index < variables.size(); index++) {
            sql "SET ${variables[index]}=${values[index]}"
        }
    }
    def previous = sessionSettings()
    def catalogs = []
    withIcebergEncryptionCleanup(fixture, {
        applySettings(previous)
        catalogs.each { sql "DROP CATALOG IF EXISTS ${it}" }
    }) {
        sql "SET enable_file_scanner_v2=true"
        sql "SET num_files_in_batch_mode=1"
        sql "SET enable_profile=true"
        // Batch estimation must not inspect encrypted delete keys before v3 selects a physical scan.
        sql "SET ignore_iceberg_dangling_delete=true"
        for (def catalogMode : [["hms", "false"], ["hms", "true"], ["rest", "false"], ["rest", "true"]]) {
            String flavor = catalogMode[0]
            String cached = catalogMode[1]
            String catalog = "${flavor}_encryption_native_cache_${cached}"
            String connection = flavor == "hms" ? "'hive.metastore.uris' = 'thrift://${host}:${hms}',"
                    : "'iceberg.rest.uri' = 'http://${host}:${fixturePort}/rest', 'rest.auth.type' = 'none',"
            catalogs.add(catalog)
            sql "SET enable_sql_cache=${cached}"
            sql "SET enable_hive_sql_cache=${cached}"
            sql "DROP CATALOG IF EXISTS ${catalog}"
            sql """CREATE CATALOG ${catalog} PROPERTIES (
                'type' = 'iceberg', 'iceberg.catalog.type' = '${flavor}',
                ${connection}
                'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
                'encryption.kms-type' = 'aws', 'kms.endpoint' = 'http://${host}:${fixturePort}/kms/runtime',
                'client.region' = 'us-east-1',
                'client.credentials-provider' = 'org.apache.doris.connector.iceberg.glue.ConfigurationAWSCredentialsProvider2x',
                'client.credentials-provider.glue.access_key' = 'admin',
                'client.credentials-provider.glue.secret_key' = 'password',
                's3.endpoint' = 'http://${host}:${minio}', 's3.region' = 'us-east-1',
                'enable.mapping.varbinary' = 'true',
                's3.access_key' = 'admin', 's3.secret_key' = 'password', 'use_path_style' = 'true',
                'hadoop.username' = 'hadoop', 'meta.cache.iceberg.table.enable' = '${cached}'
            )"""
            String base = "${catalog}.iceberg_encryption_metadata_db"
            String encrypted = "${base}.encrypted_v3"
            def beforeWrites = fixture("/objects/state", "GET")
            for (String statement : ["INSERT INTO ${encrypted} VALUES (5)",
                                     "INSERT OVERWRITE TABLE ${encrypted} SELECT 5",
                                     "DELETE FROM ${encrypted} WHERE id=1",
                                     "UPDATE ${encrypted} SET id=9 WHERE id=1",
                                     "MERGE INTO ${encrypted} t USING (SELECT 1 AS id) s ON t.id=s.id WHEN MATCHED THEN DELETE",
                                     "ALTER TABLE ${encrypted} EXECUTE rewrite_data_files('rewrite-all'='true')",
                                     "ALTER TABLE ${encrypted} EXECUTE rewrite_manifests()",
                                     "ALTER TABLE ${encrypted} EXECUTE expire_snapshots('retain_last'='1')",
                                     "ALTER TABLE ${encrypted} EXECUTE rollback_to_snapshot('snapshot_id'='${reference.snapshotIds[0]}')",
                                     "ALTER TABLE ${encrypted} EXECUTE remove_orphan_files('older_than'='0', 'dry_run'='false')"]) {
                test {
                    sql statement
                    exception "Iceberg encryption [WRITE_UNAVAILABLE]"
                }
            }
            assertEquals(beforeWrites, fixture("/objects/state", "GET"),
                    "Rejected encrypted writes must preserve snapshots and all remote objects")
            for (int index = 0; index < reference.snapshotIds.size(); index++) {
                def rows = sql "SELECT id FROM ${encrypted} FOR VERSION AS OF ${reference.snapshotIds[index]} ORDER BY id"
                assertEquals(reference.snapshots[index], rows.collect { it[0] as Integer })
            }
            sql "SET enable_parquet_file_page_cache=${cached}"
            for (int version : evolution.versions) {
                for (String kind : ["plain", "encrypted"]) {
                    // TIME has no Doris Iceberg mapping; encryption must preserve that existing refusal.
                    test {
                        sql "SELECT event_time FROM ${catalog}.iceberg_encryption_evolution_db.${kind}_v${version}"
                        exception "type UNSUPPORTED is unsupported for Nereids"
                    }
                }
            }
            def modes = [[false, false], [false, true], [true, false], [true, true]]
            def reads = modes.collect { batch, pushdown ->
                return {
                    sql "SET enable_external_table_batch_mode=${batch}"
                    sql "SET enable_count_push_down_for_external_table=${pushdown}"
                    for (int avroVersion : [3, 4]) {
                        for (int avroMode = 0; avroMode < 8; avroMode++) {
                            String avroTable = "${catalog}.iceberg_encryption_avro_db.avro_deletes_${avroMode}_v${avroVersion}"
                            check_sqls_result_equal "SELECT id,payload FROM ${avroTable} ORDER BY id",
                                    "SELECT 1,'row-1' UNION ALL SELECT 3,'row-3' UNION ALL SELECT 4,'row-4' UNION ALL SELECT 6,'row-6' UNION ALL SELECT 8,'row-8'"
                            // id is an equality-delete key even when only payload is projected.
                            check_sqls_result_equal "SELECT payload FROM ${avroTable} ORDER BY payload",
                                    "SELECT 'row-1' UNION ALL SELECT 'row-3' UNION ALL SELECT 'row-4' UNION ALL SELECT 'row-6' UNION ALL SELECT 'row-8'"
                            check_sqls_result_equal "SELECT COUNT(*) FROM ${avroTable}", "SELECT 5"
                            if (avroMode == 3 && avroVersion == 3) {
                                // COUNT must evaluate retained assertions on the surviving payloads.
                                String hint = "/*+ SET_VAR(enable_push_down_no_group_agg=${pushdown}) */"
                                check_sqls_result_equal """SELECT ${hint} COUNT(*) FROM (
                                    SELECT assert_true(length(payload) > 0, 'empty payload') AS checked
                                    FROM ${avroTable}) checked_rows""", "SELECT 5"
                                test {
                                    sql """SELECT ${hint} COUNT(*) FROM (
                                        SELECT assert_true(payload <> 'row-3', 'unexpected row 3') AS checked
                                        FROM ${avroTable}) checked_rows"""
                                    exception "unexpected row 3"
                                }
                            }
                            check_sqls_result_equal "SELECT id FROM ${avroTable} ORDER BY id LIMIT 3",
                                    "SELECT 1 UNION ALL SELECT 3 UNION ALL SELECT 4"
                            check_sqls_result_equal "SELECT pos FROM ${avroTable}\$position_deletes ORDER BY pos",
                                    "SELECT 1 UNION ALL SELECT 4"
                        }
                    }
                    for (String prune : ["false", "true"]) {
                        sql "SET enable_parquet_filter_by_min_max=${prune}"
                        sql "SET enable_parquet_filter_by_bloom_filter=${prune}"
                        for (int mode = 0; mode < 8; mode++) {
                            String table = "${catalog}.iceberg_encryption_delete_db.native_deletes_${mode}_v3"
                            assertEquals(deletes.rows, (sql "SELECT id FROM ${table} ORDER BY id").collect { it[0] as Integer })
                            assertEquals([8, 6], (sql "SELECT id FROM ${table} ORDER BY id DESC LIMIT 2")
                                    .collect { it[0] as Integer })
                            assertEquals([4, 6, 8], (sql "SELECT id FROM ${table} WHERE id >= 4 ORDER BY id")
                                    .collect { it[0] as Integer })
                            def aggregate = sql "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM ${table}"
                            assertEquals([5L, 22L, 1L, 8L], aggregate[0].collect { it as Long })
                            assertEquals(5L, (sql "SELECT COUNT(*) FROM ${table}")[0][0] as Long)
                            assertEquals(3L, (sql "SELECT COUNT(*) FROM ${table} d JOIN ${base}.plain_v3 p ON d.id=p.id")[0][0] as Long)
                            assertEquals([1L, 6L], (sql "SELECT pos FROM ${table}\$position_deletes ORDER BY pos")
                                    .collect { it[0] as Long })
                        }
                        for (def vector : vectors.tables) {
                            String table = "${catalog}.iceberg_encryption_dv_db.${vector.name}"
                            assertEquals(vector.history[-1].rows,
                                    (sql "SELECT id FROM ${table} ORDER BY id").collect { it[0] as Integer })
                            checkStableQuery("dv_${vector.name}_aggregate",
                                    "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM ${table}")
                            checkStableQuery("dv_${vector.name}_count", "SELECT COUNT(*) FROM ${table}")
                            checkStableQuery("dv_${vector.name}_filtered",
                                    "SELECT id FROM ${table} WHERE id BETWEEN 2 AND 8 ORDER BY id")
                            checkStableQuery("dv_${vector.name}_positions",
                                    "SELECT pos FROM ${table}\$position_deletes ORDER BY pos")
                        }
                        for (String kind : ["plain", "encrypted"]) {
                            String table = "${base}.benchmark_${kind}_v3"
                            assertEquals([1048576L, 549756338176L, 1L, 1048576L],
                                    (sql "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM ${table}")[0]
                                            .collect { it as Long })
                            assertEquals(1048576L, (sql "SELECT COUNT(*) FROM ${table}")[0][0] as Long)
                            assertEquals([1, 262144, 262145, 1048576],
                                    (sql "SELECT id FROM ${table} WHERE id IN (1, 262144, 262145, 1048576) ORDER BY id")
                                            .collect { it[0] as Integer })
                        }
                        for (String name : variants.tables) {
                            String table = "${catalog}.iceberg_encryption_variants_db.${name}"
                            checkStableQuery("variant_${name}_aggregate",
                                    "SELECT COUNT(*), SUM(id), MIN(id), MAX(id) FROM ${table}")
                            checkStableQuery("variant_${name}_count", "SELECT COUNT(*) FROM ${table}")
                            checkStableQuery("variant_${name}_rows",
                                    "SELECT id, nested.value, `literal.dot` FROM ${table} ORDER BY id")
                            checkStableQuery("variant_${name}_nulls",
                                    "SELECT id FROM ${table} WHERE `literal.dot` IS NULL ORDER BY id")
                        }
                        for (int version : evolution.versions) {
                            String encryptedRich = "${catalog}.iceberg_encryption_evolution_db.encrypted_v${version}"
                            String plainRich = "${catalog}.iceberg_encryption_evolution_db.plain_v${version}"
                            def normalized = { def rows ->
                                rows.collect { row -> row.collect { value ->
                                    value instanceof byte[] ? Arrays.toString((byte[]) value) : value?.toString()
                                } }
                            }
                            String projection = "record_id, flag, fraction, amount, event_date, event_ts, event_tz, " +
                                    "renamed_payload, `bytes`, fixed_bytes, uuid_value, labels, attributes, nested, added_text"
                            assertEquals(normalized(sql("SELECT ${projection} FROM ${plainRich} ORDER BY record_id")),
                                    normalized(sql("SELECT ${projection} FROM ${encryptedRich} ORDER BY record_id")))
                            checkStableQuery("rich_v${version}_aggregate",
                                    "SELECT COUNT(*), SUM(record_id) FROM ${encryptedRich}")
                            checkStableQuery("rich_v${version}_topn",
                                    "SELECT record_id FROM ${encryptedRich} ORDER BY record_id DESC LIMIT 2")
                            checkStableQuery("rich_v${version}_filtered",
                                    "SELECT record_id FROM ${encryptedRich} WHERE record_id IN (1, 4, 6) ORDER BY record_id")
                            checkStableQuery("rich_v${version}_nulls",
                                    "SELECT record_id FROM ${encryptedRich} WHERE renamed_payload IS NULL ORDER BY record_id")
                            checkStableQuery("rich_v${version}_join",
                                    "SELECT COUNT(*) FROM ${encryptedRich} e JOIN ${plainRich} p ON e.record_id=p.record_id")
                            checkStableQuery("rich_v${version}_defaults",
                                    "SELECT added_text FROM ${encryptedRich} ORDER BY record_id")
                        }
                    }
                }
            }
            // Seed every matrix tag on the suite thread so workers only compare results and never write golden output.
            if (catalog == catalogs.first()) {
                reads.remove(0).call()
            }
            def settings = sessionSettings()
            def tasks = reads.collect { read ->
                return {
                    withIcebergEncryptionConnection("root", "", fixtureJdbcUrl) {
                        applySettings(settings)
                        read.call()
                    }
                } as Callable
            }
            // Drain all readers before changing KMS state, even if one of the checks failed.
            context.actionExecutors.invokeAll(tasks).each { it.get() }

            // Keep the final matrix mode for the history and metadata checks on the suite connection.
            sql "SET enable_external_table_batch_mode=true"
            sql "SET enable_count_push_down_for_external_table=true"
            for (def vector : vectors.tables) {
                String table = "${catalog}.iceberg_encryption_dv_db.${vector.name}"
                for (def snapshot : vector.history) {
                    assertEquals(snapshot.rows,
                            (sql "SELECT id FROM ${table} FOR VERSION AS OF ${snapshot.snapshotId} ORDER BY id")
                                    .collect { it[0] as Integer })
                }
            }
            for (def rotated : rotation.tables) {
                String table = "${catalog}.iceberg_encryption_rotation_db.${rotated.name}"
                for (def snapshot : rotated.history) {
                    assertEquals(snapshot.rows,
                            (sql "SELECT id FROM ${table} FOR VERSION AS OF ${snapshot.snapshotId} ORDER BY id")
                                    .collect { it[0] as Integer })
                }
                for (int generation = 1; generation <= 3; generation++) {
                    assertEquals(rotated.history[generation * 2 - 1].rows,
                            (sql "SELECT id FROM ${table}@tag(generation_${generation}) ORDER BY id")
                                    .collect { it[0] as Integer })
                }
                checkStableQuery("rotation_${rotated.name}_count", "SELECT COUNT(*) FROM ${table}")
            }
            String dvTable = "${catalog}.iceberg_encryption_dv_db.encrypted_v4"
            String manifests = "${encrypted}\$manifests"
            // A shared Puffin file contains two distinct slices. Bind each position to the
            // referenced data file and verify the encrypted blob that crosses an AGS block.
            for (String name : ["encrypted_v3", "encrypted_v4", "relative_v4", "upgraded_v4", "cross_block_v4"]) {
                String table = "${catalog}.iceberg_encryption_dv_db.${name}"
                def blobs = sql """SELECT file_path, pos, delete_file_path, content_offset, content_size_in_bytes
                                   FROM ${table}\$position_deletes ORDER BY content_offset"""
                assertEquals(2, blobs.size())
                // V4 can expose relative paths. The two fixture files have unique basenames
                // and different record counts, so swapping their positions must fail.
                def records = (sql "SELECT file_path, record_count FROM ${table}\$data_files")
                        .collectEntries { [(it[0].tokenize('/').last()): it[1] as Long] }
                assertEquals([4L, 8L], records.values().toList().sort())
                assertEquals([[4L, 0L], [8L, 1L]], blobs.collect { row ->
                    [records[row[0].tokenize('/').last()], row[1] as Long]
                }.sort { it[0] })
                assertTrue(blobs.every { it[0] && it[2] && (it[3] as Long) >= 4 && (it[4] as Long) > 0 })
                assertTrue(blobs[0][0] != blobs[1][0])
                assertEquals(blobs[0][2], blobs[1][2])
                assertTrue((blobs[0][3] as Long) + (blobs[0][4] as Long) <= (blobs[1][3] as Long))
                if (name == "cross_block_v4") {
                    assertEquals(1L, blobs[0][1] as Long)
                    assertEquals(1048568L, blobs[0][3] as Long)
                    assertTrue((blobs[0][4] as Long) > 8L)
                }
            }
            for (String batch : ["false", "true"]) {
                sql "SET enable_external_table_batch_mode=${batch}"
                // V2 has no table key declaration. File-level encryption must still reach
                // format admission with reads enabled, including COUNT and delete-only plans.
                for (int mode : [1, 2, 4, 7]) {
                    String legacy = "${catalog}.iceberg_encryption_delete_db.native_deletes_${mode}_v2"
                    // A filter forces a physical scan even when metadata COUNT is enabled.
                    for (String projection : ["id", "COUNT(*)"]) {
                        test {
                            sql "SELECT ${projection} FROM ${legacy} WHERE id > 0"
                            exception "Iceberg encryption [UNSUPPORTED_TABLE_FORMAT]"
                        }
                    }
                    if ((mode & 2) != 0) {
                        test {
                            sql "SELECT pos FROM ${legacy}\$position_deletes"
                            exception "Iceberg encryption [UNSUPPORTED_TABLE_FORMAT]"
                        }
                    } else {
                        assertEquals([1L, 6L], (sql "SELECT pos FROM ${legacy}\$position_deletes ORDER BY pos")
                                .collect { it[0] as Long })
                    }
                }
                for (def metadataTable : metadataReference.tables) {
                    String table = "${catalog}.${metadataTable.database}.${metadataTable.name}"
                    assertEquals(15, metadataTable.rows.size())
                    metadataTable.rows.each { String suffix, def count ->
                        assertEquals(count as Long, (sql "SELECT COUNT(*) FROM ${table}\$${suffix}")[0][0] as Long,
                                "Encrypted ${suffix} metadata rows must match the SDK reference")
                    }
                }
                // Exercise narrow, reordered, filtered and early-terminating projections of
                // the encrypted list. COUNT alone never accesses any of these field values.
                def paths = (sql "SELECT path FROM ${manifests} ORDER BY path").collect { it[0] }
                assertEquals(2, paths.toSet().size())
                assertTrue(paths.every { it.endsWith(".avro") })
                assertEquals([[paths.first()]], sql("SELECT path FROM ${manifests} ORDER BY path LIMIT 1"))
                def descriptors = sql """SELECT added_snapshot_id, path, added_data_files_count, content,
                                                partition_spec_id, added_delete_files_count
                                         FROM ${manifests} WHERE `length` > 0 ORDER BY path"""
                assertEquals(paths, descriptors.collect { it[1] })
                assertEquals(reference.snapshotIds.collect { it as Long }.sort(),
                        descriptors.collect { it[0] as Long }.sort())
                assertTrue(descriptors.every { row -> row.drop(2).collect { it as Integer } == [1, 0, 0, 0] })
                assertEquals([[0L, 2L, 0L], [1L, 0L, 2L]],
                        (sql """SELECT content, SUM(added_data_files_count), SUM(added_delete_files_count)
                                FROM ${dvTable}\$manifests GROUP BY content ORDER BY content""")
                                .collect { row -> row.collect { it as Long } })
                for (String suffix : ["files", "data_files", "delete_files", "entries",
                                      "all_files", "all_data_files", "all_delete_files", "all_entries", "all_manifests"]) {
                    String field = suffix.endsWith("entries") ? "data_file.key_metadata" : "key_metadata"
                    def redacted = sql "SELECT ${field} FROM ${dvTable}\$${suffix}"
                    assertTrue(!redacted.isEmpty() && redacted.every { it[0] == null },
                            "Encrypted data and deletion vectors must redact keys in ${suffix}")
                }
                for (int version : evolution.versions) {
                    String db = "${catalog}.iceberg_encryption_evolution_db"
                    String rich = "${db}.encrypted_v${version}"
                    String plain = "${db}.plain_v${version}"
                    String summary = "SELECT partition_spec_id, partition_summaries, added_data_files_count"
                    def expected = sql "${summary} FROM ${plain}\$manifests ORDER BY partition_spec_id"
                    assertEquals([0, 1], expected.collect { it[0] as Integer })
                    assertEquals(expected, sql("${summary} FROM ${rich}\$manifests ORDER BY partition_spec_id"))
                    // Include a non-null pre-rename payload so a missed field-ID lookup cannot look correct.
                    for (int threshold : [-1, 10]) {
                        String top = "SELECT /*+ SET_VAR(topn_lazy_materialization_threshold=${threshold}) */ " +
                                "renamed_payload, added_text, record_id FROM ${rich} " +
                                "WHERE record_id BETWEEN 2 AND 5 ORDER BY record_id DESC LIMIT 4"
                        explain {
                            sql(top)
                            if (threshold > 0) {
                                contains "VMaterializeNode"
                            } else {
                                notContains "VMaterializeNode"
                            }
                        }
                        assertEquals([["payload-5", "added-5", 5L], ["payload-4", "added-4", 4L],
                                      [null, "initial-default", 3L], ["payload-2", "initial-default", 2L]], sql(top))
                    }
                }
            }
            checkStableQuery("metadata_files_count", "SELECT COUNT(*) FROM ${encrypted}\$files")
            checkStableQuery("metadata_files_records", "SELECT SUM(record_count) FROM ${encrypted}\$files")
            checkStableQuery("metadata_files_key_redaction",
                    "SELECT COUNT(*) FROM ${encrypted}\$files WHERE key_metadata IS NOT NULL")
            checkStableQuery("metadata_files_redacted_nulls",
                    "SELECT COUNT(*) FROM ${encrypted}\$files WHERE key_metadata IS NULL")
            assertEquals(reference.snapshotIds.size() as Long,
                    (sql "SELECT COUNT(*) FROM ${encrypted}\$snapshots")[0][0] as Long)
            checkStableQuery("metadata_entries_count", "SELECT COUNT(*) FROM ${encrypted}\$entries")
            checkStableQuery("metadata_files_binary_bounds",
                    "SELECT HEX(lower_bounds[1]), HEX(upper_bounds[1]) FROM ${encrypted}\$files ORDER BY 1, 2")
            checkStableQuery("metadata_entries_binary_bounds",
                    "SELECT HEX(data_file.lower_bounds[1]), HEX(data_file.upper_bounds[1]) FROM ${encrypted}\$entries ORDER BY 1, 2")
            checkStableQuery("metadata_entries_key_redaction",
                    "SELECT COUNT(*) FROM ${encrypted}\$entries WHERE data_file.key_metadata IS NOT NULL")
            checkStableQuery("metadata_entries_redacted_nulls",
                    "SELECT COUNT(*) FROM ${encrypted}\$entries WHERE data_file.key_metadata IS NULL")
            long injected = fixture("/kms/fault", "GET").injectedFailures as Long
            long delayed = fixture("/kms/fault", "GET").delayedRequests as Long
            try {
                fixture("/kms/fault/throttle/1/25", "POST")
                assertEquals(4L, (sql "SELECT COUNT(*) FROM ${encrypted}")[0][0] as Long)
                assertEquals(injected + 1L, fixture("/kms/fault", "GET").injectedFailures as Long)
                assertEquals(delayed + 1L, fixture("/kms/fault", "GET").delayedRequests as Long,
                        "Only the injected fault may delay; successful retries must not sleep")
                fixture("/kms/fault/throttle/0/25", "POST")
                sql "SELECT COUNT(*) FROM ${encrypted}"
                assertEquals(delayed + 1L, fixture("/kms/fault", "GET").delayedRequests as Long,
                        "A zero fault budget must not delay later decrypt requests")
                for (String mode : ["internal", "credentials"]) {
                    fixture("/kms/fault/${mode}/100/0", "POST")
                    test {
                        sql "SELECT id FROM ${encrypted} ORDER BY id"
                        exception "Fixture KMS temporary failure"
                    }
                    fixture("/kms/fault/clear", "POST")
                    assertEquals([1, 2, 3, 4],
                            (sql "SELECT id FROM ${encrypted} ORDER BY id").collect { it[0] as Integer })
                }
            } finally {
                fixture("/kms/fault/clear", "POST")
            }
            if (flavor == "rest") {
                String reader = "${catalog}_reader"
                String password = "pme-fixture-password"
                try {
                    sql "DROP USER IF EXISTS '${reader}'@'%'"
                    sql "CREATE USER '${reader}'@'%' IDENTIFIED BY '${password}'"
                    sql "GRANT SELECT_PRIV ON ${base}.* TO '${reader}'@'%'"
                    // Keep the harness's default internal database outside this reader's required grants.
                    def jdbc = new java.net.URI(fixtureJdbcUrl.substring("jdbc:".length()))
                    String readerUrl = "jdbc:${jdbc.scheme}://${jdbc.rawAuthority}/" +
                            (jdbc.rawQuery == null ? "" : "?${jdbc.rawQuery}")
                    withIcebergEncryptionConnection(reader, password, readerUrl) {
                        quickTest("rest_reader_cache_${cached}", "SELECT id FROM ${encrypted} ORDER BY id")
                        // Successful catalog/KMS access cannot substitute for the querying user's table grant.
                        String denied = "${catalog}.iceberg_encryption_delete_db.native_deletes_7_v3"
                        ["SELECT id FROM ${denied}", "SELECT file_path FROM ${denied}\$files",
                         "SELECT pos FROM ${denied}\$position_deletes"].each { query ->
                            test {
                                sql query
                                exception "denied"
                            }
                        }
                    }
                } finally {
                    sql "DROP USER IF EXISTS '${reader}'@'%'"
                }
            }
            // Keep the catalog, endpoint and warmed cache unchanged: revoke only KMS decrypt permission.
            long before = fixture("/kms/access", "GET").decryptRequests as Long
            assertEquals([1, 2, 3, 4], (sql "SELECT id FROM ${encrypted} ORDER BY id").collect { it[0] as Integer })
            assertTrue((fixture("/kms/access", "GET").decryptRequests as Long) > before)
            String dvQuery = "SELECT pos FROM ${dvTable}\$position_deletes ORDER BY pos"
            assertEquals([0L, 1L], (sql dvQuery).collect { it[0] as Long })
            try {
                fixture("/kms/access/deny", "POST")
                // A warm v3 table can mask a fresh v4 response in the aggregate 304 counter.
                long beforeDv = fixture("/rest/access", "GET").encryptedDvNotModifiedResponses as Long
                test {
                    sql dvQuery
                    exception "Fixture decrypt permission revoked (Service: Kms, Status Code: 403"
                }
                if (flavor == "rest") {
                    assertTrue((fixture("/rest/access", "GET").encryptedDvNotModifiedResponses as Long) > beforeDv)
                }
                // A cached count or TopN must not bypass key checks on data with independent delete keys.
                String protectedRows = "${catalog}.iceberg_encryption_delete_db.native_deletes_7_v3"
                ["SELECT COUNT(*) FROM ${protectedRows}",
                 "SELECT id FROM ${protectedRows} ORDER BY id DESC LIMIT 2"].each { query ->
                    test {
                        sql query
                        exception "Fixture decrypt permission revoked (Service: Kms, Status Code: 403"
                    }
                }
                // Only the warmed v3 table is queried between these samples. Its 304 cannot be
                // satisfied by the v4 deletion vector or an independently encrypted delete table.
                long beforeV3 = fixture("/rest/access", "GET").encryptedNotModifiedResponses as Long
                // SQL exposes the KMS service message/status rather than its Java exception type.
                for (int attempt = 0; attempt < 2; attempt++) {
                    test {
                        sql "SELECT id FROM ${encrypted} ORDER BY id"
                        exception "Fixture decrypt permission revoked (Service: Kms, Status Code: 403"
                    }
                    test {
                        sql "SELECT COUNT(*) FROM ${encrypted}"
                        exception "Fixture decrypt permission revoked (Service: Kms, Status Code: 403"
                    }
                }
                if (flavor == "rest") {
                    assertTrue((fixture("/rest/access", "GET").encryptedNotModifiedResponses as Long) > beforeV3)
                }
                for (String query : ["SELECT path FROM ${manifests} LIMIT 1",
                                     "SELECT id FROM ${encrypted} FOR VERSION AS OF ${reference.snapshotIds[0]} ORDER BY id"]) {
                    test {
                        sql query
                        exception "Fixture decrypt permission revoked (Service: Kms, Status Code: 403"
                    }
                }
            } finally {
                fixture("/kms/access/allow", "POST")
            }
            assertEquals([1, 2, 3, 4], (sql "SELECT id FROM ${encrypted} ORDER BY id").collect { it[0] as Integer })
            assertEquals(4L, (sql "SELECT COUNT(*) FROM ${encrypted}")[0][0] as Long)
            assertEquals(2, (sql "SELECT path FROM ${manifests}").size())
            assertEquals([0L, 1L], (sql "SELECT pos FROM ${dvTable}\$position_deletes ORDER BY pos")
                    .collect { it[0] as Long })
            assertEquals([1, 2], (sql "SELECT id FROM ${encrypted} FOR VERSION AS OF ${reference.snapshotIds[0]} ORDER BY id")
                    .collect { it[0] as Integer })
        }
        long beforeRestart = fixture("/kms/access", "GET").decryptRequests as Long
        restartFrontend.call()
        sql "SET enable_file_scanner_v2=true"
        sql "SET enable_external_table_batch_mode=true"
        sql "SET enable_count_push_down_for_external_table=true"
        long restartDeadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(60)
        String coldTable = "${catalogs[-1]}.iceberg_encryption_rotation_db.rotated_v4"
        while (true) {
            try {
                assertEquals(9L, (sql "SELECT COUNT(*) FROM ${coldTable}")[0][0] as Long)
                break
            } catch (Exception unavailable) {
                // Restored backend images cannot grant a capability lease before fresh heartbeats arrive.
                boolean missingLease = unavailable.message?.contains("BACKEND_CAPABILITY_UNAVAILABLE")
                        || unavailable.message?.contains("File encryption [READ_UNAVAILABLE]")
                if (!missingLease || System.nanoTime() >= restartDeadline) {
                    throw unavailable
                }
                Thread.sleep(500)
            }
        }
        assertTrue((fixture("/kms/access", "GET").decryptRequests as Long) > beforeRestart)
        for (def rotated : rotation.tables) {
            String table = "${catalogs[-1]}.iceberg_encryption_rotation_db.${rotated.name}"
            for (def snapshot : rotated.history) {
                assertEquals(snapshot.rows,
                        (sql "SELECT id FROM ${table} FOR VERSION AS OF ${snapshot.snapshotId} ORDER BY id")
                                .collect { it[0] as Integer })
            }
        }
        assertTrue(fixture("/kms-rotation/verify", "GET").oldKeyNegativeControls)
    }
    }
}
