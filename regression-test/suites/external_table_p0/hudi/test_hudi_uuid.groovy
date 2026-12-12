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

suite("test_hudi_uuid", "p0,external,hudi,external_docker,external_docker_hudi") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableHudiTest"))) {
        logger.info("disable hudi test")
        return
    }
    // General Hudi coverage can use a shared metastore or a restricted CI fixture bridge.
    // This writer needs a dedicated, writable Spark fixture explicitly selected by its operator.
    String container = context.config.otherConfigs.get("hudiSparkContainer")?.trim()
    if (!container) {
        logger.info("Skipping Hudi UUID fixture creation because hudiSparkContainer is unset")
        return
    }
    assertTrue(container ==~ /[a-zA-Z0-9][a-zA-Z0-9_.-]*/, "hudiSparkContainer must be a Docker container name or ID")
    String dockerCommand = context.config.otherConfigs.get("externalDockerCommand") ?: "docker"
    def executeCommand = { String command ->
        StringBuilder stdout = new StringBuilder()
        StringBuilder stderr = new StringBuilder()
        def process = new ProcessBuilder("/bin/bash", "-c", command).start()
        Thread outputReader = process.consumeProcessOutputStream(stdout)
        Thread errorReader = process.consumeProcessErrorStream(stderr)
        process.waitForOrKill(300000)
        // Short Docker commands can exit before their output consumer has read the port or name.
        outputReader.join()
        errorReader.join()
        assertEquals(0, process.exitValue(), "Command failed: ${stderr}\n${stdout}")
        stdout.toString()
    }
    String hmsPort = context.config.otherConfigs.get("hudiHmsPort")
    String minioPort = context.config.otherConfigs.get("hudiMinioPort")
    def publishesPort = { String service, int internal, String external ->
        executeCommand("${dockerCommand} port ${service} ${internal}/tcp").readLines().any { it.endsWith(":${external}") }
    }
    // Check ports before constructing a fixture so Spark and SQL use the same stack.
    def endpoints = executeCommand("${dockerCommand} exec ${container} printenv HIVE_METASTORE_URIS S3_ENDPOINT").readLines()
    assertEquals(2, endpoints.size())
    def hms = new URI(endpoints[0])
    def minio = new URI(endpoints[1])
    assertTrue(publishesPort(hms.host, hms.port, hmsPort), "Spark and Doris must use the same Hudi metastore")
    assertTrue(publishesPort(minio.host, minio.port, minioPort), "Spark and Doris must use the same Hudi MinIO")
    executeCommand("${dockerCommand} exec ${container} test -f /opt/hudi-scripts/SUCCESS")
    // A dedicated Spark stack can still serve concurrent regression invocations.
    String database = "uuid_transport_" + UUID.randomUUID().toString().replace("-", "")
    String catalog = "hudi_" + database
    String fixtureDir = "/tmp/${database}"
    String source = new File(context.file.parentFile, "uuid_data/CreateHudiUuidFixtures.java").getText("UTF-8")
    String encoded = source.getBytes("UTF-8").encodeBase64().toString()
    String javaCommand = "java --add-opens=java.base/java.net=ALL-UNNAMED -cp \"${fixtureDir}:/opt/spark/conf:/opt/spark/jars/*\" CreateHudiUuidFixtures"
    def originalStrict = sql "SELECT @@enable_strict_cast"
    def originalJni = sql "SELECT @@force_jni_scanner"
    def originalBatch = sql "SELECT @@batch_size"
    executeCommand("${dockerCommand} exec ${container} bash -lc 'mkdir -p ${fixtureDir} && " +
            "echo ${encoded} | base64 -d >${fixtureDir}/CreateHudiUuidFixtures.java && " +
            "javac -cp \"/opt/spark/jars/*\" ${fixtureDir}/CreateHudiUuidFixtures.java " +
            "|| { rm -rf ${fixtureDir}; exit 1; }'")
    try {
        String output = executeCommand("${dockerCommand} exec ${container} bash -lc " +
                "'${javaCommand} env ${database} register'")
        assertEquals(10, output.readLines().count { it.startsWith("HUDI_UUID_VERIFIED ") })
        String ip = context.config.otherConfigs.get("externalEnvIp")
        String accessKey = context.config.otherConfigs.get("hudiMinioAccessKey")
        String secretKey = context.config.otherConfigs.get("hudiMinioSecretKey")
        sql """CREATE CATALOG ${catalog} PROPERTIES (
            'type'='hms', 'hive.metastore.uris'='thrift://${ip}:${hmsPort}',
            's3.endpoint'='http://${ip}:${minioPort}', 's3.access_key'='${accessKey}',
            's3.secret_key'='${secretKey}', 's3.region'='us-east-1', 'use_path_style'='true')"""
        sql "SET batch_size = 2"
        for (String encoding : ["string", "fixed", "annotated"]) {
            for (String mode : encoding == "annotated" ? ["cow"] : ["cow", "mor", "orc_cow"]) {
                String table = "${catalog}.${database}.uuid_${encoding}_${mode}"
                "qt_${encoding}_${mode}_schema" "DESCRIBE ${table}"
                // Hudi ORC COW uses the native reader; the Hudi JNI bridge handles Parquet records.
                for (boolean jni : mode == "orc_cow" ? [false] : [false, true]) {
                    sql "SET force_jni_scanner = ${jni}"
                    String tag = "${encoding}_${mode}_jni_${jni}"
                    "qt_${tag}_values" """SELECT id, CAST(u AS STRING),
                        CAST(element_at(ids, 1) AS STRING), CAST(element_at(by_name, 'present') AS STRING),
                        CAST(element_at(payload, 'u') AS STRING) FROM ${table} ORDER BY id"""
                    // Request order differs from the full Hudi/Hive schema order.
                    "qt_${tag}_projection" """
                        SELECT CAST(element_at(ids, 1) AS STRING), CAST(u AS STRING), id
                        FROM ${table} ORDER BY id"""
                    // MOR row 1 is updated and row 4 exists only in the uncompacted log.
                    "qt_${tag}_count" "SELECT COUNT(*) FROM ${table}"
                    "qt_${tag}_predicate" """SELECT id FROM ${table}
                        WHERE u = CAST('fedcba98-7654-3210-8123-456789abcdef' AS UUID) ORDER BY id"""
                    "qt_${tag}_null" "SELECT id FROM ${table} WHERE u IS NULL ORDER BY id"
                    "qt_${tag}_nested_null" """SELECT COUNT(*) FROM ${table}
                        WHERE element_at(ids, 2) IS NOT NULL OR element_at(by_name, 'absent') IS NOT NULL"""
                }
            }
        }
        // Reuse the populated schema cache with different final projections of the same table.
        for (boolean jni : [false, true]) {
            sql "SET force_jni_scanner = ${jni}"
            "qt_abs_id_jni_${jni}" """SELECT id FROM ${catalog}.${database}.uuid_fixed_cow
                WHERE abs(id) = 2 ORDER BY id"""
            String textTable = "${catalog}.${database}.uuid_text_spellings_cow"
            sql "SET enable_strict_cast = false"
            "qt_text_spellings_jni_${jni}" """SELECT id, CAST(u AS STRING), CAST(element_at(ids, 1) AS STRING)
                FROM ${textTable} ORDER BY id"""
            assertEquals([[1, "fedcba98-7654-3210-8123-456789abcdef"]],
                    sql("SELECT id, CAST(u AS STRING) FROM ${textTable} WHERE id = 1"))
            sql "SET enable_strict_cast = true"
            assertEquals([[1]], sql("SELECT id FROM ${textTable} WHERE id = 1"))
            test {
                sql "SELECT u FROM ${textTable}"
                exception(jni ? "Invalid UUID string" : "parse uuid failed")
            }
            // Both readers materialize projected UUIDs before applying an independent filter.
            for (String projection : ["id,u", "id,ids"]) {
                test {
                    sql "SELECT ${projection} FROM ${textTable} WHERE id = 1"
                    exception(jni ? "Invalid UUID string" : "parse uuid failed")
                }
            }
            sql "SET enable_strict_cast = ${originalStrict[0][0]}"
            "qt_cached_id_jni_${jni}" "SELECT id FROM ${catalog}.${database}.uuid_fixed_cow ORDER BY id"
            "qt_cached_uuid_jni_${jni}" """SELECT id,CAST(element_at(ids, 1) AS STRING)
                FROM ${catalog}.${database}.uuid_fixed_cow ORDER BY id"""
        }
        // Equivalent UUID spellings are distinct physical paths, not distinct typed values.
        for (boolean hiveSync : [false, true]) {
            sql "ALTER CATALOG ${catalog} SET PROPERTIES ('use_hive_sync_partition'='${hiveSync}')"
            for (boolean jni : [false, true]) {
                sql "SET force_jni_scanner = ${jni}"
                String tag = "partition_hms_${hiveSync}_jni_${jni}"
                "qt_${tag}_all" """SELECT id,CAST(u AS STRING),_hoodie_partition_path
                    FROM ${catalog}.${database}.uuid_partition_spellings_cow ORDER BY id"""
                "qt_${tag}_eq" """SELECT id,CAST(u AS STRING),_hoodie_partition_path
                    FROM ${catalog}.${database}.uuid_partition_spellings_cow
                    WHERE u = CAST('00112233-4455-6677-8899-aabbccddeeff' AS UUID) ORDER BY id"""
                "qt_${tag}_in" """SELECT id,CAST(u AS STRING),_hoodie_partition_path
                    FROM ${catalog}.${database}.uuid_partition_spellings_cow
                    WHERE u IN (CAST('00112233-4455-6677-8899-aabbccddeeff' AS UUID),
                        CAST('fedcba98-7654-3210-8123-456789abcdef' AS UUID)) ORDER BY id"""
            }
        }
        qt_required_uuid_schema "DESCRIBE ${catalog}.${database}.uuid_required_uuid_null_cow"
        // A physical NULL must fail before a native or JNI predicate can hide the required value.
        for (boolean jni : [false, true]) {
            sql "SET force_jni_scanner = ${jni}"
            for (String predicate : ["id = 2", "2 = id", "id IN (2)", "id NOT IN (1)"]) {
                test {
                    sql "SELECT id FROM ${catalog}.${database}.uuid_required_null_cow WHERE ${predicate}"
                    exception "Default expression produced NULL for non-nullable table column"
                }
            }
            for (String predicate : ["id = 2", "2 = id", "id IN (2)", "id NOT IN (1)",
                    "u = CAST('fedcba98-7654-3210-8123-456789abcdef' AS UUID)",
                    "CAST('fedcba98-7654-3210-8123-456789abcdef' AS UUID) = u",
                    "u IN (CAST('fedcba98-7654-3210-8123-456789abcdef' AS UUID))", "u IS NOT NULL"]) {
                test {
                    sql "SELECT id,u FROM ${catalog}.${database}.uuid_required_uuid_null_cow WHERE ${predicate}"
                    exception "Default expression produced NULL for non-nullable table column"
                }
            }
        }
    } finally {
        try {
            sql "SET enable_strict_cast = ${originalStrict[0][0]}"
            sql "SET force_jni_scanner = ${originalJni[0][0]}"
            sql "SET batch_size = ${originalBatch[0][0]}"
            sql "DROP CATALOG IF EXISTS ${catalog}"
        } finally {
            executeCommand("${dockerCommand} exec ${container} bash -lc " +
                    "'${javaCommand} env ${database} cleanup; status=\$?; rm -rf ${fixtureDir}; exit \$status'")
        }
    }
}
