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

import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.function.Executable
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.S3Configuration
import software.amazon.awssdk.services.s3.model.S3Exception

import org.apache.doris.regression.suite.Suite

private static void createCatalog(Suite suite, String name, String properties) {
    suite.sql """
        CREATE CATALOG ${name} PROPERTIES (
            ${properties}
        )
    """
}

// Exercise Hive's storage descriptor independently of the cloud location-in-properties path.
private static void checkHiveRegistration(Suite suite, String catalog, String dbName, List expected) {
    suite.setHivePrefix("hive3")
    def description = suite.hive_docker("DESCRIBE FORMATTED ${dbName}.external_test_table")
    String location = description.find { it[0]?.trim() == "Location:" }[1].trim()
    String alias = "${dbName}.hive_registered"
    suite.hive_docker """
        CREATE EXTERNAL TABLE ${alias}
        STORED BY 'org.apache.paimon.hive.PaimonStorageHandler'
        LOCATION '${location}'
    """
    try {
        suite.assertEquals(expected, suite.sql("SELECT a, b FROM ${catalog}.${alias} ORDER BY a, b"))
    } finally {
        suite.hive_docker "DROP TABLE ${alias}"
    }
}

// Register each run-owned resource only after creation. Readers finish before the writer's
// tables are removed. Run every cleanup even if a drop fails and preserve the original error.
Suite.metaClass.withPaimonFixtures = { Closure body ->
    Suite suite = delegate as Suite
    List<Executable> cleanup = []
    Closure onCleanup = { String statement ->
        cleanup.add({ suite.sql(statement) } as Executable)
    }
    try (Closeable resources = { Assertions.assertAll(cleanup.reverse()) } as Closeable) {
        body(onCleanup)
    }
}

Suite.metaClass.checkPaimonHmsFixture = { String writer, String writerProperties, String dbName,
                                        String runId, int count, String label, Map<String, String> readers ->
    Suite suite = delegate as Suite
    Map<String, List> warmRows = [:]
    String writerTable = "${writer}.${dbName}.external_test_table"

    suite.withPaimonFixtures { onCleanup ->
        createCatalog(suite, writer, writerProperties)
        onCleanup "DROP CATALOG ${writer}"
        suite.sql "CREATE DATABASE ${writer}.${dbName}"
        onCleanup "DROP DATABASE IF EXISTS ${writer}.${dbName}"
        suite.sql """
            CREATE TABLE ${writerTable} (a INT, b STRING) ENGINE=paimon
            PROPERTIES ("bucket" = "-1")
        """
        onCleanup "DROP TABLE IF EXISTS ${writerTable}"
        String rows = Collections.nCopies(count, "(11111111, '${label}')".toString()).join(", ")
        suite.sql "INSERT INTO ${writerTable} VALUES ${rows}"

        readers.each { String tag, String properties ->
            String catalog = "ph_${tag}_${runId}"
            createCatalog(suite, catalog, properties + ", 'meta.cache.paimon.table.ttl-second' = '3600'")
            onCleanup "DROP CATALOG ${catalog}"
            String selectRows = "SELECT a, b FROM ${catalog}.${dbName}.external_test_table"
            suite.sql "SET force_jni_scanner=false"
            suite."order_qt_${tag}"(selectRows)
            warmRows[catalog] = suite.sql "${selectRows} ORDER BY a, b"
            if (tag == "hdfs") {
                checkHiveRegistration(suite, catalog, dbName, warmRows[catalog])
            }
            suite.sql "SET force_jni_scanner=true"
            suite."order_qt_${tag}"(selectRows)
        }

        // A separate catalog commits snapshot 2 while each reader still has snapshot 1 cached.
        suite.sql "INSERT INTO ${writerTable} VALUES (22222222, 'appended')"
        readers.keySet().each { String tag ->
            String catalog = "ph_${tag}_${runId}"
            String table = "${catalog}.${dbName}.external_test_table"
            def original = warmRows[catalog]
            String selectRows = "SELECT a, b FROM ${table} ORDER BY a, b"
            suite.sql "SET force_jni_scanner=false"
            suite.assertEquals(original, suite.sql(selectRows))
            suite.sql "REFRESH TABLE ${table}"
            def latest = suite.sql selectRows
            def originalVersion = suite.sql "SELECT a, b FROM ${table} FOR VERSION AS OF 1 ORDER BY a, b"
            def delta = suite.sql """
                SELECT a, b FROM ${table}
                @incr('startSnapshotId'='1', 'endSnapshotId'='2', 'incrementalBetweenScanMode'='delta')
                ORDER BY a, b
            """
            def snapshots = suite.sql """
                SELECT snapshot_id, total_record_count FROM ${table}\$snapshots ORDER BY snapshot_id
            """

            // Compare the snapshots with the rows already checked on this reader against its golden output.
            suite.assertEquals(original, originalVersion)
            suite.assertEquals(original.size() + 1, latest.size())
            suite.assertEquals([[22222222, 'appended']], delta)
            suite.assertEquals(original + delta, latest)
            suite.assertEquals([[1L, (long) original.size()], [2L, (long) latest.size()]], snapshots)
        }
    }
}

Suite.metaClass.testPaimonHmsProvider = { String provider ->
    Suite suite = delegate as Suite
    String runId = UUID.randomUUID().toString().replace("-", "")
    String dbName = "paimon_hms_${provider}_${runId}"
    String fixturePrefix = "ci/paimon-hms/${runId}"
    String host = suite.getConf("externalEnvIp")
    String hmsPort = suite.getConf("hive3HmsPort")
    String hiveCatalog = """
        'type' = 'paimon',
        'paimon.catalog.type' = 'hms',
        'hive.metastore.uris' = 'thrift://${host}:${hmsPort}',
    """

    if (provider == "hdfs") {
        String hdfs = "hdfs://${host}:${suite.getConf('hive3HdfsPort')}"
        String properties = """
            'warehouse' = '${hdfs}/user/hive/warehouse/${fixturePrefix}',
            'fs.defaultFS' = '${hdfs}'
        """
        suite.checkPaimonHmsFixture("ph_hdfs_writer_${runId}", hiveCatalog + properties, dbName, runId,
                1, "hdfs_db_test", [
                    hdfs: hiveCatalog + properties,
                    support_hdfs: hiveCatalog + "'fs.hdfs.support' = 'true'," + properties
                ])
        return
    }

    Map cloudFixtures = [
        oss: [bucket: "ossBucket", scheme: "oss", ak: "ossAccessKey", sk: "ossSecretKey", endpoint: "ossEndpoint",
              region: "ossRegion", properties: ["oss"], count: 5, label: "ali_db_test"],
        obs: [bucket: "obsBucket", scheme: "obs", ak: "obsAccessKey", sk: "obsSecretKey", endpoint: "obsEndpoint",
              region: "obsRegion", properties: ["obs"], count: 5, label: "hw_db_test"],
        cos: [bucket: "cosBucket", scheme: "cosn", ak: "cosAccessKey", sk: "cosSecretKey", endpoint: "cosEndpoint",
              region: "cosRegion", properties: ["cos"], count: 5, label: "tx_db_test"],
        s3:  [bucket: "awsBucket", scheme: "s3", ak: "awsAccessKey", sk: "awsSecretKey", endpoint: "awsEndpoint",
              region: "awsRegion", properties: ["s3"], count: 5, label: "aws_db_test"],
        gcs: [bucket: "gcsBucket", scheme: "gs", ak: "gcsAccessKey", sk: "gcsSecretKey", endpoint: "gcsEndpoint",
              region: "gcsRegion", properties: ["gs", "s3"], count: 6, label: "gcs_db_test"],
    ]

    Map fixture = cloudFixtures[provider]
    String region = suite.requireConf(fixture.region as String)
    // OSS signs with a region such as cn-beijing.
    if (provider == "oss") {
        region = region.replaceFirst(/^oss-/, "")
    }
    def cloudProperties = { String propertyPrefix ->
        """
            'location-in-properties' = 'true',
            'warehouse' = '${fixture.scheme}://${suite.requireConf(fixture.bucket as String)}/${fixturePrefix}',
            '${propertyPrefix}.access_key' = '${suite.requireConf(fixture.ak as String)}',
            '${propertyPrefix}.secret_key' = '${suite.requireConf(fixture.sk as String)}',
            '${propertyPrefix}.endpoint' = '${suite.requireConf(fixture.endpoint as String)}',
            '${propertyPrefix}.region' = '${region}'
        """
    }
    if (provider == "gcs") {
        String bucket = suite.requireConf("gcsBucket")
        String endpoint = suite.requireConf("gcsEndpoint")
        String ak = suite.requireConf("gcsAccessKey")
        String sk = suite.requireConf("gcsSecretKey")
        String probeKey = "${fixturePrefix}/probe"
        suite.logger.info("GCS HMS fixture run=${runId}, endpoint=${endpoint}, prefix=${fixturePrefix}")

        // Verify the same credentials and prefix independently of Doris before running SQL.
        URI endpointUri = URI.create(endpoint.contains("://") ? endpoint : "https://${endpoint}")
        def gcsClient = S3Client.builder()
                .endpointOverride(endpointUri)
                .region(Region.of(region))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(ak, sk)))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true)
                        .chunkedEncodingEnabled(false).build())
                .build()
        try {
            gcsClient.putObject({ request -> request.bucket(bucket).key(probeKey) }, RequestBody.fromString(runId))
            try {
                def probe = gcsClient.getObjectAsBytes { request -> request.bucket(bucket).key(probeKey) }
                suite.assertEquals(runId, probe.asUtf8String())
            } finally {
                gcsClient.deleteObject { request -> request.bucket(bucket).key(probeKey) }
            }
        } catch (S3Exception e) {
            throw new IllegalStateException(
                    "GCS fixture preflight failed for ${fixturePrefix}: HTTP ${e.statusCode()}, ${e.awsErrorDetails().errorCode()}")
        } catch (SdkClientException e) {
            throw new IllegalStateException("GCS fixture preflight failed for ${fixturePrefix}", e)
        } finally {
            gcsClient.close()
        }
    }

    String writerPrefix = fixture.properties.first()
    Map<String, String> readers = [:]
    ["", "support_"].each { support ->
        // The switch uses the provider name, including for the GCS variant with s3.* properties.
        String fsSupport = support ? "'fs.${provider}.support' = 'true'," : ""
        fixture.properties.each { propertyPrefix ->
            String tag = provider == "gcs" && propertyPrefix == "s3" ? "gcs_s3" : provider
            readers["${support}${tag}".toString()] = hiveCatalog + fsSupport + cloudProperties(propertyPrefix)
        }
    }
    suite.checkPaimonHmsFixture("ph_${provider}_writer_${runId}", hiveCatalog + cloudProperties(writerPrefix),
            dbName, runId, fixture.count as int, fixture.label as String, readers)
}
