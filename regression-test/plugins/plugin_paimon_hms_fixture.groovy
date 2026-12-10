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

private static void createFixture(Suite suite, String writer, String properties, String dbName, int count, String label) {
    createCatalog(suite, writer, properties)
    try {
        suite.sql "CREATE DATABASE ${writer}.${dbName}"
        suite.sql """
            CREATE TABLE ${writer}.${dbName}.external_test_table (a INT, b STRING) ENGINE=paimon
            PROPERTIES ("bucket" = "-1")
        """
        String rows = Collections.nCopies(count, "(11111111, '${label}')".toString()).join(", ")
        suite.sql "INSERT INTO ${writer}.${dbName}.external_test_table VALUES ${rows}"
    } finally {
        suite.sql "DROP CATALOG ${writer}"
    }
}

Suite.metaClass.checkPaimonHmsReaders = { String catalogName, String properties, String dbName, String tag ->
    Suite suite = delegate as Suite
    createCatalog(suite, catalogName, properties)
    try {
        suite.sql "SET force_jni_scanner=false"
        suite."order_qt_${tag}" "SELECT * FROM ${catalogName}.${dbName}.external_test_table"
        suite.sql "SET force_jni_scanner=true"
        suite."order_qt_${tag}" "SELECT * FROM ${catalogName}.${dbName}.external_test_table"
    } finally {
        suite.sql "DROP CATALOG ${catalogName}"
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
        createFixture(suite, "ph_hdfs_writer_${runId}", hiveCatalog + properties, dbName, 1, "hdfs_db_test")
        suite.checkPaimonHmsReaders("ph_hdfs_${runId}", hiveCatalog + properties, dbName, "hdfs")
        suite.checkPaimonHmsReaders("ph_support_hdfs_${runId}",
                hiveCatalog + "'fs.hdfs.support' = 'true'," + properties, dbName, "support_hdfs")
        return
    }

    Map cloudFixtures = [
        oss: [bucket: "aliYunBucket", scheme: "oss", ak: "aliYunAk", sk: "aliYunSk", endpoint: "aliYunEndpoint",
              region: "aliYunRegion", properties: ["oss"], count: 5, label: "ali_db_test"],
        obs: [bucket: "hwYunBucket", scheme: "obs", ak: "hwYunAk", sk: "hwYunSk", endpoint: "hwYunEndpoint",
              region: "hwYunRegion", properties: ["obs"], count: 5, label: "hw_db_test"],
        cos: [bucket: "COSS3Bucket", scheme: "cosn", ak: "txYunAk", sk: "txYunSk", endpoint: "txYunEndpoint",
              region: "txYunRegion", properties: ["cos"], count: 5, label: "tx_db_test"],
        s3:  [bucket: "AWSS3Bucket", scheme: "s3", ak: "AWSAK", sk: "AWSSK", endpoint: "AWSEndpoint",
              region: "AWSRegion", properties: ["s3"], count: 5, label: "aws_db_test"],
        gcs: [bucket: "GCSS3Bucket", scheme: "gs", ak: "GCSAk", sk: "GCSSk", endpoint: "GCSEndpoint",
              region: "GCSRegion", properties: ["gs", "s3"], count: 6, label: "gcs_db_test"],
    ]

    Map fixture = cloudFixtures[provider]
    def cloudProperties = { String propertyPrefix ->
        """
            'location-in-properties' = 'true',
            'warehouse' = '${fixture.scheme}://${suite.requireStorageConfig(fixture.bucket as String)}/${fixturePrefix}',
            '${propertyPrefix}.access_key' = '${suite.requireStorageConfig(fixture.ak as String)}',
            '${propertyPrefix}.secret_key' = '${suite.requireStorageConfig(fixture.sk as String)}',
            '${propertyPrefix}.endpoint' = '${suite.requireStorageConfig(fixture.endpoint as String)}'
        """
    }
    if (provider == "gcs") {
        String bucket = suite.requireStorageConfig("GCSS3Bucket")
        String endpoint = suite.requireStorageConfig("GCSEndpoint")
        String region = suite.requireStorageConfig("GCSRegion")
        String ak = suite.requireStorageConfig("GCSAk")
        String sk = suite.requireStorageConfig("GCSSk")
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
            def probe = gcsClient.getObjectAsBytes { request -> request.bucket(bucket).key(probeKey) }
            suite.assertEquals(runId, probe.asUtf8String())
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
    String region = suite.requireStorageConfig(fixture.region as String)
    // OSS signs with a region such as cn-beijing.
    if (provider == "oss") {
        region = region.replaceFirst(/^oss-/, "")
    }
    String writerProperties = cloudProperties(writerPrefix) + ", '${writerPrefix}.region' = '${region}'"
    createFixture(suite, "ph_${provider}_writer_${runId}", hiveCatalog + writerProperties,
            dbName, fixture.count as int, fixture.label as String)

    ["", "support_"].each { support ->
        // The switch uses the provider name, including for the GCS variant with s3.* properties.
        String fsSupport = support ? "'fs.${provider}.support' = 'true'," : ""
        fixture.properties.each { propertyPrefix ->
            String tag = provider == "gcs" && propertyPrefix == "s3" ? "gcs_s3" : provider
            suite.checkPaimonHmsReaders("ph_${support}${tag}_${runId}",
                    hiveCatalog + fsSupport + cloudProperties(propertyPrefix), dbName, "${support}${tag}")
        }
    }
}
