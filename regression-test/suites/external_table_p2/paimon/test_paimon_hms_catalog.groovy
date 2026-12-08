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

suite("test_paimon_hms_catalog", "p2,external") {
    String runId = UUID.randomUUID().toString().replace("-", "")
    def createCatalog = { String catalogName, String properties ->
        sql """
            CREATE CATALOG ${catalogName} PROPERTIES (
                ${properties}
            )
        """
    }
    def createFixture = { String provider, String properties, String dbName, int count, String label ->
        String writer = "ph_${provider}_writer_${runId}"
        createCatalog(writer, properties)
        try {
            sql """CREATE DATABASE ${writer}.${dbName}"""
            sql """
                CREATE TABLE ${writer}.${dbName}.external_test_table (a INT, b STRING) ENGINE=paimon
                PROPERTIES ("bucket" = "-1")
            """
            String rows = Collections.nCopies(count, "(11111111, '${label}')".toString()).join(", ")
            sql """INSERT INTO ${writer}.${dbName}.external_test_table VALUES ${rows}"""
        } finally {
            sql """DROP CATALOG ${writer}"""
        }
    }
    def testQuery = { String properties, String tag, String dbName ->
        String catalogName = "ph_${tag}_${runId}"
        createCatalog(catalogName, properties)
        try {
            sql """SET force_jni_scanner=false"""
            "order_qt_${tag}" """SELECT * FROM ${catalogName}.${dbName}.external_test_table"""
            sql """SET force_jni_scanner=true"""
            "order_qt_${tag}" """SELECT * FROM ${catalogName}.${dbName}.external_test_table"""
        } finally {
            sql """DROP CATALOG ${catalogName}"""
        }
    }
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }
    String extHiveHmsHost = context.config.otherConfigs.get("externalEnvIp")
    String extHiveHmsPort = context.config.otherConfigs.get("hive3HmsPort")
    String extHiveHdfsHost = context.config.otherConfigs.get("hive3HdfsPort")
    String keytab_root_dir = "/keytabs"

    /****************HDFS*******************/
    String hdfs_warehouse = "hdfs://${extHiveHmsHost}:${extHiveHdfsHost}/user/hive/warehouse"
    String hdfs_warehouse_properties = """
        'warehouse' = '${hdfs_warehouse}',
    """
    String hdfs_storage_properties = """
      'fs.defaultFS' = 'hdfs://${extHiveHmsHost}:${extHiveHdfsHost}'
    """

    // kerberos
    String hdfs_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${extHiveHmsHost}:8520",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "hadoop.security.authentication" = "kerberos",           
                "hadoop.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hadoop.kerberos.keytab" = "${keytab_root_dir}/hive-presto-master.keytab"
    """

    String hdfs_new_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${extHiveHmsHost}:8520",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "hdfs.authentication.type" = "kerberos",
                "hdfs.authentication.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hdfs.authentication.kerberos.keytab" = "${keytab_root_dir}/hive-presto-master.keytab"
    """
    String hms_kerberos_new_prop = """
                "hive.metastore.uris" = "thrift://${extHiveHmsHost}:9583",
                "hive.metastore.client.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hive.metastore.client.keytab" = "${keytab_root_dir}/hive-presto-master.keytab",
                "hive.metastore.service.principal" = "hive/hadoop-master@LABS.TERADATA.COM",
                "hive.metastore.authentication.type"="kerberos",
                "hadoop.security.auth_to_local" = "RULE:[2:\\\$1@\\\$0](.*@LABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERLABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERREALM.COM)s/@.*//
                                   DEFAULT",
     """


    String paimonType = """
        'type'='paimon',
        'paimon.catalog.type'='hms',
    """
    String hiveCatalog = paimonType + """
        'hive.metastore.uris' = 'thrift://${extHiveHmsHost}:${extHiveHmsPort}',
    """

    String fixturePrefix = "ci/paimon-hms/${runId}"
    String hdfsDb = "paimon_hms_hdfs_${runId}"
    String hdfsFixtureWarehouse = "'warehouse' = '${hdfs_warehouse}/${fixturePrefix}',"
    def cloudFixtures = [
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
    def defaultProviders = ["hdfs", "kerberos", "oss", "obs", "cos", "s3", "gcs"]
    String configuredProviders = context.config.otherConfigs.get("paimonHmsProviders")
    def requestedProviders = configuredProviders == null ? defaultProviders :
            configuredProviders.replaceAll(/\s+/, "").split(",", -1).toList()
    if (!defaultProviders.containsAll(requestedProviders) || requestedProviders.toSet().size() != requestedProviders.size()) {
        throw new IllegalArgumentException("Invalid paimonHmsProviders: ${configuredProviders}. Expected distinct providers from ${defaultProviders}")
    }

    // The golden output reader visits blocks in file order, regardless of the selector order.
    def providers = defaultProviders.findAll { requestedProviders.contains(it) }
    if (providers.contains("hdfs")) {
        createFixture("hdfs", hiveCatalog + hdfsFixtureWarehouse + hdfs_storage_properties,
                hdfsDb, 1, "hdfs_db_test")
    }

    // Each catalog points to the same run's fixture. HMS need only store cloud locations.
    def cloudProperties = { Map fixture, String propertyPrefix ->
        """
            'location-in-properties' = 'true',
            'warehouse' = '${fixture.scheme}://${requireStorageConfig(fixture.bucket as String)}/${fixturePrefix}',
            '${propertyPrefix}.access_key' = '${requireStorageConfig(fixture.ak as String)}',
            '${propertyPrefix}.secret_key' = '${requireStorageConfig(fixture.sk as String)}',
            '${propertyPrefix}.endpoint' = '${requireStorageConfig(fixture.endpoint as String)}'
        """
    }
    if (providers.contains("gcs")) {
        String bucket = requireStorageConfig("GCSS3Bucket")
        String endpoint = requireStorageConfig("GCSEndpoint")
        String region = requireStorageConfig("GCSRegion")
        String ak = requireStorageConfig("GCSAk")
        String sk = requireStorageConfig("GCSSk")
        String probeKey = "${fixturePrefix}/probe"
        logger.info("GCS HMS fixture run=${runId}, endpoint=${endpoint}, prefix=${fixturePrefix}")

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
            assertEquals(runId, probe.asUtf8String())
        } catch (S3Exception e) {
            throw new IllegalStateException(
                    "GCS fixture preflight failed for ${fixturePrefix}: HTTP ${e.statusCode()}, ${e.awsErrorDetails().errorCode()}")
        } catch (SdkClientException e) {
            throw new IllegalStateException("GCS fixture preflight failed for ${fixturePrefix}", e)
        } finally {
            gcsClient.close()
        }
    }
    providers.findAll { cloudFixtures.containsKey(it) }.each { provider ->
        def fixture = cloudFixtures[provider]
        String writerPrefix = fixture.properties.first()
        String region = requireStorageConfig(fixture.region as String)
        // OSS signing uses cn-beijing even when the job's S3-compatible setting uses oss-cn-beijing.
        if (provider == "oss") {
            region = region.replaceFirst(/^oss-/, "")
        }
        String properties = cloudProperties(fixture, writerPrefix) + ", '${writerPrefix}.region' = '${region}'"
        createFixture(provider, hiveCatalog + properties, "paimon_hms_${provider}_${runId}",
                fixture.count as int, fixture.label as String)
    }
    // Check provider connectivity and results here. The local HMS suite checks snapshot semantics.
    ["", "support_"].each { support ->
        if (providers.contains("hdfs")) {
            String fsSupport = support ? "'fs.hdfs.support' = 'true'," : ""
            testQuery(hiveCatalog + fsSupport + hdfsFixtureWarehouse + hdfs_storage_properties,
                    "${support}hdfs", hdfsDb)
        }
        if (providers.contains("kerberos")) {
            String fsSupport = support ? "'fs.hdfs.support' = 'true'," : ""
            String catalog = paimonType + fsSupport + hdfs_warehouse_properties + hms_kerberos_new_prop
            testQuery(catalog + hdfs_kerberos_properties, "${support}hdfs_kerberos", "hdfs_db")
            testQuery(catalog + hdfs_new_kerberos_properties, "${support}hdfs_new_kerberos", "hdfs_db")
        }
        providers.findAll { cloudFixtures.containsKey(it) }.each { provider ->
            def fixture = cloudFixtures[provider]
            // An explicit filesystem flag uses the provider name, even with a different property prefix.
            String fsSupport = support ? "'fs.${provider}.support' = 'true'," : ""
            fixture.properties.each { propertyPrefix ->
                String tag = provider == "gcs" && propertyPrefix == "s3" ? "gcs_s3" : provider
                testQuery(hiveCatalog + fsSupport + cloudProperties(fixture, propertyPrefix),
                        "${support}${tag}", "paimon_hms_${provider}_${runId}")
            }
        }
    }
}
