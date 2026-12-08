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

    String gcsDatabase = "paimon_hms_gcs_${runId}"
    String gcsPrefix = "ci/paimon-hms/${runId}"
    def cloudFixtures = [
        oss: [database: "ali_db", bucket: "aliYunBucket", scheme: "oss", directory: "regression/paimon_warehouse",
              ak: "aliYunAk", sk: "aliYunSk", endpoint: "aliYunEndpoint", properties: ["oss"]],
        obs: [database: "hw_db", bucket: "hwYunBucket", scheme: "obs", directory: "regression/paimon_warehouse",
              ak: "hwYunAk", sk: "hwYunSk", endpoint: "hwYunEndpoint", properties: ["obs"]],
        cos: [database: "tx_db", bucket: "COSS3Bucket", scheme: "cosn", directory: "paimon_warehouse",
              ak: "txYunAk", sk: "txYunSk", endpoint: "txYunEndpoint", properties: ["cos"]],
        s3:  [database: "aws_db", bucket: "AWSS3Bucket", scheme: "s3", directory: "paimon_warehouse",
              ak: "AWSAK", sk: "AWSSK", endpoint: "AWSEndpoint", properties: ["s3"]],
        gcs: [database: gcsDatabase, bucket: "GCSS3Bucket", scheme: "gs", directory: gcsPrefix,
              ak: "GCSAk", sk: "GCSSk", endpoint: "GCSEndpoint", properties: ["gs", "s3"]],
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
    if (providers.contains("gcs")) {
        String bucket = requireStorageConfig("GCSS3Bucket")
        String endpoint = requireStorageConfig("GCSEndpoint")
        String region = requireStorageConfig("GCSRegion")
        String ak = requireStorageConfig("GCSAk")
        String sk = requireStorageConfig("GCSSk")
        String probeKey = "${gcsPrefix}/probe"
        logger.info("GCS HMS fixture run=${runId}, endpoint=${endpoint}, prefix=${gcsPrefix}")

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
                    "GCS fixture preflight failed for ${gcsPrefix}: HTTP ${e.statusCode()}, ${e.awsErrorDetails().errorCode()}")
        } catch (SdkClientException e) {
            throw new IllegalStateException("GCS fixture preflight failed for ${gcsPrefix}", e)
        } finally {
            gcsClient.close()
        }

        // Doris writes the fixture. Each reader below resolves the table independently through HMS.
        String writer = "ph_gcs_writer_${runId}"
        createCatalog(writer, hiveCatalog + """
            'location-in-properties' = 'true',
            'warehouse' = 'gs://${bucket}/${gcsPrefix}',
            'gs.access_key' = '${ak}',
            'gs.secret_key' = '${sk}',
            'gs.endpoint' = '${endpoint}'
        """)
        try {
            sql """CREATE DATABASE ${writer}.${gcsDatabase}"""
            sql """
                CREATE TABLE ${writer}.${gcsDatabase}.external_test_table (a INT, b STRING) ENGINE=paimon
                PROPERTIES ("bucket" = "-1")
            """
            sql """
                INSERT INTO ${writer}.${gcsDatabase}.external_test_table VALUES
                    (11111111, 'gcs_db_test'), (11111111, 'gcs_db_test'), (11111111, 'gcs_db_test'),
                    (11111111, 'gcs_db_test'), (11111111, 'gcs_db_test'), (11111111, 'gcs_db_test')
            """
        } finally {
            sql """DROP CATALOG ${writer}"""
        }
    }
    // Check provider connectivity and results here. The local HMS suite checks snapshot semantics.
    ["", "support_"].each { support ->
        if (providers.contains("hdfs")) {
            String fsSupport = support ? "'fs.hdfs.support' = 'true'," : ""
            testQuery(hiveCatalog + fsSupport + hdfs_warehouse_properties + hdfs_storage_properties,
                    "${support}hdfs", "hdfs_db")
        }
        if (providers.contains("kerberos")) {
            String fsSupport = support ? "'fs.hdfs.support' = 'true'," : ""
            String catalog = paimonType + fsSupport + hdfs_warehouse_properties + hms_kerberos_new_prop
            testQuery(catalog + hdfs_kerberos_properties, "${support}hdfs_kerberos", "hdfs_db")
            testQuery(catalog + hdfs_new_kerberos_properties, "${support}hdfs_new_kerberos", "hdfs_db")
        }
        providers.findAll { cloudFixtures.containsKey(it) }.each { provider ->
            def fixture = cloudFixtures[provider]
            String bucket = requireStorageConfig(fixture.bucket as String)
            String ak = requireStorageConfig(fixture.ak as String)
            String sk = requireStorageConfig(fixture.sk as String)
            String endpoint = requireStorageConfig(fixture.endpoint as String)
            boolean isGcs = provider == "gcs"
            // Store the GCS paths in HMS properties so only Doris opens them.
            String locationProperty = isGcs ? "'location-in-properties' = 'true'," : ""
            // An explicit filesystem flag uses the provider name, even with a different property prefix.
            String fsSupport = support ? "'fs.${provider}.support' = 'true'," : ""
            fixture.properties.each { propertyPrefix ->
                String tag = isGcs && propertyPrefix == "s3" ? "gcs_s3" : provider
                String properties = """
                    ${fsSupport}
                    ${locationProperty}
                    'warehouse' = '${fixture.scheme}://${bucket}/${fixture.directory}',
                    '${propertyPrefix}.access_key' = '${ak}',
                    '${propertyPrefix}.secret_key' = '${sk}',
                    '${propertyPrefix}.endpoint' = '${endpoint}'
                """
                testQuery(hiveCatalog + properties, "${support}${tag}", fixture.database as String)
            }
        }
    }
}
