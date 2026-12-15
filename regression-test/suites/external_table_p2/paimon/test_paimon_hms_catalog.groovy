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

suite("test_paimon_hms_catalog", "p2,external,paimon,new_catalog_property") {

    // The shared fixtures contain repeated rows, and their multiplicities vary across providers.
    def fixtureRowCounts = [hdfs_db: 1, ali_db: 5, hw_db: 5, tx_db: 5, aws_db: 5, gcs_db: 6]
    def testQuery = { String connection, String storage, String warehouse, String prefix, String dbName ->
        def suffix = UUID.randomUUID().toString().replace("-", "")
        def dedicated = "phms_${prefix}_${suffix}"
        def mixed = "mhms_${prefix}_${suffix}"
        def dedicatedTable = "${dedicated}.${dbName}.external_test_table"
        def mixedTable = "${mixed}.${dbName}.external_test_table"
        try {
            sql """CREATE CATALOG ${dedicated} PROPERTIES (
                'type'='paimon', 'paimon.catalog.type'='hms', ${warehouse} ${connection} ${storage})"""
            sql """CREATE CATALOG ${mixed} PROPERTIES ('type'='hms', ${connection} ${storage})"""
            [dedicated, mixed].each { catalog ->
                assertTrue(sql("SHOW DATABASES FROM ${catalog}").any { it[0] == dbName })
                assertTrue(sql("SHOW TABLES FROM ${catalog}.${dbName}").any { it[0] == "external_test_table" })
            }
            logger.info("Checking Paimon HMS reads and scan plans for ${prefix}")
            sql "SET enable_paimon_rust_reader=false"
            def expected = [["11111111", "${dbName}_test".toString()]] * fixtureRowCounts[dbName]
            [false, true].each { forceJni ->
                sql "SET force_jni_scanner=${forceJni}"
                def plans = [dedicatedTable, mixedTable].collect { table ->
                    def scan = "SELECT * FROM ${table} ORDER BY 1, 2"
                    def plan = sql("EXPLAIN VERBOSE ${scan}").collect { it[0] }.join("\n")
                    def splits = plan =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
                    assertTrue(splits.find(), "No Paimon scan for ${table}")
                    int nativeCount = splits.group(1).toInteger()
                    int total = splits.group(2).toInteger()
                    assertTrue(total > 0)
                    if (forceJni || dbName == "hdfs_db") {
                        assertEquals(forceJni ? 0 : total, nativeCount)
                    }
                    logger.info("${prefix} ${table} forceJni=${forceJni} native=${nativeCount}/${total}")
                    assertEquals(expected, sql(scan).collect { row -> row.collect { it.toString() } })
                    return [nativeCount, total]
                }
                assertEquals(plans[0], plans[1])
                ["FOR VERSION AS OF 1", "@incr('startTimestamp'='876488912')"].each { scanParams ->
                    assertEquals(sql("SELECT * FROM ${dedicatedTable} ${scanParams} ORDER BY 1, 2"),
                            sql("SELECT * FROM ${mixedTable} ${scanParams} ORDER BY 1, 2"))
                }
            }
            assertEquals(sql("SELECT snapshot_id, schema_id FROM ${dedicatedTable}\$snapshots ORDER BY snapshot_id"),
                    sql("SELECT snapshot_id, schema_id FROM ${mixedTable}\$snapshots ORDER BY snapshot_id"))
        } finally {
            try {
                sql "DROP CATALOG IF EXISTS ${mixed}"
            } finally {
                sql "DROP CATALOG IF EXISTS ${dedicated}"
            }
        }
    }
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }
    String extHiveHmsHost = context.config.otherConfigs.get("externalEnvIp")
    String extHiveHmsPort = context.config.otherConfigs.get("hive3HmsPort")
    String extHiveHdfsHost = context.config.otherConfigs.get("hive3HdfsPort")
    String keytab_root_dir = context.config.otherConfigs.get("kerberosKeytabDir") ?: "/keytabs"
    String kerberosHost = context.config.otherConfigs.get("paimonKerberosHost") ?: extHiveHmsHost
    boolean kerberosEnabled = "true".equalsIgnoreCase(context.config.otherConfigs.get("enableKerberosTest"))
    def getConfigOrDefault = { name, fallback -> context.config.otherConfigs.get(name) ?: fallback }
    def hasCredentials = { values -> values.every { it?.trim() && !it.contains("*") } }

    /****************OSS*******************/
    String oss_ak = context.config.otherConfigs.get("aliYunAk")
    String oss_sk = context.config.otherConfigs.get("aliYunSk")
    String oss_endpoint = context.config.otherConfigs.get("aliYunEndpoint")
    String oss_bucket = context.config.otherConfigs.get("aliYunBucket")
    String oss_warehouse = "oss://${oss_bucket}/regression/paimon_warehouse"
    String oss_warehouse_properties = """
        'warehouse' = '${oss_warehouse}',
    """
    String oss_storage_properties = """
      'oss.access_key' = '${oss_ak}',
      'oss.secret_key' = '${oss_sk}',
      'oss.endpoint' = '${oss_endpoint}'
    """
    /****************COS*******************/
    String cos_ak = context.config.otherConfigs.get("txYunAk")
    String cos_sk = context.config.otherConfigs.get("txYunSk")
    String cos_endpoint = "cos.ap-beijing.myqcloud.com"
    String cos_region = "ap-beijing"
    String cos_warehouse = "cosn://${getConfigOrDefault("COSS3Bucket", "sdb-qa-datalake-test-1308700295")}/paimon_warehouse"
    String cos_warehouse_properties = """
        'warehouse' = '${cos_warehouse}',
    """

    String cos_storage_properties = """
      'cos.access_key' = '${cos_ak}',
      'cos.secret_key' = '${cos_sk}',
      'cos.endpoint' = '${cos_endpoint}'
    """

    /****************OBS*******************/
    String obs_ak = context.config.otherConfigs.get("hwYunAk")
    String obs_sk = context.config.otherConfigs.get("hwYunSk")
    String obs_endpoint = "obs.cn-north-4.myhuaweicloud.com"
    String obs_warehouse = "obs://doris-build/regression/paimon_warehouse"
    String obs_warehouse_properties = """
        'warehouse' = '${obs_warehouse}',
    """

    String obs_storage_properties = """
      'obs.access_key' = '${obs_ak}',
      'obs.secret_key' = '${obs_sk}',
      'obs.endpoint' = '${obs_endpoint}'
    """
    /****************HDFS*******************/
    String hdfs_warehouse = "hdfs://${extHiveHmsHost}:${extHiveHdfsHost}/user/hive/warehouse"
    String hdfs_warehouse_properties = """
        'warehouse' = '${hdfs_warehouse}',
    """
    String hdfs_storage_properties = """
      'fs.defaultFS' = 'hdfs://${extHiveHmsHost}:${extHiveHdfsHost}'
    """

    // Both Kerberos property forms must match the DataNode SASL protection to allow writes.
    String hdfs_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${kerberosHost}:8520",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "hadoop.security.authentication" = "kerberos",           
                "hadoop.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hadoop.kerberos.keytab" = "${keytab_root_dir}/hive-presto-master.keytab"
    """

    String hdfs_new_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${kerberosHost}:8520",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "hdfs.authentication.type" = "kerberos",
                "hdfs.authentication.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hdfs.authentication.kerberos.keytab" = "${keytab_root_dir}/hive-presto-master.keytab"
    """
    String hms_kerberos_new_prop = """
                "hive.metastore.uris" = "thrift://${kerberosHost}:9583",
                "hive.metastore.client.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hive.metastore.client.keytab" = "${keytab_root_dir}/hive-presto-master.keytab",
                "hive.metastore.service.principal" = "hive/hadoop-master@LABS.TERADATA.COM",
                "hive.metastore.authentication.type"="kerberos",
                "hadoop.security.auth_to_local" = "RULE:[2:\\\$1@\\\$0](.*@LABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERLABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERREALM.COM)s/@.*//
                                   DEFAULT",
     """


    /**************** AWS S3*******************/
    String s3_warehouse = "s3://${getConfigOrDefault("AWSS3Bucket", "selectdb-qa-datalake-test-hk")}/paimon_warehouse"
    String aws_ak = context.config.otherConfigs.get("AWSAK")
    String aws_sk = context.config.otherConfigs.get("AWSSK")
    String aws_endpoint = "s3.ap-east-1.amazonaws.com"
    String s3_warehouse_properties = """
        'warehouse' = '${s3_warehouse}',
    """
    String s3_storage_properties = """
        's3.access_key' = '${aws_ak}',
        's3.secret_key' = '${aws_sk}',
        's3.endpoint' = '${aws_endpoint}'
    """

    /**************** GCS *******************/
    String gcs_warehouse = "gs://${getConfigOrDefault("GCSS3Bucket", "selectdb-qa-datalake-test")}/paimon_warehouse"
    String gcs_ak = context.config.otherConfigs.get("GCSAk")
    String gcs_sk = context.config.otherConfigs.get("GCSSk")
    String gcs_endpoint = context.config.otherConfigs.get("GCSEndpoint")
    String gcs_warehouse_properties = """
        'warehouse' = '${gcs_warehouse}',
    """
    String gcs_storage_properties = """
        'gs.access_key' = '${gcs_ak}',
        'gs.secret_key' = '${gcs_sk}',
        'gs.endpoint' = '${gcs_endpoint}'
    """
    String gcs_storage_s3_properties = """
        's3.access_key' = '${gcs_ak}',
        's3.secret_key' = '${gcs_sk}',
        's3.endpoint' = '${gcs_endpoint}'
    """

    String hms = "'hive.metastore.uris' = 'thrift://${extHiveHmsHost}:${extHiveHmsPort}',"
    String kerberosWarehouse = "'warehouse' = 'hdfs://${kerberosHost}:8520/user/hive/warehouse',"
    def cases = [
        [type: "hdfs", fs: "hdfs", db: "hdfs_db", warehouse: hdfs_warehouse_properties,
                connection: hms, storage: hdfs_storage_properties, available: true],
        [type: "hdfs_kerberos", fs: "hdfs", db: "hdfs_db", warehouse: kerberosWarehouse,
                connection: hms_kerberos_new_prop, storage: hdfs_kerberos_properties, available: kerberosEnabled],
        [type: "hdfs_new_kerberos", fs: "hdfs", db: "hdfs_db", warehouse: kerberosWarehouse,
                connection: hms_kerberos_new_prop, storage: hdfs_new_kerberos_properties, available: kerberosEnabled],
        [type: "oss_hms_kerberos", db: "ali_db", warehouse: oss_warehouse_properties,
                connection: hms_kerberos_new_prop, storage: oss_storage_properties,
                available: kerberosEnabled && hasCredentials([oss_ak, oss_sk])],
        [type: "oss", fs: "oss", db: "ali_db", warehouse: oss_warehouse_properties,
                connection: hms, storage: oss_storage_properties, available: hasCredentials([oss_ak, oss_sk])],
        [type: "obs", fs: "obs", db: "hw_db", warehouse: obs_warehouse_properties,
                connection: hms, storage: obs_storage_properties, available: hasCredentials([obs_ak, obs_sk])],
        [type: "cos", fs: "cos", db: "tx_db", warehouse: cos_warehouse_properties,
                connection: hms, storage: cos_storage_properties, available: hasCredentials([cos_ak, cos_sk])],
        [type: "s3", fs: "s3", db: "aws_db", warehouse: s3_warehouse_properties,
                connection: hms, storage: s3_storage_properties, available: hasCredentials([aws_ak, aws_sk])],
        [type: "gcs", fs: "gs", db: "gcs_db", warehouse: gcs_warehouse_properties,
                connection: hms, storage: gcs_storage_properties, available: hasCredentials([gcs_ak, gcs_sk])],
        [type: "gcs_s3", fs: "gs", db: "gcs_db", warehouse: gcs_warehouse_properties,
                connection: hms, storage: gcs_storage_s3_properties, available: hasCredentials([gcs_ak, gcs_sk])]
    ]
    def settings = ["force_jni_scanner", "enable_paimon_rust_reader"]
    def saved = settings.collectEntries { [(it): sql("SELECT @@${it}")[0][0]] }
    try {
        cases.each { entry ->
            if (!entry.available) {
                logger.info("Skipping Paimon HMS case ${entry.type}: fixture or credentials are unavailable")
                return
            }
            testQuery(entry.connection, entry.storage, entry.warehouse, entry.type, entry.db)
            if (entry.fs) {
                testQuery(entry.connection, "'fs.${entry.fs}.support'='true', ${entry.storage}",
                        entry.warehouse, "support_${entry.type}", entry.db)
            }
        }
    } finally {
        saved.each { key, value -> sql "SET ${key}=${value}" }
    }
}
