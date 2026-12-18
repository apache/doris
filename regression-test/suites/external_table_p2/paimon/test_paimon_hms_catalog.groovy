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

suite("test_paimon_hms_catalog", "p2,external") {

    def testQuery = { String catalogProperties, String prefix, String dbName ->
        def catalog_name = "test_paimon_on_hms_${prefix}_catalog"
        sql """
            DROP CATALOG IF EXISTS ${catalog_name};
        """
        sql """
            CREATE CATALOG IF NOT EXISTS ${catalog_name} PROPERTIES (
                ${catalogProperties}
            );
        """
        sql """
            switch ${catalog_name};
        """
        sql """
            show databases;
        """
        sql """
            use ${dbName};
        """
        sql """
            show tables;
        """
        sql """set force_jni_scanner=false"""
        "order_qt_${prefix}" """
            SELECT * FROM external_test_table;
        """
        sql """set force_jni_scanner=true"""
        "order_qt_${prefix}" """
            SELECT * FROM external_test_table;
        """
        // 3.1 new features
        // batch incremental
        sql """SELECT * FROM external_test_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM external_test_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // REFRESH must reload snapshots with the catalog identity, even after a warm query.
        def beforeRefresh = sql """SELECT * FROM external_test_table ORDER BY 1, 2"""
        sql """REFRESH TABLE external_test_table"""
        assertEquals(beforeRefresh, sql("""SELECT * FROM external_test_table ORDER BY 1, 2"""))
        // system table
        sql """SELECT * FROM external_test_table\$snapshots;"""
    }
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }
    String extHiveHmsHost = context.config.otherConfigs.get("externalEnvIp")
    String extHiveHmsPort = context.config.otherConfigs.get("hive3HmsPort")
    String extHiveHdfsHost = context.config.otherConfigs.get("hive3HdfsPort")
    String keytab_root_dir = "/keytabs"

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

    /*--------HMS START -----------*/
    String paimon_hms_type_prop = """
        'type'='paimon',
        'paimon.catalog.type'='hms',
    """
    String paimon_hms_catalog_properties = paimon_hms_type_prop + """
     'hive.metastore.uris' = 'thrift://${extHiveHmsHost}:${extHiveHmsPort}',
    """
    testQuery(paimon_hms_catalog_properties + hdfs_warehouse_properties + hdfs_storage_properties, "hdfs", "hdfs_db")
    testQuery(paimon_hms_type_prop + hdfs_warehouse_properties + hms_kerberos_new_prop + hdfs_kerberos_properties, "hdfs_kerberos", "hdfs_db")
    testQuery(paimon_hms_type_prop + hdfs_warehouse_properties + hms_kerberos_new_prop + hdfs_new_kerberos_properties, "hdfs_new_kerberos", "hdfs_db")
    testQuery(paimon_hms_catalog_properties + oss_warehouse_properties + oss_storage_properties, "oss", "ali_db")
    testQuery(paimon_hms_catalog_properties + obs_warehouse_properties + obs_storage_properties, "obs", "hw_db")
    testQuery(paimon_hms_catalog_properties + cos_warehouse_properties + cos_storage_properties, "cos", "tx_db")

    // The warehouse is on OSS, but HMS also returns COS table locations. Compare both readers
    // with the single-store catalogs above, then revisit OSS after warming the COS filesystem.
    sql """DROP CATALOG IF EXISTS test_paimon_on_hms_mixed_catalog"""
    sql """
        CREATE CATALOG test_paimon_on_hms_mixed_catalog PROPERTIES (
            ${paimon_hms_catalog_properties}
            ${oss_warehouse_properties}
            ${oss_storage_properties},
            ${cos_storage_properties}
        )
    """
    [false, true].each { forceJni ->
        sql """SET force_jni_scanner = ${forceJni}"""
        ["oss", "cos", "oss"].each { store ->
            String db = store == "oss" ? "ali_db" : "tx_db"
            def rows = { String catalog ->
                sql """SELECT * FROM ${catalog}.${db}.external_test_table ORDER BY 1, 2"""
            }
            assertEquals(rows("test_paimon_on_hms_${store}_catalog"), rows("test_paimon_on_hms_mixed_catalog"))
        }
    }

    testQuery(paimon_hms_catalog_properties + s3_warehouse_properties + s3_storage_properties, "s3", "aws_db")
    testQuery(paimon_hms_catalog_properties + gcs_warehouse_properties + gcs_storage_properties, "gcs", "gcs_db")
    testQuery(paimon_hms_catalog_properties + gcs_warehouse_properties + gcs_storage_s3_properties, "gcs_s3", "gcs_db")

    String paimon_fs_hdfs_support = """
        'fs.hdfs.support' = 'true',
    """
    String paimon_fs_oss_support = """
        'fs.oss.support' = 'true',
    """
    String paimon_fs_obs_support = """
        'fs.obs.support' = 'true',
    """
    String paimon_fs_cos_support = """
        'fs.cos.support' = 'true',
    """
    String paimon_fs_s3_support = """
        'fs.s3.support' = 'true',
    """
    // An explicit filesystem flag disables endpoint inference, so it must use the provider name.
    String paimon_fs_gcs_support = """
        'fs.gcs.support' = 'true',
    """
    testQuery(paimon_hms_catalog_properties + paimon_fs_hdfs_support + hdfs_warehouse_properties + hdfs_storage_properties, "support_hdfs", "hdfs_db")
    testQuery(paimon_hms_type_prop + paimon_fs_hdfs_support + hdfs_warehouse_properties + hms_kerberos_new_prop + hdfs_kerberos_properties, "support_hdfs_kerberos", "hdfs_db")
    testQuery(paimon_hms_type_prop + paimon_fs_hdfs_support + hdfs_warehouse_properties + hms_kerberos_new_prop + hdfs_new_kerberos_properties, "support_hdfs_new_kerberos", "hdfs_db")
    testQuery(paimon_hms_catalog_properties + paimon_fs_oss_support + oss_warehouse_properties + oss_storage_properties, "support_oss", "ali_db")
    testQuery(paimon_hms_catalog_properties + paimon_fs_obs_support + obs_warehouse_properties + obs_storage_properties, "support_obs", "hw_db")
    testQuery(paimon_hms_catalog_properties + paimon_fs_cos_support + cos_warehouse_properties + cos_storage_properties, "support_cos", "tx_db")
    testQuery(paimon_hms_catalog_properties + paimon_fs_s3_support + s3_warehouse_properties + s3_storage_properties, "support_s3", "aws_db")
    testQuery(paimon_hms_catalog_properties + paimon_fs_gcs_support + gcs_warehouse_properties + gcs_storage_properties, "support_gcs", "gcs_db")
    testQuery(paimon_hms_catalog_properties + paimon_fs_gcs_support + gcs_warehouse_properties + gcs_storage_s3_properties, "support_gcs_s3", "gcs_db")

}
