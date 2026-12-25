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

import java.util.concurrent.ThreadLocalRandom

import static groovy.test.GroovyAssert.shouldFail;
suite("iceberg_on_hms_and_filesystem_and_dlf", "p2,external,new_catalog_property") {
    
    def hmsTestQueryAndInsert = { String catalogProperties, String prefix ->

        def catalog_name = "${prefix}_catalog"
        sql """
            DROP CATALOG IF EXISTS ${catalog_name};
        """
        sql """
            CREATE CATALOG IF NOT EXISTS ${catalog_name} PROPERTIES (
                 'type'='iceberg',
                 'iceberg.catalog.type'='hms',
                ${catalogProperties}
            );
        """
        def hms_catalog_name="${prefix}_catalog_hms"
        sql """
            DROP CATALOG IF EXISTS ${hms_catalog_name};
        """
        sql """
            CREATE CATALOG IF NOT EXISTS ${hms_catalog_name} PROPERTIES (
                'type'='hms',
                ${catalogProperties}
            );
        """
        sql """
            switch ${catalog_name};
        """

        def db_name = prefix + "_db"+ ThreadLocalRandom.current().nextInt(100);
        // Check if database exists
        sql """
            DROP DATABASE IF EXISTS ${db_name} FORCE;
        """
        sql """
            CREATE DATABASE IF NOT EXISTS ${db_name};
        """

        def dbResult = sql """
            show databases  like "${db_name}";
        """
        assert dbResult.size() == 1

        sql """
            use ${db_name};
        """
        def table_name = prefix + "_table"
        sql """
            CREATE TABLE ${table_name} (
            user_id            BIGINT       NOT NULL COMMENT "user id",
            name               VARCHAR(20)           COMMENT "name",
            age                INT                   COMMENT "age"
        );
        """
        sql """
            insert into ${table_name} values (1, 'a', 10);
        """
        // query
        def queryResult = sql """
            SELECT * FROM ${table_name};
        """
        assert queryResult.size() == 1

        
        queryResult = sql """
            SELECT * FROM ${hms_catalog_name}.${db_name}.${table_name};
        """
        assert queryResult.size() == 1
        def branch_name = prefix + "_branch"
        def tag_name = prefix + "_tag"
        sql """
            ALTER TABLE ${table_name} CREATE BRANCH ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} CREATE TAG ${tag_name};
        """
        sql """
            INSERT OVERWRITE  TABLE ${table_name} VALUES (1, 'a', 10),(2, 'b', 20), (3, 'c', 30)
        """
        def originalQueryResult = sql """
            SELECT * FROM ${table_name};
        """
        assert originalQueryResult.size() == 3
        sql """
            insert into ${table_name}@branch(${branch_name}) values (4, 'd', 40)
        """
        def branchQueryResult = sql """
            SELECT * FROM ${table_name}@branch(${branch_name});
        """
        assert branchQueryResult.size() == 2


        def tagQueryResult = sql """
            SELECT * FROM ${table_name}@tag(${tag_name});
        """
        assert tagQueryResult.size() == 1
        sql """
            ALTER TABLE ${table_name} drop branch ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} drop tag ${tag_name};
        """
        try {
            def sys_query_result = sql """
            SELECT * FROM ${table_name}\$files;
        """
            println sys_query_result
            println "iceberg_meta_result SUCCESS" + catalog_name

            def iceberg_meta_result = sql """
        SELECT snapshot_id FROM ${catalog_name}.${db_name}.${table_name}\$snapshots order by committed_at desc;
        
        """
            def first_snapshot_id = iceberg_meta_result.get(0).get(0);
            def time_travel =sql """
            SELECT * FROM ${table_name} FOR VERSION AS OF ${first_snapshot_id};
        """
            println time_travel

            println "iceberg_time_travel SUCCESS" + catalog_name
        }catch (Exception e) {
            println catalog_name + "system info error"
        }


        sql """
            DROP TABLE ${table_name};
        """
        //partition table
        table_name = prefix + "_partition_table"
        sql """
            CREATE TABLE ${table_name} (
              `ts` DATETIME COMMENT 'ts',
              `col1` BOOLEAN COMMENT 'col1',
              `col2` INT COMMENT 'col2',
              `col3` BIGINT COMMENT 'col3',
              `col4` FLOAT COMMENT 'col4',
              `col5` DOUBLE COMMENT 'col5',
              `col6` DECIMAL(9,4) COMMENT 'col6',
              `col7` STRING COMMENT 'col7',
              `col8` DATE COMMENT 'col8',
              `col9` DATETIME COMMENT 'col9',
              `pt1` STRING COMMENT 'pt1',
              `pt2` STRING COMMENT 'pt2'
            )
            PARTITION BY LIST (day(ts), pt1, pt2) ()
            PROPERTIES (
              'write-format'='orc',
              'compression-codec'='zlib'
            );
        """

        sql """
            INSERT OVERWRITE  TABLE ${table_name} values 
            ('2023-01-01 00:00:00', true, 1, 1, 1.0, 1.0, 1.0000, '1', '2023-01-01', '2023-01-01 00:00:00', 'a', '1'),
            ('2023-01-02 00:00:00', false, 2, 2, 2.0, 2.0, 2.0000, '2', '2023-01-02', '2023-01-02 00:00:00', 'b', '2'),
            ('2023-01-03 00:00:00', true, 3, 3, 3.0, 3.0, 3.0000, '3', '2023-01-03', '2023-01-03 00:00:00', 'c', '3');
        """
        def partitionQueryResult = sql """
            SELECT * FROM ${table_name} WHERE pt1='a' and pt2='1';
        """
        assert partitionQueryResult.size() == 1
        
        partitionQueryResult = sql """
            SELECT * FROM ${hms_catalog_name}.${db_name}.${table_name} WHERE pt1='a' and pt2='1';
        """
        assert partitionQueryResult.size() == 1                

        sql """
            DROP TABLE ${table_name};
        """
        sql """
            DROP DATABASE ${db_name} FORCE;
        """

        def dropResult = sql """
            show databases  like "${db_name}";
        """
        assert dropResult.size() == 0
    }
    def testQueryAndInsert = { String catalogProperties, String prefix ->

        def catalog_name = "${prefix}_catalog"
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

        def db_name = prefix + "_db"+ ThreadLocalRandom.current().nextInt(100);
        // Check if database exists
        sql """
            DROP DATABASE IF EXISTS ${db_name} FORCE;
        """
        sql """
            CREATE DATABASE IF NOT EXISTS ${db_name};
        """

        def dbResult = sql """
            show databases  like "${db_name}";
        """
        assert dbResult.size() == 1

        sql """
            use ${db_name};
        """
        def table_name = prefix + "_table"
        sql """
            CREATE TABLE ${table_name} (
            user_id            BIGINT       NOT NULL COMMENT "user id",
            name               VARCHAR(20)           COMMENT "name",
            age                INT                   COMMENT "age"
        );
        """
        sql """
            insert into ${table_name} values (1, 'a', 10);
        """
        // query
        def queryResult = sql """
            SELECT * FROM ${table_name};
        """
        assert queryResult.size() == 1
        def branch_name = prefix + "_branch"
        def tag_name = prefix + "_tag"
        sql """
            ALTER TABLE ${table_name} CREATE BRANCH ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} CREATE TAG ${tag_name};
        """
        sql """
            INSERT OVERWRITE  TABLE ${table_name} VALUES (1, 'a', 10),(2, 'b', 20), (3, 'c', 30)
        """
        def originalQueryResult = sql """
            SELECT * FROM ${table_name};
        """
        assert originalQueryResult.size() == 3
        sql """
            insert into ${table_name}@branch(${branch_name}) values (4, 'd', 40)
        """
        def branchQueryResult = sql """
            SELECT * FROM ${table_name}@branch(${branch_name});
        """
        assert branchQueryResult.size() == 2


        def tagQueryResult = sql """
            SELECT * FROM ${table_name}@tag(${tag_name});
        """
        assert tagQueryResult.size() == 1
        sql """
            ALTER TABLE ${table_name} drop branch ${branch_name};
        """
        sql """
            ALTER TABLE ${table_name} drop tag ${tag_name};
        """
        try {
            def sys_query_result = sql """
            SELECT * FROM ${table_name}\$files;
        """
            println sys_query_result
            println "iceberg_meta_result SUCCESS" + catalog_name

            def iceberg_meta_result = sql """
        SELECT snapshot_id FROM ${catalog_name}.${db_name}.${table_name}\$snapshots order by committed_at desc;
        
        """
            def first_snapshot_id = iceberg_meta_result.get(0).get(0);
            def time_travel =sql """
            SELECT * FROM ${table_name} FOR VERSION AS OF ${first_snapshot_id};
        """
            println time_travel

            println "iceberg_time_travel SUCCESS" + catalog_name
        }catch (Exception e) {
            println catalog_name + "system info error"
        }


        sql """
            DROP TABLE ${table_name};
        """
        //partition table
        table_name = prefix + "_partition_table"
        sql """
            CREATE TABLE ${table_name} (
              `ts` DATETIME COMMENT 'ts',
              `col1` BOOLEAN COMMENT 'col1',
              `col2` INT COMMENT 'col2',
              `col3` BIGINT COMMENT 'col3',
              `col4` FLOAT COMMENT 'col4',
              `col5` DOUBLE COMMENT 'col5',
              `col6` DECIMAL(9,4) COMMENT 'col6',
              `col7` STRING COMMENT 'col7',
              `col8` DATE COMMENT 'col8',
              `col9` DATETIME COMMENT 'col9',
              `pt1` STRING COMMENT 'pt1',
              `pt2` STRING COMMENT 'pt2'
            )
            PARTITION BY LIST (day(ts), pt1, pt2) ()
            PROPERTIES (
              'write-format'='orc',
              'compression-codec'='zlib'
            );
        """

        sql """
            INSERT OVERWRITE  TABLE ${table_name} values 
            ('2023-01-01 00:00:00', true, 1, 1, 1.0, 1.0, 1.0000, '1', '2023-01-01', '2023-01-01 00:00:00', 'a', '1'),
            ('2023-01-02 00:00:00', false, 2, 2, 2.0, 2.0, 2.0000, '2', '2023-01-02', '2023-01-02 00:00:00', 'b', '2'),
            ('2023-01-03 00:00:00', true, 3, 3, 3.0, 3.0, 3.0000, '3', '2023-01-03', '2023-01-03 00:00:00', 'c', '3');
        """
        def partitionQueryResult = sql """
            SELECT * FROM ${table_name} WHERE pt1='a' and pt2='1';
        """
        assert partitionQueryResult.size() == 1

        sql """
            DROP TABLE ${table_name};
        """
        sql """
            DROP DATABASE ${db_name} FORCE;
        """

        def dropResult = sql """
            show databases  like "${db_name}";
        """
        assert dropResult.size() == 0
    }

    /*--------only execute query---------*/
    def testQuery = { String catalog_properties, String prefix, String db_name, String table_name, int data_count ->

        def catalog_name = "${prefix}_catalog"
        sql """
            DROP CATALOG IF EXISTS ${catalog_name};
        """
        sql """
            CREATE CATALOG IF NOT EXISTS ${catalog_name} PROPERTIES (
                ${catalog_properties}
            );
        """
        sql """
            switch ${catalog_name};
        """


        def dbResult = sql """
            show databases  like "${db_name}";
        """
        assert dbResult.size() == 1

        sql """
            use ${db_name};
        """

        // query
        def queryResult = sql """
            SELECT count(1) FROM ${table_name};
        """
        assert queryResult.get(0).get(0) == data_count
    }

    String externalEnvIp = requireConf("externalEnvIp")
    String hive3HmsPort = requireConf("hive3HmsPort")
    String hive3HdfsPort = requireConf("hive3HdfsPort")
    String kerberosHmsPort = requireConf("kerberosPrimaryHmsPort")
    String kerberosHdfsPort = requireConf("kerberosPrimaryHdfsPort")
    String keytabDir = requireConf("kerberosPrimaryKeytabDir")
    /*-----S3------*/
    String s3_ak = context.config.otherConfigs.get("awsAccessKey")
    String s3_sk = context.config.otherConfigs.get("awsSecretKey")
    String s3_endpoint = storageEndpoint("awsEndpoint")
    String s3_region = context.config.otherConfigs.get("awsRegion")
    String s3_parent_path = "${requireConf("awsBucket")}/refactor-test"
    String s3_storage_properties = """
      's3.access_key' = '${s3_ak}',
      's3.secret_key' = '${s3_sk}',
      's3.endpoint' = '${s3_endpoint}'
    """
    String s3_region_param = """
     's3.region' = '${s3_region}',
    """
    /****************OSS*******************/
    String oss_ak = context.config.otherConfigs.get("ossAccessKey")
    String oss_sk = context.config.otherConfigs.get("ossSecretKey")
    String oss_endpoint = context.config.otherConfigs.get("ossEndpoint")
    String oss_bucket = context.config.otherConfigs.get("ossBucket")
    String oss_parent_path = "${oss_bucket}/refactor-test"
    String oss_bucket_endpoint_parent_path="${oss_bucket}.${oss_endpoint}/refactor-test"
    String oss_region = context.config.otherConfigs.get("ossRegion")
    String oss_region_param = """
              'oss.region' = '${oss_region}',
    """
    String oss_storage_properties = """
              'oss.access_key' = '${oss_ak}',
              'oss.secret_key' = '${oss_sk}',
              'oss.endpoint' = '${oss_endpoint}'
    """
    /****************COS*******************/
    String cos_ak = context.config.otherConfigs.get("cosAccessKey")
    String cos_sk = context.config.otherConfigs.get("cosSecretKey")
    String cos_endpoint = requireConf("cosEndpoint")
    String cos_region = requireConf("cosRegion")
    String cos_region_param = """
              'cos.region' = '${cos_region}',
    """

    String cos_parent_path = requireConf("cosBucket");

    String cos_storage_properties = """
              'cos.access_key' = '${cos_ak}',
              'cos.secret_key' = '${cos_sk}',
              'cos.endpoint' = '${cos_endpoint}'
    """
    /***************OBS*******************/
    String obs_ak = context.config.otherConfigs.get("obsAccessKey")
    String obs_sk = context.config.otherConfigs.get("obsSecretKey")
    String obs_endpoint =context.config.otherConfigs.get("obsEndpoint")
    String obs_region = context.config.otherConfigs.get("obsRegion")
    String obs_region_param = """
              'obs.region' = '${obs_region}',
    """

    String obs_parent_path = context.config.otherConfigs.get("obsBucket")
    
    String obs_storage_properties = """
              'obs.access_key' = '${obs_ak}',
              'obs.secret_key' = '${obs_sk}',
              'obs.endpoint' = '${obs_endpoint}'
    """
    /***************GCS*******************/
    boolean enableGcs = "true".equalsIgnoreCase(context.config.otherConfigs.get("enableGCS")?.toString())
    String gcs_parent_path
    String gcs_storage_old_properties
    String gcs_storage_new_properties
    if (enableGcs) {
        String gcs_ak = requireConf("gcsAccessKey")
        String gcs_sk = requireConf("gcsSecretKey")
        String gcs_endpoint = requireConf("gcsEndpoint")

        gcs_parent_path = requireConf("gcsBucket")
        gcs_storage_old_properties = """
                  'gs.access_key' = '${gcs_ak}',
                  'gs.secret_key' = '${gcs_sk}',
                  'gs.endpoint' = '${gcs_endpoint}'
        """
        gcs_storage_new_properties = """
                  'fs.gcs.support' = 'true',
                  'gs.access_key' = '${gcs_ak}',
                  'gs.secret_key' = '${gcs_sk}'

        """
    }
    /****************HDFS*******************/
    //simple
    String hdfs_parent_path = "hdfs://${externalEnvIp}:${hive3HdfsPort}/user/iceberg/warehouse"
    String hdfs_properties = """
                "hadoop.username" = "doris"
    """
    // Both Kerberos property forms must match the DataNode SASL protection to allow writes.
    String hdfs_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${externalEnvIp}:${kerberosHdfsPort}",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "hadoop.security.authentication" = "kerberos", 
                "io-impl" = "org.apache.doris.datasource.iceberg.fileio.DelegateFileIO",          
                "hadoop.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hadoop.kerberos.keytab" = "${keytabDir}/hive-presto-master.keytab"
    """

    String hdfs_new_kerberos_properties = """
                "fs.defaultFS" = "hdfs://${externalEnvIp}:${kerberosHdfsPort}",
                "dfs.namenode.kerberos.principal" = "hdfs/hadoop-master@LABS.TERADATA.COM",
                "dfs.client.use.datanode.hostname" = "true",
                "dfs.data.transfer.protection" = "authentication",
                "hadoop.security.token.service.use_ip" = "false",
                "io-impl" = "org.apache.doris.datasource.iceberg.fileio.DelegateFileIO",          
                "hdfs.authentication.type" = "kerberos",
                "hdfs.authentication.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hdfs.authentication.kerberos.keytab" = "${keytabDir}/hive-presto-master.keytab"
    """
    

    String hms_prop = """
              'hive.metastore.uris' = 'thrift://${externalEnvIp}:${hive3HmsPort}',
    """

    String hms_kerberos_old_prop = """
                "hive.metastore.uris" = "thrift://${externalEnvIp}:${kerberosHmsPort}",
                "hadoop.security.authentication" = "kerberos",
                "hadoop.kerberos.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hadoop.kerberos.keytab" = "${keytabDir}/hive-presto-master.keytab",
                "hadoop.security.auth_to_local" = "RULE:[2:\\\$1@\\\$0](.*@LABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERLABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERREALM.COM)s/@.*//
                                   DEFAULT",
                "hive.metastore.sasl.enabled " = "true",
                "hive.metastore.kerberos.principal" = "hive/hadoop-master@LABS.TERADATA.COM",
     """

    String hms_kerberos_old_prop_not_include_kerberos_prop = """
                "hive.metastore.uris" = "thrift://${externalEnvIp}:${kerberosHmsPort}",
                "hive.metastore.sasl.enabled " = "true",
                "hive.metastore.kerberos.principal" = "hive/hadoop-master@LABS.TERADATA.COM",
     """

    String hms_kerberos_new_prop = """
                "hive.metastore.uris" = "thrift://${externalEnvIp}:${kerberosHmsPort}",
                "hive.metastore.client.principal"="hive/presto-master.docker.cluster@LABS.TERADATA.COM",
                "hive.metastore.client.keytab" = "${keytabDir}/hive-presto-master.keytab",
                "hive.metastore.service.principal" = "hive/hadoop-master@LABS.TERADATA.COM",
                "hive.metastore.sasl.enabled " = "true",
                "hive.metastore.authentication.type"="kerberos",
                "hadoop.security.auth_to_local" = "RULE:[2:\\\$1@\\\$0](.*@LABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERLABS.TERADATA.COM)s/@.*//
                                   RULE:[2:\\\$1@\\\$0](.*@OTHERREALM.COM)s/@.*//
                                   DEFAULT",
     """
    //**************** HMS START*******************/


    String iceberg_hms_type_prop = """
                 'type'='iceberg',
                 'iceberg.catalog.type'='hms',
    """
    /*--------HMS on OSS-----------*/
    String warehouse = """
                  'warehouse' = 'oss://${oss_parent_path}/iceberg-hms-warehouse',
    """
    // has endpoint not region
    hmsTestQueryAndInsert(hms_prop + warehouse + oss_storage_properties, "iceberg_hms_on_oss")

    hmsTestQueryAndInsert(hms_prop + warehouse + oss_region_param + oss_storage_properties, "iceberg_hms_on_oss")

    warehouse = """
                  'warehouse' = 'oss://${oss_bucket_endpoint_parent_path}/iceberg-hms-warehouse',
    """
    testQueryAndInsert(iceberg_hms_type_prop + hms_prop + warehouse + oss_region_param + oss_storage_properties, "iceberg_hms_on_oss")

    /*--------HMS on OBS-----------*/
    warehouse = """
                   'warehouse' = 'obs://${obs_parent_path}/iceberg-hms-obs-warehouse',
    """
    hmsTestQueryAndInsert(hms_prop
            + warehouse + obs_storage_properties, "iceberg_hms_on_obs")
    hmsTestQueryAndInsert(hms_prop+
            warehouse + obs_region_param + obs_storage_properties, "iceberg_hms_on_obs")

    /*--------HMS on GCS-----------*/
    if (enableGcs) {
        // Use a separate HMS client pool when earlier cases use a shorter timeout on the same URI.
        String gcs_hms_prop = hms_prop + """
                   'hive.metastore.client.socket.timeout' = '60s',
                   'client-pool-cache-keys' = 'conf:hive.metastore.client.socket.timeout',
        """
        warehouse = """
                   'warehouse' = 'gs://${gcs_parent_path}/gcs/iceberg-hms-gcs-warehouse',
    """
        hmsTestQueryAndInsert(gcs_hms_prop
                + warehouse + gcs_storage_old_properties, "iceberg_hms_on_gcs_old")
        hmsTestQueryAndInsert(gcs_hms_prop+
                warehouse + gcs_storage_new_properties, "iceberg_hms_on_gcs_new")

    }
   
    /*--------HMS on COS-----------*/
    warehouse = """
                   'warehouse' = 'cosn://${cos_parent_path}/iceberg-hms-cos-warehouse',
    """
    hmsTestQueryAndInsert(hms_prop + warehouse + cos_storage_properties, "iceberg_hms_on_cos")

    hmsTestQueryAndInsert(hms_prop + warehouse + cos_region_param + cos_storage_properties, "iceberg_hms_on_cos")

    warehouse = """
     'warehouse' = 'cos://${cos_parent_path}/iceberg-hms-cos-warehouse',
    """
    hmsTestQueryAndInsert(hms_prop + warehouse + cos_storage_properties, "iceberg_hms_on_cos")


    /*--------HMS on S3-----------*/

    warehouse = """
       'warehouse' = 's3a://${s3_parent_path}/iceberg-hms-s3-warehouse',
      """
    hmsTestQueryAndInsert(hms_prop + warehouse + s3_storage_properties, "iceberg_hms_on_s3")
    hmsTestQueryAndInsert(hms_prop + warehouse + s3_region_param + s3_storage_properties, "iceberg_hms_on_s3")
    //kerberos Docker HMS c
    // testQueryAndInsert(hms_kerberos_old_prop+ warehouse + s3_storage_properties, "iceberg_hms_on_s3_kerberos_old")
    // testQueryAndInsert(hms_kerberos_new_prop + warehouse + s3_storage_properties, "iceberg_hms_on_s3_kerberos_new")
    warehouse = """
       'warehouse' = 's3://${s3_parent_path}/iceberg-hms-s3-warehouse',
      """
    hmsTestQueryAndInsert(hms_prop + warehouse + s3_storage_properties, "iceberg_hms_on_s3")

    /*--------HMS on HDFS-----------*/
    warehouse = """
     'warehouse' = '${hdfs_parent_path}/iceberg-hms-hdfs-warehouse',
    """
    hmsTestQueryAndInsert(hms_prop + warehouse + hdfs_properties, "iceberg_hms_on_hdfs")
    warehouse = """
     'warehouse' = 'hdfs://${externalEnvIp}:${kerberosHdfsPort}/iceberg-hms-hdfs-warehouse',
    """
    //old kerberos
    hmsTestQueryAndInsert(hms_kerberos_old_prop_not_include_kerberos_prop + warehouse + hdfs_kerberos_properties, "iceberg_hms_on_hdfs_kerberos_old")
    //new  kerberos
    hmsTestQueryAndInsert(hms_kerberos_new_prop + warehouse + hdfs_kerberos_properties, "iceberg_hms_on_hdfs_kerberos_hdfs")
    //new hdfs kerberos
    hmsTestQueryAndInsert(hms_kerberos_new_prop + warehouse + hdfs_new_kerberos_properties, "iceberg_hms_on_hdfs_kerberos_hdfs")


    /*--------HMS END-----------*/


    /*--------FILESYSTEM START -----------*/
    String iceberg_file_system_catalog_properties = """
     'type'='iceberg',
     'iceberg.catalog.type'='hadoop',
    """
    /** OBS **/
    warehouse = """
     'warehouse' = 'obs://${obs_parent_path}/iceberg-fs-obs-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + obs_storage_properties, "iceberg_fs_on_obs")
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + obs_region_param + obs_storage_properties, "iceberg_fs_on_obs_region")
    //s3
    warehouse = """
     'warehouse' = 's3://${obs_parent_path}/iceberg-fs-obs-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + obs_storage_properties, "iceberg_fs_on_obs_s3")
    if (enableGcs) {
        /** GCS **/
        warehouse = """
     'warehouse' = 'gs://${gcs_parent_path}/gcs/iceberg-fs-gcs-warehouse',
       """
        testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + gcs_storage_old_properties, "iceberg_fs_on_gcs_old")
        testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + gcs_storage_new_properties, "iceberg_fs_on_gcs_new")
        //s3
        warehouse = """
        'warehouse' = 's3://${gcs_parent_path}/gcs/iceberg-fs-gcs-warehouse',
        """
        testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + gcs_storage_old_properties, "iceberg_fs_on_gcs_old")

    }
    /**  COS **/
    warehouse = """
     'warehouse' = 'cos://${cos_parent_path}/iceberg-fs-cos-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + cos_storage_properties, "iceberg_fs_on_cos")
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + cos_region_param + cos_storage_properties, "iceberg_fs_on_cos_region")
    warehouse = """
     'warehouse' = 'cosn://${cos_parent_path}/iceberg-fs-cos-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + cos_storage_properties, "iceberg_fs_on_cos")
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + cos_region_param + cos_storage_properties, "iceberg_fs_on_cos_region")

    /**  OSS **/
    warehouse = """
        'warehouse' = 'oss://${oss_parent_path}/iceberg-fs-oss-warehouse',
        """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + oss_storage_properties, "iceberg_fs_on_oss")
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + oss_region_param + oss_storage_properties, "iceberg_fs_on_oss_region")

    warehouse = """
        'warehouse' = 'oss://${oss_bucket_endpoint_parent_path}/iceberg-fs-oss-warehouse',
        """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + oss_region_param + oss_storage_properties, "iceberg_fs_on_oss_region")

    /**  HDFS **/
    warehouse = """
        'warehouse' = '${hdfs_parent_path}/iceberg-fs-hdfs-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + hdfs_properties, "iceberg_fs_on_hdfs")
    //kerberos
    warehouse = """
        'warehouse' = 'hdfs://${externalEnvIp}:${kerberosHdfsPort}/iceberg-fs-hdfs-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + hdfs_kerberos_properties, "iceberg_fs_on_hdfs_kerberos")
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + hdfs_new_kerberos_properties, "iceberg_fs_on_hdfs_new_kerberos")


    /*  *//**  S3   **/
    warehouse = """
        'warehouse' = 's3://${s3_parent_path}/iceberg-fs-s3-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + s3_storage_properties, "iceberg_fs_on_glue")
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + s3_region_param + s3_storage_properties, "iceberg_fs_on_glue_region")
    warehouse = """
        'warehouse' = 's3a://${s3_parent_path}/iceberg-fs-s3-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + s3_storage_properties, "iceberg_fs_on_glue")
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + s3_region_param + s3_storage_properties, "iceberg_fs_on_glue_region")

    /*--------FILESYSTEM END-----------*/


    String dlf_uid = requireConf("dlf_uid")
    String dlf_catalog_id = requireConf("dlf_catalog_id")
    String dlf_access_key = requireConf("dlf_access_key")
    String dlf_secret_key = requireConf("dlf_secret_key")
/**************** DLF *******************/
    String dlf_warehouse = requireConf("icebergDlfWarehouse")
    String hive_dlf_type_properties = """
            'type'='hms',
            'hive.metastore.type'='dlf',
            """
    String dlf_catalog_base_properties = """
            "dlf.uid" = "${dlf_uid}",
            "dlf.catalog.id" = "${dlf_catalog_id}",
            "dlf.access_key" = "${dlf_access_key}",
            "dlf.secret_key" = "${dlf_secret_key}"
   """
    String dlf_region = requireConf("dlf_region")
    String dlf_region_param = """
            "dlf.region" = "${dlf_region}",
    """
    String dlf_endpoint = requireConf("dlf_endpoint")
    String dlf_endpoint_properties = """
             "dlf.endpoint" = "${dlf_endpoint}",
    """
    String dlf_oss_properties = """
               "oss.endpoint" = "${oss_endpoint}",
               "oss.access_key" = "${dlf_access_key}",
               "oss.secret_key" = "${dlf_secret_key}",
    """
    /*ICEBERG DLF*/
    String iceberg_dlf_type_properties = """
            'type'='iceberg',
            'iceberg.catalog.type'='dlf',
            'warehouse'='${dlf_warehouse}',
            """

    String iceberg_dlf_type_properties_no_warehouse = """
            'type'='iceberg',
            'iceberg.catalog.type'='dlf',
            """

    testQuery(iceberg_dlf_type_properties + dlf_region_param + dlf_catalog_base_properties, "iceberg_dlf_catalog", "regression_iceberg", "tb_simple", 2)

    testQuery(iceberg_dlf_type_properties + dlf_region_param + dlf_endpoint_properties + dlf_catalog_base_properties, "iceberg_dlf_catalog", "regression_iceberg", "tb_simple", 2)
    testQuery(iceberg_dlf_type_properties + dlf_oss_properties + dlf_region_param + dlf_catalog_base_properties, "iceberg_dlf_catalog", "regression_iceberg", "tb_simple", 2)
    testQuery(iceberg_dlf_type_properties_no_warehouse + dlf_oss_properties + dlf_region_param + dlf_catalog_base_properties, "iceberg_dlf_catalog", "regression_iceberg", "tb_simple", 2)

    // region is required
    shouldFail {
        testQuery(iceberg_dlf_type_properties + dlf_catalog_base_properties, "iceberg_dlf_catalog", "regression_iceberg", "tb_simple", 2)
    }


}
