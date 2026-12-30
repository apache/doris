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
import static groovy.test.GroovyAssert.shouldFail;
import java.util.concurrent.ThreadLocalRandom

suite("oss_hdfs_catalog_test", "p2,external,new_catalog_property") {
    def testQueryAndInsert = { String catalogProperties, String prefix, String dbLocation ->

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

        def db_name = prefix + "_db" + System.currentTimeMillis() + ThreadLocalRandom.current().nextInt(1000)
        sql """
            DROP DATABASE IF EXISTS ${db_name} FORCE;
        """
        if (dbLocation == null) {
            sql """
            CREATE DATABASE IF NOT EXISTS ${db_name}

        """
        }else {
        sql """
            CREATE DATABASE IF NOT EXISTS ${db_name}
            PROPERTIES ('location'='${dbLocation}');

        """

        }

        def dbResult = sql """
            show databases  like "${db_name}";
        """
        assert dbResult.size() == 1

        sql """
            use ${db_name};
        """
        def table_name = prefix + ThreadLocalRandom.current().nextInt(1000) + "_table"
        sql """
            CREATE TABLE ${table_name} (
            user_id            BIGINT      COMMENT "user id",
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
    
    /****************OSS_HDFS*******************/
    String oss_hdfs_ak = requireConf("ossHdfsAccessKey")
    String oss_hdfs_sk = requireConf("ossHdfsSecretKey")
    String oss_hdfs_endpoint = requireConf("ossHdfsEndpoint")
    String oss_hdfs_bucket = requireConf("ossHdfsBucket")
    String oss_hdfs_parent_path = "${oss_hdfs_bucket}/refactor-test"
    String oss_hdfs_region = requireConf("ossHdfsRegion")
    

    String old_oss_hdfs_storage_properties = """
              'oss.access_key' = '${oss_hdfs_ak}',
              'oss.secret_key' = '${oss_hdfs_sk}',
              'oss.endpoint' = '${oss_hdfs_endpoint}'
             

    """
    String usingOSSHDFSProps="""
          'oss.hdfs.enabled'='true',
    """
    String new_oss_hdfs_storage_properties = """
              'fs.oss-hdfs.support' = 'true',
              'oss.hdfs.access_key' = '${oss_hdfs_ak}',
              'oss.hdfs.secret_key' = '${oss_hdfs_sk}',
              'oss.hdfs.endpoint' = '${oss_hdfs_endpoint}',
              'oss.hdfs.region'='${oss_hdfs_region}'
    """
    String runId = UUID.randomUUID().toString().replace("-", "")
    String originalScanner = sql("SHOW VARIABLES LIKE 'force_jni_scanner'")[0][1]

    // DLF shares a database namespace across runs. Filesystem catalogs have a private warehouse.
    def checkPaimon = { String kind, String db, String dbProperties, String writerProperties, Map readers ->
        String writer = "paimon_oss_hdfs_${kind}_writer_${runId}"
        String table = "${db}.external_test_table"
        withPaimonFixtures { onCleanup ->
            sql "CREATE CATALOG ${writer} PROPERTIES (${writerProperties})"
            onCleanup "DROP CATALOG ${writer}"
            sql "CREATE DATABASE ${writer}.${db} ${dbProperties}"
            onCleanup "DROP DATABASE IF EXISTS ${writer}.${db}"
            sql """
                CREATE TABLE ${writer}.${table} (id INT, label STRING)
                ENGINE=paimon PROPERTIES ("bucket" = "-1")
            """
            onCleanup "DROP TABLE IF EXISTS ${writer}.${table}"
            sql "INSERT INTO ${writer}.${table} VALUES (1, 'oss-hdfs')"
            onCleanup "SET force_jni_scanner=${originalScanner}"

            readers.each { variant, properties ->
                String reader = "paimon_oss_hdfs_${kind}_${variant}_${runId}"
                sql "CREATE CATALOG ${reader} PROPERTIES (${properties})"
                onCleanup "DROP CATALOG ${reader}"
                for (boolean forceJni : [true, false]) {
                    sql "SET force_jni_scanner=${forceJni}"
                    // Read the payload so a metadata-only count cannot satisfy the check.
                    "order_qt_${kind}_${variant}_jni_${forceJni}" "SELECT id, label FROM ${reader}.${table}"
                }
            }
        }
    }

    def dlfReaders = [
        legacy: requireConf("paimonDlfOnOssHdfsCatalogOldProperties"),
        enabled: requireConf("paimonDlfOnOssHdfsCatalogNewProperties1"),
        explicit: requireConf("paimonDlfOnOssHdfsCatalogNewProperties2"),
    ]
    String dlfLocation = "oss://${oss_hdfs_bucket}/ci/paimon-dlf-oss-hdfs/${runId}"
    checkPaimon("dlf", "paimon_dlf_${runId}", "PROPERTIES ('location' = '${dlfLocation}')",
            dlfReaders.explicit, dlfReaders)

    String filesystemProperties = """
        'type' = 'paimon',
        'paimon.catalog.type' = 'filesystem',
        'warehouse' = 'oss://${oss_hdfs_bucket}/ci/paimon-oss-hdfs/${runId}',
    """
    def filesystemReaders = [
        legacy: filesystemProperties + old_oss_hdfs_storage_properties,
        enabled: filesystemProperties + usingOSSHDFSProps + old_oss_hdfs_storage_properties,
        explicit: filesystemProperties + new_oss_hdfs_storage_properties,
    ]
    checkPaimon("fs", "paimon_oss_hdfs", "", filesystemReaders.explicit, filesystemReaders)

    //**************** ICEBERG FILESYSTEM ON OSS_HDFS *******************/
    String iceberg_file_system_catalog_properties = """
     'type'='iceberg',
     'iceberg.catalog.type'='hadoop',
    """

    String warehouse = """
     'warehouse' = 'oss://${oss_hdfs_parent_path}/iceberg-fs-oss-hdfs-warehouse',
    """
    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + old_oss_hdfs_storage_properties, "iceberg_fs_on_oss_hdfs",null)

    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + usingOSSHDFSProps +old_oss_hdfs_storage_properties, "iceberg_fs_on_oss_hdfs_region",null)

    testQueryAndInsert(iceberg_file_system_catalog_properties + warehouse + new_oss_hdfs_storage_properties, "iceberg_fs_on_oss_hdfs",null)

    String enable_oss_hdfs_hms_catalog_test = context.config.otherConfigs.get("enableOssHdfsHmsCatalogTest")
    if (enable_oss_hdfs_hms_catalog_test == null || !enable_oss_hdfs_hms_catalog_test.equalsIgnoreCase("true")) {
        return
    }

    /*HMS props*/
    String hms_props = requireConf("emrHmsProps")
    String externalEnvIp = requireConf("externalEnvIp")
    String hmsuri ="thrift://${externalEnvIp}:${requireConf("hive2HmsPort")}"
    String hms_properties = """
        "type"="hms",
        ${hms_props},
    """
    //**************** HIVE HMS ON OSS_HDFS *******************/

    String db_location
    //OSS-HDFS
    db_location = "oss://${oss_hdfs_parent_path}/hive/hms/" + System.currentTimeMillis()
    testQueryAndInsert(hms_properties + old_oss_hdfs_storage_properties, "hive_hms_oss_hdfs_test_old", db_location)
    db_location = "oss://${oss_hdfs_parent_path}/hive/hms/" + System.currentTimeMillis()
    testQueryAndInsert(hms_properties +usingOSSHDFSProps+ old_oss_hdfs_storage_properties, "hive_hms_oss_hdfs_test_old", db_location)
    db_location = "oss://${oss_hdfs_parent_path}/hive/hms/" + System.currentTimeMillis()
    testQueryAndInsert(hms_properties + new_oss_hdfs_storage_properties, "hive_hms_oss_hdfs_test_new", db_location)

    //**************** ICEBERG HMS ON OSS_HDFS *******************/
    String iceberg_hms_type_prop = """
                 'type'='iceberg',
                 'iceberg.catalog.type'='hms',
                 'hive.metastore.uris'='${hmsuri}',
                 
    """

    // Basic HMS with OSS storage
     warehouse = """
                  'warehouse' = 'oss://${oss_hdfs_parent_path}/iceberg-hms-oss-hdfs-warehouse/',
    """
    testQueryAndInsert(iceberg_hms_type_prop  + warehouse + old_oss_hdfs_storage_properties, "iceberg_hms_on_oss_hdfs_old",null)
    testQueryAndInsert(iceberg_hms_type_prop + usingOSSHDFSProps + warehouse + old_oss_hdfs_storage_properties, "iceberg_hms_on_oss_hdfs_old",null)

    testQueryAndInsert(iceberg_hms_type_prop  + warehouse + new_oss_hdfs_storage_properties , "iceberg_hms_on_oss_hdfs_new",null)
    
}
