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

suite("azure_blob_all_test", "p2,external") {


    String abfsAzureAccountName = requireStorageConfig("abfsAccountName")
    String abfsAzureAccountKey = requireStorageConfig("abfsAccountKey")
    String abfsContainer = requireStorageConfig("abfsContainer")
    String abfsEndpoint = requireStorageConfig("abfsEndpoint")
    def abfs_azure_config_props = """
        "provider" = "azure",
        "azure.endpoint"="${abfsEndpoint}",
        "azure.account_name" = "${abfsAzureAccountName}",
        "azure.account_key" = "${abfsAzureAccountKey}" 
    """
    
    // Iceberg FS 
    
    def testIcebergTest = { String storage_props,String iceberg_fs_catalog_name, String protocol,String hdfsLocationType ->
        
        iceberg_fs_catalog_name = iceberg_fs_catalog_name + "_" + ThreadLocalRandom.current().nextInt(100) 
        sql """
         drop catalog if exists ${iceberg_fs_catalog_name};
        """
        sql"""
        create catalog ${iceberg_fs_catalog_name} properties(
        'type'='iceberg',
        'iceberg.catalog.type'='hadoop',
        'warehouse'='${protocol}://${abfsContainer}@${abfsAzureAccountName}.${hdfsLocationType}.core.windows.net/regression/external/azure/${protocol}/iceberg_fs_warehouse/',
        ${storage_props}
        );
        """

        sql """ 
         switch ${iceberg_fs_catalog_name} 
            """

        sql """
        drop database if exists ${iceberg_fs_catalog_name}_db_test force;
        """
        sql """
        create database ${iceberg_fs_catalog_name}_db_test;
    """
        sql """
        use ${iceberg_fs_catalog_name}_db_test;
    """
        sql """
        create table ${iceberg_fs_catalog_name}_table_test (id int, name string)
    """
        sql """
        insert into ${iceberg_fs_catalog_name}_table_test values(1, 'iceberg_fs_abfs_test');
    """
        def query_result = sql """
        select count(1) from ${iceberg_fs_catalog_name}_table_test;
    """

        assert query_result[0][0] == 1

        sql """
        drop table if exists ${iceberg_fs_catalog_name}_table_test;
    """
        sql """
        drop database if exists ${iceberg_fs_catalog_name}_db_test force;
    """
        sql """
        drop catalog if exists ${iceberg_fs_catalog_name};
        """
    }


    testIcebergTest(abfs_azure_config_props, "iceberg_fs_abfs_catalog", "abfs", "dfs")
    testIcebergTest(abfs_azure_config_props, "iceberg_fs_abfss_catalog", "abfss", "dfs")

    String runId = UUID.randomUUID().toString().replace("-", "")
    sql "SET force_jni_scanner=false"
    for (String protocol : ["abfs", "abfss"]) {
        String warehouse = "${protocol}://${abfsContainer}@${abfsAzureAccountName}.dfs.core.windows.net/" +
                "ci/paimon-azure/${runId}/${protocol}"
        def createPaimonCatalog = { String catalog ->
            sql """
                CREATE CATALOG ${catalog} PROPERTIES (
                    'type' = 'paimon',
                    'paimon.catalog.type' = 'filesystem',
                    'warehouse' = '${warehouse}',
                    ${abfs_azure_config_props}
                )
            """
        }

        String writer = "paimon_azure_${protocol}_writer_${runId}"
        createPaimonCatalog(writer)
        try {
            sql "CREATE DATABASE ${writer}.paimon_azure"
            sql """
                CREATE TABLE ${writer}.paimon_azure.external_test_table (id INT, label STRING)
                ENGINE=paimon PROPERTIES ("bucket" = "-1")
            """
            sql "INSERT INTO ${writer}.paimon_azure.external_test_table VALUES (1, 'one'), (2, 'two')"
        } finally {
            sql "DROP CATALOG ${writer}"
        }

        String reader = "paimon_azure_${protocol}_reader_${runId}"
        createPaimonCatalog(reader)
        try {
            "order_qt_paimon_${protocol}" """
                SELECT id, label FROM ${reader}.paimon_azure.external_test_table
            """
        } finally {
            sql "DROP CATALOG ${reader}"
        }
    }
}
