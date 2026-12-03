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

suite("test_paimon_s3", "p0,external") {
    def testQuery = { String catalogProperties, String prefix, String dbName ->
        def catalog_name = "test_paimon_on_fs_${prefix}_catalog"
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
            SELECT * FROM hive_test_table;
        """
        sql """set force_jni_scanner=true"""
        "order_qt_${prefix}" """
            SELECT * FROM hive_test_table;
        """
        // 3.1 new features
        // batch incremental
        sql """SELECT * FROM hive_test_table @incr('startTimestamp'='876488912')"""
        // time travel
        sql """SELECT * FROM hive_test_table FOR VERSION AS OF 1;"""
        // branch/tag
        // TODO(zgx): add branch/tag
        // system table
        sql """SELECT * FROM hive_test_table\$snapshots;"""

    }
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled != null && enabled.equalsIgnoreCase("true")) {
        def requireStorageConfig = { String key ->
            String value = context.config.otherConfigs.get(key)
            assert value?.trim() : "Missing regression configuration: ${key}"
            return value
        }

        String aws_bucket = requireStorageConfig("paimonAwsBucket")
        String s3_warehouse = "s3://${aws_bucket}/paimon_warehouse"
        String aws_ak = requireStorageConfig("AWSAK")
        String aws_sk = requireStorageConfig("AWSSK")
        String aws_endpoint = requireStorageConfig("paimonAwsEndpoint")
        String aws_region = requireStorageConfig("paimonAwsRegion")
        String s3_warehouse_properties = """
        'warehouse' = '${s3_warehouse}',
    """
        String s3_storage_properties = """
        's3.access_key' = '${aws_ak}',
        's3.secret_key' = '${aws_sk}',
        's3.endpoint' = '${aws_endpoint}',
        's3.region' = '${aws_region}'
    """
        String paimon_fs_catalog_properties = """
         'type'='paimon',
         "paimon.catalog.type"="filesystem",
    """
        testQuery(paimon_fs_catalog_properties + s3_warehouse_properties + s3_storage_properties, "aws", "aws_db")

    }

}


