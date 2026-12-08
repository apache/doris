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

suite("test_paimon_gcs", "p0,external") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        return
    }

    String warehouse = "s3://${requireStorageConfig("GCSS3Bucket")}/paimon_warehouse"
    String ak = requireStorageConfig("GCSAk")
    String sk = requireStorageConfig("GCSSk")
    String endpoint = requireStorageConfig("GCSEndpoint")
    String region = requireStorageConfig("GCSRegion")

    for (String propertyPrefix : ["gs", "s3"]) {
        for (boolean withRegion : [false, true]) {
            String suffix = withRegion ? "_with_region" : ""
            String catalog = "test_paimon_gcs_${propertyPrefix}${suffix}"
            String regionProperty = withRegion ? ", '${propertyPrefix}.region' = '${region}'" : ""
            sql """DROP CATALOG IF EXISTS ${catalog}"""
            try {
                sql """
                    CREATE CATALOG ${catalog} PROPERTIES (
                        'type' = 'paimon',
                        'warehouse' = '${warehouse}',
                        '${propertyPrefix}.endpoint' = '${endpoint}',
                        '${propertyPrefix}.access_key' = '${ak}',
                        '${propertyPrefix}.secret_key' = '${sk}'
                        ${regionProperty}
                    )
                """
                sql """USE ${catalog}.gcs_db"""
                String tag = withRegion ? "region" : "no_region"
                "order_qt_${tag}" """SELECT * FROM hive_test_table"""

                // The authentication variants all read the same table. Exercise its snapshot
                // semantics once with explicit GCS settings.
                if (propertyPrefix == "gs" && withRegion) {
                    sql """SELECT * FROM hive_test_table @incr('startTimestamp'='876488912')"""
                    sql """SELECT * FROM hive_test_table FOR VERSION AS OF 1"""
                    sql """SELECT * FROM hive_test_table\$snapshots"""
                }
            } finally {
                sql """DROP CATALOG IF EXISTS ${catalog}"""
            }
        }
    }
}
