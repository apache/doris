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

suite("test_paimon_gcs", "p2,external") {
    if (!"true".equalsIgnoreCase(getConf("enablePaimonTest")) ||
            !"true".equalsIgnoreCase(getConf("enableGCS"))) {
        return
    }

    String runId = UUID.randomUUID().toString().replace("-", "")
    String warehouse = "s3://${requireStorageConfig("GCSS3Bucket")}/ci/paimon-gcs/${runId}"
    String ak = requireStorageConfig("GCSAk")
    String sk = requireStorageConfig("GCSSk")
    String endpoint = requireStorageConfig("GCSEndpoint")
    String region = requireStorageConfig("GCSRegion")

    def createCatalog = { String catalog, String propertyPrefix, boolean withRegion ->
        String regionProperty = withRegion ? ", '${propertyPrefix}.region' = '${region}'" : ""
        sql """
            CREATE CATALOG ${catalog} PROPERTIES (
                'type' = 'paimon',
                'paimon.catalog.type' = 'filesystem',
                'warehouse' = '${warehouse}',
                '${propertyPrefix}.endpoint' = '${endpoint}',
                '${propertyPrefix}.access_key' = '${ak}',
                '${propertyPrefix}.secret_key' = '${sk}'
                ${regionProperty}
            )
        """
    }

    String writer = "paimon_gcs_writer_${runId}"
    createCatalog(writer, "gs", true)
    try {
        sql "CREATE DATABASE ${writer}.gcs_db"
        sql """
            CREATE TABLE ${writer}.gcs_db.gcs_fixture (id INT, label STRING)
            ENGINE=paimon PROPERTIES ("bucket" = "-1")
        """
        sql "INSERT INTO ${writer}.gcs_db.gcs_fixture VALUES (1, 'one'), (2, 'two')"
    } finally {
        sql "DROP CATALOG ${writer}"
    }

    for (String propertyPrefix : ["gs", "s3"]) {
        for (boolean withRegion : [false, true]) {
            String tag = propertyPrefix + (withRegion ? "_with_region" : "_without_region")
            String catalog = "paimon_gcs_${tag}_${runId}"
            createCatalog(catalog, propertyPrefix, withRegion)
            try {
                "order_qt_${tag}" "SELECT * FROM ${catalog}.gcs_db.gcs_fixture"
            } finally {
                sql "DROP CATALOG ${catalog}"
            }
        }
    }
}
