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

suite("test_paimon_gcs", "p2,external,doris,new_catalog_property") {
    if (!"true".equalsIgnoreCase(getConf("enablePaimonTest")) ||
            !"true".equalsIgnoreCase(getConf("enableGCS"))) {
        return
    }

    String runId = UUID.randomUUID().toString().replace("-", "")
    String warehouse = "s3://${requireConf("gcsBucket")}/ci/paimon-gcs/${runId}"
    String ak = requireConf("gcsAccessKey")
    String sk = requireConf("gcsSecretKey")
    String endpoint = requireConf("gcsEndpoint")
    String region = requireConf("gcsRegion")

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
    withPaimonFixtures { onCleanup ->
        createCatalog(writer, "gs", true)
        onCleanup "DROP CATALOG ${writer}"
        sql "CREATE DATABASE ${writer}.gcs_db"
        onCleanup "DROP DATABASE IF EXISTS ${writer}.gcs_db"
        sql """
            CREATE TABLE ${writer}.gcs_db.gcs_fixture (id INT, label STRING)
            ENGINE=paimon PROPERTIES ("bucket" = "-1")
        """
        onCleanup "DROP TABLE IF EXISTS ${writer}.gcs_db.gcs_fixture"
        sql "INSERT INTO ${writer}.gcs_db.gcs_fixture VALUES (1, 'one'), (2, 'two')"
        sql "INSERT INTO ${writer}.gcs_db.gcs_fixture VALUES (3, 'three')"

        for (String propertyPrefix : ["gs", "s3"]) {
            for (boolean withRegion : [false, true]) {
                String tag = propertyPrefix + (withRegion ? "_with_region" : "_without_region")
                String catalog = "paimon_gcs_${tag}_${runId}"
                withPaimonFixtures { onReaderCleanup ->
                    createCatalog(catalog, propertyPrefix, withRegion)
                    onReaderCleanup "DROP CATALOG ${catalog}"
                    "order_qt_${tag}" "SELECT id, label FROM ${catalog}.gcs_db.gcs_fixture"
                    "order_qt_${tag}_snapshot_1" """
                        SELECT id, label FROM ${catalog}.gcs_db.gcs_fixture FOR VERSION AS OF 1
                    """
                    "order_qt_${tag}_increment" """
                        SELECT id, label FROM ${catalog}.gcs_db.gcs_fixture
                        @incr('startSnapshotId'='1', 'endSnapshotId'='2', 'incrementalBetweenScanMode'='delta')
                    """
                    "order_qt_${tag}_snapshots" """
                        SELECT snapshot_id, total_record_count FROM ${catalog}.gcs_db.gcs_fixture\$snapshots
                    """
                }
            }
        }
    }
}
