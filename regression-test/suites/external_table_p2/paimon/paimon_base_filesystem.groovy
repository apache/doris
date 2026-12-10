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

suite("paimon_base_filesystem", "p2,external") {
    if (!"true".equalsIgnoreCase(getConf("enablePaimonTest"))) {
        return
    }

    String runId = UUID.randomUUID().toString().replace("-", "")
    String prefix = "ci/paimon-filesystem/${runId}"
    String cosBucket = requireStorageConfig("COSS3Bucket")
    def providers = [
        oss: [warehouse: "oss://${requireStorageConfig('aliYunBucket')}/${prefix}", property: "oss",
              ak: "aliYunAk", sk: "aliYunSk", endpoint: "aliYunEndpoint", region: "aliYunRegion"],
        obs: [warehouse: "obs://${requireStorageConfig('hwYunBucket')}/${prefix}", property: "obs",
              ak: "hwYunAk", sk: "hwYunSk", endpoint: "hwYunEndpoint", region: "hwYunRegion"],
        cos: [warehouse: "s3://${cosBucket}/${prefix}", property: "s3",
              ak: "txYunAk", sk: "txYunSk", endpoint: "txYunEndpoint", region: "txYunRegion"],
        cosn: [warehouse: "cosn://${cosBucket}/${prefix}", property: "cos",
               ak: "txYunAk", sk: "txYunSk", endpoint: "txYunEndpoint"],
    ]
    def createCatalog = { String catalog, Map provider, String region = null ->
        String property = provider.property
        String regionProperty = region == null ? "" : ", '${property}.region' = '${region}'"
        sql """
            CREATE CATALOG ${catalog} PROPERTIES (
                'type' = 'paimon',
                'paimon.catalog.type' = 'filesystem',
                'warehouse' = '${provider.warehouse}',
                '${property}.access_key' = '${requireStorageConfig(provider.ak as String)}',
                '${property}.secret_key' = '${requireStorageConfig(provider.sk as String)}',
                '${property}.endpoint' = '${requireStorageConfig(provider.endpoint as String)}'
                ${regionProperty}
            )
        """
    }

    // The two COS URI forms point at the same warehouse. Seed it through s3:// once.
    for (String provider : ["oss", "obs", "cos"]) {
        String writer = "paimon_fs_${provider}_writer_${runId}"
        Map storage = providers[provider]
        String region = requireStorageConfig(storage.region as String)
        // OSS signatures use the bare region name.
        createCatalog(writer, storage, provider == "oss" ? region.replaceFirst(/^oss-/, "") : region)
        try {
            sql "CREATE DATABASE ${writer}.filesystem_db"
            sql """
                CREATE TABLE ${writer}.filesystem_db.all_table (
                    c1 TINYINT, c2 TINYINT, c3 SMALLINT, c4 SMALLINT,
                    c5 INT, c6 INT, c7 BIGINT, c8 BIGINT,
                    c9 FLOAT, c10 DOUBLE, c11 DECIMAL(10, 2), c12 DATE,
                    c13 STRING, c14 VARCHAR(10), c15 CHAR(2), c16 BOOLEAN,
                    c18 DATETIME(6)
                ) ENGINE=paimon PROPERTIES ("bucket" = "-1")
            """
            // On older builds, ADD COLUMN permits VARBINARY in external tables.
            sql "ALTER TABLE ${writer}.filesystem_db.all_table ADD COLUMN c17 VARBINARY AFTER c16"
            sql """
                INSERT INTO ${writer}.filesystem_db.all_table VALUES
                (1, 2, 3, 4, 5, 6, 7, 8, 9.1, 10.1, 11.10, '2020-02-02',
                 '13str', '14varchar', 'a', true, CAST('aaaa' AS VARBINARY), '2023-08-13 09:32:38.530')
            """
            // A second commit gives incremental and time-travel queries different snapshots.
            sql """
                INSERT INTO ${writer}.filesystem_db.all_table VALUES
                (2, 3, 4, 5, 6, 7, 8, 9, 10.1, 11.1, 12.10, '2020-02-03',
                 'next', 'next', 'b', false, CAST('bbbb' AS VARBINARY), '2023-08-14 09:32:38.530')
            """
        } finally {
            sql "DROP CATALOG ${writer}"
        }
    }

    def readers = [:]
    try {
        providers.each { provider, properties ->
            String reader = "paimon_fs_${provider}_reader_${runId}"
            createCatalog(reader, properties)
            readers[provider] = reader
            def checkSnapshots = {
                sql "SHOW DATABASES FROM ${reader}"
                sql "SELECT * FROM ${reader}.filesystem_db.all_table @incr('startTimestamp'='876488912')"
                sql "SELECT * FROM ${reader}.filesystem_db.all_table FOR VERSION AS OF 1"
                sql "SELECT * FROM ${reader}.filesystem_db.all_table\$snapshots"
            }
            if (provider == "obs") {
                retry(5, 3000) { checkSnapshots() }
            } else {
                checkSnapshots()
            }
        }

        for (boolean forceJniScanner : [false, true]) {
            sql "SET force_jni_scanner=${forceJniScanner}"
            readers.each { provider, reader ->
                def checkRow = {
                    "qt_${provider}" "SELECT * FROM ${reader}.filesystem_db.all_table ORDER BY c1 LIMIT 1"
                }
                if (provider == "obs") {
                    retry(5, 3000) { checkRow() }
                } else {
                    checkRow()
                }
            }
        }
    } finally {
        sql "SET force_jni_scanner=false"
        readers.values().each { reader -> sql "DROP CATALOG ${reader}" }
    }
}
