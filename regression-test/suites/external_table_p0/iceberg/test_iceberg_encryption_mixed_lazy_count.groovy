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

import groovy.json.JsonSlurper

suite("test_iceberg_encryption_mixed_lazy_count", "p0,external,nonConcurrent") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergEncryptionNativeRead"))) {
        return
    }
    assertTrue("true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest")))
    withIcebergEncryptionCluster { String fixtureJdbcUrl, Closure restartFrontend ->
        String host = context.config.otherConfigs.get("externalEnvIp")
        String port = context.config.otherConfigs.get("iceberg_encryption_fixture_port")
        def fixture = { String path, String method ->
            def connection = (HttpURLConnection) new URL("http://${host}:${port}${path}").openConnection()
            connection.setRequestMethod(method)
            connection.setConnectTimeout(10000)
            connection.setReadTimeout(180000)
            try {
                assertEquals(200, connection.responseCode)
                return connection.inputStream.withCloseable { new JsonSlurper().parse(it) }
            } finally {
                connection.disconnect()
            }
        }
        fixture("/kms/fault/clear", "POST")
        fixture("/kms/access/allow", "POST")
        assertTrue(fixture("/mixed-lazy-count/reset", "POST").created)
        def reference = fixture("/mixed-lazy-count/verify", "GET")
        assertEquals(4, reference.tables.size())
        assertEquals(8, reference.plaintextPrefix)
        // Keep both BE queues and their pending producer batches entirely in the plaintext prefix.
        // Otherwise a prefetched keyed range could mask the missing scan-level protection.
        sql "SET enable_file_scanner_v2=true"
        sql "SET num_files_in_batch_mode=1"
        sql "SET split_batch_size=1"
        sql "SET split_initial_batch_size=1"
        sql "SET split_queue_capacity=1"
        sql "SET iceberg_manifest_load_concurrency=1"
        sql "SET parallel_pipeline_task_num=1"
        sql "SET min_file_scanners_concurrency=1"
        sql "SET max_file_scanners_concurrency=1"
        // A cached eager count must not bypass the lazy scanner regression.
        sql "SET enable_sql_cache=false"
        sql "SET enable_hive_sql_cache=false"
        for (String flavor : ["hms", "rest"]) {
            String catalog = "${flavor}_encryption_mixed_lazy_count"
            String connection = flavor == "hms"
                    ? "'hive.metastore.uris'='thrift://${host}:${context.config.otherConfigs.get('iceberg_encryption_metastore_port')}',"
                    : "'iceberg.rest.uri'='http://${host}:${port}/rest', 'rest.auth.type'='none',"
            sql "DROP CATALOG IF EXISTS ${catalog}"
            sql """CREATE CATALOG ${catalog} PROPERTIES (
                'type'='iceberg', 'iceberg.catalog.type'='${flavor}', ${connection}
                'io-impl'='org.apache.iceberg.aws.s3.S3FileIO',
                'encryption.kms-type'='aws', 'kms.endpoint'='http://${host}:${port}/kms/runtime',
                'client.region'='us-east-1',
                'client.credentials-provider'='org.apache.doris.connector.iceberg.glue.ConfigurationAWSCredentialsProvider2x',
                'client.credentials-provider.glue.access_key'='admin',
                'client.credentials-provider.glue.secret_key'='password',
                's3.endpoint'='http://${host}:${context.config.otherConfigs.get('iceberg_minio_port')}',
                's3.region'='us-east-1', 's3.access_key'='admin', 's3.secret_key'='password',
                'use_path_style'='true'
            )"""
            for (String cached : ["false", "true"]) {
                sql "ALTER CATALOG ${catalog} SET PROPERTIES ('meta.cache.iceberg.table.enable'='${cached}')"
                for (String batch : ["false", "true"]) {
                    sql "SET enable_external_table_batch_mode=${batch}"
                    for (String pushdown : ["false", "true"]) {
                        sql "SET enable_count_push_down_for_external_table=${pushdown}"
                        for (def table : reference.tables) {
                            // Every mode has an independent golden result, including COUNT pushdown on lazy scans.
                            quickTest("${flavor}_${cached}_${batch}_${pushdown}_${table.name}",
                                    "SELECT COUNT(*) FROM ${catalog}.iceberg_encryption_delete_db.${table.name}")
                        }
                    }
                }
            }
        }
    }
}
