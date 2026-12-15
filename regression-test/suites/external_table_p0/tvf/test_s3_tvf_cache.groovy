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

import org.apache.doris.regression.action.ProfileAction

suite("test_s3_tvf_cache", "p0,external,external_docker,hive,external_docker_hive") {
    String source = """s3(
            "uri" = "s3://${getS3BucketName()}/regression/datalake/pipeline_data/data_page_v2_gzip.parquet",
            "s3.endpoint" = "${getS3Endpoint()}",
            "s3.region" = "${getS3Region()}",
            "s3.access_key" = "${getS3AK()}",
            "s3.secret_key" = "${getS3SK()}",
            "format" = "parquet")"""
    def settings = [enable_file_scanner_v2: true, enable_file_cache: true, disable_file_cache: false,
                    enable_parquet_file_page_cache: true, enable_sql_cache: false, enable_hive_sql_cache: false,
                    enable_query_cache: false, enable_profile: true, profile_level: 2]
    def previous = settings.collectEntries { name, value -> [(name): sql("SELECT @@${name}")[0][0]] }
    try {
        settings.each { name, value -> sql "SET ${name} = ${value}" }
        // An idle or disabled block cache would also report zero TVF hits and writes.
        boolean checkBlocks = context.config.otherConfigs.get("enableHiveTest")?.equalsIgnoreCase("true")
        if (checkBlocks) {
            String catalog = "tvf_block_control_${UUID.randomUUID().toString().replace('-', '')}"
            String host = context.config.otherConfigs.get("externalEnvIp")
            String port = context.config.otherConfigs.get(hivePrefix + "HmsPort")
            sql """CREATE CATALOG ${catalog} PROPERTIES (
                   'type'='hms', 'hive.metastore.uris'='thrift://${host}:${port}', 'hadoop.username'='hive')"""
            try {
                // Keep the page cache from satisfying the control read above the block cache.
                sql "SET enable_parquet_file_page_cache = false"
                String token = "block_control_${UUID.randomUUID().toString().replace('-', '')}"
                def rows = sql """SELECT '${token}', sum(l_orderkey)
                                  FROM ${catalog}.`default`.parquet_partition_table
                                  WHERE nation = 'cn' AND city = 'beijing'"""
                assertNotNull(rows[0][1])
                String control = new ProfileAction(context).getProfileBySql(token, ["UseScannerV2"])
                assertTrue((control =~ /\bBytes(ScannedFromCache|WriteIntoCache):\s*[1-9]/).find(),
                        "The Hive control did not read or populate the block cache")
            } finally {
                sql "DROP CATALOG IF EXISTS ${catalog}"
                sql "SET enable_parquet_file_page_cache = true"
            }
        }

        // Parquet timestamp semantics force V2. The ORC seek suite exercises legacy S3 reads.
        def expected = null
        for (int pass = 0; pass < 2; pass++) {
            String token = "s3_tvf_cache_${UUID.randomUUID().toString().replace('-', '')}"
            def result = sql "SELECT '${token}', sum(col_int) FROM ${source}"
            assertNotNull(result[0][1])
            if (expected == null) {
                expected = result[0][1]
            }
            assertEquals(expected, result[0][1])
            String profile = new ProfileAction(context).getProfileBySql(token,
                    ["UseScannerV2", "PageReadCount", "PageCacheHitCount", "PageCacheMissingCount", "PageCacheWriteCount"])
            assertTrue((profile =~ /UseScannerV2:\s*true\b/).find())
            assertTrue((profile =~ /PageReadCount:\s*[1-9]/).find())
            def counters = ["PageCacheHitCount", "PageCacheMissingCount", "PageCacheWriteCount", "FileFooterHitCache"]
            if (checkBlocks) {
                counters.addAll(["BytesScannedFromCache", "BytesWriteIntoCache"])
            }
            for (String counter : counters) {
                assertFalse((profile =~ /\b${counter}:\s*[1-9]/).find(), "Unexpected ${counter} for S3 TVF")
            }
        }
    } finally {
        previous.each { name, value -> sql "SET ${name} = ${value}" }
    }
}
