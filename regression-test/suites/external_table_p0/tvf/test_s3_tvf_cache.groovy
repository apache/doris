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

suite("test_s3_tvf_cache", "p0,external,external_docker") {
    String source = """s3(
            "uri" = "s3://${getS3BucketName()}/regression/datalake/pipeline_data/data_page_v2_gzip.parquet",
            "s3.endpoint" = "${getS3Endpoint()}",
            "s3.region" = "${getS3Region()}",
            "s3.access_key" = "${getS3AK()}",
            "s3.secret_key" = "${getS3SK()}",
            "format" = "parquet")"""
    def settings = [enable_file_scanner_v2: true, enable_file_cache: true,
                    enable_parquet_file_page_cache: true, enable_sql_cache: false,
                    enable_query_cache: false, enable_profile: true, profile_level: 2]
    def previous = settings.collectEntries { name, value -> [(name): sql("SELECT @@${name}")[0][0]] }
    try {
        settings.each { name, value -> sql "SET ${name} = ${value}" }
        def expected = null
        for (boolean v2 : [false, true]) {
            sql "SET enable_file_scanner_v2 = ${v2}"
            for (int pass = 0; pass < 2; pass++) {
                String token = "s3_tvf_cache_${UUID.randomUUID().toString().replace('-', '')}"
                // Read a column on every pass so metadata-only COUNT(*) cannot mask cache activity.
                def result = sql "SELECT '${token}', sum(col_int) FROM ${source}"
                assertNotNull(result[0][1])
                if (expected == null) {
                    expected = result[0][1]
                }
                assertEquals(expected, result[0][1])
                String profile = new ProfileAction(context).getProfileBySql(token,
                        ["PageReadCount", "PageCacheHitCount", "PageCacheMissingCount", "PageCacheWriteCount"])
                assertTrue((profile =~ /PageReadCount:\s*[1-9]/).find())
                // File cache counters are absent when the backend has no file cache configured.
                for (String counter : ["PageCacheHitCount", "PageCacheMissingCount", "PageCacheWriteCount",
                                       "FileFooterHitCache", "BytesScannedFromCache", "BytesWriteIntoCache"]) {
                    assertFalse((profile =~ /\b${counter}:\s*[1-9]/).find(), "Unexpected ${counter} for v2=${v2}")
                }
            }
        }
    } finally {
        previous.each { name, value -> sql "SET ${name} = ${value}" }
    }
}
