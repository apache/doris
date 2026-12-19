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

import com.azure.storage.blob.BlobClientBuilder
import com.azure.storage.common.StorageSharedKeyCredential
import org.apache.doris.regression.action.ProfileAction

suite("test_parquet_index_fallback", "p0,external") {
    String provider = getS3Provider()
    String endpoint = getS3Endpoint()
    if (provider.equalsIgnoreCase("AZURE")) {
        if (endpoint == "azure-endpoint") {
            endpoint = "https://${getS3AK()}.blob.core.windows.net"
        } else if (!endpoint.contains("://")) {
            endpoint = "https://${endpoint}"
        }
    }
    String bucket = getS3BucketName()
    String prefix = "parquet_index_fallback/${UUID.randomUUID()}"
    List<String> fixtures = ["parquet_index_nested_valid.parquet",
            "parquet_index_nested_understated.parquet", "parquet_index_absorbed_page.parquet",
            "parquet_index_absorbed_page_no_counts.parquet", "parquet_index_runtime_filter.parquet",
            "parquet_index_runtime_filter_no_counts.parquet"]
    Map<String, String> sources = [:]
    Map<String, Object> blobs = [:]
    List<String> uploadedKeys = []
    def s3Client = null
    Map<String, String> originalSettings = [:]
    for (String variable : ["enable_file_scanner_v2", "enable_parquet_lazy_materialization",
                            "batch_size", "enable_sql_cache", "enable_query_cache",
                            "enable_profile", "profile_level", "parallel_pipeline_task_num",
                            "max_file_scanners_concurrency"]) {
        // The retired scanner switch is hidden from SHOW on newer branches but remains readable.
        originalSettings[variable] = sql("SELECT @@${variable}")[0][0].toString()
    }
    try {
        for (String filename : fixtures) {
            String key = "${prefix}/${filename}"
            File fixture = new File(context.dataPath, "test_data/${filename}")
            if (provider.equalsIgnoreCase("AZURE")) {
                def blob = new BlobClientBuilder().endpoint(endpoint).containerName(bucket)
                        .blobName(key).credential(new StorageSharedKeyCredential(getS3AK(), getS3SK()))
                        .buildClient()
                blob.uploadFromFile(fixture.absolutePath)
                blobs[key] = blob
            } else {
                s3Client = getS3Client()
                s3Client.putObject(bucket, key, fixture)
            }
            uploadedKeys.add(key)
            sources[filename] = """S3('uri'='s3://${bucket}/${key}', 'format'='parquet',
                    'provider'='${provider}', 's3.endpoint'='${endpoint}', 's3.region'='${getS3Region()}',
                    's3.access_key'='${getS3AK()}', 's3.secret_key'='${getS3SK()}')"""
        }
        sql "SET enable_file_scanner_v2 = true"
        sql "SET enable_sql_cache = false"
        sql "SET enable_query_cache = false"
        sql "SET batch_size = 1"
        for (boolean lazy : [false, true]) {
            sql "SET enable_parquet_lazy_materialization = ${lazy}"
            quickTest("mixed_page_rows",
                    "SELECT id, items[1], items[2] FROM ${sources[fixtures[0]]} WHERE id < 3 ORDER BY id",
                    "SELECT 0, 100, 101 UNION ALL SELECT 1, 102, 103 UNION ALL SELECT 2, 104, 105 ORDER BY 1")
            for (String filename : [fixtures[2], fixtures[3]]) {
                // Both maps omit value 8's page, but the preceding entry absorbs all its bytes.
                quickTest("absorbed_page_match",
                        "SELECT value FROM ${sources[filename]} WHERE value = 8 ORDER BY value",
                        "SELECT CAST(8 AS INT)")
            }
        }
        sql "SET enable_parquet_lazy_materialization = true"
        test {
            sql "SELECT id, items FROM ${sources[fixtures[1]]} WHERE id < 3 ORDER BY id"
            exception "Parquet nested data page has another row"
        }

        // Keep all six rows in one filter; widening an empty two-row probe changes its ratio.
        sql "SET batch_size = 6"
        sql "SET enable_profile = true"
        sql "SET profile_level = 2"
        sql "SET parallel_pipeline_task_num = 1"
        sql "SET max_file_scanners_concurrency = 1"
        // Every predicate-page min/max includes 42. Only runtime filtering rejects the first
        // two pages. Missing optional footer counts must not disable OffsetIndex lazy navigation.
        for (String filename : [fixtures[4], fixtures[5]]) {
            String token = "parquet_runtime_filter_${UUID.randomUUID().toString().replace('-', '')}"
            quickTest("runtime_filtered_payload",
                    "SELECT filter_key, payload FROM (SELECT filter_key, payload, '${token}' AS marker " +
                            "FROM ${sources[filename]} WHERE filter_key = 42) t ORDER BY payload",
                    "SELECT 42, 104 UNION ALL SELECT 42, 105 ORDER BY 2")
            String profile = new ProfileAction(context).getProfileBySql(token,
                    ["ParsePageHeaderNum", "SkipPageHeaderNum"])
            assertTrue((profile =~ /(?m)ParsePageHeaderNum:\s*5\b/).find(), profile)
            assertTrue((profile =~ /(?m)SkipPageHeaderNum:\s*[1-9]/).find(), profile)
        }
    } finally {
        try {
            originalSettings.each { variable, value -> sql "SET ${variable} = ${value}" }
        } finally {
            for (String key : uploadedKeys) {
                if (provider.equalsIgnoreCase("AZURE")) {
                    blobs[key].delete()
                } else {
                    s3Client.deleteObject(bucket, key)
                }
            }
        }
    }
}
