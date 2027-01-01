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

suite("test_paimon_parquet_unresolved_column", "p0,external,paimon,external_docker,external_docker_doris") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))) {
        return
    }

    // Paimon 1.1.1 append-only snapshot with three rows in one partition. Only the
    // Parquet footer names field 1 "details" instead of "payload", keeping its ID.
    def fixture = new File(context.dataPath, "unresolved_column")
    def catalog = "paimon_unresolved_" + UUID.randomUUID().toString().replace("-", "")
    def bucket = getS3BucketName()
    def client = getS3Client()
    def uploaded = []
    try {
        fixture.eachFileRecurse(groovy.io.FileType.FILES) { file ->
            String key = catalog + "/" + fixture.toURI().relativize(file.toURI()).getPath()
            client.putObject(bucket, key, file)
            uploaded.add(key)
        }
        sql """
            CREATE CATALOG ${catalog} PROPERTIES (
                'type' = 'paimon',
                'paimon.catalog.type' = 'filesystem',
                'warehouse' = 's3://${bucket}/${catalog}',
                's3.endpoint' = '${getS3Endpoint()}',
                's3.region' = '${getS3Region()}',
                's3.access_key' = '${getS3AK()}',
                's3.secret_key' = '${getS3SK()}'
            )
        """

        def scan = """FROM ${catalog}.sample.events FOR VERSION AS OF 1
                      WHERE event_day = '2025-01-15'"""
        def hint = "/*+ SET_VAR(force_jni_scanner=false, enable_file_scanner_v2=false) */"
        def withoutPayload = "SELECT ${hint} event_key, seq_no ${scan} ORDER BY seq_no"
        def expected = [["row0", 0L], ["row1", 1L], ["row2", 2L]]
        assertEquals(expected, sql(withoutPayload))

        // The Parquet timestamp contract requires V2 even with the legacy scanner hint.
        // Native V2 resolves payload by field ID 1 despite the different footer name.
        def withPayload = "SELECT ${hint} event_key, payload, seq_no ${scan} ORDER BY seq_no"
        explain {
            verbose true
            sql withPayload
            contains "paimonNativeReadSplits=1/1"
        }
        assertEquals([["row0", "v0", 0L], ["row1", "v1", 1L], ["row2", "v2", 2L]], sql(withPayload))
        assertEquals(expected, sql(withoutPayload))
    } finally {
        try {
            sql "DROP CATALOG IF EXISTS ${catalog}"
        } finally {
            uploaded.each { key -> client.deleteObject(bucket, key) }
        }
    }
}
