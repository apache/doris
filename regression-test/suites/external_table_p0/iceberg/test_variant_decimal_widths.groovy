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

import com.amazonaws.auth.AWSStaticCredentialsProvider
import com.amazonaws.auth.BasicAWSCredentials
import com.amazonaws.client.builder.AwsClientBuilder.EndpointConfiguration
import com.amazonaws.services.s3.AmazonS3ClientBuilder

suite("test_variant_decimal_widths", "p0,external,iceberg,external_docker,external_docker_iceberg,nonConcurrent") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }
    // branch-4.2 defaults to V1; this suite exercises native VARIANT V2.
    def originalV2 = getFeConfig("enable_variant_v2")
    def originalEscapeDots = getFeConfig("enable_variant_escape_dots_in_keys")
    setFeConfigTemporary([enable_variant_v2: true, enable_variant_escape_dots_in_keys: true]) {
        assert getFeConfig("enable_variant_v2").toBoolean()
        assert getFeConfig("enable_variant_escape_dots_in_keys").toBoolean()
        // Use the Iceberg test MinIO instance. Native Parquet VARIANT encodes n as
        // DECIMAL4(-123,2), DECIMAL8(12345678901,4), DECIMAL16(-123456789012345678901,6).
        // The second path r has the same values in reverse order.
        def conf = context.config.otherConfigs
        def endpoint = "http://${conf.get('externalEnvIp')}:${conf.get('iceberg_minio_port')}"
        def key = "doris-regression/iceberg-variant/variant_decimal_widths.parquet"
        def arrayKey = "doris-regression/iceberg-variant/variant_decimal_null_array.parquet"
        def client = AmazonS3ClientBuilder.standard()
                .withEndpointConfiguration(new EndpointConfiguration(endpoint, "us-east-1"))
                .withPathStyleAccessEnabled(true)
                .withCredentials(new AWSStaticCredentialsProvider(new BasicAWSCredentials("admin", "password")))
                .build()
        try {
            client.putObject("warehouse", key, new File(context.dataPath, "variant_decimal_widths.parquet"))
            client.putObject("warehouse", arrayKey, new File(context.dataPath, "variant_decimal_null_array.parquet"))
        } finally {
            client.shutdown()
        }
        sql "SET enable_sql_cache = false"
        sql "SET enable_query_cache = false"
        sql "DROP TABLE IF EXISTS test_variant_decimal_widths"
        sql """
            CREATE TABLE test_variant_decimal_widths (
                id BIGINT,
                v VARIANT<PROPERTIES("variant_max_subcolumns_count" = "8",
                                     "variant_enable_doc_mode" = "false",
                                     "variant_doc_materialization_min_rows" = "0")>,
                INDEX idx_v(v) USING INVERTED
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true",
                        "variant_escape_dots_in_keys" = "true")
        """
        def loadRow = { id ->
            sql """
                INSERT INTO test_variant_decimal_widths
                SELECT id, v FROM s3("uri"="${endpoint}/warehouse/${key}", "s3.endpoint"="${endpoint}",
                    "s3.region"="us-east-1", "s3.access_key"="admin", "s3.secret_key"="password",
                    "use_path_style"="true", "format"="parquet") WHERE id = ${id}
            """
        }
        // Compare exact values as strings because the regression framework compares decimals as doubles.
        def values = """
            SELECT id, variant_type(v['n']), cast(cast(v['n'] AS DECIMAL(21,6)) AS STRING),
                   variant_type(v['r']), cast(cast(v['r'] AS DECIMAL(21,6)) AS STRING)
            FROM test_variant_decimal_widths ORDER BY id
        """
        def indexed = """
            SELECT id FROM test_variant_decimal_widths
            WHERE v IS NOT NULL AND SEARCH('v.n:*') AND SEARCH('v.r:*') ORDER BY id
        """
        def equality = """
            SELECT id FROM test_variant_decimal_widths
            WHERE cast(v['n'] AS DECIMAL(21,6)) = 1234567.8901 ORDER BY id
        """
        // The shared waiter also returns when an asynchronous compaction fails.
        // Check this single-bucket, single-replica tablet after each rewrite.
        def backendIps = [:]
        def backendPorts = [:]
        getBackendIpHttpPort(backendIps, backendPorts)
        def tablet = sql_return_maparray("SHOW TABLETS FROM test_variant_decimal_widths").first()
        def readStatus = {
            def (code, stdout, stderr) = be_show_tablet_status(
                    backendIps["${tablet.BackendId}"], backendPorts["${tablet.BackendId}"], tablet.TabletId)
            assert code == 0: "Failed to read tablet ${tablet.TabletId}: ${stderr}"
            parseJson(stdout.trim())
        }
        def compactAndCheck = {
            def previous = readStatus()["last full success time"]
            trigger_and_wait_compaction("test_variant_decimal_widths", "full")
            def status = readStatus()
            assert status["last full status"] == "[OK]": "Full compaction failed: ${status}"
            assert status["last full success time"] != previous:
                    "No new successful full compaction for tablet ${tablet.TabletId}: ${status}"
        }
        loadRow(1)
        loadRow(2)
        sql "INSERT INTO test_variant_decimal_widths VALUES (4, NULL)"
        qt_before values
        qt_index_before indexed
        qt_equality_before equality
        compactAndCheck()
        qt_after values
        qt_index_after indexed
        qt_equality_after equality
        loadRow(3)
        compactAndCheck()
        qt_repeat values
        qt_index_repeat indexed
        qt_equality_repeat equality

        // Write [1.23, null] and [2.3400] in one segment so the first array is rescaled.
        sql """
            INSERT INTO test_variant_decimal_widths
            SELECT id + 10, v FROM s3("uri"="${endpoint}/warehouse/${arrayKey}", "s3.endpoint"="${endpoint}",
                "s3.region"="us-east-1", "s3.access_key"="admin", "s3.secret_key"="password",
                "use_path_style"="true", "format"="parquet") ORDER BY id
        """
        qt_null_array """
            SELECT id, cast(v['n'] AS STRING) FROM test_variant_decimal_widths WHERE id > 10 ORDER BY id
        """
    }
    assert getFeConfig("enable_variant_v2") == originalV2
    assert getFeConfig("enable_variant_escape_dots_in_keys") == originalEscapeDots
}
