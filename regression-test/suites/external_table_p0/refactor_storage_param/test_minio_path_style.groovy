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

suite("test_minio_path_style", "p0,external,external_docker") {
    if (!"true".equalsIgnoreCase(getConf("enableExternalMinioTest"))) {
        return
    }

    String endpoint = "http://${requireConf('extMinioHost')}:${requireConf('extMinioPort')}"
    String bucket = requireConf("extMinioBucket")
    String region = requireConf("extMinioRegion")
    String ak = requireConf("extMinioAk")
    String sk = requireConf("extMinioSk")
    String runId = UUID.randomUUID().toString().replace("-", "")
    String key = "regression/minio/path-style/${runId}.csv"
    String label = "minio_path_style_${runId}"
    String props = """
        "s3.endpoint" = "${endpoint}",
        "s3.region" = "${region}",
        "s3.access_key" = "${ak}",
        "s3.secret_key" = "${sk}",
        "use_path_style" = "true"
    """

    sql "DROP TABLE IF EXISTS test_minio_path_style"
    sql """
        CREATE TABLE test_minio_path_style (id INT, marker VARCHAR(32))
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    def client = AmazonS3ClientBuilder.standard()
            .withEndpointConfiguration(new EndpointConfiguration(endpoint, region))
            .withCredentials(new AWSStaticCredentialsProvider(new BasicAWSCredentials(ak, sk)))
            .withPathStyleAccessEnabled(true)
            .build()
    try {
        client.putObject(bucket, key, "1,${runId}\n2,${runId}\n".toString())
        def expected = [[1, runId], [2, runId]]
        // Exercise both the HTTP path parser and the client addressing mode for S3 URIs.
        for (String uri : ["${endpoint}/${bucket}/${key}", "s3://${bucket}/${key}"]) {
            def rows = sql """
                SELECT CAST(c1 AS INT), c2 FROM S3(
                    "uri" = "${uri}", "format" = "csv", "column_separator" = ",", ${props}
                ) ORDER BY 1
            """
            assertEquals(expected, rows)
        }

        sql """
            LOAD LABEL `${label}` (
                DATA INFILE ("s3://${bucket}/${key}") INTO TABLE test_minio_path_style
                COLUMNS TERMINATED BY "," FORMAT AS "csv" (id, marker)
            ) WITH S3 (${props})
        """
        waitForBrokerLoadDone(label)
        def load = sql "SHOW LOAD WHERE LABEL = '${label}'"
        assertEquals("FINISHED", load[0][2])
        sql "SYNC"
        assertEquals(expected, sql("SELECT id, marker FROM test_minio_path_style ORDER BY id"))
    } finally {
        try {
            client.deleteObject(bucket, key)
        } finally {
            client.shutdown()
        }
    }
}
