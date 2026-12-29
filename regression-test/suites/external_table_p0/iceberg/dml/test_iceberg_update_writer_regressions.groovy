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
import com.amazonaws.services.s3.model.ListObjectsV2Request

suite("test_iceberg_update_writer_regressions",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!context.config.otherConfigs.get("enableIcebergTest")?.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test")
        return
    }
    String host = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    sql "DROP CATALOG IF EXISTS test_iceberg_update_writer_regressions"
    sql """
        CREATE CATALOG test_iceberg_update_writer_regressions PROPERTIES (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${host}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${host}:${minioPort}",
            "s3.region" = "us-east-1"
        )
    """
    sql "SWITCH test_iceberg_update_writer_regressions"
    sql "CREATE DATABASE IF NOT EXISTS update_writer_regressions_db"
    sql "USE update_writer_regressions_db"

    sql "SET enable_strict_consistency_dml = false"

    // Start with a single data file. Parallel replacement selection can send its
    // row positions to different writers unless the sink repartitions by file.
    sql "DROP TABLE IF EXISTS update_v3_file_routing"
    sql """
        CREATE TABLE update_v3_file_routing (id INT, value INT)
        PROPERTIES (
            "format-version" = "3",
            "write-format" = "parquet",
            "write.update.mode" = "merge-on-read"
        )
    """
    sql "SET parallel_pipeline_task_num = 1"
    sql """
        INSERT INTO update_v3_file_routing
        SELECT CAST(number AS INT), 0 FROM numbers("number" = "512")
    """
    qt_v3_input_files """
        SELECT COUNT(*), SUM(record_count) FROM update_v3_file_routing\$files WHERE content = 0
    """
    def dataFile = new URI(sql(
            "SELECT file_path FROM update_v3_file_routing\$files WHERE content = 0")[0][0])
    String bucket = dataFile.host
    String prefix = dataFile.path.substring(1, dataFile.path.lastIndexOf('/') + 1)

    sql "SET parallel_pipeline_task_num = 2"
    sql "SET batch_size = 64"
    String updateV3 = """
        UPDATE update_v3_file_routing t SET value = t.value + 1
        FROM UNNEST([1, 2]) AS s(x)
    """
    def v3Plan = sql("EXPLAIN SHAPE PLAN " + updateV3).join("\n")
    qt_v3_file_routing "SELECT ${v3Plan.contains('DistributionSpecMerge')}"

    def minioClient = AmazonS3ClientBuilder.standard()
            .withEndpointConfiguration(
                    new EndpointConfiguration("http://${host}:${minioPort}", "us-east-1"))
            .withPathStyleAccessEnabled(true)
            .withCredentials(new AWSStaticCredentialsProvider(
                    new BasicAWSCredentials("admin", "password")))
            .build()
    def puffinObjects = {
        Set<String> files = new HashSet<>()
        String token = null
        while (true) {
            def page = minioClient.listObjectsV2(new ListObjectsV2Request()
                    .withBucketName(bucket).withPrefix(prefix).withContinuationToken(token))
            page.objectSummaries.findAll { it.key.endsWith(".puffin") }.each { files.add(it.key) }
            if (!page.isTruncated()) {
                return files
            }
            token = page.nextContinuationToken
        }
    }

    Set<String> createdPuffins
    try {
        def priorPuffins = puffinObjects()
        sql updateV3
        createdPuffins = puffinObjects() - priorPuffins
    } finally {
        minioClient.shutdown()
    }

    def referencedPuffins = sql("""
        SELECT DISTINCT file_path FROM update_v3_file_routing\$files WHERE LOWER(file_format) = 'puffin'
    """).collect { new URI(it[0]).path.substring(1) }.toSet()
    qt_v3_puffin_ownership """
        SELECT ${referencedPuffins.size()}, ${createdPuffins.size()},
               ${(createdPuffins - referencedPuffins).size()}
    """
    qt_v3_rows "SELECT COUNT(*), COUNT(DISTINCT id), SUM(value) FROM update_v3_file_routing"

    // A scalar UPDATE reads each physical target row once. An expanding source
    // still needs replacement selection, using the spill-capable sort.
    sql "DROP TABLE IF EXISTS update_wide_rows"
    sql """
        CREATE TABLE update_wide_rows (id INT, value INT, payload STRING)
        PROPERTIES ("format-version" = "2", "write.update.mode" = "merge-on-read")
    """
    sql "SET enable_spill = true"
    sql """
        INSERT INTO update_wide_rows
        SELECT CAST(number AS INT), 0, REPEAT('x', 65536) FROM numbers("number" = "128")
    """
    String plainUpdate = "UPDATE update_wide_rows SET value = value + 1"
    String expandedUpdate = """
        UPDATE update_wide_rows t SET value = t.value + 1 FROM UNNEST([1, 2]) AS s(x)
    """
    def plainPlan = sql("EXPLAIN SHAPE PLAN " + plainUpdate).join("\n")
    def expandedPlan = sql("EXPLAIN SHAPE PLAN " + expandedUpdate).join("\n")
    qt_wide_plan """
        SELECT ${plainPlan.contains('PhysicalWindow')}, ${plainPlan.contains('PhysicalPartitionTopN')},
               ${expandedPlan.contains('PhysicalWindow')}, ${expandedPlan.contains('PhysicalPartitionTopN')}
    """
    sql plainUpdate
    sql expandedUpdate
    qt_wide_rows "SELECT COUNT(*), SUM(value), MIN(LENGTH(payload)), MAX(LENGTH(payload)) FROM update_wide_rows"

    // V1 can supply rows for SELECT/INSERT but cannot begin a position-delete
    // write. Empty UPDATEs must finish before the writer validates its version.
    sql "DROP TABLE IF EXISTS update_empty_v1"
    sql """
        CREATE TABLE update_empty_v1 (id INT, value INT)
        PROPERTIES ("format-version" = "1", "write.update.mode" = "merge-on-read")
    """
    sql "INSERT INTO update_empty_v1 VALUES (1, 10)"
    for (boolean strict : [false, true]) {
        sql "SET enable_strict_consistency_dml = ${strict}"
        sql "UPDATE update_empty_v1 SET value = value + 1 WHERE FALSE"
        sql """
            UPDATE update_empty_v1 t SET value = t.value + 1
            FROM UNNEST([1, 2]) AS s(x) WHERE FALSE
        """
    }
    order_qt_empty_update "SELECT * FROM update_empty_v1"
}
