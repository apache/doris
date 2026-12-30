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

suite("test_iceberg_write_incomplete_parquet_bounds",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!context.config.otherConfigs.get("enableIcebergTest")?.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test")
        return
    }
    String host = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    sql "DROP CATALOG IF EXISTS test_iceberg_write_incomplete_parquet_bounds"
    sql """
        CREATE CATALOG test_iceberg_write_incomplete_parquet_bounds PROPERTIES (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${host}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${host}:${minioPort}",
            "s3.region" = "us-east-1"
        )
    """
    sql "SWITCH test_iceberg_write_incomplete_parquet_bounds"
    sql "CREATE DATABASE IF NOT EXISTS incomplete_parquet_bounds_db"
    sql "USE incomplete_parquet_bounds_db"
    sql "DROP TABLE IF EXISTS incomplete_parquet_bounds"
    sql """
        CREATE TABLE incomplete_parquet_bounds (id INT, value STRING, padding STRING)
        PROPERTIES ("write-format" = "parquet", "write.metadata.metrics.default" = "full")
    """
    // Keep both row groups in one file. Padding crosses the default 128 MiB row-group threshold;
    // the strings in the second group exceed Parquet's 4096-byte statistics limit.
    sql "SET parallel_pipeline_task_num = 1"
    sql "SET batch_size = 1024"
    sql """
        INSERT INTO incomplete_parquet_bounds
        SELECT CAST(number AS INT), IF(number < 2048, 'z', REPEAT('a', 5000)), REPEAT('x', 65536)
        FROM numbers("number" = "3072") ORDER BY number
    """
    qt_file_metrics """
        SELECT record_count, SIZE(split_offsets), value_counts[2], null_value_counts[2],
               lower_bounds[2] IS NULL, upper_bounds[2] IS NULL,
               lower_bounds[1] IS NOT NULL, upper_bounds[1] IS NOT NULL
        FROM incomplete_parquet_bounds\$files ORDER BY record_count
    """
    // The first query reads every row without a pushed-down predicate; the others must agree.
    qt_unfiltered """
        SELECT COUNT(*), SUM(IF(value < 'm', 1, 0)), SUM(IF(value = 'z', 1, 0))
        FROM incomplete_parquet_bounds
    """
    qt_missing_bounds_range "SELECT COUNT(*) FROM incomplete_parquet_bounds WHERE value < 'm'"
    qt_missing_bounds_equal """
        SELECT COUNT(*) FROM incomplete_parquet_bounds WHERE value = REPEAT('a', 5000)
    """
    qt_complete_bounds_range "SELECT COUNT(*) FROM incomplete_parquet_bounds WHERE value >= 'm'"
    qt_absent_value "SELECT COUNT(*) FROM incomplete_parquet_bounds WHERE value = 'missing'"
}
