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

suite("test_iceberg_rewrite_read_snapshot", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!Boolean.parseBoolean(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")

    sql "DROP CATALOG IF EXISTS rewrite_read_snapshot_catalog"
    sql """
        CREATE CATALOG rewrite_read_snapshot_catalog PROPERTIES (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${externalEnvIp}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.region" = "us-east-1"
        )
    """
    sql "SWITCH rewrite_read_snapshot_catalog"
    sql "CREATE DATABASE IF NOT EXISTS rewrite_read_snapshot_db"
    sql "USE rewrite_read_snapshot_db"
    sql "DROP TABLE IF EXISTS rewrite_read_snapshot"
    sql """
        CREATE TABLE rewrite_read_snapshot (id INT, part_key INT, payload INT)
        PARTITION BY LIST (part_key) ()
        PROPERTIES ("format-version" = "2", "write.delete.mode" = "merge-on-read")
    """

    // Separate writes give each partition two matching files and its own rewrite group.
    sql "INSERT INTO rewrite_read_snapshot VALUES (1, 10, 100), (2, 10, 200)"
    sql "INSERT INTO rewrite_read_snapshot VALUES (3, 10, 300)"
    sql "INSERT INTO rewrite_read_snapshot VALUES (4, 20, 400), (5, 20, 500)"
    sql "INSERT INTO rewrite_read_snapshot VALUES (6, 20, 600)"
    // A file wholly outside the renamed predicate must stay in place.
    sql "INSERT INTO rewrite_read_snapshot VALUES (7, 10, 50)"
    sql "DELETE FROM rewrite_read_snapshot WHERE id IN (1, 4)"

    order_qt_has_position_deletes """
        SELECT COUNT(*) > 0 FROM rewrite_read_snapshot\$files WHERE content = 1
    """
    // The column rename changes the table schema while retaining the current snapshot.
    sql "ALTER TABLE rewrite_read_snapshot RENAME COLUMN payload TO renamed_payload"
    qt_rows_before_rewrite """
        SELECT id, part_key, renamed_payload FROM rewrite_read_snapshot ORDER BY part_key, id
    """

    // Exercise the worker path that requires the partition view after file selection.
    sql "SET enable_iceberg_internal_partition_pruning = true"
    sql """
        ALTER TABLE rewrite_read_snapshot
        EXECUTE rewrite_data_files("rewrite-all" = "true")
        WHERE renamed_payload >= 100
    """

    order_qt_rewritten_data_files """
        SELECT CAST(summary['deleted-data-files'] AS INT)
        FROM rewrite_read_snapshot\$snapshots WHERE operation = 'replace'
    """
    qt_rows_after_rewrite """
        SELECT id, part_key, renamed_payload FROM rewrite_read_snapshot ORDER BY part_key, id
    """
}
