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

suite("test_iceberg_update_multiple_matches",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!context.config.otherConfigs.get("enableIcebergTest")?.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test")
        return
    }
    String host = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    sql "DROP CATALOG IF EXISTS test_iceberg_update_multiple_matches"
    sql """
        CREATE CATALOG test_iceberg_update_multiple_matches PROPERTIES (
            "type" = "iceberg",
            "iceberg.catalog.type" = "rest",
            "uri" = "http://${host}:${restPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.endpoint" = "http://${host}:${minioPort}",
            "s3.region" = "us-east-1"
        )
    """
    sql "SWITCH test_iceberg_update_multiple_matches"
    sql "CREATE DATABASE IF NOT EXISTS update_multiple_matches_db"
    sql "USE update_multiple_matches_db"
    // Matches must be collapsed even across blocks and when the merge sink does not request a shuffle.
    sql "SET batch_size = 1"
    sql "SET parallel_pipeline_task_num = 2"
    for (String format : ["parquet", "orc"]) {
        for (boolean strict : [true, false]) {
            sql "SET enable_strict_consistency_dml = ${strict}"
            sql "DROP TABLE IF EXISTS update_multiple_matches"
            sql """
                CREATE TABLE update_multiple_matches (id INT, a INT, b INT, part INT)
                PARTITION BY LIST (part) ()
                PROPERTIES (
                    "format-version" = "2",
                    "write-format" = "${format}",
                    "write.update.mode" = "merge-on-read",
                    "write.merge.mode" = "merge-on-read"
                )
            """
            sql """
                INSERT INTO update_multiple_matches VALUES
                    (1, 10, 100, 0), (2, 20, 200, 0), (2, 20, 200, 0), (3, 30, 300, 0)
            """
            sql """
                UPDATE update_multiple_matches t SET a = t.a + 1
                FROM (SELECT 1 AS id UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 2) s
                WHERE t.id = s.id
            """
            // Each physical target row survives once, including the two indistinguishable id=2 rows.
            order_qt_increment_once "SELECT * FROM update_multiple_matches"

            sql """
                UPDATE update_multiple_matches t SET a = s.a, b = s.b, part = s.part
                FROM (
                    SELECT 1 AS id, CAST(NULL AS INT) AS a, 11 AS b, 1 AS part
                    UNION ALL SELECT 1, 22, NULL, 2
                ) s
                WHERE t.id = s.id
            """
            // Either source is allowed, but all assigned values must come from that same row.
            // Independent ANY_VALUE aggregates would skip NULLs and could manufacture (22, 11).
            qt_complete_source_row """
                SELECT COUNT(*), SUM(IF(id = 1 AND (
                    (a IS NULL AND b = 11 AND part = 1) OR (a = 22 AND b IS NULL AND part = 2)), 1, 0))
                FROM update_multiple_matches
            """
            order_qt_preserve_other_rows "SELECT * FROM update_multiple_matches WHERE id <> 1"

            sql "UPDATE update_multiple_matches SET a = a + 1 WHERE id = 3"
            sql """
                UPDATE update_multiple_matches t SET b = s.b
                FROM (SELECT 3 AS id, 301 AS b) s WHERE t.id = s.id
            """
            sql """
                UPDATE update_multiple_matches t SET a = 0
                FROM (SELECT 999 AS id) s WHERE t.id = s.id
            """
            order_qt_single_and_empty_matches "SELECT * FROM update_multiple_matches WHERE id <> 1"
            sql """
                UPDATE update_multiple_matches t SET b = t.b + 1
                FROM (
                    WITH matches AS (SELECT 3 AS id UNION ALL SELECT 3)
                    SELECT id FROM matches
                ) s
                WHERE t.id = s.id
            """
            order_qt_cte_multiple_matches "SELECT * FROM update_multiple_matches WHERE id <> 1"
            // FROM UNNEST expands the target through a generator rather than a join.
            sql """
                UPDATE update_multiple_matches t SET a = t.a + 1
                FROM UNNEST([1, 2]) AS s(x) WHERE t.id = 3
            """
            order_qt_generator_multiple_matches "SELECT * FROM update_multiple_matches WHERE id <> 1"
            qt_row_count "SELECT COUNT(*) FROM update_multiple_matches"

            // SQL MERGE still rejects ambiguous updates and leaves the existing rows unchanged.
            test {
                sql """
                    MERGE INTO update_multiple_matches t
                    USING (SELECT 3 AS id UNION ALL SELECT 3) s ON t.id = s.id
                    WHEN MATCHED THEN UPDATE SET a = 99
                """
                exception "multiple source rows matched the same target row"
            }
            order_qt_merge_rejection_preserves_rows "SELECT * FROM update_multiple_matches WHERE id <> 1"
        }
    }
}
