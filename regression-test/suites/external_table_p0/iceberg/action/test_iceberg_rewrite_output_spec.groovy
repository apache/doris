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

suite("test_iceberg_rewrite_output_spec", "p0,external") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test.")
        return
    }

    String catalog_name = "test_iceberg_rewrite_output_spec"
    String db_name = "test_db"
    String rest_port = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minio_port = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    sql """drop catalog if exists ${catalog_name}"""
    sql """
    CREATE CATALOG ${catalog_name} PROPERTIES (
        'type'='iceberg',
        'iceberg.catalog.type'='rest',
        'uri' = 'http://${externalEnvIp}:${rest_port}',
        "s3.access_key" = "admin",
        "s3.secret_key" = "password",
        "s3.endpoint" = "http://${externalEnvIp}:${minio_port}",
        "s3.region" = "us-east-1"
    );"""

    sql """switch ${catalog_name}"""
    sql """CREATE DATABASE IF NOT EXISTS ${db_name} """
    sql """use ${db_name}"""

    sql """DROP TABLE IF EXISTS rewrite_output_spec"""
    sql """CREATE TABLE rewrite_output_spec (id INT, ts DATETIME) ENGINE=iceberg"""
    test {
        sql """ALTER TABLE rewrite_output_spec EXECUTE rewrite_data_files("output-spec-id" = "99")"""
        exception "Unknown output partition spec ID: 99"
    }
    for (String id : ["-1", "2147483648"]) {
        test {
            sql """ALTER TABLE rewrite_output_spec EXECUTE rewrite_data_files("output-spec-id" = "${id}")"""
            exception "Invalid value for argument 'output-spec-id'"
        }
    }

    sql """INSERT INTO rewrite_output_spec VALUES (1, '2026-01-01 10:00:00'), (2, '2026-01-02 11:00:00')"""
    sql """ALTER TABLE rewrite_output_spec ADD PARTITION KEY day(ts)"""
    sql """ALTER TABLE rewrite_output_spec EXECUTE rewrite_data_files(
            "rewrite-all" = "true", "output-spec-id" = "0")"""
    order_qt_explicit_zero """SELECT spec_id, sum(record_count) FROM rewrite_output_spec\$files
                              WHERE content = 0 GROUP BY spec_id"""

    // No manifest has ever used the new default. REST must allow the first rewrite into it.
    sql """ALTER TABLE rewrite_output_spec EXECUTE rewrite_data_files("rewrite-all" = "true")"""
    order_qt_first_day """SELECT spec_id, `partition`, record_count FROM rewrite_output_spec\$partitions"""

    sql """ALTER TABLE rewrite_output_spec REPLACE PARTITION KEY ts_day WITH month(ts)"""
    sql """INSERT INTO rewrite_output_spec VALUES (3, '2026-01-01 12:00:00'), (4, '2026-02-03 13:00:00')"""
    order_qt_mixed_specs """SELECT spec_id, sum(record_count) FROM rewrite_output_spec\$files
                            WHERE content = 0 GROUP BY spec_id"""
    sql """ALTER TABLE rewrite_output_spec EXECUTE rewrite_data_files(
            "rewrite-all" = "true", "output-spec-id" = "1")"""
    order_qt_historical_day """SELECT spec_id, `partition`, record_count FROM rewrite_output_spec\$partitions"""
    order_qt_pruned """SELECT id FROM rewrite_output_spec
                       WHERE ts >= '2026-01-01' AND ts < '2026-01-02'"""
    order_qt_all_rows """SELECT id, ts FROM rewrite_output_spec"""

    // A rewrite only selects the replacement files' spec. Ordinary inserts still use month(ts).
    sql """INSERT INTO rewrite_output_spec VALUES (5, '2026-03-04 14:00:00')"""
    order_qt_insert_default """SELECT spec_id, sum(record_count) FROM rewrite_output_spec\$files
                               WHERE content = 0 GROUP BY spec_id"""

    // Spec 3 is historical and has no files. REST can expire it independently of the main snapshot.
    sql """ALTER TABLE rewrite_output_spec ADD PARTITION KEY id"""
    sql """ALTER TABLE rewrite_output_spec DROP PARTITION KEY id"""
    test {
        sql """ALTER TABLE rewrite_output_spec EXECUTE rewrite_data_files(
                "rewrite-all" = "true", "output-spec-id" = "3")"""
        exception "no manifest in the current main snapshot"
    }
    order_qt_after_rejection """SELECT id FROM rewrite_output_spec"""
}
