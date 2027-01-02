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

suite("test_paimon_write_append_only", "p0,external,paimon") {
    String enabled = context.config.otherConfigs.get("enablePaimonTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable paimon test.")
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")

    String catalogName = "test_pw_ao_catalog"
    String dbName = "test_pw_ao_db"

    // Tables are created via Spark because Doris does not yet support
    // Paimon DDL (CREATE TABLE ... engine=paimon).
    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.${dbName};
        DROP TABLE IF EXISTS paimon.${dbName}.t_append;
        CREATE TABLE paimon.${dbName}.t_append (
            id INT, name STRING, score DOUBLE
        ) USING paimon;

        DROP TABLE IF EXISTS paimon.${dbName}.t_append_part;
        CREATE TABLE paimon.${dbName}.t_append_part (
            id INT, name STRING, score DOUBLE, region STRING
        ) USING paimon
        PARTITIONED BY (region)
       ;

        DROP TABLE IF EXISTS paimon.${dbName}.t_auto_partition;
        CREATE TABLE paimon.${dbName}.t_auto_partition (
            id INT, name STRING, dt STRING
        ) USING paimon
        PARTITIONED BY (dt);

        DROP TABLE IF EXISTS paimon.${dbName}.t_append_empty;
        CREATE TABLE paimon.${dbName}.t_append_empty (
            id INT, name STRING
        ) USING paimon;

        DROP TABLE IF EXISTS paimon.${dbName}.t_append_default;
        CREATE TABLE paimon.${dbName}.t_append_default (
            id INT, name STRING NOT NULL DEFAULT 'unknown'
        ) USING paimon;

        DROP TABLE IF EXISTS paimon.${dbName}.t_append_int_default;
        CREATE TABLE paimon.${dbName}.t_append_int_default (
            id INT, score INT NOT NULL DEFAULT 42
        ) USING paimon;

        DROP TABLE IF EXISTS paimon.${dbName}.t_append_required;
        CREATE TABLE paimon.${dbName}.t_append_required (
            id INT, name STRING NOT NULL
        ) USING paimon;

        DROP TABLE IF EXISTS paimon.${dbName}.t_partition_default;
        CREATE TABLE paimon.${dbName}.t_partition_default (
            id INT, name STRING, dt STRING NOT NULL DEFAULT '2026-07-01'
        ) USING paimon
        PARTITIONED BY (dt);

        DROP TABLE IF EXISTS paimon.${dbName}.t_append_time_zone;
        CREATE TABLE paimon.${dbName}.t_append_time_zone (
            id INT, name STRING
        ) USING paimon;
    """

    sql """drop catalog if exists ${catalogName}"""
    sql """
        CREATE CATALOG ${catalogName} PROPERTIES (
            'paimon.allow-unsafe-writes' = 'true',
            'type' = 'paimon',
            'paimon.catalog.type' = 'filesystem',
            'warehouse' = 's3://warehouse/wh',
            's3.endpoint' = 'http://${externalEnvIp}:${minioPort}',
            's3.access_key' = 'admin',
            's3.secret_key' = 'password',
            's3.region' = 'us-east-1',
            's3.path.style.access' = 'true'
        );
    """
    sql """switch ${catalogName}"""
    sql """use ${dbName}"""

    try {
        def assertTableEquals = { String tableName, String orderBy ->
            def sparkRows = spark_paimon """SELECT * FROM paimon.${dbName}.${tableName} ${orderBy}"""
            def dorisRows = sql """SELECT * FROM ${tableName} ${orderBy}"""
            assertSparkDorisResultEquals(sparkRows, dorisRows)
        }

        // FT-001: Append-only table — basic INSERT
        sql """INSERT INTO t_append VALUES (1, 'alice', 95.5)"""
        sql """INSERT INTO t_append VALUES (2, 'bob', 87.0), (3, 'charlie', 92.3)"""
        order_qt_ao_basic """SELECT * FROM t_append ORDER BY id"""

        sql """INSERT INTO t_append VALUES (4, 'diana', 88.0), (5, 'eve', 91.0)"""
        // Full-column and partial-column writes with columns in non-schema order
        sql """INSERT INTO t_append (score, name, id) VALUES (93.0, 'frank', 6)"""
        sql """INSERT INTO t_append (name, id) VALUES ('grace', 7)"""
        assertTableEquals("t_append", "ORDER BY id")

        // FT-002: Partitioned append-only
        sql """INSERT INTO t_append_part VALUES (1, 'alice', 95.5, 'east'), (2, 'bob', 87.0, 'west')"""
        sql """INSERT INTO t_append_part VALUES (3, 'charlie', 92.3, 'east'), (4, 'diana', 88.0, 'north')"""
        // Keep the partition column away from its schema position in both full and partial writes
        sql """INSERT INTO t_append_part (region, score, name, id)
            VALUES ('south', 86.5, 'erin', 5)"""
        sql """INSERT INTO t_append_part (region, id) VALUES ('east', 6)"""
        order_qt_ao_part """SELECT * FROM t_append_part ORDER BY id"""
        assertTableEquals("t_append_part", "ORDER BY id")

        // Paimon partitions are implicit: writing a previously unseen partition-key
        // value creates the physical partition without an ADD PARTITION operation.
        sql """INSERT INTO t_auto_partition VALUES
            (1, 'alpha', '2026-07-01'),
            (2, 'beta', '2026-07-02'),
            (3, 'gamma', '2026-07-01')
        """
        sql """INSERT INTO t_auto_partition VALUES
            (4, 'delta', '2026-07-01'),
            (5, 'epsilon', '2026-07-03'),
            (6, 'default_partition', NULL)
        """
        order_qt_ao_auto_partition_data """
            SELECT id, name, dt FROM t_auto_partition ORDER BY id
        """
        assertTableEquals("t_auto_partition", "ORDER BY id")

        def sparkPartitions = spark_paimon """
            SELECT `partition`, record_count
            FROM paimon.${dbName}.`t_auto_partition\$partitions`
            ORDER BY `partition`
        """
        def dorisPartitions = sql """
            SELECT `partition`, record_count
            FROM t_auto_partition\$partitions
            ORDER BY `partition`
        """
        assertPaimonPartitionRecordCountsEqual(sparkPartitions, dorisPartitions)
        order_qt_ao_auto_partition_metadata """
            SELECT `partition`, record_count
            FROM t_auto_partition\$partitions
            ORDER BY `partition`
        """

        // FT-014: Empty INSERT — should succeed with 0 rows
        sql """INSERT INTO t_append_empty SELECT 1, 'test' WHERE 1 = 0"""
        sql """INSERT INTO t_append_empty (id) VALUES (1)"""
        sql """INSERT INTO t_append_empty (name, id) VALUES ('reordered', 2)"""
        order_qt_ao_empty """SELECT id, name FROM t_append_empty ORDER BY id"""
        assertTableEquals("t_append_empty", "ORDER BY id")

        // FT-043: Only omitted fields are filled from the real Paimon schema.
        sql """INSERT INTO t_append_default (id) VALUES (1)"""
        order_qt_ao_default_value """SELECT id, name FROM t_append_default ORDER BY id"""
        assertTableEquals("t_append_default", "ORDER BY id")

        // Non-empty string defaults force JNI even with Rust enabled. An integer default
        // lets both writers exercise the same NOT NULL check before default substitution.
        def originalWriter = sql("SELECT @@enable_paimon_rust_writer")[0][0]
        def snapshots = sql("SELECT COUNT(*) FROM t_append_default\$snapshots")
        try {
            sql "SET enable_paimon_rust_writer=true"
            sql "INSERT INTO t_append_int_default (id) VALUES (1)"
            def intSnapshots = sql("SELECT COUNT(*) FROM t_append_int_default\$snapshots")
            [false, true].each { rust ->
                sql "SET enable_paimon_rust_writer=${rust}"
                test {
                    sql """INSERT INTO t_append_default (name, id) VALUES (NULL, 2)"""
                    exception "RuntimeException: Cannot write null to non-null column(name)"
                }
                assertEquals(snapshots, sql("SELECT COUNT(*) FROM t_append_default\$snapshots"))

                // Both backends name the column, so the prefix must distinguish their errors.
                def prefix = rust ? "Paimon Rust write failed, SDK error code=4. " : "RuntimeException: "
                test {
                    sql """INSERT INTO t_append_int_default (score, id) VALUES (NULL, 2)"""
                    exception "${prefix}Cannot write null to non-null column(score)"
                }
                assertEquals(intSnapshots, sql("SELECT COUNT(*) FROM t_append_int_default\$snapshots"))
            }
            order_qt_ao_int_default_after_explicit_null """
                SELECT id, score FROM t_append_int_default ORDER BY id
            """
        } finally {
            sql "SET enable_paimon_rust_writer=${originalWriter}"
        }
        order_qt_ao_default_after_explicit_null """
            SELECT id, name FROM t_append_default ORDER BY id
        """

        // Doris rejects an omitted NOT NULL field without a default during
        // INSERT analysis, before the row reaches the Paimon writer.
        test {
            sql """INSERT INTO t_append_required (id) VALUES (1)"""
            exception "Column has no default value, column=name"
        }

        // A defaulted partition field uses the schema default as its logical and
        // physical partition value instead of the configured null-partition name.
        sql """INSERT INTO t_partition_default (name, id) VALUES ('omitted-partition', 1)"""
        order_qt_ao_partition_default_data """
            SELECT id, name, dt FROM t_partition_default ORDER BY id
        """
        assertTableEquals("t_partition_default", "ORDER BY id")
        def sparkDefaultPartitions = spark_paimon """
            SELECT `partition`, record_count
            FROM paimon.${dbName}.`t_partition_default\$partitions`
            ORDER BY `partition`
        """
        def dorisDefaultPartitions = sql """
            SELECT `partition`, record_count
            FROM t_partition_default\$partitions
            ORDER BY `partition`
        """
        assertPaimonPartitionRecordCountsEqual(sparkDefaultPartitions, dorisDefaultPartitions)
        order_qt_ao_partition_default_metadata """
            SELECT `partition`, record_count
            FROM t_partition_default\$partitions
            ORDER BY `partition`
        """
        test {
            sql """INSERT INTO t_partition_default (id, name, dt)
                VALUES (2, 'explicit-null-partition', NULL)"""
            exception "Cannot write null to non-null column(dt)"
        }

        // FT-044: Duplicate target columns are rejected case-insensitively.
        test {
            sql """INSERT INTO t_append (id, ID) VALUES (8, 9)"""
            exception "Column 'ID' specified twice"
        }

        // Pin JNI so enabling Rust for this table cannot bypass Java's short zone ID handling.
        def originalZone = sql("SELECT @@time_zone")[0][0]
        try {
            sql "SET enable_paimon_rust_writer=false"
            sql "SET time_zone='JST'"
            sql "INSERT INTO t_append_time_zone VALUES (1, 'alice')"
        } finally {
            sql "SET time_zone='${originalZone}'"
            sql "SET enable_paimon_rust_writer=${originalWriter}"
        }
        assertTableEquals("t_append_time_zone", "ORDER BY id")
    } finally {
        sql """drop catalog if exists ${catalogName}"""
    }
}
