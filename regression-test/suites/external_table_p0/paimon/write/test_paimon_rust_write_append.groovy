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

import org.apache.doris.regression.action.ProfileAction
import org.apache.doris.regression.util.Http

suite("test_paimon_rust_write_append", "p0,external,paimon,nonConcurrent") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        logger.info("disable paimon test.")
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")

    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.test_paimon_rust_write_db;
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_append;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_append (
            id BIGINT, payload STRING, amount DECIMAL(18, 2), event_date DATE
        ) USING paimon
        TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_partitioned;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_partitioned (
            id BIGINT, region STRING
        ) USING paimon PARTITIONED BY (region)
        TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_required;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_required (
            id BIGINT NOT NULL, payload STRING NOT NULL, pt STRING NOT NULL
        ) USING paimon PARTITIONED BY (pt)
        TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_defaults;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_defaults (
            id BIGINT, value INT DEFAULT 42
        ) USING paimon
        TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_tracking;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_tracking (
            id BIGINT, payload STRING
        ) USING paimon TBLPROPERTIES (
            'bucket' = '-1', 'file.format' = 'parquet', 'row-tracking.enabled' = 'true');
    """
    sql "DROP CATALOG IF EXISTS test_paimon_rust_write_catalog"
    sql """
        CREATE CATALOG test_paimon_rust_write_catalog PROPERTIES (
            'type' = 'paimon',
            'paimon.catalog.type' = 'filesystem',
            'warehouse' = 's3://warehouse/wh',
            's3.endpoint' = 'http://${externalEnvIp}:${minioPort}',
            's3.region' = 'us-east-1',
            's3.access_key' = 'admin',
            's3.secret_key' = 'password',
            'use_path_style' = 'true'
        )
    """
    sql "SWITCH test_paimon_rust_write_catalog"
    sql "USE test_paimon_rust_write_db"
    def originalRustWriter = sql "SELECT @@enable_paimon_rust_writer"
    def originalJniScanner = sql "SELECT @@force_jni_scanner"
    def originalParallelism = sql "SELECT @@parallel_pipeline_task_num"
    def originalProfile = sql "SELECT @@enable_profile"
    def profiles = new ProfileAction(context)
    def checkWriter = { String backend, String reason, List counters ->
        String queryId = sql("SELECT last_query_id()")[0][0].toString()
        def required = ["PaimonWriteBackend: ${backend}".toString(),
                        "PaimonWriterSelectionReason: ${reason}".toString(),
                        "PaimonTableMetadata: Thrift table descriptor",
                        "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"]
        required.addAll(counters)
        profiles.getProfile(queryId, required)
    }
    try {
        sql "SET enable_profile=true"
        // Leave room under the BE-wide Rust writer admission cap.
        sql "SET parallel_pipeline_task_num = 4"
        sql "SET force_jni_scanner = true"
        sql "SET enable_paimon_rust_writer = false"
        sql "INSERT INTO t_append SELECT 0, 'java', 1.25, DATE '2026-01-01'"
        checkWriter("Java JNI", "rust_writer_disabled", ["NativePageMemoryPeak"])
        sql "SET enable_paimon_rust_writer = true"
        // INSERT SELECT produces a Profile; INSERT VALUES does not.
        sql """INSERT INTO t_append
            SELECT 1, 'rust', -2.50, DATE '2026-02-02'
            UNION ALL SELECT 2, NULL, NULL, NULL"""
        checkWriter("Rust FFI", "supported_append", ["InputRows", "RustWriteTime"])
        // Row tracking needs Java to assign stable row IDs even when Rust is the default writer.
        sql "INSERT INTO t_tracking SELECT 1, 'tracked' UNION ALL SELECT 2, CAST(NULL AS STRING)"
        checkWriter("Java JNI", "table_option:row-tracking.enabled", [])
        order_qt_tracking_fallback_insert "SELECT id, payload FROM t_tracking ORDER BY id"
        qt_tracking_fallback_unique_ids """SELECT COUNT(*), COUNT(DISTINCT _ROW_ID)
                FROM t_tracking\$row_tracking"""
        assertSparkDorisResultEquals(
                spark_paimon("SELECT id, payload FROM paimon.test_paimon_rust_write_db.t_tracking ORDER BY id"),
                sql("SELECT id, payload FROM t_tracking ORDER BY id"))
        sql "INSERT OVERWRITE TABLE t_tracking SELECT 3, 'replacement'"
        checkWriter("Java JNI", "table_option:row-tracking.enabled", [])
        order_qt_tracking_fallback_overwrite "SELECT id, payload FROM t_tracking ORDER BY id"
        qt_tracking_fallback_overwrite_ids """SELECT COUNT(*), COUNT(DISTINCT _ROW_ID)
                FROM t_tracking\$row_tracking"""
        assertSparkDorisResultEquals(
                spark_paimon("SELECT id, payload FROM paimon.test_paimon_rust_write_db.t_tracking ORDER BY id"),
                sql("SELECT id, payload FROM t_tracking ORDER BY id"))
        // One writer must flush while its cumulative input exceeds the 64 MiB budget.
        // Repeated strings keep encoded Parquet small, so raw input must trigger flush.
        sql "SET parallel_pipeline_task_num = 1"
        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 67108864]) {
            sql """
                INSERT INTO t_append
                SELECT number + 10, repeat('x', 4096),
                    CAST(number AS DECIMAL(18, 2)), DATE '2026-03-03'
                FROM numbers("number" = "20000")
            """
            checkWriter("Rust FFI", "supported_append", ["InputBatches", "InputRows", "RustWriteTime",
                    "QueryReservedBytes: 0", "ArrowBufferBytes: 0", "MemoryAccounting"])
        }
        sql "SET parallel_pipeline_task_num = 4"
        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 1]) {
            test {
                sql "INSERT INTO t_append VALUES (4, 'over-budget', 0.00, DATE '2026-01-01')"
                exception "exceeds writer budget 1"
            }
        }
        // Failed input must not change the committed snapshot. Read Rust output
        // through Java in both Doris and Spark, together with the earlier JNI file.
        qt_append_summary """SELECT COUNT(*), SUM(id), SUM(amount), SUM(length(payload))
            FROM t_append"""
        order_qt_append_rows "SELECT * FROM t_append WHERE id < 10"
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT COUNT(*), SUM(id), SUM(amount), SUM(length(payload))
                    FROM paimon.test_paimon_rust_write_db.t_append"""),
                sql("SELECT COUNT(*), SUM(id), SUM(amount), SUM(length(payload)) FROM t_append"))
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT * FROM paimon.test_paimon_rust_write_db.t_append
                    WHERE id < 10 ORDER BY id"""),
                sql("SELECT * FROM t_append WHERE id < 10 ORDER BY id"))

        // Wide rows must fit the writer budget, rather than a fixed 1 MiB row cap.
        // The second row is wider than the normal 8 MiB Arrow batch target.
        sql """INSERT INTO t_append
            SELECT 3, repeat('x', 1048576), 0.00, DATE '2026-01-01'
            UNION ALL SELECT 5, repeat('y', 9437184), 1.00, DATE '2026-01-02'"""
        checkWriter("Rust FFI", "supported_append", ["InputRows", "RustWriteTime",
                "QueryReservedBytes: 0", "ArrowBufferBytes: 0"])
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT id, length(payload), md5(payload), amount, event_date
                    FROM paimon.test_paimon_rust_write_db.t_append WHERE id IN (3, 5) ORDER BY id"""),
                sql("""SELECT id, length(payload), md5(payload), amount, event_date
                    FROM t_append WHERE id IN (3, 5) ORDER BY id"""))

        // Partitioned append writes use the same Rust writer and Java commit protocol.
        sql "INSERT INTO t_partitioned SELECT 1, 'east' UNION ALL SELECT 2, 'west'"
        checkWriter("Rust FFI", "supported_append", ["InputRows", "RustWriteTime"])
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT * FROM paimon.test_paimon_rust_write_db.t_partitioned
                    ORDER BY id"""),
                sql("SELECT * FROM t_partitioned ORDER BY id"))

        // A rejected Rust write must publish neither its valid rows nor a snapshot.
        // A subsequent valid statement must still be able to write.
        sql "INSERT INTO t_required SELECT 1, 'baseline', 'p0'"
        checkWriter("Rust FFI", "supported_append", [])
        qt_required_before "SELECT COUNT(*), MIN(id), MAX(id) FROM t_required"
        qt_required_snapshots_before "SELECT COUNT(*) FROM t_required\$snapshots"
        test {
            sql "INSERT INTO t_required VALUES (2, 'valid', 'p1'), (3, NULL, 'p2')"
            exception "Paimon Rust write failed, SDK error code=4"
        }
        test {
            sql "INSERT INTO t_required VALUES (2, 'valid', 'p1'), (3, 'invalid_partition', NULL)"
            exception "Paimon Rust write failed, SDK error code=4"
        }
        qt_required_after "SELECT COUNT(*), MIN(id), MAX(id) FROM t_required"
        qt_required_snapshots_after "SELECT COUNT(*) FROM t_required\$snapshots"
        sql "INSERT INTO t_required VALUES (2, 'recovered', 'p1')"
        order_qt_required_recovered "SELECT * FROM t_required ORDER BY id"
        assertSparkDorisResultEquals(
                spark_paimon("SELECT * FROM paimon.test_paimon_rust_write_db.t_required ORDER BY id"),
                sql("SELECT * FROM t_required ORDER BY id"))

        // Java applies schema defaults even to explicit NULLs. These tables must
        // select JNI while the Rust file-store writer lacks that behavior.
        sql "INSERT INTO t_defaults SELECT 1, CAST(NULL AS INT) UNION ALL SELECT 2, 7"
        checkWriter("Java JNI", "schema_defaults", [])
        order_qt_schema_defaults "SELECT * FROM t_defaults"
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT * FROM paimon.test_paimon_rust_write_db.t_defaults
                    ORDER BY id"""),
                sql("SELECT * FROM t_defaults ORDER BY id"))
        def hosts = [:]
        def ports = [:]
        getBackendIpHttpPort(hosts, ports)
        boolean sawMetrics = false
        ports.each { id, port ->
            String metrics = Http.GET("http://${hosts[id]}:${port}/metrics", false, false).toString()
            def active = metrics =~ /(?m)^doris_be_paimon_rust_active_writers\s+([0-9.]+)/
            if (active.find()) {
                sawMetrics = true
                assertEquals(0.0d, active.group(1).toDouble())
                def credit = metrics =~ /(?m)^doris_be_paimon_rust_fixed_memory_bytes\s+([0-9.]+)/
                assertTrue(credit.find())
                assertEquals(0.0d, credit.group(1).toDouble())
            }
        }
        assertTrue(sawMetrics)
    } finally {
        sql "SET enable_profile = ${originalProfile[0][0]}"
        sql "SET enable_paimon_rust_writer = ${originalRustWriter[0][0]}"
        sql "SET force_jni_scanner = ${originalJniScanner[0][0]}"
        sql "SET parallel_pipeline_task_num = ${originalParallelism[0][0]}"
    }
}
