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
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_nested;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_nested (
            id INT, items ARRAY<STRUCT<a:INT,b:STRING>>, attrs MAP<STRING,INT>
        ) USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
            'file-index.bloom-filter.columns'='id');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc (id INT, v STRING)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc', 'file.compression'='none');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc_zstd;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc_zstd (id INT, v STRING)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc', 'file.compression'='zstd');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_evolved;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_evolved (id INT, v STRING)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
            'row-tracking.enabled'='true', 'data-evolution.enabled'='true');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_indexed;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_indexed (id INT, category STRING)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
            'file-index.bitmap.columns'='category');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_ltz;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_ltz (id INT, ts TIMESTAMP_LTZ)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_literals;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_literals
            (id INT, active BOOLEAN DEFAULT true, label STRING DEFAULT 'unset', balance BIGINT DEFAULT -9)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc_nested;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc_nested (id INT, v ARRAY<INT>)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc', 'file.compression'='none');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_tracking;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_tracking (
            id BIGINT, payload STRING
        ) USING paimon TBLPROPERTIES (
            'bucket' = '-1', 'file.format' = 'parquet', 'row-tracking.enabled' = 'true');
    """
    sql "DROP CATALOG IF EXISTS test_paimon_rust_write_catalog"
    String catalogSql = """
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
    sql catalogSql
    sql "SWITCH test_paimon_rust_write_catalog"
    sql "USE test_paimon_rust_write_db"
    def originalTimeZone = sql("SELECT @@time_zone")[0][0]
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
        // Read each snapshot through JNI and Spark, including nullable children and repeated writers.
        3.times { n ->
            sql """INSERT INTO t_nested
                    SELECT ${n}, array(named_struct('a',${n},'b','item')), map('key',${n})
                    UNION ALL SELECT ${n + 10}, NULL, NULL"""
            checkWriter("Rust FFI", "supported_append", ["InputRows", "RustWriteTime"])
        }
        def nested = sql """SELECT id, struct_element(items[1],'a'), struct_element(items[1],'b'),
                attrs['key'] FROM t_nested WHERE id IN (1,11) ORDER BY id"""
        assertEquals([[1,1,"item",1],[11,null,null,null]], nested)
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT id, items[0].a, items[0].b, attrs['key']
                        FROM paimon.test_paimon_rust_write_db.t_nested ORDER BY id"""),
                sql("""SELECT id, struct_element(items[1],'a'), struct_element(items[1],'b'),
                        attrs['key'] FROM t_nested ORDER BY id"""))
        // Fail before commit and then replace the same nested table with empty and nullable children.
        def nestedSnapshots = sql("SELECT COUNT(*) FROM t_nested\$snapshots")
        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 1]) {
            test {
                sql """INSERT OVERWRITE TABLE t_nested
                    SELECT 99, array(named_struct('a',99,'b','discard')), map('key',99)"""
                exception "exceeds writer budget 1"
            }
        }
        assertEquals(nestedSnapshots, sql("SELECT COUNT(*) FROM t_nested\$snapshots"))
        assertEquals(6L, sql("SELECT COUNT(*) FROM t_nested")[0][0] as long)
        def replacementRows = """
            SELECT 7 AS id, array(named_struct('a',7,'b',CAST(NULL AS STRING))) AS items,
                   map('key',CAST(NULL AS INT)) AS attrs
            UNION ALL SELECT 8, array(), map()"""
        // Compare the same projection before and after the write so both size columns retain JDBC BIGINT types.
        def projection = "id, array_size(items), map_size(attrs), struct_element(items[1],'b'), attrs['key']"
        def expectedRows = sql("SELECT ${projection} FROM (${replacementRows}) src ORDER BY id")
        sql "INSERT OVERWRITE TABLE t_nested ${replacementRows}"
        checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
        def replaced = sql("SELECT ${projection} FROM t_nested ORDER BY id")
        assertEquals(expectedRows, replaced)
        assertSparkDorisResultEquals(spark_paimon("""SELECT id, size(items), size(attrs), items[0].b, attrs['key']
                FROM paimon.test_paimon_rust_write_db.t_nested ORDER BY id"""), replaced)

        sql """INSERT INTO t_literals SELECT 1, CAST(NULL AS BOOLEAN), CAST(NULL AS STRING), CAST(NULL AS BIGINT)
            UNION ALL SELECT 2, false, '', 0"""
        checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
        def literals = sql("SELECT id, CAST(active AS INT), label, balance FROM t_literals ORDER BY id")
        assertEquals([[1,1,"unset",-9L],[2,0,"",0L]], literals)
        assertSparkDorisResultEquals(spark_paimon("""SELECT id, CAST(active AS INT), label, balance
                FROM paimon.test_paimon_rust_write_db.t_literals ORDER BY id"""), literals)

        sql "SET time_zone='+00:00'"
        sql """INSERT INTO t_ltz SELECT 1, CAST('1969-12-31 23:59:59.999999' AS DATETIMEV2(6))
                UNION ALL SELECT 2, CAST('1970-01-01 00:00:00.000001' AS DATETIMEV2(6))
                UNION ALL SELECT 3, NULL"""
        checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
        assertEquals([[-1L],[1L],[null]], spark_paimon("""SELECT unix_micros(ts)
                FROM paimon.test_paimon_rust_write_db.t_ltz ORDER BY id"""))
        sql "SET time_zone='+08:00'"
        assertEquals([["1970-01-01 07:59:59.999999"],["1970-01-01 08:00:00.000001"],[null]],
                sql("SELECT CAST(CAST(ts AS DATETIMEV2(6)) AS STRING) FROM t_ltz ORDER BY id"))
        sql "SET time_zone='${originalTimeZone}'"

        sql "INSERT INTO t_indexed SELECT 1,'a' UNION ALL SELECT 2,'b' UNION ALL SELECT 3,NULL"
        checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
        sql "INSERT INTO t_indexed SELECT 4,'a'"
        checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
        ["category='a'": [[1],[4]], "category IS NULL": [[3]], "category='missing'": []].each { filter, expected ->
            def ids = sql("SELECT id FROM t_indexed WHERE ${filter} ORDER BY id")
            assertEquals(expected, ids)
            assertSparkDorisResultEquals(spark_paimon("""SELECT id FROM paimon.test_paimon_rust_write_db.t_indexed
                    WHERE ${filter} ORDER BY id"""), ids)
        }

        // Row IDs must stay unique and existing assignments must survive subsequent commits.
        def previousIds = []
        3.times { n ->
            sql "INSERT INTO t_evolved SELECT ${n}, 'row-${n}'"
            checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
            def ids = sql("SELECT _ROW_ID FROM t_evolved\$row_tracking ORDER BY id").collect { it[0] }
            assertEquals(previousIds, ids.take(n))
            assertFalse(ids.contains(null))
            assertEquals(n + 1, ids.toSet().size())
            previousIds = ids
        }
        assertSparkDorisResultEquals(spark_paimon("SELECT * FROM paimon.test_paimon_rust_write_db.t_evolved ORDER BY id"),
                sql("SELECT * FROM t_evolved ORDER BY id"))
        sql "INSERT OVERWRITE TABLE t_evolved SELECT 7, 'new'"
        checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
        assertEquals([[7,"new"]], sql("SELECT * FROM t_evolved"))
        sql "INSERT INTO t_orc_nested SELECT 1, array(11,22)"
        // Uncompressed ORC passes the format check before the writer rejects the array column.
        checkWriter("Java JNI", "column_type:ARRAY", [])
        assertEquals([[22]], sql("SELECT v[2] FROM t_orc_nested"))
        ["t_orc", "t_orc_zstd"].each { table ->
            sql "INSERT INTO ${table} SELECT 1, 'first' UNION ALL SELECT 2, CAST(NULL AS STRING)"
            if (table == "t_orc") {
                checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
            } else {
                checkWriter("Java JNI", "file_format", [])
            }
            def result = sql("SELECT * FROM ${table} ORDER BY id")
            assertEquals([[1,"first"],[2,null]], result)
            assertSparkDorisResultEquals(
                    spark_paimon("SELECT * FROM paimon.test_paimon_rust_write_db.${table} ORDER BY id"), result)
        }
        sql "INSERT OVERWRITE TABLE t_orc SELECT 3, 'new'"
        checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
        assertEquals([[3,"new"]], sql("SELECT * FROM t_orc"))
        // Java assigns row IDs when it publishes the prepared files.
        sql "INSERT INTO t_tracking SELECT 1, 'tracked' UNION ALL SELECT 2, CAST(NULL AS STRING)"
        checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
        order_qt_tracking_fallback_insert "SELECT id, payload FROM t_tracking ORDER BY id"
        qt_tracking_fallback_unique_ids """SELECT COUNT(*), COUNT(DISTINCT _ROW_ID)
                FROM t_tracking\$row_tracking"""
        assertSparkDorisResultEquals(
                spark_paimon("SELECT id, payload FROM paimon.test_paimon_rust_write_db.t_tracking ORDER BY id"),
                sql("SELECT id, payload FROM t_tracking ORDER BY id"))
        sql "INSERT OVERWRITE TABLE t_tracking SELECT 3, 'replacement'"
        checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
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

        // Explicit NULLs must receive the schema default before commit.
        sql "INSERT INTO t_defaults SELECT 1, CAST(NULL AS INT) UNION ALL SELECT 2, 7"
        checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
        order_qt_schema_defaults "SELECT * FROM t_defaults"
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT * FROM paimon.test_paimon_rust_write_db.t_defaults
                    ORDER BY id"""),
                sql("SELECT * FROM t_defaults ORDER BY id"))
        // A different URI scheme can change the writer even for an identical table.
        def checkStorage = { String scheme, String ddl ->
            def name = "test_paimon_rust_${scheme}"
            def db = "rust_write_" + UUID.randomUUID().toString().replace("-", "")
            sql "DROP CATALOG IF EXISTS ${name}"
            sql ddl
            try {
                sql "SWITCH ${name}"
                sql "CREATE DATABASE ${db}"
                sql "USE ${db}"
                sql """CREATE TABLE t_remote (id INT, v STRING) ENGINE=paimon
                        PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
                sql "INSERT INTO t_remote SELECT 1, 'one' UNION ALL SELECT 2, NULL"
                checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
                assertEquals([[1,"one"],[2,null]], sql("SELECT * FROM t_remote ORDER BY id"))
                sql "INSERT OVERWRITE TABLE t_remote SELECT 3, 'three'"
                checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
                assertEquals([[3,"three"]], sql("SELECT * FROM t_remote"))
            } finally {
                sql "SWITCH test_paimon_rust_write_catalog"
                sql "USE test_paimon_rust_write_db"
                sql "DROP DATABASE IF EXISTS ${name}.${db} FORCE"
                sql "DROP CATALOG IF EXISTS ${name}"
            }
        }
        checkStorage("s3a", catalogSql.replace("test_paimon_rust_write_catalog", "test_paimon_rust_s3a")
                .replace("s3://", "s3a://"))
        def conf = context.config.otherConfigs
        if (conf.get("hive2HdfsPort")) {
            checkStorage("hdfs", """CREATE CATALOG test_paimon_rust_hdfs PROPERTIES (
                'type'='paimon', 'paimon.catalog.type'='filesystem',
                'warehouse'='hdfs://${externalEnvIp}:${conf.get("hive2HdfsPort")}/user/doris/paimon_rust')""")
        }
        if (["aliYunBucket", "aliYunEndpoint", "aliYunAk", "aliYunSk"].every { conf.get(it) }) {
            checkStorage("oss", """CREATE CATALOG test_paimon_rust_oss PROPERTIES (
                'type'='paimon', 'paimon.catalog.type'='filesystem',
                'warehouse'='oss://${conf.get("aliYunBucket")}/regression/paimon_rust',
                'oss.endpoint'='${conf.get("aliYunEndpoint")}', 'oss.access_key'='${conf.get("aliYunAk")}',
                'oss.secret_key'='${conf.get("aliYunSk")}')""")
        }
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
        sql "SET time_zone='${originalTimeZone}'"
        sql "SET enable_profile = ${originalProfile[0][0]}"
        sql "SET enable_paimon_rust_writer = ${originalRustWriter[0][0]}"
        sql "SET force_jni_scanner = ${originalJniScanner[0][0]}"
        sql "SET parallel_pipeline_task_num = ${originalParallelism[0][0]}"
    }
}
