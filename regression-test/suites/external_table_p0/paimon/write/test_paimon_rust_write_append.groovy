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
        ) USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_nested_index;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_nested_index (
            id INT, items ARRAY<STRUCT<a:INT,b:STRING>>, attrs MAP<STRING,INT>
        ) USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
            'file-index.bloom-filter.columns'='id');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc (id INT, v STRING)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc', 'orc.create.index'='false',
                'metadata.stats-mode'='none', 'file.compression'='none');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc_part_float;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc_part_float (id INT, p FLOAT)
        USING paimon PARTITIONED BY (p) TBLPROPERTIES
            ('bucket'='-1', 'file.format'='orc', 'orc.create.index'='false',
                'metadata.stats-mode'='none', 'file.compression'='none');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc_part_double;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc_part_double (id INT, p DOUBLE)
        USING paimon PARTITIONED BY (p) TBLPROPERTIES
            ('bucket'='-1', 'file.format'='orc', 'orc.create.index'='false',
                'metadata.stats-mode'='none', 'file.compression'='none');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc_override;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc_override (id INT, v STRING)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc',
            'file.compression'='none', 'orc.compress'='zlib');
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
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_index_types;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_index_types
            (id INT, active BOOLEAN, v DOUBLE, d DATE, ts TIMESTAMP_NTZ)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
            'file-index.bitmap.columns'='active,ts', 'file-index.bloom-filter.columns'='v,d');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_ltz;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_ltz (id INT, ts TIMESTAMP_LTZ)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_literals;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_literals
            (id INT, active BOOLEAN DEFAULT true, label STRING DEFAULT 'unset', balance BIGINT DEFAULT -9)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_orc_nested;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_orc_nested (id INT, v ARRAY<INT>)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc', 'orc.create.index'='false',
                'metadata.stats-mode'='none', 'file.compression'='none');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.t_tracking;
        CREATE TABLE paimon.test_paimon_rust_write_db.t_tracking (
            id BIGINT, payload STRING
        ) USING paimon TBLPROPERTIES (
            'bucket' = '-1', 'file.format' = 'parquet', 'row-tracking.enabled' = 'true');
    """
    def formats = [avro: "'file.compression'='snappy'", row: "'file.compression'='zstd'",
                   orc: "'orc.compress'='NONE', 'orc.create.index'='false'", parquet: "'file.compression'='snappy'"]
    formats.each { fmt, codec ->
        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.part_${fmt};
            CREATE TABLE paimon.test_paimon_rust_write_db.part_${fmt}
                (id INT NOT NULL, payload STRING NOT NULL, region STRING, shard INT)
            USING paimon PARTITIONED BY (region, shard)
            TBLPROPERTIES ('bucket'='-1', 'file.format'='${fmt}', 'metadata.stats-mode'='none', ${codec},
                'dynamic-partition-overwrite'='true', 'commit.force-compact'='false');
            DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.roll_${fmt};
            CREATE TABLE paimon.test_paimon_rust_write_db.roll_${fmt}
                (id BIGINT, payload STRING, part INT)
            USING paimon PARTITIONED BY (part)
            TBLPROPERTIES ('bucket'='-1', 'file.format'='${fmt}', 'metadata.stats-mode'='none', ${codec},
                'target-file-size'='16 kb', 'target-file-row-num'='256');
        """
    }
    ["avro", "row"].each { fmt ->
        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.test_paimon_rust_write_db.evolve_${fmt};
            CREATE TABLE paimon.test_paimon_rust_write_db.evolve_${fmt}
                (id INT, n INT, price DECIMAL(18,2), day_col DATE, at_time TIMESTAMP_NTZ,
                    tags MAP<STRING,INT>, items ARRAY<STRUCT<code:INT,label:STRING>>)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='${fmt}', 'metadata.stats-mode'='none');
        """
    }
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
    // Forwarded INSERTs report their writer profile on the leader. SELECTs stay on the connected FE.
    def writerProfiles = new ProfileAction(context, new InetSocketAddress(getMasterIp(), getMasterPort()))
    def checkWriter = { String backend, String reason, List counters ->
        String queryId = sql("SELECT last_query_id()")[0][0].toString()
        def required = ["PaimonWriteBackend: ${backend}".toString(),
                        "PaimonWriterSelectionReason: ${reason}".toString(),
                        "PaimonTableMetadata: Thrift table descriptor",
                        "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"]
        required.addAll(counters)
        writerProfiles.getProfile(queryId, required)
    }
    // Predicates can also succeed on a full scan when the writer silently omits an index.
    def checkIndex = { String table, String column, String type, int records ->
        def stats = sql """SELECT SUM(record_count), MAX(CAST(is_empty AS INT))
                FROM ${table}\$file_indexes WHERE column_name='${column}' AND index_type='${type}'"""
        assertEquals(records as long, stats[0][0] as long)
        assertEquals(0, stats[0][1] as int)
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

        def committedFiles = { name ->
            sql("SELECT file_path, record_count FROM ${name}\$files ORDER BY file_path")
        }
        def snapshots = { name -> sql("SELECT snapshot_id FROM ${name}\$snapshots ORDER BY snapshot_id") }
        def compareRows = { name, projection, expected ->
            def actual = sql("SELECT ${projection} FROM ${name} ORDER BY id")
            assertEquals(expected, actual)
            assertSparkDorisResultEquals(
                    spark_paimon("SELECT ${projection} FROM paimon.test_paimon_rust_write_db.${name} ORDER BY id"),
                    actual)
        }
        formats.keySet().each { fmt ->
            def name = "part_${fmt}"
            def columns = "id,payload,region,shard"
            // Switch writers twice so a successful Rust commit must be visible to Java and vice versa.
            sql "SET enable_paimon_rust_writer=false"
            sql """INSERT INTO ${name} SELECT 1,'seed','east',1 UNION ALL SELECT 2,'old','east',2
                    UNION ALL SELECT 3,'keep','west',1"""
            checkWriter("Java JNI", "rust_writer_disabled", [])
            sql "SET enable_paimon_rust_writer=true"
            sql """INSERT INTO ${name} (payload,id,region,shard)
                    SELECT '汉字',4,'north',1 UNION ALL SELECT '',5,NULL,2"""
            checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
            def original = [[1,"seed","east",1],[2,"old","east",2],[3,"keep","west",1],
                            [4,"汉字","north",1],[5,"",null,2]]
            compareRows(name, columns, original)
            def before = snapshots(name)
            def active = committedFiles(name)
            assertEquals([[fmt]], sql("SELECT DISTINCT file_format FROM ${name}\$files"))
            // A failed overwrite must leave all old partitions and files visible.
            test {
                sql """INSERT OVERWRITE TABLE ${name}
                        VALUES (9,'valid','east',1),(10,NULL,'west',1)"""
                exception "Paimon Rust write failed, SDK error code=4"
            }
            assertEquals(before, snapshots(name))
            assertEquals(active, committedFiles(name))
            assertEquals(original, sql("SELECT ${columns} FROM ${name} ORDER BY id"))
            sql """INSERT OVERWRITE TABLE ${name} SELECT 6,'six','east',1 UNION ALL SELECT 7,'seven','north',1"""
            checkWriter("Rust FFI", "supported_overwrite", [])
            assertEquals(before.size() + 1, snapshots(name).size())
            assertEquals(original, sql("SELECT ${columns} FROM ${name} FOR VERSION AS OF ${before.last()[0]} ORDER BY id"))
            compareRows(name, columns, [[2,"old","east",2],[3,"keep","west",1],[5,"",null,2],
                                        [6,"six","east",1],[7,"seven","north",1]])
            // A partial static spec removes both old east shards, even if the input only contains shard 3.
            sql "INSERT OVERWRITE TABLE ${name} PARTITION(region='east') SELECT 8,'eight',3"
            checkWriter("Rust FFI", "supported_overwrite", [])
            assertEquals([[8,3]], sql("SELECT id,shard FROM ${name} WHERE region='east'"))
            sql "INSERT OVERWRITE TABLE ${name} PARTITION(region='east',shard=3) SELECT 9,'empty' WHERE FALSE"
            sql "SET enable_paimon_rust_writer=false"
            sql "INSERT INTO ${name} SELECT 9,'java','west',2"
            checkWriter("Java JNI", "rust_writer_disabled", [])
            sql "SET enable_paimon_rust_writer=true"
            compareRows(name, columns, [[3,"keep","west",1],[5,"",null,2],[7,"seven","north",1],[9,"java","west",2]])
        }

        ["avro", "row"].each { fmt ->
            def name = "evolve_${fmt}"
            sql """INSERT INTO ${name}
                    SELECT 1,-7,CAST(-123.45 AS DECIMAL(18,2)),DATE '1969-12-31',
                        CAST('1969-12-31 23:59:59.123456' AS DATETIMEV2(6)),
                        map('a',1,'b',CAST(NULL AS INT)),
                        array(named_struct('code',7,'label','old'),NULL)
                    UNION ALL SELECT 2,NULL,NULL,NULL,NULL,NULL,NULL"""
            checkWriter(fmt == "avro" ? "Java JNI" : "Rust FFI",
                    fmt == "avro" ? "column_type:MAP" : "supported_append", [])
            spark_paimon_multi """
                ALTER TABLE paimon.test_paimon_rust_write_db.${name} ALTER COLUMN n TYPE BIGINT;
                ALTER TABLE paimon.test_paimon_rust_write_db.${name} ADD COLUMN extra STRING;
            """
            sql "REFRESH TABLE ${name}"
            sql """INSERT INTO ${name} (extra,n,id,tags,items)
                    SELECT 'new',4294967297,3,map('a',3),array(named_struct('code',9,'label','new'))"""
            checkWriter(fmt == "avro" ? "Java JNI" : "Rust FFI",
                    fmt == "avro" ? "column_type:MAP" : "supported_append", [])
            def evolvedProjection = """id,n,price,CAST(day_col AS STRING),CAST(at_time AS STRING),
                    CAST(map_size(tags) AS INT),
                    tags['a'],tags['b'],CAST(size(items) AS INT),
                    struct_element(items[1],'code'),
                    struct_element(items[2],'label'),extra"""
            def expected = [[1,-7L,-123.45,"1969-12-31","1969-12-31 23:59:59.123456",2,1,null,2,7,null,null],
                            [2,null,null,null,null,null,null,null,null,null,null,null],
                            [3,4294967297L,null,null,null,1,3,null,1,9,null,"new"]]
            // Raw Avro files prefer native reads even when Rust is enabled.
            try (def point = paimonRustReaderPoint("test_paimon_rust_write_catalog")) {
                [true, false].each { force ->
                    assertEquals(expected, sql("""SELECT /*+ SET_VAR(force_jni_scanner=${force},
                            enable_file_scanner_v2=true, enable_paimon_rust_reader=true) */
                            ${evolvedProjection} FROM ${name} ORDER BY id"""))
                    def queryId = sql("SELECT last_query_id()")[0][0].toString()
                    profiles.getProfile(queryId, ["FileScannerV2", "Profile Completion State: COMPLETE",
                            force ? "PaimonJniReadBatchCalls" : "PaimonRustReader"])
                }
            }
        }

        // Concurrent statements use independent JDBC connections. Disjoint key ranges make
        // lost commits, duplicate rows and cross-query buffer reuse observable.
        formats.keySet().each { fmt ->
            def name = "roll_${fmt}"
            def start = new java.util.concurrent.CyclicBarrier(2)
            def jobs = (0..1).collect { writer ->
                extraThread("paimon-${fmt}-${writer}") {
                    sql "SWITCH test_paimon_rust_write_catalog"
                    sql "USE test_paimon_rust_write_db"
                    sql "SET enable_paimon_rust_writer=true"
                    sql "SET enable_profile=true"
                    sql "SET parallel_pipeline_task_num=1"
                    sql "SET batch_size=512"
                    start.await(60, java.util.concurrent.TimeUnit.SECONDS)
                    sql """INSERT INTO ${name}
                            SELECT number+${writer * 16384},
                                   concat('payload-',cast(number+${writer * 16384} as string)),
                                   (number+${writer * 16384})%5
                            FROM numbers('number'='16384')"""
                    checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
                }
            }
            try {
                jobs.each { it.get(180, java.util.concurrent.TimeUnit.SECONDS) }
            } finally {
                jobs.findAll { !it.isDone() }.each { it.cancel(true) }
            }
            sql "REFRESH TABLE ${name}"
            assertEquals(2, snapshots(name).size())
            def rolled = committedFiles(name)
            assertTrue(rolled.size() >= 5)
            assertEquals(32768L, rolled.sum { it[1] as long })
            assertEquals([[32768L,32768L,0L,32767L]], sql("SELECT count(*),count(distinct id),min(id),max(id) FROM ${name}"))
            assertEquals([[0L]], sql("""SELECT count(*) FROM ${name}
                    WHERE payload IS NULL OR payload != concat('payload-',cast(id as string))
                       OR part IS NULL OR part != id%5"""))
        }

        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 1]) {
            formats.keySet().each { fmt ->
                def name = "roll_${fmt}"
                def before = snapshots(name)
                def active = committedFiles(name)
                test {
                    sql "INSERT OVERWRITE TABLE ${name} SELECT 40000,repeat('x',1024),0"
                    exception "exceeds writer budget 1"
                }
                assertEquals(before, snapshots(name))
                assertEquals(active, committedFiles(name))
            }
        }
        formats.keySet().each { fmt ->
            def name = "roll_${fmt}"
            sql "INSERT INTO ${name} SELECT 40000,'recovered',0"
            checkWriter("Rust FFI", "supported_append", [])
            assertEquals([[32769L,32769L,40000L]], sql("SELECT count(*),count(distinct id),max(id) FROM ${name}"))
        }

        // The concurrent case can produce many files from partitions alone. Isolate
        // rolling with one numbers() scan task, one writer and a new partition.
        def savedBatch = sql("SELECT @@batch_size")[0][0]
        def savedTasks = sql("SELECT @@parallel_pipeline_task_num")[0][0]
        try {
            sql "SET parallel_pipeline_task_num=1"
            sql "SET batch_size=512"
            formats.keySet().each { fmt ->
                def name = "roll_${fmt}"
                def before = committedFiles(name)
                sql """INSERT INTO ${name}
                        SELECT number+50000,concat('roll-',cast(number as string)),9
                        FROM numbers('number'='16384')"""
                checkWriter("Rust FFI", "supported_append", ["InputBatches"])
                def added = committedFiles(name) - before
                assertTrue(added.size() > 1)
                assertEquals(16384L, added.sum { it[1] as long })
                assertEquals([[16384L,16384L]], sql("""SELECT count(*), count(distinct id)
                        FROM ${name} WHERE part=9 AND payload=concat('roll-',cast(id-50000 as string))"""))
            }
        } finally {
            sql "SET batch_size=${savedBatch}"
            sql "SET parallel_pipeline_task_num=${savedTasks}"
        }
        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 1048576]) {
            ["avro", "row"].each { fmt ->
                def name = "roll_${fmt}"
                def before = snapshots(name)
                def files = committedFiles(name)
                test {
                    sql "INSERT INTO ${name} SELECT 70000, repeat('x',614400), 10"
                    exception "exceeds writer budget"
                }
                assertEquals(before, snapshots(name))
                assertEquals(files, committedFiles(name))
            }
        }

        // INSERT SELECT produces a Profile; INSERT VALUES does not.
        sql """INSERT INTO t_append
            SELECT 1, 'rust', -2.50, DATE '2026-02-02'
            UNION ALL SELECT 2, NULL, NULL, NULL"""
        checkWriter("Rust FFI", "supported_append", ["InputRows", "RustWriteTime"])
        // Compare each commit with the rows supplied to the writer, including null containers.
        // A missing child reads as NULL for both null and empty containers. Check the containers too.
        def nestedProjection = """id, items IS NULL, attrs IS NULL,
                struct_element(items[1],'a'), struct_element(items[1],'b'), attrs['key']"""
        def batches = []
        3.times { n ->
            def batch = """SELECT ${n} AS id, array(named_struct('a',${n},'b','item')) AS items,
                    map('key',${n}) AS attrs UNION ALL SELECT ${n + 10}, NULL, NULL"""
            batches.add(batch)
            sql "INSERT INTO t_nested ${batch}"
            checkWriter("Rust FFI", "supported_append", ["InputRows", "RustWriteTime"])
            sql "INSERT INTO t_nested_index ${batch}"
            checkWriter("Java JNI", "table_option:file-index.bloom-filter.columns", ["NativePageMemoryPeak"])
            checkIndex("t_nested_index", "id", "bloom-filter", 2 * batches.size())
            def source = batches.join(" UNION ALL ")
            assertEquals(sql("SELECT ${nestedProjection} FROM (${source}) src ORDER BY id"),
                    sql("SELECT ${nestedProjection} FROM t_nested ORDER BY id"))
        }
        def nestedRows = sql("SELECT ${nestedProjection} FROM t_nested ORDER BY id")
        assertEquals(nestedRows.findAll { it[0] in [1, 11] },
                sql("SELECT ${nestedProjection} FROM t_nested WHERE id IN (1,11) ORDER BY id"))
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT id, items IS NULL, attrs IS NULL,
                        get(items, 0).a, get(items, 0).b, attrs['key']
                        FROM paimon.test_paimon_rust_write_db.t_nested ORDER BY id"""), nestedRows)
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
        assertEquals(nestedRows, sql("SELECT ${nestedProjection} FROM t_nested ORDER BY id"))
        def replacementRows = """
            SELECT 7 AS id, array(named_struct('a',7,'b',CAST(NULL AS STRING))) AS items,
                   map('key',CAST(NULL AS INT)) AS attrs
            UNION ALL SELECT 8, array(), map()"""
        // Compare the same projection before and after the write so both size columns retain JDBC BIGINT types.
        // A NULL lookup alone cannot distinguish a missing key or a NULL struct from a NULL value.
        def projection = """id, array_size(items), map_size(attrs), struct_element(items[1],'a'),
                struct_element(items[1],'b'), CAST(map_contains_key(attrs,'key') AS INT), attrs['key']"""
        def expectedRows = sql("SELECT ${projection} FROM (${replacementRows}) src ORDER BY id")
        sql "INSERT OVERWRITE TABLE t_nested ${replacementRows}"
        checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
        sql "INSERT OVERWRITE TABLE t_nested_index ${replacementRows}"
        checkWriter("Java JNI", "table_option:file-index.bloom-filter.columns", ["NativePageMemoryPeak"])
        checkIndex("t_nested_index", "id", "bloom-filter", 2)
        def replaced = sql("SELECT ${projection} FROM t_nested ORDER BY id")
        assertEquals(expectedRows, replaced)
        // Spark ANSI mode throws on items[0] for an empty array. get returns NULL like Doris.
        assertSparkDorisResultEquals(spark_paimon("""SELECT id, size(items), size(attrs), get(items, 0).a,
                get(items, 0).b, CAST(map_contains_key(attrs,'key') AS INT), attrs['key']
                FROM paimon.test_paimon_rust_write_db.t_nested ORDER BY id"""), replaced)

        // Compare the fallback for a string default with an explicitly selected Java writer.
        def literalRows = """SELECT 1 AS id, CAST(NULL AS BOOLEAN) AS active, CAST(NULL AS STRING) AS label,
                CAST(NULL AS BIGINT) AS balance UNION ALL SELECT 2, false, '', 0"""
        sql "SET enable_paimon_rust_writer=false"
        sql "INSERT INTO t_literals SELECT -id, active, label, balance FROM (${literalRows}) src"
        checkWriter("Java JNI", "rust_writer_disabled", [])
        sql "SET enable_paimon_rust_writer=true"
        sql "INSERT INTO t_literals ${literalRows}"
        checkWriter("Java JNI", "schema_defaults", ["NativePageMemoryPeak"])
        def literalProjection = "CAST(active AS INT), label, balance"
        // This control is independent of the table defaults.
        def expectedLiterals = sql """SELECT active, label, balance FROM (
                SELECT 1 AS active, 'unset' AS label, CAST(-9 AS BIGINT) AS balance
                UNION ALL SELECT 0, '', 0) src ORDER BY active DESC"""
        assertEquals(expectedLiterals,
                sql("SELECT ${literalProjection} FROM t_literals WHERE id > 0 ORDER BY id"))
        assertEquals(sql("SELECT ABS(id), ${literalProjection} FROM t_literals WHERE id < 0 ORDER BY id DESC"),
                sql("SELECT ABS(id), ${literalProjection} FROM t_literals WHERE id > 0 ORDER BY id"))
        assertSparkDorisResultEquals(spark_paimon("""SELECT id, CAST(active AS INT), label, balance
                FROM paimon.test_paimon_rust_write_db.t_literals ORDER BY id"""),
                sql("SELECT id, ${literalProjection} FROM t_literals ORDER BY id"))

        sql "SET time_zone='+00:00'"
        def utcRows = """SELECT 1 AS id, CAST('1969-12-31 23:59:59.999999' AS DATETIMEV2(6)) AS ts
                UNION ALL SELECT 2, CAST('1970-01-01 00:00:00.000001' AS DATETIMEV2(6))
                UNION ALL SELECT 3, NULL"""
        sql "INSERT INTO t_ltz ${utcRows}"
        checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
        // Compare signed instants independently of the Spark session's display time zone.
        assertSparkDorisResultEquals(spark_paimon("""SELECT unix_micros(ts)
                FROM paimon.test_paimon_rust_write_db.t_ltz ORDER BY id"""),
                sql("""SELECT microseconds_diff(ts, CAST('1970-01-01' AS DATETIMEV2(6)))
                        FROM (${utcRows}) src ORDER BY id"""))
        sql "SET time_zone='+08:00'"
        assertEquals(sql("SELECT CAST(CAST(hours_add(ts, 8) AS DATETIMEV2(6)) AS STRING) FROM (${utcRows}) src ORDER BY id"),
                sql("SELECT CAST(CAST(ts AS DATETIMEV2(6)) AS STRING) FROM t_ltz ORDER BY id"))
        sql "SET time_zone='${originalTimeZone}'"

        // INSERT ... VALUES skips profile collection even when enable_profile is set.
        sql """INSERT INTO t_index_types
            SELECT 1, true, CAST(0.5 AS DOUBLE), DATE '1969-12-31',
                   CAST('1969-12-31 23:59:59.999999' AS DATETIMEV2(6))
            UNION ALL
            SELECT 2, false, CAST(-1.5 AS DOUBLE), DATE '2020-02-02', CAST(NULL AS DATETIMEV2(6))"""
        checkWriter("Java JNI", "table_option:file-index.", ["NativePageMemoryPeak"])
        ["active", "ts"].each { checkIndex("t_index_types", it, "bitmap", 2) }
        ["v", "d"].each { checkIndex("t_index_types", it, "bloom-filter", 2) }
        assertEquals([[1]], sql("""SELECT id FROM t_index_types WHERE active AND v=0.5
            AND d='1969-12-31' AND ts='1969-12-31 23:59:59.999999'"""))
        assertEquals([[2]], sql("SELECT id FROM t_index_types WHERE ts IS NULL AND v=-1.5"))

        def indexedRows = ["SELECT 1 AS id, 'a' AS category UNION ALL SELECT 2,'b' UNION ALL SELECT 3,NULL",
                           "SELECT 4,'a'"]
        indexedRows.eachWithIndex { batch, i ->
            sql "INSERT INTO t_indexed ${batch}"
            checkWriter("Java JNI", "table_option:file-index.bitmap.columns", ["NativePageMemoryPeak"])
            checkIndex("t_indexed", "category", "bitmap", 3 + i)
        }
        def indexedSource = indexedRows.join(" UNION ALL ")
        ["category='a'", "category IS NULL", "category='missing'"].each { filter ->
            def ids = sql("SELECT id FROM t_indexed WHERE ${filter} ORDER BY id")
            assertEquals(sql("SELECT id FROM (${indexedSource}) src WHERE ${filter} ORDER BY id"), ids)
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
        def evolvedRows = "SELECT 7, 'new'"
        sql "INSERT OVERWRITE TABLE t_evolved ${evolvedRows}"
        checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
        assertEquals(sql(evolvedRows), sql("SELECT * FROM t_evolved ORDER BY id"))
        def replacementIds = sql("SELECT _ROW_ID FROM t_evolved\$row_tracking")
        assertEquals(1, replacementIds.size())
        assertNotNull(replacementIds[0][0])
        assertTrue(replacementIds[0][0] > previousIds.max())
        def orcNested = "SELECT 1 AS id, array(11,22) AS v"
        sql "INSERT INTO t_orc_nested ${orcNested}"
        // Uncompressed ORC passes the format check before the writer rejects the array column.
        checkWriter("Java JNI", "column_type:ARRAY", [])
        assertEquals(sql("SELECT v[2] FROM (${orcNested}) src"), sql("SELECT v[2] FROM t_orc_nested"))
        def orcRows = "SELECT 1 AS id, 'first' AS v UNION ALL SELECT 2, CAST(NULL AS STRING)"
        ["t_orc", "t_orc_zstd", "t_orc_override"].each { table ->
            sql "INSERT INTO ${table} ${orcRows}"
            if (table == "t_orc") {
                checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
            } else {
                checkWriter("Java JNI", "file_format", [])
            }
            def result = sql("SELECT * FROM ${table} ORDER BY id")
            assertEquals(sql("SELECT * FROM (${orcRows}) src ORDER BY id"), result)
            assertSparkDorisResultEquals(
                    spark_paimon("SELECT * FROM paimon.test_paimon_rust_write_db.${table} ORDER BY id"), result)
        }
        ["FLOAT", "DOUBLE"].each { type ->
            def name = "t_orc_part_${type.toLowerCase()}"
            sql "INSERT INTO ${name} SELECT 1, CAST(0.1 AS ${type})"
            checkWriter("Rust FFI", "supported_append", ["RustWriteTime"])
            def rows = sql("SELECT id FROM ${name} WHERE p=CAST(0.1 AS ${type})")
            assertEquals(sql("SELECT 1"), rows)
            assertSparkDorisResultEquals(spark_paimon("""SELECT id FROM paimon.test_paimon_rust_write_db.${name}
                    WHERE p=CAST(0.1 AS ${type})"""), rows)
        }
        def orcReplacement = "SELECT 3, 'new'"
        sql "INSERT OVERWRITE TABLE t_orc ${orcReplacement}"
        checkWriter("Rust FFI", "supported_overwrite", ["RustWriteTime"])
        assertEquals(sql(orcReplacement), sql("SELECT * FROM t_orc ORDER BY id"))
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
            def verifyRemote = { String reason ->
                if (scheme == "hdfs") {
                    // Native HDFS cannot select the same effective user as the JNI writer.
                    checkWriter("Java JNI", "unsupported_filesystem", [])
                } else {
                    checkWriter("Rust FFI", reason, ["RustWriteTime"])
                }
            }
            // Reuse one namespace per cluster so a failed write remains inspectable until its next run.
            def cluster = UUID.nameUUIDFromBytes(context.config.jdbcUrl.bytes).toString().replace("-", "")
            def db = "rust_write_${scheme}_${cluster}"
            sql "DROP CATALOG IF EXISTS ${name}"
            sql ddl
            try {
                sql "SWITCH ${name}"
                sql "CREATE DATABASE IF NOT EXISTS ${db}"
                sql "USE ${db}"
                sql "DROP TABLE IF EXISTS t_remote"
                sql """CREATE TABLE t_remote (id INT, v STRING) ENGINE=paimon
                        PROPERTIES ('bucket'='-1', 'file.format'='parquet')"""
                def batch = "SELECT 1 AS id, 'one' AS v UNION ALL SELECT 2, NULL"
                sql "INSERT INTO t_remote ${batch}"
                verifyRemote("supported_append")
                assertEquals(sql("SELECT * FROM (${batch}) src ORDER BY id"), sql("SELECT * FROM t_remote ORDER BY id"))
                def replacement = "SELECT 3, 'three'"
                sql "INSERT OVERWRITE TABLE t_remote ${replacement}"
                verifyRemote("supported_overwrite")
                assertEquals(sql(replacement), sql("SELECT * FROM t_remote ORDER BY id"))
            } finally {
                sql "SWITCH test_paimon_rust_write_catalog"
                sql "USE test_paimon_rust_write_db"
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
