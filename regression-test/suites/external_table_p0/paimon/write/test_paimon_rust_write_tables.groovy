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
import org.apache.doris.regression.action.ProfileAction

suite("test_paimon_rust_write_tables", "p0,external,paimon,nonConcurrent") {
    if (!context.config.otherConfigs.get("enablePaimonTest")?.equalsIgnoreCase("true")) {
        return
    }
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    spark_paimon_multi """
        CREATE DATABASE IF NOT EXISTS paimon.test_paimon_rust_tables_db;
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_fixed;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_fixed (
            id BIGINT, region STRING, seq BIGINT, payload STRING
        ) USING paimon PARTITIONED BY (region)
        TBLPROPERTIES ('primary-key'='id,region', 'bucket'='4', 'bucket-key'='id',
            'sequence.field'='seq', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_typed_key;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_typed_key (
            id DECIMAL(20,4), event_time TIMESTAMP_NTZ, payload STRING
        ) USING paimon TBLPROPERTIES ('primary-key'='id,event_time', 'bucket'='4', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_dynamic;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_dynamic (
            id BIGINT, seq BIGINT, payload STRING
        ) USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='-1',
            'sequence.field'='seq', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_buffered;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_buffered (
            id BIGINT, seq BIGINT, payload STRING
        ) USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
            'sequence.field'='seq', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_cross;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_cross (
            id BIGINT, region STRING, seq BIGINT, payload STRING
        ) USING paimon PARTITIONED BY (region)
        TBLPROPERTIES ('primary-key'='id', 'bucket'='-1',
            'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_append;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_append (id INT, region STRING)
        USING paimon PARTITIONED BY (region)
        TBLPROPERTIES ('bucket'='2', 'bucket-key'='id', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_pk_orc;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_pk_orc (id INT, v INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='orc', 'orc.create.index'='false',
            'metadata.stats-mode'='none',
            'file.compression'='none', 'orc.compress'='NONE', 'write-only'='true');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_pending;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_pending (id INT, v INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='-2', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_kind;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_kind (id INT, v INT, op STRING)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='parquet',
            'write-only'='true', 'rowkind.field'='op');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_kind_default;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_kind_default (id INT, seq INT DEFAULT 42, op STRING)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
            'rowkind.field'='op', 'sequence.field'='seq');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_mor;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_mor (id INT, v INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='parquet',
            'write-only'='true', 'deletion-vectors.enabled'='true', 'deletion-vectors.merge-on-read'='true',
            'merge-engine'='aggregation', 'fields.v.aggregate-function'='sum');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_vector;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_vector (id INT, embedding ARRAY<FLOAT>)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet',
            'vector-field'='embedding', 'field.embedding.vector-dim'='2');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_variant;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_variant (id INT, v VARIANT, items ARRAY<VARIANT>)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_input;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_input (id INT, v INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'changelog-producer'='input',
            'sequence.field'='v', 'write-only'='true', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_input_codec;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_input_codec (id INT, v INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
            'changelog-producer'='input', 'file.compression'='uncompressed', 'parquet.compression#v'='zstd');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_pk_bitmap;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_pk_bitmap (id INT, v INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file-index.bitmap.columns'='id',
            'write-only'='true', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_input_compact;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_input_compact (id INT, v INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'changelog-producer'='input',
            'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_orc_compact;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_orc_compact (id INT, v INT)
        USING paimon TBLPROPERTIES ('bucket'='1', 'bucket-key'='id', 'file.format'='orc', 'orc.create.index'='false',
            'metadata.stats-mode'='none', 'file.compression'='none');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_partial;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_partial (id INT, name STRING, score INT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='2',
            'merge-engine'='partial-update', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_first;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_first (id INT, payload STRING)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='2',
            'merge-engine'='first-row', 'file.format'='parquet');
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_aggregation;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_aggregation (id INT, total BIGINT)
        USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='2',
            'merge-engine'='aggregation', 'fields.total.aggregate-function'='sum', 'file.format'='parquet');
    """
    ["avro", "row"].each { fmt ->
        spark_paimon_multi """
            DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_pk_${fmt};
            CREATE TABLE paimon.test_paimon_rust_tables_db.t_pk_${fmt} (id INT, v INT)
            USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                'file.format'='${fmt}', 'metadata.stats-mode'='none', 'commit.force-compact'='false', 'num-sorted-run.compaction-trigger'='5',
                'file.compression.per.level'='1:zstd');
            DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_append_${fmt};
            CREATE TABLE paimon.test_paimon_rust_tables_db.t_append_${fmt}
                (id INT, label STRING, amount DECIMAL(18,2), items ARRAY<INT>)
            USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='${fmt}', 'metadata.stats-mode'='none');
        """
    }
    spark_paimon_multi """
        DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.t_orc_none;
        CREATE TABLE paimon.test_paimon_rust_tables_db.t_orc_none (id INT, v INT)
        USING paimon TBLPROPERTIES ('bucket'='-1', 'file.format'='orc', 'orc.create.index'='false',
            'metadata.stats-mode'='none', 'orc.compress'='NONE');
    """
    def dataOptions = [parquet: "'file.compression'='snappy'", orc: "'orc.compress'='NONE'",
                       avro: "'avro.codec'='deflate'", row: "'file.compression'='zstd'"]
    def logCodecs = [parquet: "snappy", avro: "snappy", row: "zstd", orc: "none"]
    def createPk = { name, columns, options ->
        """DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.${name};
           CREATE TABLE paimon.test_paimon_rust_tables_db.${name} (id INT, ${columns})
           USING paimon TBLPROPERTIES ('primary-key'='id', ${options});"""
    }
    dataOptions.each { data, options ->
        spark_paimon_multi(logCodecs.collect { log, codec ->
            createPk("log_${data}_${log}", "v INT", """'bucket'='1', 'write-only'='true', 'orc.create.index'='false',
                'file.format'='${data}', 'metadata.stats-mode'='none', ${options}, 'sequence.field'='v',
                'changelog-producer'='input', 'changelog-file.format'='${log}',
                'changelog-file.compression'='${codec}'""")
        }.join("\n"))
    }
    ["avro", "row"].each { fmt ->
        def fixed = "'bucket'='1', 'write-only'='true', 'file.format'='${fmt}', 'metadata.stats-mode'='none'"
        spark_paimon_multi([
            createPk("delta_${fmt}", "v INT, op STRING", "${fixed}, 'rowkind.field'='op'"),
            createPk("partial_${fmt}", "label STRING, score INT", "${fixed}, 'merge-engine'='partial-update'"),
            createPk("sum_${fmt}", "v INT", """${fixed}, 'merge-engine'='aggregation',
                'fields.v.aggregate-function'='sum', 'deletion-vectors.enabled'='true',
                'deletion-vectors.merge-on-read'='true'"""),
            createPk("ordered_merge_${fmt}", "seq INT, v INT, pad STRING", """${fixed}, 'merge-engine'='aggregation',
                'sequence.field'='seq', 'fields.v.aggregate-function'='last_non_null_value'"""),
            createPk("decimal_sum_${fmt}", "seq INT, v DECIMAL(3,0)", """${fixed}, 'merge-engine'='aggregation',
                'sequence.field'='seq', 'fields.v.aggregate-function'='sum'"""),
            createPk("fixed_seq_${fmt}", "v INT, label STRING", "${fixed}, 'sequence.field'='v'"),
            createPk("many_buckets_${fmt}", "v INT", """'file.format'='${fmt}', 'metadata.stats-mode'='none',
                'write-only'='true', 'bucket'='128'"""),
            createPk("dyn_${fmt}", "v INT, label STRING", """'file.format'='${fmt}', 'metadata.stats-mode'='none', 'write-only'='true',
                'bucket'='-1', 'sequence.field'='v'""")
        ].join("\n"))
    }
    // Keep valid Java tables on both sides of the format, compaction and codec checks.
    spark_paimon_multi(createPk("pending_row", "v INT", """'bucket'='-2', 'file.format'='row',
        'metadata.stats-mode'='none', 'postpone.default-bucket-num'='2'"""))
    def fallbackCases = [
        avro_codec: ["'file.format'='avro', 'avro.codec'='bzip2'", "file_format"],
        orc_codec: ["'file.format'='orc', 'orc.compress'='ZLIB'", "file_format"],
        log_codec: ["""'file.format'='row', 'changelog-producer'='input',
            'changelog-file.format'='orc', 'changelog-file.compression'='zstd'""", "table_option:changelog-producer"],
        level_format: ["'file.format.per.level'='0:avro'", "table_option:file.format.per.level"],
        level_codec: ["'file.compression.per.level'='0:snappy'", "table_option:file.compression.per.level"],
        compact: ["'file.format'='row', 'commit.force-compact'='true'", "table_option:commit.force-compact"],
        pure_bloom: ["""'file.format'='parquet', 'commit.force-compact'='false',
            'parquet.bloom.filter.enabled'='true'""", "table_option:parquet.bloom.filter.enabled"],
        pure_dictionary: ["""'file.format'='parquet', 'commit.force-compact'='false',
            'parquet.enable.dictionary'='false'""", "table_option:parquet.enable.dictionary"],
        mixed_bloom: ["""'file.format'='parquet', 'parquet.bloom.filter.enabled'='true',
            'changelog-producer'='input', 'changelog-file.format'='avro',
            'changelog-file.stats-mode'='none'""", "table_option:parquet.bloom.filter.enabled"],
        mixed_level: ["""'file.format'='parquet', 'file.compression'='zstd', 'file.compression.zstd-level'='-5',
            'changelog-producer'='input', 'changelog-file.format'='avro',
            'avro.codec'='snappy', 'metadata.stats-mode'='none'""", "file_format"],
        row_filter: ["""'file.format'='row', 'metadata.stats-mode'='none',
            'file-index.bloom-filter.columns'='id'""", "table_option:file-index.bloom-filter.columns"],
        orc_index: ["""'file.format'='orc', 'orc.compress'='NONE', 'metadata.stats-mode'='none',
            'orc.row.index.stride'='1000', 'orc.bloom.filter.columns'='id'""", "orc_options"],
        auto_regular: ["'commit.force-compact'='false'", "automatic_compaction"],
        row_blocks: ["'file.format'='row', 'file.block-size'='4 kb'", "file_format"],
        avro_stats: ["'file.format'='avro', 'metadata.stats-mode'='full'", "manifest_stats"],
        row_stats: ["'file.format'='row'", "manifest_stats"],
        avro_level: ["'file.format'='avro', 'file.compression'='zstd', 'file.compression.zstd-level'='-5'",
                     "file_format"],
        auto_avro: ["'file.format'='avro'", "automatic_compaction"],
        auto_row: ["'file.format'='row'", "automatic_compaction"]
    ]
    spark_paimon_multi(fallbackCases.collect { name, spec ->
        def writeOnly = !name.startsWith("auto_") && name != "compact"
        createPk("fallback_${name}", "v INT", "'bucket'='1', 'write-only'='${writeOnly}', ${spec[0]}")
    }.join("\n"))

    def minio = new EndpointConfiguration("http://${externalEnvIp}:${minioPort}", "us-east-1")
    def credentials = new BasicAWSCredentials("admin", "password")
    sql "DROP CATALOG IF EXISTS test_paimon_rust_tables_catalog"
    sql """CREATE CATALOG test_paimon_rust_tables_catalog PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='s3://warehouse/wh',
        's3.endpoint'='${minio.serviceEndpoint}', 's3.region'='${minio.signingRegion}',
        's3.access_key'='${credentials.AWSAccessKeyId}', 's3.secret_key'='${credentials.AWSSecretKey}',
        'use_path_style'='true')"""
    sql "SWITCH test_paimon_rust_tables_catalog"
    sql "USE test_paimon_rust_tables_db"
    def savedReader = sql("SELECT @@enable_paimon_rust_reader")[0][0]
    def originalRust = sql "SELECT @@enable_paimon_rust_writer"
    def originalScanner = sql "SELECT @@force_jni_scanner"
    def originalParallelism = sql "SELECT @@parallel_pipeline_task_num"
    def originalProfile = sql "SELECT @@enable_profile"
    def profiles = new ProfileAction(context)
    // Forwarded INSERTs report their writer profile on the leader. SELECTs stay on the connected FE.
    def writerProfiles = new ProfileAction(context, new InetSocketAddress(getMasterIp(), getMasterPort()))
    def checkWriter = { String backend = "Rust FFI", String reason = "supported_append" ->
        String queryId = sql("SELECT last_query_id()")[0][0].toString()
        writerProfiles.getProfile(queryId, ["PaimonWriteBackend: ${backend}".toString(),
                "PaimonWriterSelectionReason: ${reason}".toString(),
                "PaimonTransactionState: COMMITTED", "Profile Completion State: COMPLETE"])
    }
    def compareWithSpark = { String table ->
        assertSparkDorisResultEquals(
                spark_paimon("SELECT * FROM paimon.test_paimon_rust_tables_db.${table} ORDER BY id"),
                sql("SELECT * FROM ${table} ORDER BY id"))
    }
    def client = AmazonS3ClientBuilder.standard().withEndpointConfiguration(minio)
            .withCredentials(new AWSStaticCredentialsProvider(credentials)).withPathStyleAccessEnabled(true).build()
    try {
        sql "SET enable_profile=true"
        sql "SET force_jni_scanner=true"
        sql "SET parallel_pipeline_task_num=4"
        sql "SET enable_paimon_rust_writer=false"
        sql "INSERT INTO t_fixed SELECT 1, 'east', 10, 'java-base'"
        checkWriter("Java JNI", "rust_writer_disabled")
        sql "INSERT INTO t_dynamic SELECT 1, 10, 'java-base'"
        checkWriter("Java JNI", "rust_writer_disabled")
        sql """INSERT INTO t_typed_key SELECT CAST('1234567890123456.1234' AS DECIMAL(20,4)),
            CAST('2026-11-20 12:34:56.123456' AS DATETIMEV2(6)), 'java-base'
            UNION ALL SELECT CAST('-1.2500' AS DECIMAL(20,4)),
            CAST('1969-12-31 23:59:59.999999' AS DATETIMEV2(6)), 'java-negative'"""
        checkWriter("Java JNI", "rust_writer_disabled")
        sql "SET enable_paimon_rust_writer=true"
        ["avro", "row"].each { fmt ->
            def append = "t_append_${fmt}"
            sql """INSERT OVERWRITE TABLE ${append}
                SELECT 1, 'abc', CAST(123.45 AS DECIMAL(18,2)), array(7, CAST(NULL AS INT))
                UNION ALL SELECT 2, NULL, NULL, NULL"""
            checkWriter(fmt == "avro" ? "Java JNI" : "Rust FFI",
                    fmt == "avro" ? "column_type:ARRAY" : "supported_overwrite")
            assertEquals([[fmt]], sql("SELECT DISTINCT file_format FROM ${append}\$files"))
            assertEquals([[1, "abc", 123.45, 7, null], [2, null, null, null, null]],
                    sql("SELECT id,label,amount,items[1],items[2] FROM ${append} ORDER BY id"))

            def pk = "t_pk_${fmt}"
            def checkValues = { expected ->
                // Compaction can make a primary-key split eligible for native reads.
                try (def point = paimonRustReaderPoint("test_paimon_rust_tables_catalog")) {
                    [true, false].each { force ->
                        def hint = """/*+ SET_VAR(force_jni_scanner=${force}, enable_file_scanner_v2=true,
                                enable_paimon_rust_reader=true) */"""
                        assertEquals(expected, sql("SELECT ${hint} id,v FROM ${pk} ORDER BY id"))
                        def queryId = sql("SELECT last_query_id()")[0][0].toString()
                        profiles.getProfile(queryId, ["FileScannerV2", "Profile Completion State: COMPLETE",
                                force ? "PaimonJniReadBatchCalls" : "PaimonRustReader"])
                        assertEquals([[null]], sql("SELECT ${hint} v FROM ${pk} WHERE id=2"))
                    }
                }
            }
            sql "INSERT INTO ${pk} SELECT 1,101 UNION ALL SELECT 2,NULL"
            checkWriter()
            checkValues([[1, 101], [2, null]])
            sql "INSERT INTO ${pk} SELECT 1,303 UNION ALL SELECT 3,404"
            checkWriter()
            checkValues([[1, 303], [2, null], [3, 404]])
            spark_paimon """CALL paimon.sys.compact(
                    table => 'test_paimon_rust_tables_db.${pk}', compact_strategy => 'full')"""
            sql "REFRESH TABLE ${pk}"
            assertTrue((sql("SELECT MIN(level) FROM ${pk}\$files")[0][0] as int) > 0)
            checkValues([[1, 303], [2, null], [3, 404]])
        }
        sql "INSERT INTO t_orc_none SELECT 1, 17"
        checkWriter()
        compareWithSpark("t_orc_none")

        def snapshotIds = { name ->
            sql("SELECT snapshot_id FROM ${name}\$snapshots ORDER BY snapshot_id").collect { it[0] }
        }
        // Keep separate runs so scanning each writer's own files cannot hide a merge error.
        dataOptions.each { fmt, options ->
            def append = "cross_append_" + fmt
            def keyed = "cross_pk_" + fmt
            def properties = """'file.format'='${fmt}', 'metadata.stats-mode'='none',
                    'write-only'='true', 'orc.create.index'='false', ${options}"""
            spark_paimon_multi """
                DROP TABLE IF EXISTS paimon.test_paimon_rust_tables_db.${append};
                CREATE TABLE paimon.test_paimon_rust_tables_db.${append}
                    (id INT, seq INT, payload STRING) USING paimon
                    TBLPROPERTIES ('bucket'='-1', ${properties});
                ${createPk(keyed, "seq INT, payload STRING",
                        "'bucket'='1', 'sequence.field'='seq', " + properties)}
                INSERT INTO paimon.test_paimon_rust_tables_db.${append} VALUES (1,10,'spark');
                INSERT INTO paimon.test_paimon_rust_tables_db.${keyed} VALUES (1,10,'spark');
            """
            [append, keyed].each { name ->
                sql "SET enable_paimon_rust_writer=false"
                sql """INSERT INTO ${name} SELECT 1,30,'null' UNION ALL SELECT 2,10,NULL"""
                checkWriter("Java JNI", "rust_writer_disabled")
                def before = snapshotIds(name).last()
                sql "SET enable_paimon_rust_writer=true"
                sql """INSERT INTO ${name} SELECT 1,20,'stale' UNION ALL SELECT 2,20,'a, b'
                        UNION ALL SELECT 3,10,NULL"""
                checkWriter()
                def history = snapshotIds(name)
                assertEquals(3, history.size())
                assertEquals(before, history[-2])
                def oldRows = [[1,30,"null"],[2,10,null]]
                def rows = [[1,30,"null"],[2,20,"a, b"],[3,10,null]]
                if (name == append) {
                    oldRows = [[1,10,"spark"],[1,30,"null"],[2,10,null]]
                    rows = [[1,10,"spark"],[1,20,"stale"],[1,30,"null"],
                            [2,10,null],[2,20,"a, b"],[3,10,null]]
                }
                String projection = "SELECT id,seq,payload FROM ${name}"
                def normal = name == append && fmt != "row" ? [fmt] : ["jni"]
                checkPaimonReaders { check ->
                    check("${projection} ORDER BY id,seq", rows, normal, ["rust"])
                    check("${projection} FOR VERSION AS OF ${before} ORDER BY id,seq", oldRows, normal, ["rust"])
                    check("SELECT id FROM ${name} WHERE payload IS NULL ORDER BY id",
                            name == append ? [[2],[3]] : [[3]], normal, ["rust"])
                    check("SELECT id FROM ${name} WHERE payload='stale' OR id=3 ORDER BY id",
                            name == append ? [[1],[3]] : [[3]], normal, ["rust"])
                }
                assertEquals(rows, spark_paimon("""SELECT id,seq,payload
                        FROM paimon.test_paimon_rust_tables_db.${name} ORDER BY id,seq"""))
            }
        }

        // Keep one partition untouched and update the other across two buckets.
        def db = "paimon.test_paimon_rust_tables_db"
        def readRust = { String query, List expected ->
            sql "SET force_jni_scanner=false"
            sql "SET enable_paimon_rust_reader=true"
            assertEquals(expected, sql(query), query)
            String id = sql("SELECT last_query_id()")[0][0].toString()
            String profile = profiles.getProfile(id, ["Profile Completion State: COMPLETE", "PaimonRustReader"])
            assertFalse(profile.contains("PaimonJniReadBatchCalls"), query)
            sql "SET force_jni_scanner=true"
            assertEquals(expected, sql(query), query)
        }
        dataOptions.each { fmt, options ->
            ["deduplicate", "partial-update", "aggregation", "first-row"].each { engine ->
                String name = "runs_${fmt}_${engine.replace('-', '_')}"
                boolean first = engine == "first-row"
                boolean sum = engine == "aggregation"
                String extra = sum ? ", 'fields.v.aggregate-function'='sum', 'fields.n.aggregate-function'='max'" : ""
                spark_paimon_multi """
                    DROP TABLE IF EXISTS ${db}.${name};
                    CREATE TABLE ${db}.${name} (id INT, v INT, n INT, pt STRING)
                    USING paimon PARTITIONED BY (pt)
                    TBLPROPERTIES ('primary-key'='pt,id', 'bucket'='2', 'write-only'='${!first}',
                        'merge-engine'='${engine}', 'file.format'='${fmt}', 'orc.create.index'='false',
                        'metadata.stats-mode'='none', ${options} ${extra});
                    INSERT INTO ${db}.${name} VALUES (1,10,6,'a'), (2,20,4,'a'), (1,99,9,'b');
                """
                sql "SET enable_paimon_rust_writer=false"
                sql """INSERT INTO ${name} SELECT 1,3,7,'a' UNION ALL SELECT 2,CAST(NULL AS INT),5,'a'"""
                checkWriter("Java JNI", "rust_writer_disabled")
                def before = snapshotIds(name).last()
                sql "SET enable_paimon_rust_writer=true"
                sql """INSERT INTO ${name} SELECT 1,4,CAST(NULL AS INT),'a' UNION ALL SELECT 3,-5,2,'a'"""
                if (first) {
                    checkWriter("Java JNI", "first_row_requires_compaction")
                } else {
                    checkWriter()
                }
                def retained = engine == "deduplicate" ? null : 20
                def previous = [[1,first ? 10 : (sum ? 13 : 3),first ? 6 : 7],[2,retained,first ? 4 : 5]]
                def latest = [[1,first ? 10 : (sum ? 17 : 4),engine == "deduplicate" ? null : previous[0][2]],
                              previous[1],[3,-5,2]]
                def query = "SELECT id,v,n FROM ${name}"
                def where = "WHERE pt='a' ORDER BY id"
                readRust("${query} ${where}", latest)
                readRust("${query} FOR VERSION AS OF ${before} ${where}", previous)
                // Neither the partition key nor the primary key is projected.
                readRust("SELECT n FROM ${name} WHERE pt='a' AND v=${latest[0][1]}", [[latest[0][2]]])
                assertEquals([[1,99,9]], sql("${query} WHERE pt='b'"))
                // Spark's raw ROW projection can return zeros even on Spark-only files.
                // The audit table reads the same snapshot through the key/value decoder.
                String reference = fmt == "row" ? "`${name}\$audit_log`" : name
                assertEquals(latest, spark_paimon("SELECT id,v,n FROM ${db}.${reference} ${where}"))
                if (!first) {
                    spark_paimon """CALL paimon.sys.compact(table => 'test_paimon_rust_tables_db.${name}',
                            compact_strategy => 'full')"""
                    sql "REFRESH TABLE ${name}"
                    assertTrue((sql("SELECT MIN(level) FROM ${name}\$files")[0][0] as int) > 0, name)
                    readRust("${query} ${where}", latest)
                    readRust("${query} FOR VERSION AS OF ${before} ${where}", previous)
                }
            }
        }

        // Each commit uses a different schema. Keep an untouched key from each epoch
        // so that reading only the newest file cannot satisfy the final projection.
        dataOptions.each { fmt, options ->
            [false, true].each { keyed ->
                String name = "evolution_${fmt}_${keyed ? 'pk' : 'append'}"
                String table = "${db}.${name}"
                String keys = keyed ? "'primary-key'='id', 'bucket'='1'" : "'bucket'='-1'"
                spark_paimon_multi """
                    DROP TABLE IF EXISTS ${table};
                    CREATE TABLE ${table} (id INT, amount INT, label STRING, note STRING)
                    USING paimon TBLPROPERTIES (${keys}, 'file.format'='${fmt}', ${options},
                        'orc.create.index'='false', 'metadata.stats-mode'='none', 'write-only'='true');
                    INSERT INTO ${table} VALUES (1,-7,'α','removed'),(2,0,NULL,'removed');
                """
                sql "SET enable_paimon_rust_writer=true"
                sql "INSERT INTO ${name} SELECT 3,2147483647,'null','old'"
                checkWriter()
                def initial = snapshotIds(name).last()
                spark_paimon_multi """
                    ALTER TABLE ${table} ADD COLUMN active BOOLEAN;
                    ALTER TABLE ${table} ALTER COLUMN amount TYPE BIGINT;
                """
                sql "REFRESH TABLE ${name}"
                sql "SET enable_paimon_rust_writer=false"
                sql """INSERT INTO ${name} (active,note,id,label,amount)
                    SELECT true,'gone',4,'',4294967297"""
                checkWriter("Java JNI", "rust_writer_disabled")
                def widened = snapshotIds(name).last()
                spark_paimon_multi """
                    ALTER TABLE ${table} RENAME COLUMN label TO title;
                    ALTER TABLE ${table} DROP COLUMN note;
                    ALTER TABLE ${table} ADD COLUMN note INT;
                """
                sql "REFRESH TABLE ${name}"
                sql "SET enable_paimon_rust_writer=true"
                sql """INSERT INTO ${name} (note,title,id,amount,active)
                    SELECT 8,'新',2,-4294967297,false UNION ALL SELECT 9,'a, b',5,NULL,true"""
                checkWriter()
                def current = snapshotIds(name)
                assertEquals(4, current.size())
                def expected = [[1,-7L,"α",null,null],[2,-4294967297L,"新",false,8],
                                [3,2147483647L,"null",null,null],[4,4294967297L,"",true,null],
                                [5,null,"a, b",true,9]]
                if (!keyed) {
                    expected.add(2, [2,0L,null,null,null])
                }
                String columns = "id,amount,title,active,note"
                String order = "ORDER BY id,amount"
                readRust("SELECT ${columns} FROM ${name} ${order}", expected)
                readRust("SELECT id FROM ${name} WHERE note IS NULL ${order}",
                        keyed ? [[1],[3],[4]] : [[1],[2],[3],[4]])
                readRust("SELECT title FROM ${name} WHERE amount > 2147483647 OR note=8 ORDER BY id",
                        [["新"],[""]])
                readRust("SELECT id,amount FROM ${name} FOR VERSION AS OF ${initial} ORDER BY id",
                        [[1,-7],[2,0],[3,2147483647]])
                readRust("SELECT id,amount FROM ${name} FOR VERSION AS OF ${widened} WHERE active=true",
                        [[4,4294967297L]])
                assertEquals(expected, spark_paimon("SELECT ${columns} FROM ${table} ${order}"))
            }
        }

        dataOptions.each { fmt, options ->
            String props = """'bucket'='-1', 'file.format'='${fmt}', 'metadata.stats-mode'='none',
                    'orc.create.index'='false', 'write-only'='true', ${options}"""
            String nested = "containers_${fmt}"
            String scalar = "scalars_${fmt}"
            spark_paimon_multi """
                DROP TABLE IF EXISTS ${db}.${nested};
                DROP TABLE IF EXISTS ${db}.${scalar};
                CREATE TABLE ${db}.${nested} (id INT, items ARRAY<STRUCT<k:STRING,v:ARRAY<INT>>>,
                    labels MAP<STRING,ARRAY<STRING>>) USING paimon TBLPROPERTIES (${props});
                INSERT INTO ${db}.${nested} VALUES
                    (1,NULL,NULL),(2,array(),map()),(3,array(NULL),map('k',NULL));
                CREATE TABLE ${db}.${scalar} (id INT, price DECIMAL(38,9), d DATE, ts TIMESTAMP_NTZ,
                    amount DOUBLE, label STRING) USING paimon TBLPROPERTIES (${props});
                INSERT INTO ${db}.${scalar} VALUES
                    (1,NULL,NULL,NULL,CAST('NaN' AS DOUBLE),NULL),
                    (2,0,DATE '1970-01-01',TIMESTAMP_NTZ '1970-01-01 00:00:00',CAST('Infinity' AS DOUBLE),''),
                    (3,-0.000000001,DATE '2000-02-29',NULL,CAST('-Infinity' AS DOUBLE),'null');
            """
            sql "SET enable_paimon_rust_writer=true"
            sql """INSERT INTO ${nested} SELECT 4,
                    array(named_struct('k','雪','v',array(1,CAST(NULL AS INT),-7))),
                    map('k',array('','null',CAST(NULL AS STRING)))"""
            if (fmt in ["avro","orc"]) {
                checkWriter("Java JNI", "column_type:ARRAY")
            } else {
                checkWriter()
            }
            // Null containers, empty containers, null children and missing map entries
            // all yield NULL on lookup. Their cardinalities still differ.
            String sizes = """SELECT id,cast(size(items) as int),cast(map_size(labels) as int),
                    cast(size(labels['k']) as int) FROM ${nested} ORDER BY id"""
            def counts = [[1,null,null,null],[2,0,0,null],[3,1,1,null],[4,1,1,3]]
            readRust(sizes, counts)
            readRust("""SELECT id,struct_element(items[1],'k'),struct_element(items[1],'v')[3],
                    labels['k'][1],labels['k'][2],labels['k'][3] FROM ${nested} WHERE id>=3 ORDER BY id""",
                    [[3,null,null,null,null,null],[4,"雪",-7,"","null",null]])
            readRust("SELECT id FROM ${nested} WHERE items IS NULL OR map_size(labels)=0 ORDER BY id", [[1],[2]])
            assertEquals([[4,"雪",-7,"","null",null]], spark_paimon("""SELECT id,items[0].k,items[0].v[2],
                    labels['k'][0],labels['k'][1],labels['k'][2] FROM ${db}.${nested} WHERE id=4"""))

            String maxPrice = "99999999999999999999999999999.999999999"
            sql """INSERT INTO ${scalar}
                    SELECT 4,CAST('${maxPrice}' AS DECIMAL(38,9)),DATE '1969-12-31',
                        CAST('1969-12-31 23:59:59.999999' AS DATETIMEV2(6)),CAST('-0.0' AS DOUBLE),'雪😀'
                    UNION ALL SELECT 5,CAST('-${maxPrice}' AS DECIMAL(38,9)),DATE '2024-02-29',
                        CAST('2024-02-29 23:59:59.000001' AS DATETIMEV2(6)),CAST('0.0' AS DOUBLE),'a, b'"""
            if (fmt == "orc") {
                checkWriter("Java JNI", "column_type:DECIMAL")
            } else {
                checkWriter()
            }
            readRust("""SELECT id,CAST(price AS STRING),CAST(d AS STRING),CAST(ts AS STRING),label
                    FROM ${scalar} WHERE amount=0 ORDER BY id""",
                    [[4,maxPrice,"1969-12-31","1969-12-31 23:59:59.999999","雪😀"],
                     [5,"-${maxPrice}".toString(),"2024-02-29","2024-02-29 23:59:59.000001","a, b"]])
            readRust("SELECT id,label FROM ${scalar} WHERE isnan(amount) OR abs(amount)>1 ORDER BY id",
                    [[1,null],[2,""],[3,"null"]])
            readRust("SELECT id FROM ${scalar} WHERE price<0 OR ts<'1970-01-01' ORDER BY id", [[3],[4],[5]])
            readRust("SELECT id FROM ${scalar} WHERE label <=> NULL OR label='' ORDER BY id", [[1],[2]])
        }

        sql "SET enable_paimon_rust_reader=${savedReader}"
        // A snapshot keeps the greatest sequence per key. The input log must also contain
        // superseded rows, including a sequence older than the previous commit.
        dataOptions.keySet().each { data ->
            logCodecs.keySet().each { log ->
                def name = "log_${data}_${log}"
                sql "INSERT INTO ${name} SELECT 1,11 UNION ALL SELECT 2,22"
                checkWriter()
                def start = snapshotIds(name).last()
                sql """INSERT INTO ${name} SELECT 1,44 UNION ALL SELECT 1,33
                        UNION ALL SELECT 2,12 UNION ALL SELECT 3,55"""
                checkWriter()
                def end = snapshotIds(name).last()
                assertEquals([[data]], sql("SELECT DISTINCT file_format FROM ${name}\$files"))
                // Spark's binaryFile bypasses the Paimon catalog's S3 filesystem. Inspect the
                // single bucket directly so a silently ignored log format cannot pass on readback.
                def path = new URI(sql("SELECT file_path FROM ${name}\$files LIMIT 1")[0][0].toString())
                def prefix = path.resolve("changelog-").path.substring(1)
                def logs = client.listObjectsV2(path.host, prefix)
                assertFalse(logs.truncated)
                assertTrue(logs.objectSummaries.size() >= 2)
                assertTrue(logs.objectSummaries.every { it.key.endsWith(".${log}") })
                assertEquals([[1,44],[2,22],[3,55]], sql("SELECT id,v FROM ${name} ORDER BY id"))
                assertEquals([[1,11],[2,22]], sql("SELECT id,v FROM ${name} FOR VERSION AS OF ${start} ORDER BY id"))
                assertEquals([["+I",2,12],["+I",1,33],["+I",1,44],["+I",3,55]],
                        sql("""SELECT rowkind,id,v FROM ${name}\$audit_log
                            @incr('startSnapshotId'=${start}, 'endSnapshotId'=${end},
                                  'incrementalBetweenScanMode'='changelog') ORDER BY v"""))
            }
        }

        ["avro", "row"].each { fmt ->
            def delta = "delta_${fmt}"
            sql "INSERT INTO ${delta} SELECT 1,10,'+I' UNION ALL SELECT 2,20,'+I'"
            checkWriter()
            sql "INSERT INTO ${delta} SELECT 1,11,'+U' UNION ALL SELECT 2,20,'-D'"
            checkWriter()
            assertEquals([[1,11,"+U"]], sql("SELECT id,v,op FROM ${delta}"))
            assertEquals([[1L]], sql("SELECT count(*) FROM ${delta}"))
            sql "INSERT INTO ${delta} SELECT 2,99,'+I'"
            checkWriter()
            assertEquals([[1,11],[2,99]], sql("SELECT id,v FROM ${delta} ORDER BY id"))

            def partial = "partial_${fmt}"
            sql "INSERT INTO ${partial} SELECT 1,'first',10 UNION ALL SELECT 2,'second',20"
            checkWriter()
            sql "INSERT INTO ${partial} (score,id) SELECT 11,1 UNION ALL SELECT 33,3"
            checkWriter()
            sql "INSERT INTO ${partial} (id,label) SELECT 2,'updated'"
            checkWriter()
            assertEquals([[1,"first",11],[2,"updated",20],[3,null,33]],
                    sql("SELECT id,label,score FROM ${partial} ORDER BY id"))

            def sumTable = "sum_${fmt}"
            sql "INSERT INTO ${sumTable} SELECT 1,10 UNION ALL SELECT 2,-5"
            checkWriter()
            sql "INSERT INTO ${sumTable} SELECT 1,7 UNION ALL SELECT 2,5 UNION ALL SELECT 1,-3"
            checkWriter()
            assertEquals([[1,14],[2,0]], sql("SELECT id,v FROM ${sumTable} ORDER BY id"))

            // Java keeps the intermediate 1100 in a long. Rust drops it and restarts at -200.
            sql """INSERT INTO decimal_sum_${fmt} SELECT 1,1,900 UNION ALL SELECT 1,2,200
                    UNION ALL SELECT 1,3,-200"""
            checkWriter("Java JNI", "merge_semantics")
            assertEquals([[1,900]], sql("SELECT id,CAST(v AS INT) FROM decimal_sum_${fmt}"))

            // The last non-null value is at sequence 20 even when the row with sequence
            // 30 arrives first. The intervening payload crosses the Rust staging limit.
            sql """INSERT INTO ordered_merge_${fmt}
                    SELECT if(number IN (0,1,82),1,number+1),
                           case number when 0 then 10 when 1 then 30 else 20 end,
                           if(number=1,NULL,if(number=0,10,20)), repeat('x',16384)
                    FROM numbers('number'='83')"""
            checkWriter("Java JNI", "merge_semantics")
            assertEquals([[30,20]], sql("SELECT seq,v FROM ordered_merge_${fmt} WHERE id=1"))

            // Opening a single bucket must not reserve buffers for all 128 buckets.
            sql "INSERT INTO many_buckets_${fmt} SELECT 1,10"
            checkWriter()
            assertEquals([[1,10]], sql("SELECT * FROM many_buckets_${fmt}"))

            // A one-key update can restore the entire unbudgeted hash index.
            def dyn = "dyn_${fmt}"
            sql "INSERT INTO ${dyn} SELECT 1,20,'base' UNION ALL SELECT 2,10,NULL"
            checkWriter("Java JNI", "dynamic_bucket_index")
            sql "INSERT INTO ${dyn} SELECT 1,15,'stale' UNION ALL SELECT 2,30,'updated'"
            checkWriter("Java JNI", "dynamic_bucket_index")
            assertEquals([[1,20,"base"],[2,30,"updated"]], sql("SELECT * FROM ${dyn} ORDER BY id"))
            sql "INSERT OVERWRITE TABLE ${dyn} SELECT 1,1,'replacement'"
            checkWriter("Java JNI", "dynamic_bucket_index")
            assertEquals([[1,1,"replacement"]], sql("SELECT * FROM ${dyn}"))

            // Keep physical Rust abort and retry coverage on fixed buckets.
            def fixedSeq = "fixed_seq_${fmt}"
            sql "SET enable_paimon_rust_writer=false"
            sql "INSERT INTO ${fixedSeq} SELECT 1,20,'java' UNION ALL SELECT 2,10,NULL"
            checkWriter("Java JNI", "rust_writer_disabled")
            sql "SET enable_paimon_rust_writer=true"
            sql "INSERT INTO ${fixedSeq} SELECT 1,15,'stale' UNION ALL SELECT 2,30,'rust'"
            checkWriter()
            def before = snapshotIds(fixedSeq)
            def expected = [[1,20,"java"],[2,30,"rust"]]
            assertEquals(expected, sql("SELECT * FROM ${fixedSeq} ORDER BY id"))
            test {
                sql "INSERT INTO ${fixedSeq} VALUES (1,50,'uncommitted'),(NULL,60,'invalid')"
                exception "Paimon Rust write failed, SDK error code=4"
            }
            assertEquals(before, snapshotIds(fixedSeq))
            assertEquals(expected, sql("SELECT * FROM ${fixedSeq} ORDER BY id"))
            sql "SET enable_paimon_rust_writer=false"
            sql "INSERT INTO ${fixedSeq} SELECT 2,40,'java-next'"
            checkWriter("Java JNI", "rust_writer_disabled")
            sql "SET enable_paimon_rust_writer=true"
            assertEquals([[1,20,"java"],[2,40,"java-next"]], sql("SELECT * FROM ${fixedSeq} ORDER BY id"))
            sql "INSERT OVERWRITE TABLE ${fixedSeq} SELECT 1,1,'replacement'"
            checkWriter("Rust FFI", "supported_overwrite")
            sql "INSERT INTO ${fixedSeq} SELECT 1,2,'next' UNION ALL SELECT 2,1,'reused'"
            checkWriter()
            assertEquals([[1,2,"next"],[2,1,"reused"]], sql("SELECT * FROM ${fixedSeq} ORDER BY id"))
            assertEquals(expected, sql("SELECT * FROM ${fixedSeq} FOR VERSION AS OF ${before.last()} ORDER BY id"))
        }

        sql "INSERT INTO pending_row SELECT 1,101 UNION ALL SELECT 2,202"
        checkWriter("Java JNI", "file_format")
        // The postponed format is consumed only when compaction assigns the final buckets.
        spark_paimon """CALL paimon.sys.compact(
                table => 'test_paimon_rust_tables_db.pending_row', compact_strategy => 'full')"""
        sql "REFRESH TABLE pending_row"
        assertEquals([[1,101],[2,202]], sql("SELECT id,v FROM pending_row ORDER BY id"))

        fallbackCases.each { name, spec ->
            sql "INSERT INTO fallback_${name} SELECT 1,101 UNION ALL SELECT 2,202"
            checkWriter("Java JNI", spec[1])
            assertEquals([[1,101],[2,202]], sql("SELECT id,v FROM fallback_${name} ORDER BY id"))
        }

        ["t_pk_orc", "t_mor"].each { name ->
            [10, 3].each { v ->
                sql "INSERT INTO ${name} SELECT 1, ${v}"
                checkWriter()
            }
            assertEquals(sql("SELECT 1, ${name == 't_mor' ? 13 : 3}"), sql("SELECT id, v FROM ${name}"))
            compareWithSpark(name)
        }
        // StmtExecutor skips INSERT ... VALUES profiles, so checkWriter needs INSERT ... SELECT.
        sql "INSERT INTO t_kind SELECT 1,10,'+I' UNION ALL SELECT 2,20,'+I'"
        checkWriter()
        sql "INSERT INTO t_kind SELECT 1,11,'+U' UNION ALL SELECT 2,20,'-D'"
        checkWriter()
        assertEquals(sql("SELECT 1, 11, '+U'"), sql("SELECT id, v, op FROM t_kind"))
        compareWithSpark("t_kind")

        // The update wins only if Java fills the sequence default before comparing events.
        sql """INSERT INTO t_kind_default
            SELECT 1,10,'+I' UNION ALL SELECT 1,CAST(NULL AS INT),'+U'"""
        checkWriter("Java JNI", "schema_defaults")
        assertEquals(sql("SELECT 1,42,'+U'"), sql("SELECT id,seq,op FROM t_kind_default"))
        compareWithSpark("t_kind_default")

        // Pending files are only visible after an external compactor assigns buckets.
        2.times { n ->
            sql "INSERT INTO t_pending SELECT 1, ${n}"
            checkWriter()
            assertEquals((n + 1) as long, sql("SELECT COUNT(*) FROM t_pending\$snapshots")[0][0] as long)
            assertEquals([], sql("SELECT * FROM t_pending"))
            assertEquals([], sql("SELECT * FROM t_pending\$files"))
        }
        compareWithSpark("t_pending")

        sql """INSERT INTO t_vector
            SELECT 1, CAST(NULL AS ARRAY<FLOAT>)
            UNION ALL
            SELECT 2, array(CAST(1.5 AS FLOAT), CAST(-3.5 AS FLOAT))"""
        checkWriter()
        assertEquals([[1]], sql("SELECT id FROM t_vector WHERE embedding IS NULL"))
        assertEquals([[2]], sql("SELECT id FROM t_vector WHERE embedding[1]=1.5 AND embedding[2]=-3.5"))
        test {
            sql "INSERT INTO t_vector VALUES (3,array(CAST(1 AS FLOAT)))"
            exception "dimension"
        }
        def vectorSnapshots = sql("SELECT snapshot_id FROM t_vector\$snapshots ORDER BY snapshot_id")
        test {
            sql "INSERT INTO t_vector VALUES (4,array(CAST(1 AS FLOAT), CAST(NULL AS FLOAT)))"
            exception "null element"
        }
        assertEquals(vectorSnapshots, sql("SELECT snapshot_id FROM t_vector\$snapshots ORDER BY snapshot_id"))
        assertEquals([[1],[2]], sql("SELECT id FROM t_vector ORDER BY id"))

        sql """INSERT INTO t_variant
            SELECT 1, parse_to_variant('{"n":7}'), array(parse_to_variant('{"n":8}'), CAST(NULL AS VARIANT))
            UNION ALL
            SELECT 2, CAST(NULL AS VARIANT), CAST(NULL AS ARRAY<VARIANT>)"""
        checkWriter()
        assertEquals([[1,7],[2,null]], sql("SELECT id, CAST(v['n'] AS INT) FROM t_variant ORDER BY id"))
        assertEquals([[2]], sql("SELECT id FROM t_variant WHERE v IS NULL AND items IS NULL"))
        assertEquals([[8]], sql("""SELECT CAST(items[1]['n'] AS INT) FROM t_variant
                WHERE size(items)=2 AND items[2] IS NULL AND id=1"""))

        // Input changelog files retain both inserts even when batch reads collapse the keys.
        def inputBatches = ["SELECT 1, 11", "SELECT 1, 22"]
        inputBatches.each { batch ->
            sql "INSERT INTO t_input ${batch}"
            checkWriter()
            assertEquals(sql(batch), sql("SELECT * FROM t_input ORDER BY id"))
        }
        def inputCount = sql("SELECT COUNT(*) FROM (${inputBatches.join(' UNION ALL ')}) src")[0][0]
        assertEquals(inputCount as long, sql("SELECT SUM(changelog_record_count) FROM t_input\$snapshots")[0][0] as long)
        compareWithSpark("t_input")

        // INPUT must keep both versions from one batch even though the sequence field picks one winner.
        def before = sql("SELECT MAX(snapshot_id) FROM t_input\$snapshots")[0][0]
        sql "INSERT INTO t_input SELECT 1, 44 UNION ALL SELECT 1, 33"
        checkWriter()
        def after = sql("SELECT MAX(snapshot_id) FROM t_input\$snapshots")[0][0]
        assertEquals(sql("SELECT 1, 44"), sql("SELECT id,v FROM t_input"))
        def events = sql """SELECT '+I', id, v FROM (SELECT 1 AS id, 44 AS v UNION ALL SELECT 1, 33) src ORDER BY v"""
        assertEquals(events, sql("""SELECT rowkind,id,v FROM t_input\$audit_log
                @incr('startSnapshotId'=${before}, 'endSnapshotId'=${after},
                      'incrementalBetweenScanMode'='changelog') ORDER BY v"""))
        compareWithSpark("t_input")

        // Column compression overrides the default for both data and INPUT files.
        sql "INSERT INTO t_input_codec SELECT 1, 7"
        checkWriter("Java JNI", "table_option:parquet.compression#v")
        assertEquals([[1,7]], sql("SELECT id,v FROM t_input_codec"))
        assertEquals(1L, sql("SELECT SUM(changelog_record_count) FROM t_input_codec\$snapshots")[0][0] as long)
        compareWithSpark("t_input_codec")

        sql "INSERT INTO t_pk_bitmap SELECT 1, 7"
        checkWriter("Java JNI", "table_option:file-index.bitmap.columns")
        assertEquals(sql("SELECT 1, 7"), sql("SELECT id,v FROM t_pk_bitmap WHERE id=1"))
        compareWithSpark("t_pk_bitmap")
        assertEquals(1L, sql("""SELECT SUM(record_count) FROM t_pk_bitmap\$file_indexes
                WHERE column_name='id' AND index_type='bitmap' AND NOT is_empty""")[0][0] as long)

        // Both Java writers compact five small runs with the default table options.
        ["t_input_compact", "t_orc_compact"].each { name ->
            5.times { n ->
                sql "INSERT INTO ${name} SELECT 1, ${n}"
                checkWriter("Java JNI", "automatic_compaction")
            }
            assertEquals(1L, sql("SELECT COUNT(*) FROM ${name}\$files")[0][0] as long)
        }
        assertTrue((sql("SELECT MIN(level) FROM t_input_compact\$files")[0][0] as int) > 0)
        assertEquals(sql("SELECT 1, 4"), sql("SELECT id,v FROM t_input_compact"))
        assertEquals(sql('SELECT CAST(number AS INT) FROM numbers("number"="5") ORDER BY number'),
                sql("SELECT v FROM t_orc_compact ORDER BY v"))

        def replacement = "SELECT 2, 33"
        sql "INSERT OVERWRITE TABLE t_input ${replacement}"
        checkWriter("Rust FFI", "supported_overwrite")
        assertEquals(sql(replacement), sql("SELECT * FROM t_input ORDER BY id"))
        compareWithSpark("t_input")

        // The higher user sequence must win even if the lower sequence arrives later.
        sql """INSERT INTO t_fixed SELECT 1, 'east', 20, 'new'
            UNION ALL SELECT 1, 'east', 15, 'old'
            UNION ALL SELECT 2, 'west', 10, NULL"""
        checkWriter()
        order_qt_fixed_sequence "SELECT * FROM t_fixed WHERE id < 100 ORDER BY id"
        test {
            sql """INSERT INTO t_fixed VALUES (99, 'east', 10, 'must-not-commit'),
                (NULL, 'east', 10, 'invalid-key')"""
            exception "Paimon Rust write failed, SDK error code=4"
        }
        qt_fixed_failed_insert_count "SELECT COUNT(*) FROM t_fixed"
        // Fixed-bucket routing is shared with JNI and assigns a bucket to one writer.
        sql """CREATE DATABASE IF NOT EXISTS internal.test_paimon_rust_tables_db"""
        sql "DROP TABLE IF EXISTS internal.test_paimon_rust_tables_db.t_source"
        sql """CREATE TABLE internal.test_paimon_rust_tables_db.t_source (
            id BIGINT, region STRING, seq BIGINT, payload STRING
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 8
        PROPERTIES ('replication_num'='1')"""
        sql """INSERT INTO internal.test_paimon_rust_tables_db.t_source
            SELECT number + 100, IF(number % 2 = 0, 'east', 'west'), 1, CONCAT('row-', number)
            FROM numbers('number'='2048')"""
        sql """INSERT INTO t_fixed
            SELECT * FROM internal.test_paimon_rust_tables_db.t_source"""
        checkWriter()
        qt_fixed_summary "SELECT COUNT(*), MIN(id), MAX(id) FROM t_fixed"
        compareWithSpark("t_fixed")
        try (def point = paimonRustReaderPoint("test_paimon_rust_tables_catalog")) {
            order_qt_fixed_rust_reader """SELECT /*+ SET_VAR(enable_file_scanner_v2=true,
                enable_paimon_rust_reader=true, force_jni_scanner=false) */ *
                FROM t_fixed WHERE id < 100 ORDER BY id"""
            String readQueryId = sql("SELECT last_query_id()")[0][0].toString()
            profiles.getProfile(readQueryId, ["PaimonRustReader", "Profile Completion State: COMPLETE"])
        }

        // These keys require the SDK's bucket hash rather than Doris native routing.
        // Updating the Java key must stay in the same bucket and leave exactly one row.
        sql """INSERT INTO t_typed_key SELECT CAST('1234567890123456.1234' AS DECIMAL(20,4)),
            CAST('2026-11-20 12:34:56.123456' AS DATETIMEV2(6)), 'rust-new'
            UNION ALL SELECT CAST('-1.2500' AS DECIMAL(20,4)),
            CAST('1969-12-31 23:59:59.999999' AS DATETIMEV2(6)), 'negative-time'"""
        checkWriter()
        order_qt_typed_primary_key """SELECT CAST(id AS STRING), CAST(event_time AS STRING), payload
            FROM t_typed_key ORDER BY id"""
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT CAST(id AS STRING), CAST(event_time AS STRING), payload
                    FROM paimon.test_paimon_rust_tables_db.t_typed_key ORDER BY id"""),
                sql("""SELECT CAST(id AS STRING), CAST(event_time AS STRING), payload
                    FROM t_typed_key ORDER BY id"""))

        // Preserve sequence ordering when the hash index requires Java.
        sql """INSERT INTO t_dynamic SELECT 1, 20, 'rust-new'
            UNION ALL SELECT 2, 10, CAST(NULL AS STRING)"""
        checkWriter("Java JNI", "dynamic_bucket_index")
        sql "INSERT INTO t_dynamic SELECT 1, 15, 'stale' UNION ALL SELECT 3, 10, 'third'"
        checkWriter("Java JNI", "dynamic_bucket_index")
        order_qt_dynamic "SELECT * FROM t_dynamic ORDER BY id"
        compareWithSpark("t_dynamic")
        sql "INSERT INTO t_buffered SELECT 1,20,'winner'"
        checkWriter()
        def bufferedSnapshots = snapshotIds("t_buffered")
        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 1]) {
            test {
                sql "INSERT INTO t_buffered VALUES (1, 30, 'must-not-commit')"
                exception "exceeds writer budget 1"
            }
        }
        assertEquals(bufferedSnapshots, snapshotIds("t_buffered"))
        assertEquals([[1L,20L,"winner"]], sql("SELECT * FROM t_buffered"))
        order_qt_dynamic_after_failure "SELECT * FROM t_dynamic ORDER BY id"

        // Cumulative primary-key input exceeds 64 MiB. The bounded sort buffer
        // must flush repeatedly instead of retaining the whole INSERT.
        setBeConfigTemporary([paimon_rust_writer_memory_limit_bytes: 67108864]) {
            sql """INSERT INTO t_buffered
                SELECT number + 1000, 1, REPEAT('x', 4096) FROM numbers('number'='20000')"""
            checkWriter()
        }
        qt_dynamic_large_input """SELECT COUNT(*), MIN(id), MAX(id), SUM(LENGTH(payload))
            FROM t_buffered WHERE id >= 1000"""
        assertSparkDorisResultEquals(
                spark_paimon("""SELECT COUNT(*), MIN(id), MAX(id), SUM(LENGTH(payload))
                    FROM paimon.test_paimon_rust_tables_db.t_buffered WHERE id >= 1000"""),
                sql("""SELECT COUNT(*), MIN(id), MAX(id), SUM(LENGTH(payload))
                    FROM t_buffered WHERE id >= 1000"""))

        // Bootstrapping a global index must use the memory-bounded Java assigner.
        sql "INSERT INTO t_cross SELECT 1, 'east', 10, 'initial'"
        checkWriter("Java JNI", "cross_partition_index")
        sql "INSERT INTO t_cross SELECT 1, 'west', 20, 'moved'"
        checkWriter("Java JNI", "cross_partition_index")
        order_qt_cross_partition "SELECT * FROM t_cross ORDER BY id"
        compareWithSpark("t_cross")

        sql "INSERT INTO t_append SELECT 1, CAST(NULL AS STRING) UNION ALL SELECT 2, 'east'"
        checkWriter()
        order_qt_fixed_append "SELECT * FROM t_append ORDER BY id"
        compareWithSpark("t_append")
        sql "INSERT OVERWRITE TABLE t_append SELECT 3, 'north'"
        checkWriter("Rust FFI", "supported_overwrite")
        order_qt_append_overwrite "SELECT * FROM t_append ORDER BY id"
        compareWithSpark("t_append")

        sql "INSERT INTO t_partial SELECT 1, 'alice', 10 UNION ALL SELECT 2, 'bob', 20"
        checkWriter()
        sql "INSERT INTO t_partial (score, id) SELECT 15, 1"
        checkWriter()
        order_qt_partial_update "SELECT * FROM t_partial ORDER BY id"
        compareWithSpark("t_partial")
        sql "INSERT INTO t_first SELECT 1, 'first'"
        checkWriter("Java JNI", "first_row_requires_compaction")
        sql "INSERT INTO t_first SELECT 1, 'second' UNION ALL SELECT 2, 'another'"
        checkWriter("Java JNI", "first_row_requires_compaction")
        order_qt_first_row "SELECT * FROM t_first ORDER BY id"
        compareWithSpark("t_first")
        sql "INSERT INTO t_aggregation SELECT 1, 10 UNION ALL SELECT 2, 5"
        checkWriter()
        sql "INSERT INTO t_aggregation SELECT 1, 20 UNION ALL SELECT 2, 3"
        checkWriter()
        order_qt_aggregation "SELECT * FROM t_aggregation ORDER BY id"
        compareWithSpark("t_aggregation")

        sql "INSERT OVERWRITE TABLE t_fixed PARTITION(region='east') SELECT 9, 30, 'replacement'"
        checkWriter("Rust FFI", "supported_overwrite")
        order_qt_static_overwrite "SELECT * FROM t_fixed WHERE id < 100 ORDER BY id"
        qt_static_overwrite_count "SELECT COUNT(*) FROM t_fixed"
        compareWithSpark("t_fixed")
        // No commit messages still has to replace the selected partition.
        sql """INSERT OVERWRITE TABLE t_fixed PARTITION(region='east')
            SELECT 9, 30, 'empty' WHERE FALSE"""
        order_qt_empty_partition_overwrite "SELECT * FROM t_fixed WHERE id < 100 ORDER BY id"
        compareWithSpark("t_fixed")
        sql "INSERT OVERWRITE TABLE t_dynamic SELECT 8, 1, 'replacement'"
        checkWriter("Java JNI", "dynamic_bucket_index")
        order_qt_full_overwrite "SELECT * FROM t_dynamic ORDER BY id"
        compareWithSpark("t_dynamic")
    } finally {
        client.shutdown()
        sql "SET enable_paimon_rust_reader=${savedReader}"
        sql "SET enable_paimon_rust_writer=${originalRust[0][0]}"
        sql "SET force_jni_scanner=${originalScanner[0][0]}"
        sql "SET parallel_pipeline_task_num=${originalParallelism[0][0]}"
        sql "SET enable_profile=${originalProfile[0][0]}"
    }
}
