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

suite("test_iceberg_partition_evolution_equality_delete",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable iceberg test")
        return
    }

    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String catalogName = "test_iceberg_partition_evolution_equality_delete"
    String dbName = "iceberg_partition_evolution_equality_delete_db"
    String tableName = "equality_delete_evolved"

    def stringRows = { String query ->
        sql(query).collect { row ->
            row.collect { value -> value == null ? null : value.toString() }
        }
    }
    def latestSnapshotId = {
        // The Java helper commits through the REST catalog directly, so invalidate Spark's
        // cached table metadata before recording the snapshot used by time-travel assertions.
        spark_iceberg """refresh table demo.${dbName}.${tableName}"""
        return spark_iceberg("""
            select snapshot_id
            from demo.${dbName}.${tableName}.snapshots
            order by committed_at desc
            limit 1
        """)[0][0].toString()
    }
    def executeCommand = { String command, int timeoutSeconds = 300 ->
        StringBuilder stdout = new StringBuilder()
        StringBuilder stderr = new StringBuilder()
        def process = new ProcessBuilder("/bin/bash", "-c", command).start()
        process.consumeProcessOutput(stdout, stderr)
        process.waitForOrKill(timeoutSeconds * 1000)
        assertEquals(0, process.exitValue(),
                "Command failed\nstdout:\n${stdout}\nstderr:\n${stderr}")
        return stdout.toString()
    }
    String dockerCommand = context.config.otherConfigs.get("externalDockerCommand") ?: "docker"
    String sparkContainer = context.config.otherConfigs.get("icebergSparkContainer")
    if (sparkContainer == null || sparkContainer.isEmpty()) {
        String containers = executeCommand(
                "${dockerCommand} ps --format '{{.ID}}\t{{.Names}}'", 30)
        def matches = []
        containers.readLines().each { String line ->
            String containerId = line.split(/\t/, 2)[0]
            String probe = "${dockerCommand} exec ${containerId} bash -lc " +
                    "'test -f /mnt/SUCCESS && command -v spark-sql >/dev/null'"
            try {
                executeCommand(probe, 30)
                matches.add(containerId)
            } catch (Throwable ignored) {
                // A shared external environment contains multiple services; only Spark has the
                // Iceberg jars needed to construct a real equality-delete file.
            }
        }
        assertEquals(1, matches.size(), "Expected exactly one usable Spark Iceberg container")
        sparkContainer = matches[0]
    }
    def runInSparkContainer = { String command ->
        executeCommand("${dockerCommand} exec ${sparkContainer} bash -lc '${command}'", 300)
    }

    String javaSource = '''
import java.util.HashMap;
import java.util.Map;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;

public class AppendEvolutionEqualityDelete {
    public static void main(String[] args) throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put("type", "rest");
        props.put("uri", "http://rest:8181");
        props.put("warehouse", "s3://warehouse/wh/");
        props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("s3.endpoint", "http://minio:9000");
        props.put("s3.path-style-access", "true");
        props.put("s3.region", "us-east-1");
        Catalog catalog = CatalogUtil.buildIcebergCatalog("demo", props, null);
        if (args.length == 1) {
            MappingReadFixtures.create(catalog, args[0]);
            return;
        }
        Table table = catalog.loadTable(TableIdentifier.of(args[0], args[1]));
        if (!table.spec().isUnpartitioned()) {
            throw new IllegalStateException("Equality-delete checkpoints must use an unpartitioned spec");
        }
        String fieldName = args[2];
        Schema equalitySchema = table.schema().select(fieldName);
        int fieldId = table.schema().findField(fieldName).fieldId();
        OutputFile output = table.io().newOutputFile(
                table.location() + "/data/evolution-equality-delete-" + args[3]
                        + "-" + System.currentTimeMillis() + ".parquet");
        EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(output)
                .forTable(table)
                .rowSchema(equalitySchema)
                .withSpec(PartitionSpec.unpartitioned())
                .createWriterFunc(GenericParquetWriter::create)
                .equalityFieldIds(fieldId)
                .overwrite()
                .buildEqualityWriter();
        GenericRecord record = GenericRecord.create(equalitySchema);
        record.setField(fieldName, Integer.valueOf(args[3]));
        writer.write(record);
        writer.close();
        DeleteFile deleteFile = writer.toDeleteFile();
        table.newRowDelta().addDeletes(deleteFile).commit();
    }
}
'''
    String encodedFixture = new File(context.file.parentFile, "fixtures/MappingReadFixtures.java")
            .bytes.encodeBase64().toString()
    String fixtureDir = "/tmp/iceberg_reads_${UUID.randomUUID()}"
    def savedOptions = ["enable_sql_cache", "enable_count_push_down_for_external_table",
                        "enable_file_scanner_v2", "enable_external_table_batch_mode"].collectEntries { name ->
        [(name): sql("select @@${name}")[0][0]]
    }
    String encodedJava = javaSource.getBytes("UTF-8").encodeBase64().toString()

    sql """drop catalog if exists ${catalogName}"""
    sql """
        create catalog ${catalogName} properties (
            'type'='iceberg',
            'iceberg.catalog.type'='rest',
            'uri'='http://${externalEnvIp}:${restPort}',
            's3.access_key'='admin',
            's3.secret_key'='password',
            's3.endpoint'='http://${externalEnvIp}:${minioPort}',
            's3.region'='us-east-1',
            'meta.cache.iceberg.table.ttl-second'='0'
        )
    """

    try {
        runInSparkContainer(
                "mkdir -p ${fixtureDir} && cd ${fixtureDir} && " +
                "echo ${encodedJava} | base64 -d >AppendEvolutionEqualityDelete.java && " +
                "echo ${encodedFixture} | base64 -d >MappingReadFixtures.java && " +
                "javac -cp \"/opt/spark/jars/*\" AppendEvolutionEqualityDelete.java MappingReadFixtures.java")
        spark_iceberg_multi """
            create database if not exists demo.${dbName};
            drop table if exists demo.${dbName}.${tableName};
            create table demo.${dbName}.${tableName} (
                id int,
                category string,
                code string,
                event_time timestamp,
                payload struct<metric:int, label:string>
            ) using iceberg
            tblproperties (
                'format-version'='2',
                'write.format.default'='parquet'
            );
            insert into demo.${dbName}.${tableName} values
                (1, 'A', 'aa-1', timestamp '2026-01-01 01:00:00',
                    named_struct('metric', 10, 'label', 'base-a')),
                (2, 'A', 'aa-2', timestamp '2026-01-01 02:00:00',
                    named_struct('metric', 20, 'label', 'base-delete')),
                (3, 'B', 'bb-1', timestamp '2026-01-02 01:00:00',
                    named_struct('metric', 30, 'label', 'base-b')),
                (4, 'C', 'cc-1', timestamp '2026-01-03 01:00:00',
                    named_struct('metric', 40, 'label', 'base-c'));
        """
        String baseSnapshot = latestSnapshotId()
        sql """
            alter table `${catalogName}`.`${dbName}`.`${tableName}`
            create tag equality_base as of version ${baseSnapshot}
        """

        // Scenario PE-EQ01: an equality delete written under the original unpartitioned spec
        // must remain effective after later partition specs are added.
        runInSparkContainer(
                "java -cp \"${fixtureDir}:/opt/spark/jars/*\" AppendEvolutionEqualityDelete "
                        + "${dbName} ${tableName} id 2")
        String firstDeleteSnapshot = latestSnapshotId()

        // Scenario PE-EQ02: ADD identity/day/bucket fields and a nested child after the delete.
        spark_iceberg_multi """
            alter table demo.${dbName}.${tableName} add partition field category;
            alter table demo.${dbName}.${tableName} add partition field days(event_time);
            alter table demo.${dbName}.${tableName} add partition field bucket(8, id);
            alter table demo.${dbName}.${tableName} add column payload.extra string;
            insert into demo.${dbName}.${tableName} values
                (5, 'A', 'aa-3', timestamp '2026-02-01 01:00:00',
                    named_struct('metric', 50, 'label', 'added-a', 'extra', 'new-child')),
                (6, 'A', 'aa-4', timestamp '2026-02-01 02:00:00',
                    named_struct('metric', 60, 'label', 'added-delete', 'extra', 'new-child'));
        """
        String addedSnapshot = latestSnapshotId()

        // Scenario PE-EQ03: REPLACE day -> month while renaming/promoting nested fields.
        spark_iceberg_multi """
            alter table demo.${dbName}.${tableName}
                replace partition field days(event_time) with months(event_time);
            alter table demo.${dbName}.${tableName}
                replace partition field bucket(8, id) with truncate(2, code);
            alter table demo.${dbName}.${tableName}
                rename column payload.label to renamed_label;
            alter table demo.${dbName}.${tableName}
                alter column payload.metric type bigint;
            insert into demo.${dbName}.${tableName} values
                (7, 'A', 'aa-5', timestamp '2026-03-01 01:00:00',
                    named_struct('metric', 7000000000,
                        'renamed_label', 'replace-a', 'extra', 'renamed-child')),
                (8, 'A', 'aa-6', timestamp '2026-03-01 02:00:00',
                    named_struct('metric', 80,
                        'renamed_label', 'replace-delete', 'extra', 'renamed-child'));
        """

        // Scenario PE-EQ04: return to an unpartitioned spec and write equality deletes after
        // evolution. This covers delete files both before and after the multi-spec interval.
        spark_iceberg_multi """
            alter table demo.${dbName}.${tableName} drop partition field category;
            alter table demo.${dbName}.${tableName} drop partition field months(event_time);
            alter table demo.${dbName}.${tableName} drop partition field truncate(2, code);
        """
        runInSparkContainer(
                "java -cp \"${fixtureDir}:/opt/spark/jars/*\" AppendEvolutionEqualityDelete "
                        + "${dbName} ${tableName} id 6")
        runInSparkContainer(
                "java -cp \"${fixtureDir}:/opt/spark/jars/*\" AppendEvolutionEqualityDelete "
                        + "${dbName} ${tableName} id 8")
        String finalSnapshot = latestSnapshotId()
        sql """
            alter table `${catalogName}`.`${dbName}`.`${tableName}`
            create tag equality_final as of version ${finalSnapshot}
        """

        sql """switch ${catalogName}"""
        sql """use ${dbName}"""
        sql """refresh catalog ${catalogName}"""

        // Scenario PE-EQ05: partition-source filters honor equality deletes across every spec.
        qt_current_filter """
            select id from ${tableName} where category = 'A' order by id
        """
        qt_current_nested """
            select id, payload.metric from ${tableName}
            where event_time >= timestamp '2026-03-01 00:00:00'
              and payload.metric > 5000000000
            order by id
        """

        // Scenario PE-EQ06: numeric snapshots and tags select the matching delete/spec state.
        qt_base_tag """
            select id from ${tableName}@tag(equality_base)
            where category = 'A' order by id
        """
        qt_first_delete_snapshot """
            select id from ${tableName} for version as of ${firstDeleteSnapshot}
            where category = 'A' order by id
        """
        qt_added_snapshot """
            select id from ${tableName} for version as of ${addedSnapshot}
            where category = 'A' order by id
        """
        qt_final_tag """
            select id from ${tableName}@tag(equality_final)
            where category = 'A' order by id
        """

        // Before the delete, id is a regular file column. Afterwards the reader needs it to delete id=2.
        explain {
            sql "select /*+ SET_VAR(topn_lazy_materialization_threshold=10) */ id + 1 from ${tableName} for version as of ${baseSnapshot} order by code limit 3"
            contains("column_descs_lists[[`id` int NULL]]")
        }
        String deleted = "from ${tableName} for version as of ${firstDeleteSnapshot}"
        explain {
            sql "select /*+ SET_VAR(topn_lazy_materialization_threshold=10) */ id + 1 ${deleted} order by code limit 3"
            notContains("VMaterializeNode")
        }
        String mixed = "id + 1, upper(code) ${deleted} order by event_time limit 3"
        explain {
            sql "select /*+ SET_VAR(topn_lazy_materialization_threshold=10) */ ${mixed}"
            contains("column_descs_lists[[`code` text NULL]]")
        }
        assertEquals(sql("select /*+ SET_VAR(topn_lazy_materialization_threshold=0) */ ${mixed}"),
                sql("select /*+ SET_VAR(topn_lazy_materialization_threshold=10) */ ${mixed}"))

        // Both compatibility settings use FileScannerV2. Exercise eager and batched split planning instead.
        sql "set enable_external_table_batch_mode=false"
        sql """set enable_file_scanner_v2=true"""
        qt_scanner_v2 """
            select id from ${tableName} where category = 'A' order by id
        """
        sql "set enable_external_table_batch_mode=true"
        qt_scanner_v1 """
            select id from ${tableName} where category = 'A' order by id
        """

        List<List<String>> equalityFiles = stringRows("""
            select file_format from ${tableName}\$all_files
            where content = 2 order by file_path
        """)
        assertEquals(3, equalityFiles.size(),
                "${tableName} must contain all three equality-delete files")

        sql "set enable_sql_cache = false"
        // The partition sources are absent from the data files. Projecting the keys must
        // not change the rows surviving the single-key and composite equality deletes.
        sql "set enable_file_scanner_v2 = true"
        runInSparkContainer("java -cp \"${fixtureDir}:/opt/spark/jars/*\" AppendEvolutionEqualityDelete ${dbName}")
        sql "refresh catalog ${catalogName}"
        spark_iceberg "refresh table demo.${dbName}.identity_only"
        def beforeDeletes = spark_iceberg("""
            select snapshot_id from demo.${dbName}.identity_only.snapshots
            where operation = 'append'
        """)[0][0]
        def identityQueries = [
                "select rid from identity_only order by rid",
                "select part_key, rid, `zone,key`, zone, `key` from identity_only order by rid",
                "select rid from identity_only where part_key is null order by rid",
                "select rid from identity_only where part_key = 13 order by rid",
                "select count(*), count(part_key), sum(rid) from identity_only",
                "select rid, part_key, `zone,key` from identity_only for version as of ${beforeDeletes} order by rid"
        ]
        def expected = identityQueries.collect { statement ->
            spark_iceberg(statement.replace("from identity_only", "from demo.${dbName}.identity_only")
                    .replace("for version as of", "version as of"))
        }
        check_sqls_result_equal "select rid from identity_only order by rid", "select 3 union all select 4 order by 1"
        spark_iceberg "refresh table demo.${dbName}.identity_binary"
        def binarySnapshot = spark_iceberg("""select snapshot_id from demo.${dbName}.identity_binary.snapshots
                where operation = 'append'""")[0][0]
        check_sqls_result_equal "select rid from identity_binary order by rid", "select 2"
        check_sqls_result_equal "select rid from identity_binary for version as of ${binarySnapshot} order by rid",
                "select 1 union all select 2 order by 1"
        ["select rid from identity_binary order by rid",
         "select rid, part_key is not null from identity_binary order by rid",
         "select count(*), count(part_key), sum(rid) from identity_binary"].each { query ->
            assertSparkDorisResultEquals(spark_iceberg(query.replace("from identity_binary",
                    "from demo.${dbName}.identity_binary")), sql(query))
        }
        def compareKeys = {
            identityQueries.eachWithIndex { statement, index ->
                assertSparkDorisResultEquals(expected[index], sql(statement))
            }
        }
        compareKeys()
        sql """alter table identity_only set ('schema.name-mapping.default'=
            '[{"field-id":1,"names":["rid"]},{"field-id":2,"names":["zone,key"]}]')"""
        sql "refresh table identity_only"
        compareKeys()

        def encodings = ["parquet", "orc", "avro"]
        encodings.each { data ->
            encodings.each { tombstone ->
                String pair = "delete_${data}_${tombstone}"
                assertEquals([[data], [tombstone]], stringRows("""
                    select lower(file_format) from ${pair}\$files
                    group by content, file_format order by content
                """))
                // Hidden and projected keys must agree on NULL equality and delete sequence numbers.
                assertEquals([["2"], ["3"], ["4"]], stringRows("select rid from ${pair} order by rid"))
                assertEquals([["2", "8", null], ["3", "7", "99"], ["4", "7", null]],
                        stringRows("select rid, grp, marker from ${pair} order by rid"))
                assertEquals([["4"], ["2"]], stringRows(
                        "select rid from ${pair} where marker is null order by rid desc limit 2"))
                assertEquals([["3"]], stringRows("select count(*) from ${pair}"))
            }
        }
        // Unsupported fields added after the delete cannot poison an unrelated projection or hidden key.
        ["clock_time", "zoned_ns", "nested_clock"].each { field ->
            test {
                sql "select rid, ${field} from delete_parquet_parquet"
                exception "unsupported for Nereids"
            }
        }
        assertEquals([["4"]], stringRows("select rid from delete_parquet_parquet where grp=7 and marker is null"))

        // Row 1 predates field IDs. Row 2 is a native Parquet file and must ignore each alias change.
        ["parquet", "orc", "avro"].each { format ->
            String source = "imported_${format}"
            String sparkSource = "demo.${dbName}.${source}"
            def compareImported = {
                // The engines cache metadata independently, even when a property change keeps the snapshot ID.
                spark_iceberg "refresh table ${sparkSource}"
                sql "refresh table ${source}"
                def rows = spark_iceberg("select rid, score, metric from ${sparkSource} order by rid")
                assertSparkDorisResultEquals(rows, sql("select rid, score, metric from ${source} order by rid"))
                assertSparkDorisResultEquals(rows.collect { [it[2], it[1]] },
                        sql("select metric, score from ${source} order by rid"))
                assertSparkDorisResultEquals(rows.findAll { it[1] == null }.collect { [it[0]] },
                        sql("select rid from ${source} where score is null order by rid"))
                assertSparkDorisResultEquals(rows.findAll { it[1]?.toString() == "39" }.collect { [it[0]] },
                        sql("select rid from ${source} where score = 39 order by rid"))
            }
            // The fields in the imported row are reordered. Parquet alone starts with positional IDs.
            compareImported()
            ["Legacy", "legacy", null].each { alias ->
                String field = alias == null ? "" : """,{"field-id":2,"names":["${alias}"]}"""
                sql """alter table ${source} set ('schema.name-mapping.default'=
                    '[{"field-id":1,"names":["rid"]},{"field-id":3,"names":["metric"]}${field}]')"""
                compareImported()
            }
            spark_iceberg "alter table ${sparkSource} unset tblproperties ('schema.name-mapping.default')"
            compareImported()

            // Both the imported alias and the ID-bearing file belong to the renamed column.
            // The newly added column with its old spelling can only have values in the last file.
            spark_iceberg_multi """
                alter table ${sparkSource} rename column score to retained_score;
                alter table ${sparkSource} add column score int;
                insert into ${sparkSource} values (3, 73, 74, 75);
                alter table ${sparkSource} set tblproperties ('schema.name-mapping.default'=
                    '[{"field-id":1,"names":["rid"]},{"field-id":2,"names":["Legacy"]},
                      {"field-id":3,"names":["metric"]},{"field-id":4,"names":["score"]}]');
            """
            sql "refresh table ${source}"
            assertSparkDorisResultEquals(
                    spark_iceberg("select rid, retained_score, metric, score from ${sparkSource} order by rid"),
                    sql("select rid, retained_score, metric, score from ${source} order by rid"))
            check_sqls_result_equal "select rid from ${source} where score is not null order by rid",
                    "select rid from ${source} where rid = 3 order by rid"
        }

        // One file has IDs on rid and Legacy only. The other has all IDs. Neither file
        // may borrow a position or the name "metric" for a missing ID.
        String partial = "demo.${dbName}.partial_ids"
        spark_iceberg_multi """
            refresh table ${partial};
            insert into ${partial} values (2, 51, 63);
        """
        def comparePartial = {
            sql "refresh table partial_ids"
            def rows = spark_iceberg("select rid, score, metric from ${partial} order by rid")
            assertSparkDorisResultEquals(rows, sql("select rid, score, metric from partial_ids order by rid"))
            assertSparkDorisResultEquals(rows.findAll { it[2] == null }.collect { [it[0]] },
                    sql("select rid from partial_ids where metric is null order by rid"))
            check_sqls_result_equal "select score from partial_ids where metric is null", "select 39"
            check_sqls_result_equal "select rid from partial_ids where metric is not null", "select 2"
        }
        comparePartial()
        spark_iceberg """alter table ${partial} set tblproperties ('schema.name-mapping.default'=
            '[{"field-id":1,"names":["rid"]},{"field-id":2,"names":["metric"]},
              {"field-id":3,"names":["Legacy"]}]')"""
        comparePartial()
        // Invalid mappings must surface a planning error instead of silently changing fallback mode.
        String duplicateAlias = '[{"field-id":2,"names":["x"]},{"field-id":3,"names":["x"]}]'
        // JDBC can expose the parser's root cause without the outer property name.
        def invalidMappings = [
            ["{", "Unexpected end-of-input"],
            ["{}", "Cannot parse non-array mapping fields"],
            ["[42]", "Cannot parse non-object mapping field"],
            [duplicateAlias, "Multiple entries with same key: x"]
        ]
        invalidMappings.each { invalid, expectedError ->
            try {
                spark_iceberg """alter table ${partial} set tblproperties
                    ('schema.name-mapping.default'='${invalid}')"""
                sql "refresh table partial_ids"
                test {
                    sql "select score, metric from partial_ids order by rid"
                    exception expectedError
                }
            } finally {
                spark_iceberg "alter table ${partial} unset tblproperties ('schema.name-mapping.default')"
            }
            comparePartial()
        }

        // Keep one V2 file with both equality and position deletes. Writing a different
        // partition after the table upgrades to V3 must leave those deletes in force alongside its deletion vector.
        String history = "demo.${dbName}.delete_history"
        spark_iceberg_multi """
            drop table if exists ${history};
            create table ${history} (rid int, grp int, marker int) using iceberg
                tblproperties ('format-version'='2', 'write.format.default'='parquet',
                               'write.delete.mode'='merge-on-read');
            insert into ${history} select /*+ COALESCE(1) */ * from values
                (1, 10, 71), (2, 10, 72), (3, 10, 73), (4, 10, null) as t(rid, grp, marker);
        """
        def historySnapshot = {
            spark_iceberg("refresh table ${history}")
            spark_iceberg("select snapshot_id from ${history}.refs where name = 'main'")[0][0].toString()
        }
        String original = historySnapshot()
        runInSparkContainer("java -cp \"${fixtureDir}:/opt/spark/jars/*\" AppendEvolutionEqualityDelete " +
                "${dbName} delete_history marker 71")
        String equality = historySnapshot()
        spark_iceberg "delete from ${history} where rid = 2"
        String position = historySnapshot()
        // The new file repeats the deleted key with a higher sequence number. Its row must survive.
        spark_iceberg_multi """
            alter table ${history} add partition field grp;
            alter table ${history} set tblproperties ('format-version'='3');
            insert into ${history} select /*+ COALESCE(1) */ * from values
                (5, 20, 71), (6, 20, 76), (7, 20, null) as t(rid, grp, marker);
        """
        String upgraded = historySnapshot()
        spark_iceberg "delete from ${history} where rid = 6"
        def deletes = spark_iceberg("""
            select distinct content, upper(file_format) from ${history}.files where content <> 0
        """).collect { row -> "${row[0]}:${row[1]}".toString() }.sort()
        assertEquals(["1:PARQUET", "1:PUFFIN", "2:PARQUET"], deletes)
        sql "refresh catalog ${catalogName}"
        [original, equality, position, upgraded, null].each { snapshot ->
            String sparkRef = snapshot == null ? history : "${history} version as of ${snapshot}"
            String dorisRef = snapshot == null ? "delete_history" : "delete_history for version as of ${snapshot}"
            def rows = spark_iceberg("select rid, grp, marker from ${sparkRef} order by rid")
            assertSparkDorisResultEquals(rows, sql("select rid, grp, marker from ${dorisRef} order by rid"))
            assertSparkDorisResultEquals(rows.collect { [it[0]] }, sql("select rid from ${dorisRef} order by rid"))
            assertSparkDorisResultEquals(rows.findAll { it[2] == null }.collect { [it[0]] },
                    sql("select rid from ${dorisRef} where marker is null order by rid"))
            [true, false].each { push ->
                sql "set enable_count_push_down_for_external_table = ${push}"
                assertSparkDorisResultEquals([[rows.size()]], sql("select count(*) from ${dorisRef}"))
            }
        }
        check_sqls_result_equal "select rid from delete_history order by rid",
                "select 3 union all select 4 union all select 5 union all select 7 order by 1"
        check_sqls_result_equal "select rid from delete_history where marker = 71", "select 5"
    } finally {
        savedOptions.each { name, value -> sql "set ${name} = '${value}'" }
        sql """drop catalog if exists ${catalogName}"""
        runInSparkContainer("rm -f ${fixtureDir}/*.class ${fixtureDir}/*.java && if [ -d ${fixtureDir} ]; then rmdir ${fixtureDir}; fi")
    }
}
