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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.write.ConnectorChangelogMode;
import org.apache.doris.connector.spi.write.ConnectorWriteDistribution;
import org.apache.doris.thrift.TPaimonTableSink;
import org.apache.doris.thrift.TPaimonWriteBackendType;
import org.apache.doris.thrift.TPaimonWriteMode;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public class PaimonWritePlanProviderTest {

    @Test
    public void rustSelectionSupportsInsertAndOverwriteButNotChangelog() {
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(),
                new Path("file:/tmp/rust-write-selection"), new TableSchema(0,
                        Collections.singletonList(DataTypes.FIELD(0, "id", DataTypes.INT().notNull())),
                        0, Collections.emptyList(), Collections.singletonList("id"),
                        Collections.singletonMap("bucket", "2"), ""));
        ConnectorSession enabled = new PropertySession(Collections.emptyMap());
        List<String> columns = Collections.singletonList("id");
        for (TPaimonWriteMode mode : Arrays.asList(TPaimonWriteMode.APPEND, TPaimonWriteMode.OVERWRITE)) {
            Assertions.assertTrue(PaimonWritePlanProvider.rustWriterFallbackReason(
                    enabled, table, columns, Collections.emptyMap(), mode, List.of()).isEmpty());
        }
        Assertions.assertEquals(Optional.of("changelog_write"), PaimonWritePlanProvider.rustWriterFallbackReason(
                enabled, table, columns, Collections.emptyMap(), TPaimonWriteMode.CHANGELOG, List.of()));
        Assertions.assertEquals(Optional.of("rust_writer_disabled"), PaimonWritePlanProvider.rustWriterFallbackReason(
                new PropertySession(Collections.singletonMap("enable_paimon_rust_writer", "false")),
                table, columns, Collections.emptyMap(), TPaimonWriteMode.OVERWRITE, List.of()));
        table.options().put("changelog-producer", "input");
        Assertions.assertEquals(Optional.of("automatic_compaction"), PaimonWritePlanProvider.rustWriterFallbackReason(
                enabled, table, columns, Collections.emptyMap(), TPaimonWriteMode.APPEND, List.of()));
        table.options().put("write-only", "true");
        for (TPaimonWriteMode mode : Arrays.asList(TPaimonWriteMode.APPEND, TPaimonWriteMode.OVERWRITE)) {
            Assertions.assertTrue(PaimonWritePlanProvider.rustWriterFallbackReason(
                    enabled, table, columns, Collections.emptyMap(), mode, List.of()).isEmpty());
        }
        Assertions.assertEquals(Optional.of("changelog_write"), PaimonWritePlanProvider.rustWriterFallbackReason(
                enabled, table, columns, Collections.emptyMap(), TPaimonWriteMode.CHANGELOG, List.of()));
        table.options().put("changelog-file.format", "orc");
        Assertions.assertEquals(Optional.of("table_option:changelog-producer"),
                PaimonWritePlanProvider.rustWriterFallbackReason(
                        enabled, table, columns, Collections.emptyMap(), TPaimonWriteMode.APPEND, List.of()));
        table.options().remove("changelog-file.format");
        table.options().put("changelog-producer", "lookup");
        Assertions.assertEquals(Optional.of("table_option:changelog-producer"),
                PaimonWritePlanProvider.rustWriterFallbackReason(
                        enabled, table, columns, Collections.emptyMap(), TPaimonWriteMode.APPEND, List.of()));
        table.options().remove("changelog-producer");
        table.options().put("merge-engine", "first-row");
        Assertions.assertEquals(Optional.of("first_row_requires_compaction"),
                PaimonWritePlanProvider.rustWriterFallbackReason(
                        enabled, table, columns, Collections.emptyMap(), TPaimonWriteMode.APPEND, List.of()));
    }

    @Test
    public void jindoImplementationIsSharedByOssAndOssHdfs() {
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(),
                new Path("oss://bucket/warehouse/events"),
                new TableSchema(0, Collections.singletonList(DataTypes.FIELD(0, "id", DataTypes.INT())),
                        0, Collections.emptyList(), Collections.emptyList(),
                        Collections.singletonMap("bucket", "-1"), ""));
        PropertySession session = new PropertySession(Collections.emptyMap());
        List<String> columns = Collections.singletonList("id");
        Map<String, String> storage = new HashMap<>();
        storage.put("fs.oss.accessKeyId", "example");
        storage.put("fs.oss.accessKeySecret", "example");
        storage.put("fs.oss.impl", "com.aliyun.jindodata.oss.JindoOssFileSystem");
        storage.put("fs.oss.endpoint", "oss-cn-shanghai.aliyuncs.com");
        for (TPaimonWriteMode mode : Arrays.asList(TPaimonWriteMode.APPEND, TPaimonWriteMode.OVERWRITE)) {
            Assertions.assertEquals(Optional.empty(), PaimonWritePlanProvider.rustWriterFallbackReason(
                    session, table, columns, storage, mode, List.of("OSS")));
        }
        storage.put("fs.oss.endpoint", "custom.example.org");
        Assertions.assertEquals(Optional.empty(), PaimonWritePlanProvider.rustWriterFallbackReason(
                session, table, columns, storage, TPaimonWriteMode.APPEND, List.of("OSS")));
        Assertions.assertEquals(Optional.of("oss_hdfs"), PaimonWritePlanProvider.rustWriterFallbackReason(
                session, table, columns, storage, TPaimonWriteMode.APPEND, List.of("OSS_HDFS")));
        // A DLS endpoint identifies OSS-HDFS even without an explicit catalog flag.
        storage.put("fs.oss.endpoint", "cn-shanghai.oss-dls.aliyuncs.com");
        Assertions.assertEquals(Optional.of("oss_hdfs"), PaimonWritePlanProvider.rustWriterFallbackReason(
                session, table, columns, storage, TPaimonWriteMode.APPEND, List.of()));
    }

    @Test
    public void s3aKeysOfTheCatalogReachBothWriters(@TempDir java.nio.file.Path directory) throws Exception {
        for (String prefix : List.of("fs.s3a.", "paimon.s3.")) {
            for (String host : List.of("typed", "hadoop")) {
                String endpoint = "http://" + host + ":9000";
                Map<String, String> catalog = Map.of(
                        prefix + "endpoint", endpoint, prefix + "path.style.access", "true",
                        prefix + "access.key", "hadoop-ak", prefix + "secret.key", "hadoop-sk",
                        prefix + "connection.maximum", "7", "ipc.client.connect.timeout", "1");
                TPaimonTableSink sink = planInsert(
                        s3Table(directory.resolve(prefix + host), catalog, Map.of()), catalog);
                Map<String, String> storage = sink.getTableDesc().getStorageOptions();
                // The S3 libraries of the writers accept both names of a setting, so both need the same value.
                Map<String, String> expected = Map.of("s3.endpoint", endpoint,
                        "s3.path-style-access", "true", "s3.access-key", "hadoop-ak", "s3.secret-key", "hadoop-sk",
                        "fs.s3a.endpoint", endpoint, "fs.s3a.path.style.access", "true",
                        "fs.s3a.access.key", "hadoop-ak", "fs.s3a.secret.key", "hadoop-sk",
                        "fs.s3a.connection.maximum", "7");
                expected.forEach((name, value) -> Assertions.assertEquals(value, storage.get(name), prefix + name));
                Assertions.assertEquals("1", sink.getHadoopConfig().get("ipc.client.connect.timeout"));
                // A catalog with two endpoints keeps the Java writer.
                Assertions.assertEquals(
                        host.equals("typed") ? TPaimonWriteBackendType.FFI : TPaimonWriteBackendType.JNI,
                        sink.getBackendType(), prefix + host);
            }
        }
    }

    @Test
    public void siteFilesCanRuleOutTheRustWriter(@TempDir java.nio.file.Path directory) throws Exception {
        // Settings of site files are in the configuration of the table, but not in the properties of the catalog.
        FileStoreTable table = s3Table(
                directory, Map.of("fs.s3a.bucket.warehouse.endpoint", "http://site:9000"), Map.of());
        TPaimonTableSink sink = planInsert(table, Map.of());
        Assertions.assertEquals("s3_bucket_override", sink.getBackendSelectionReason());
        Assertions.assertEquals(TPaimonWriteBackendType.JNI, sink.getBackendType());
    }

    @Test
    public void optionsOfTheTableDoNotRedirectTheWriters(@TempDir java.nio.file.Path directory) throws Exception {
        // FE opens the files of a table without its options.
        Map<String, String> storage = planInsert(s3Table(directory, Map.of(), Map.of(
                "s3.endpoint", "http://table:9000", "fs.s3a.endpoint", "http://table:9000")), Map.of())
                .getTableDesc().getStorageOptions();
        Assertions.assertEquals("http://typed:9000", storage.get("s3.endpoint"));
        Assertions.assertEquals("http://typed:9000", storage.get("fs.s3a.endpoint"));
    }

    @Test
    public void aliasesInARestCatalogDoNotRedirectTheWriters(@TempDir java.nio.file.Path directory) throws Exception {
        // FE does not pass them to a REST catalog.
        TPaimonTableSink sink = planInsert(s3Table(directory, Map.of(), Map.of()), Map.of(
                "paimon.catalog.type", "rest", "paimon.s3.endpoint", "http://alias:9000",
                "fs.s3a.connection.maximum", "7"));
        Assertions.assertEquals("http://typed:9000", sink.getHadoopConfig().get("fs.s3a.endpoint"));
        Assertions.assertEquals("7", sink.getHadoopConfig().get("fs.s3a.connection.maximum"));
    }

    private static FileStoreTable s3Table(java.nio.file.Path directory, Map<String, String> catalogProperties,
            Map<String, String> options) throws Exception {
        return PaimonStorageSettingsTest.createTable(directory, catalogProperties, Schema.newBuilder()
                .column("id", DataTypes.INT()).option("bucket", "-1").options(options).build());
    }

    private static TPaimonTableSink planInsert(FileStoreTable table, Map<String, String> catalogProperties) {
        PaimonTableHandle tableHandle = new PaimonTableHandle(
                "db", "t", Collections.emptyList(), Collections.emptyList());
        tableHandle.setPaimonTable(table);
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.storageProperties = List.of(PaimonStorageSettingsTest.typedS3(Collections.emptyMap()));
        PropertySession session = new PropertySession(Collections.emptyMap());
        session.setCurrentTransaction(new PaimonConnectorTransaction(1, context));
        return new PaimonWritePlanProvider(
                PaimonCatalogProperties.of(catalogProperties), new RecordingPaimonCatalogOps(), context)
                .planWrite(session, handle(tableHandle, columns("id"), columns("id"), WriteOperation.INSERT))
                .getDataSink().getPaimonTableSink();
    }

    @Test
    public void charPaddingFollowsTheSessionVariableAndDefaultsToOn() {
        // ConnectorSessionBuilder passes every session variable on, so a planned write always has this one; a
        // session without it pads, as the variable does by default. MUTATION: ignoring the variable -> red.
        Assertions.assertTrue(PaimonWritePlanProvider.charPaddingEnabled(
                new PropertySession(Collections.singletonMap("enable_paimon_write_char_padding", "true"))));
        Assertions.assertFalse(PaimonWritePlanProvider.charPaddingEnabled(
                new PropertySession(Collections.singletonMap("enable_paimon_write_char_padding", "false"))));
        Assertions.assertTrue(PaimonWritePlanProvider.charPaddingEnabled(
                new PropertySession(Collections.emptyMap())));
    }

    @Test
    public void changelogModeMatchesJniWriterEncoding() {
        PaimonWritePlanProvider provider = new PaimonWritePlanProvider(null, null, null);
        ConnectorChangelogMode mode = provider.getChangelogMode().orElseThrow(AssertionError::new);

        Assertions.assertEquals(PaimonWritePlanProvider.ROW_KIND_COLUMN,
                mode.getOperationColumnName());
        Assertions.assertEquals(PaimonWritePlanProvider.INSERT_OPERATION, mode.getInsertValue());
        Assertions.assertEquals(PaimonWritePlanProvider.UPDATE_OPERATION, mode.getUpdateValue());
        Assertions.assertEquals(PaimonWritePlanProvider.DELETE_OPERATION, mode.getDeleteValue());
    }

    @Test
    public void paimonWritesRequireDedicatedExecVersion() {
        Assertions.assertThrows(DorisConnectorException.class,
                () -> PaimonWritePlanProvider.requireBeExecVersion(
                        PaimonWritePlanProvider.MIN_BE_EXEC_VERSION - 1));
        Assertions.assertDoesNotThrow(() -> PaimonWritePlanProvider.requireBeExecVersion(
                PaimonWritePlanProvider.MIN_BE_EXEC_VERSION));
    }

    @Test
    public void insertColumnNamesFollowBoundSchemaOrder() {
        ConnectorWriteHandle handle = handle(
                columns("score", "name", "id"),
                columns("id", "name", "score"),
                WriteOperation.INSERT);

        Assertions.assertEquals(Arrays.asList("id", "name", "score"),
                PaimonWritePlanProvider.outputColumnNames(handle));
    }

    @Test
    public void changelogColumnNamesPrefixRowKindToBoundSchema() {
        ConnectorWriteHandle handle = handle(
                columns("score", "id"),
                columns("id", "name", "score"),
                WriteOperation.UPDATE);

        Assertions.assertEquals(
                Arrays.asList(PaimonWritePlanProvider.ROW_KIND_COLUMN, "id", "name", "score"),
                PaimonWritePlanProvider.outputColumnNames(handle));
    }

    @Test
    public void partialPrimaryKeyWriteRequiresPartialUpdateMergeEngine() {
        Assertions.assertThrows(DorisConnectorException.class,
                () -> PaimonWritePlanProvider.validateWriteColumnsForMergeEngine(
                        2, 3, true, CoreOptions.MergeEngine.FIRST_ROW));

        Assertions.assertDoesNotThrow(
                () -> PaimonWritePlanProvider.validateWriteColumnsForMergeEngine(
                        2, 3, true, CoreOptions.MergeEngine.PARTIAL_UPDATE));
    }

    @Test
    public void fullOrAppendOnlyWriteDoesNotRequirePartialUpdateMergeEngine() {
        Assertions.assertDoesNotThrow(() -> PaimonWritePlanProvider.validateWriteColumnsForMergeEngine(
                3, 3, true, CoreOptions.MergeEngine.FIRST_ROW));
        Assertions.assertDoesNotThrow(() -> PaimonWritePlanProvider.validateWriteColumnsForMergeEngine(
                2, 3, false, CoreOptions.MergeEngine.FIRST_ROW));
    }

    @Test
    public void writeColumnsKeepInstantSemanticsInsideContainersRegardlessOfLegacyFlags() {
        // A civil DATETIMEV2 write boundary would collapse both instants of a DST fold.
        List<DataField> fields = Arrays.asList(
                DataTypes.FIELD(0, "instant", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)),
                DataTypes.FIELD(1, "local_time", DataTypes.TIMESTAMP(6)),
                DataTypes.FIELD(2, "items", DataTypes.ARRAY(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))),
                DataTypes.FIELD(3, "record", DataTypes.ROW(
                        DataTypes.FIELD(4, "instant", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)))));
        for (boolean flag : new boolean[] {false, true}) {
            List<ConnectorColumn> columns = PaimonWritePlanProvider.mapWriteColumns(
                    fields, Collections.emptyList(), new PaimonTypeMapping.Options(flag, flag));
            Assertions.assertEquals(ConnectorType.of("TIMESTAMPTZ", 6, 0), columns.get(0).getType());
            Assertions.assertEquals(ConnectorType.of("DATETIMEV2", 6, 0), columns.get(1).getType());
            Assertions.assertEquals(ConnectorType.of("TIMESTAMPTZ", 3, 0),
                    columns.get(2).getType().getChildren().get(0));
            Assertions.assertEquals(ConnectorType.of("TIMESTAMPTZ", 6, 0),
                    columns.get(3).getType().getChildren().get(0));
        }
    }

    @Test
    public void writeColumnsConvertPaimonDefaultsToDorisSqlAndPreserveSchemaProperties() {
        List<ConnectorColumn> columns = PaimonWritePlanProvider.mapWriteColumns(
                Arrays.asList(
                        new DataField(7, "id", DataTypes.INT().notNull(), "identifier"),
                        new DataField(9, "note", DataTypes.STRING(), null, "default-note"),
                        new DataField(11, "ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))),
                Collections.singletonList("ID"), PaimonTypeMapping.Options.DEFAULT);

        Assertions.assertFalse(columns.get(0).isNullable());
        Assertions.assertTrue(columns.get(0).isKey());
        Assertions.assertEquals(7, columns.get(0).getUniqueId());
        Assertions.assertEquals("default-note", columns.get(1).getDefaultValue());
        Assertions.assertEquals("'default-note'", columns.get(1).getDefaultValueSql());
        Assertions.assertTrue(columns.get(2).isWithTimeZone());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> columns.add(columns.get(0)));
    }

    @Test
    public void fixedBucketAppendTableWithoutWriteOnlyRequiresSingleWriter() {
        // A fixed-bucket table whose bucket key cannot be routed natively (DATE) falls back to the
        // planner distribution. Unless the table is write-only, its writers also compact, and two
        // writers compacting the same bucket conflict, so the write must be gathered to one writer.
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(
                Collections.emptyList(), Collections.emptyList(), fixedBucketOptions(false),
                BucketMode.HASH_FIXED));
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.EXTERNAL_UNPARTITIONED, writeDistribution(
                Collections.emptyList(), Collections.emptyList(), fixedBucketOptions(true),
                BucketMode.HASH_FIXED));
    }

    @Test
    public void primaryKeyAndDynamicBucketTablesRequireSingleWriter() {
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(
                Collections.emptyList(), Collections.singletonList("dt"), fixedBucketOptions(true),
                BucketMode.HASH_FIXED));
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(
                Collections.emptyList(), Collections.singletonList("id"), dynamicBucketOptions(),
                BucketMode.HASH_DYNAMIC));
        // The primary key leaves out the partition column, so an upsert can move a key across
        // partitions and the bucket of a key comes from the cross-partition index.
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(
                Collections.singletonList("region"), Collections.singletonList("id"), dynamicBucketOptions(),
                BucketMode.KEY_DYNAMIC));
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.EXECUTION_ANY, writeDistribution(
                Collections.emptyList(), Collections.emptyList(), dynamicBucketOptions(),
                BucketMode.BUCKET_UNAWARE));
    }

    @Test
    public void hashDynamicTableIgnoresAssignerParallelismAndStaysSingleWriter() {
        // HASH_DYNAMIC has no concurrent route: its bucket assigner keeps the key-to-bucket index in
        // writer state. Paimon's own assigner-parallelism option must not be read as permission to
        // spread the write across Doris writers, which would each assign buckets from a partial index.
        Map<String, String> options = new HashMap<>(dynamicBucketOptions());
        options.put(CoreOptions.DYNAMIC_BUCKET_ASSIGNER_PARALLELISM.key(), "4");
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(
                Collections.emptyList(), Collections.singletonList("id"), options,
                BucketMode.HASH_DYNAMIC));
    }

    @Test
    public void routableFixedBucketTableUsesPaimonBucketRoute() {
        // Every route field has a natively routable type and the table uses Paimon's default bucket
        // function, so the BE exchange can reproduce Paimon's stateless fixed-bucket route. The route
        // lists the partition fields first and then the bucket fields, and IDENTITY keeps each
        // (partition, bucket) on one writer. This compacting append table would otherwise be
        // gathered to a single writer.
        ConnectorWriteDistribution distribution = fixedBucketDistribution(Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "part", DataTypes.STRING())),
                Collections.singletonList("part"), Collections.emptyMap());

        Assertions.assertEquals(ConnectorWriteDistribution.Mode.EXTERNAL_HASH, distribution.getMode());
        Assertions.assertEquals(Arrays.asList("part", "id"), distribution.getRouteColumns());
        Assertions.assertEquals("paimon_fixed_bucket", distribution.getPartitionFunction());
        Map<String, String> functionOptions = new HashMap<>();
        functionOptions.put("num_buckets", "4");
        functionOptions.put("partition_field_indexes", "0");
        functionOptions.put("bucket_field_indexes", "1");
        Assertions.assertEquals(functionOptions, distribution.getPartitionFunctionOptions());
        Assertions.assertEquals(ConnectorWriteDistribution.WriterAssignment.IDENTITY,
                distribution.getWriterAssignment());
    }

    @Test
    public void unroutableFixedBucketTablesFallBackToSingleWriter() {
        // The BE route only implements Paimon's default bucket function. A table that buckets by
        // another function would have its rows of one bucket spread across writers.
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, fixedBucketDistribution(
                Collections.singletonList(new DataField(0, "id", DataTypes.INT())),
                Collections.emptyList(),
                Collections.singletonMap(CoreOptions.BUCKET_FUNCTION_TYPE.key(), "mod")).getMode());
        // The partition fields are part of the route, so a partition key the BE cannot hash the way
        // Paimon does disables the route as well, not only an unroutable bucket key.
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, fixedBucketDistribution(
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "dt", DataTypes.DATE())),
                Collections.singletonList("dt"), Collections.emptyMap()).getMode());
    }

    @Test
    public void defaultedFixedBucketRouteFieldsFallBackToSingleWriter() {
        // Paimon's writer fills a schema default before it computes the bucket, while the BE exchange
        // routes the value it receives, including an explicit NULL. A defaulted route field can
        // therefore send rows of one bucket to two writers, so it must disable the native route.
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, fixedBucketDistribution(
                Collections.singletonList(new DataField(0, "id", DataTypes.INT(), null, "1")),
                Collections.emptyList(), Collections.emptyMap()).getMode());
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, fixedBucketDistribution(
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "part", DataTypes.STRING(), null, "default-partition")),
                Collections.singletonList("part"), Collections.emptyMap()).getMode());
    }

    @Test
    public void charRouteFieldsFallBackToSingleWriterWhenCharPaddingIsOn() {
        // The writer pads a CHAR value before Paimon computes the partition and the bucket of the row, while the
        // BE exchange would hash the unpadded value. Several writers would then write and compact one bucket, and
        // Paimon gives up committing the compaction (LSM conflicts) after the rows are committed, so a
        // full-compaction changelog goes missing. MUTATION: routing CHAR natively with padding on -> red.
        List<DataField> charKey = Arrays.asList(
                new DataField(0, "c", DataTypes.CHAR(3).notNull()),
                new DataField(1, "v", DataTypes.INT()));
        Map<String, String> options = Collections.singletonMap(CoreOptions.BUCKET.key(), "4");
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(charKey,
                Collections.emptyList(), Collections.singletonList("c"), options, BucketMode.HASH_FIXED, true)
                .getMode());
        Assertions.assertEquals("paimon_fixed_bucket", writeDistribution(charKey,
                Collections.emptyList(), Collections.singletonList("c"), options, BucketMode.HASH_FIXED, false)
                .getPartitionFunction());
        // The partition fields are routing fields as well.
        List<DataField> charPartition = Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(1, "part", DataTypes.CHAR(3)));
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, fixedBucketDistribution(charPartition,
                Collections.singletonList("part"), Collections.emptyMap(), true).getMode());
        Assertions.assertEquals("paimon_fixed_bucket", fixedBucketDistribution(charPartition,
                Collections.singletonList("part"), Collections.emptyMap(), false).getPartitionFunction());
    }

    @Test
    public void charRouteFieldsOfOrcTablesFallBackToSingleWriterButTheRowKindFieldIsRoutedNatively() {
        // The writer pads the CHAR values of a table that writes ORC files as it pads those of any table, so that
        // Doris writes the padded keys Spark and Flink write, and its UPDATE and DELETE rows reach them. Such a
        // routing field falls back to a single writer, whether file.format or file.format.per.level names ORC.
        // The writer never pads the table's rowkind.field, so BE routes that one natively. MUTATION: routing the
        // CHAR bucket key or partition field of an ORC table natively, or falling back for the rowkind.field -> red.
        List<DataField> charKey = Arrays.asList(
                new DataField(0, "c", DataTypes.CHAR(3).notNull()),
                new DataField(1, "v", DataTypes.INT()));
        Map<String, String> orc = new HashMap<>();
        orc.put(CoreOptions.BUCKET.key(), "4");
        orc.put(CoreOptions.FILE_FORMAT.key(), "orc");
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(charKey,
                Collections.emptyList(), Collections.singletonList("c"), orc, BucketMode.HASH_FIXED, true).getMode());
        Assertions.assertEquals("paimon_fixed_bucket", writeDistribution(charKey, Collections.emptyList(),
                Collections.singletonList("c"), orc, BucketMode.HASH_FIXED, false).getPartitionFunction());
        Map<String, String> orcAtALevel = new HashMap<>();
        orcAtALevel.put(CoreOptions.BUCKET.key(), "4");
        orcAtALevel.put(CoreOptions.FILE_FORMAT_PER_LEVEL.key(), "5:orc");
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(charKey,
                Collections.emptyList(), Collections.singletonList("c"), orcAtALevel, BucketMode.HASH_FIXED, true)
                .getMode());

        // A table partitioned by a CHAR field and bucketed by id.
        List<DataField> charPartition = Arrays.asList(
                new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "p", DataTypes.CHAR(3).notNull()));
        Assertions.assertEquals(ConnectorWriteDistribution.Mode.GATHER, writeDistribution(charPartition,
                Collections.singletonList("p"), Arrays.asList("id", "p"), orc, BucketMode.HASH_FIXED, true)
                .getMode());
        Map<String, String> rowKindPartition = new HashMap<>();
        rowKindPartition.put(CoreOptions.BUCKET.key(), "4");
        rowKindPartition.put(CoreOptions.ROWKIND_FIELD.key(), "p");
        Assertions.assertEquals("paimon_fixed_bucket", writeDistribution(charPartition,
                Collections.singletonList("p"), Arrays.asList("id", "p"), rowKindPartition, BucketMode.HASH_FIXED,
                true).getPartitionFunction());
    }

    private static ConnectorWriteDistribution.Mode writeDistribution(List<String> partitionKeys,
            List<String> primaryKeys, Map<String, String> options, BucketMode expectedBucketMode) {
        List<DataField> fields = Arrays.asList(
                new DataField(0, "id", DataTypes.INT().notNull()),
                new DataField(1, "dt", DataTypes.DATE().notNull()),
                new DataField(2, "region", DataTypes.STRING().notNull()));
        return writeDistribution(fields, partitionKeys, primaryKeys, options, expectedBucketMode, true)
                .getMode();
    }

    private static ConnectorWriteDistribution writeDistribution(List<DataField> fields,
            List<String> partitionKeys, List<String> primaryKeys, Map<String, String> options,
            BucketMode expectedBucketMode, boolean charPadding) {
        int highestFieldId = fields.stream().mapToInt(DataField::id).max().getAsInt();
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(),
                new Path("file:///tmp/paimon-write-distribution/tbl"),
                new TableSchema(0L, fields, highestFieldId, partitionKeys, primaryKeys, options, ""));
        Assertions.assertEquals(expectedBucketMode, table.bucketMode(), "fixture bucket mode");
        PaimonTableHandle handle = new PaimonTableHandle("db", "tbl", partitionKeys, primaryKeys);
        handle.setPaimonTable(table);
        return new PaimonWritePlanProvider(null, null, null).getWriteDistribution(new PropertySession(
                Collections.singletonMap(PaimonWritePlanProvider.ENABLE_CHAR_PADDING, Boolean.toString(charPadding))),
                handle);
    }

    /** A compacting append table with 4 fixed buckets keyed by {@code id}. */
    private static ConnectorWriteDistribution fixedBucketDistribution(List<DataField> fields,
            List<String> partitionKeys, Map<String, String> extraOptions) {
        return fixedBucketDistribution(fields, partitionKeys, extraOptions, true);
    }

    private static ConnectorWriteDistribution fixedBucketDistribution(List<DataField> fields,
            List<String> partitionKeys, Map<String, String> extraOptions, boolean charPadding) {
        Map<String, String> options = new HashMap<>(extraOptions);
        options.put(CoreOptions.BUCKET.key(), "4");
        options.put(CoreOptions.BUCKET_KEY.key(), "id");
        return writeDistribution(fields, partitionKeys, Collections.emptyList(), options,
                BucketMode.HASH_FIXED, charPadding);
    }

    private static Map<String, String> fixedBucketOptions(boolean writeOnly) {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "2");
        options.put(CoreOptions.BUCKET_KEY.key(), "dt");
        options.put(CoreOptions.WRITE_ONLY.key(), Boolean.toString(writeOnly));
        return options;
    }

    private static Map<String, String> dynamicBucketOptions() {
        return Collections.singletonMap(CoreOptions.BUCKET.key(), "-1");
    }

    private static List<ConnectorColumn> columns(String... names) {
        return Arrays.stream(names)
                .map(name -> new ConnectorColumn(
                        name, ConnectorType.of("INT"), null, true, null))
                .collect(Collectors.toList());
    }

    private static ConnectorWriteHandle handle(List<ConnectorColumn> columns,
            List<ConnectorColumn> boundTargetColumns, WriteOperation operation) {
        return handle(null, columns, boundTargetColumns, operation);
    }

    private static ConnectorWriteHandle handle(ConnectorTableHandle tableHandle, List<ConnectorColumn> columns,
            List<ConnectorColumn> boundTargetColumns, WriteOperation operation) {
        return new ConnectorWriteHandle() {
            @Override
            public ConnectorTableHandle getTableHandle() {
                return tableHandle;
            }

            @Override
            public List<ConnectorColumn> getColumns() {
                return columns;
            }

            @Override
            public List<ConnectorColumn> getBoundTargetColumns() {
                return boundTargetColumns;
            }

            @Override
            public boolean isOverwrite() {
                return false;
            }

            @Override
            public Map<String, String> getStaticPartitionSpec() {
                return Collections.emptyMap();
            }

            @Override
            public WriteOperation getWriteOperation() {
                return operation;
            }
        };
    }

    /** A session holding boolean session variables, read as ConnectorSessionImpl reads them. */
    private static final class PropertySession implements ConnectorSession {
        private final Map<String, String> properties;
        private ConnectorTransaction transaction;

        PropertySession(Map<String, String> properties) {
            this.properties = properties;
        }

        @Override
        public Optional<ConnectorTransaction> getCurrentTransaction() {
            return Optional.ofNullable(transaction);
        }

        @Override
        public void setCurrentTransaction(ConnectorTransaction txn) {
            transaction = txn;
        }

        @Override
        public String getQueryId() {
            return "q";
        }

        @Override
        public String getUser() {
            return "u";
        }

        @Override
        public String getTimeZone() {
            return "UTC";
        }

        @Override
        public String getLocale() {
            return "en_US";
        }

        @Override
        public long getCatalogId() {
            return 0;
        }

        @Override
        public String getCatalogName() {
            return "c";
        }

        @Override
        public <T> T getProperty(String name, Class<T> type) {
            String value = properties.get(name);
            return value == null ? null : type.cast(Boolean.valueOf(value));
        }

        @Override
        public Map<String, String> getCatalogProperties() {
            return Collections.emptyMap();
        }
    }
}
