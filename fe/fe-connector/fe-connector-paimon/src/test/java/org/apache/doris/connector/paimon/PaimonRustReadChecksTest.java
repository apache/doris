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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TPaimonTableDesc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PaimonRustReadChecksTest {
    @TempDir
    java.nio.file.Path tempDir;

    @Test
    public void ordinarySplitsFallBackFromNativeToRustThenJni() throws Exception {
        FileStoreTable table = table(fileLocation("routing"), Collections.emptyMap(), DataTypes.INT());
        PaimonTableHandle handle = new PaimonTableHandle("db", "routing", Collections.emptyList(),
                Collections.emptyList());
        DataFileMeta file = file("data.parquet", table.schema().id(), null);
        DataSplit raw = split(file);
        DataSplit logical = split(false, false, file);
        DataSplit external = split(false, false, file("external.parquet", table.schema().id(),
                "s3://other/external.parquet"));
        List<DataSplit> splits = Arrays.asList(raw, logical, external);
        PaimonReaderSelector readers = readers(enabledSession(), handle, table, splits);
        Assertions.assertEquals(PaimonReaderSelector.Reader.NATIVE, readers.select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST, readers.select(logical, logical.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers.select(external, external.convertToRawFiles()));
        PaimonReaderSelector disabled = readers(session(false, true), handle, table, splits);
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, disabled.select(logical, logical.convertToRawFiles()));
    }

    @Test
    public void sessionForceJniOverridesNativeAndRust() throws Exception {
        FileStoreTable table = table(fileLocation("session-force"), Collections.emptyMap(), DataTypes.INT());
        PaimonTableHandle handle = new PaimonTableHandle("db", "routing", Collections.emptyList(),
                Collections.emptyList());
        DataFileMeta file = file("data.parquet", table.schema().id(), null);
        DataSplit raw = split(file);
        DataSplit logical = split(false, false, file);
        PaimonReaderSelector forced = readers(session(true, true, true), handle, table, Arrays.asList(raw, logical));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(logical, logical.convertToRawFiles()));
    }

    @Test
    public void systemTableForceDisablesOnlyNative() throws Exception {
        FileStoreTable table = table(fileLocation("system-force"), Collections.emptyMap(), DataTypes.INT());
        DataSplit raw = split(file("data.parquet", table.schema().id(), null));
        List<DataSplit> splits = Collections.singletonList(raw);
        PaimonTableHandle audit = PaimonTableHandle.forSystemTable("db", "t", "audit_log", true);
        audit.setSystemTableSource(table);
        PaimonTableHandle binlog = PaimonTableHandle.forSystemTable("db", "t", "binlog", true);
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST,
                readers(enabledSession(), audit, table, splits).select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers(enabledSession(), binlog, table, splits).select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers(session(true, true, true), audit, table, splits).select(raw, raw.convertToRawFiles()));
    }

    @Test
    public void forceJniAlsoAppliesToVariantProjection() throws Exception {
        LocalFileIO fileIO = LocalFileIO.create();
        Path location = new Path(fileLocation("variant-force"));
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("v", new org.apache.paimon.types.VariantType()).option("file.format", "parquet").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
        DataSplit raw = split(file("data.parquet", table.schema().id(), null));
        PaimonReaderSelector normal = readers(enabledSession(), handle, table, Collections.singletonList(raw));
        Assertions.assertEquals(PaimonReaderSelector.Reader.NATIVE, normal.select(raw, raw.convertToRawFiles()));
        PaimonReaderSelector forced = readers(session(true, true, true), handle, table, Collections.singletonList(raw));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(raw, raw.convertToRawFiles()));
    }

    private static PaimonReaderSelector readers(ConnectorSession session, PaimonTableHandle handle,
            FileStoreTable table, List<DataSplit> splits) {
        ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                Collections.singletonList(new PaimonColumnHandle("v", 0)))
                .backendCapabilities(Collections.singleton(PaimonRustReadChecks.BACKEND_CAPABILITY)).build();
        PaimonScanProjection projection = new PaimonScanProjection(table.rowType(), request.getColumns(),
                request.getFilter(), false);
        PaimonScanTableResolver tables = new PaimonScanTableResolver(PaimonCatalogProperties.of(new HashMap<>()),
                new RecordingPaimonCatalogOps(), null);
        return new PaimonReaderSelector(null, session, request, table, projection, tables, splits);
    }

    @Test
    public void compatibleSplitUsesRustOnlyWhenEveryPlanGateIsEnabled() throws Exception {
        FileStoreTable table = table(fileLocation("compatible"), Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertTrue(selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(session(false, true), true, table, Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertTrue(selector(session(true, false), true, table, Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(session(true, true, true), true, table, Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), false, table, Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), true, table, Collections.emptyMap(),
                true, false, false).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), true, table, Collections.emptyMap(),
                false, true, false).canRead(split));
        Assertions.assertTrue(selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, true).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, true).canRead(split(file("data.orc", table.schema().id(), null))));
    }

    @Test
    public void latestFullConsumesThePinnedSplit() throws Exception {
        FileStoreTable table = table(fileLocation("latest-full"),
                Collections.singletonMap(CoreOptions.SCAN_MODE.key(), "latest-full"), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertTrue(selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, false).canRead(split));
    }

    @Test
    public void locationSchemeAndCredentialsStayOnTheVerifiedAllowlist() {
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedLocationScheme("file:///warehouse/t"));
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedLocationScheme("s3://bucket/t"));
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedLocationScheme("relative/path"));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedLocationScheme("gs://bucket/t"));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedLocationScheme(null));
    }

    @Test
    public void ossHdfsCannotUseTheObjectStoreReader() throws Exception {
        FileStoreTable table = table("oss://bucket/table", Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));
        for (Map<String, String> properties : Arrays.asList(
                Map.of("fs.oss-hdfs.support", "true"), Map.of("oss.hdfs.enabled", "TRUE"),
                Map.of("fs.oss.endpoint", "https://region.oss-dls.aliyuncs.com:443"),
                Map.of("AWS_ENDPOINT", "region.oss-dls.aliyuncs.com"))) {
            PaimonRustReadChecks selector = selector(enabledSession(), true, table, properties,
                    false, false, false);
            Assertions.assertFalse(selector.canRead(split), properties.toString());
            Assertions.assertFalse(selector.canPlanVectorSearch());
        }
        Assertions.assertTrue(selector(enabledSession(), true, table,
                Map.of("fs.oss.impl", "com.aliyun.jindodata.oss.JindoOssFileSystem",
                        "fs.oss.endpoint", "oss-region.aliyuncs.com"), false, false, false).canRead(split));
    }

    @Test
    public void s3RequiresTranslatableCredentials() throws Exception {
        FileStoreTable table = table("s3://bucket/table", Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertFalse(selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, false).canRead(split));

        Map<String, String> staticKeys = new HashMap<>();
        staticKeys.put("AWS_ACCESS_KEY", "access");
        staticKeys.put("AWS_SECRET_KEY", "secret");
        Assertions.assertTrue(selector(enabledSession(), true, table, staticKeys,
                false, false, false).canRead(split));

        Map<String, String> anonymous = Collections.singletonMap("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        Assertions.assertTrue(selector(enabledSession(), true, table, anonymous,
                false, false, false).canRead(split));

        Map<String, String> conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        Assertions.assertFalse(selector(enabledSession(), true, table, conflicting,
                false, false, false).canRead(split));

        conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/example");
        Assertions.assertFalse(selector(enabledSession(), true, table, conflicting,
                false, false, false).canRead(split));

        conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_TOKEN", "session-token");
        Assertions.assertFalse(selector(enabledSession(), true, table, conflicting,
                false, false, false).canRead(split));
    }

    @Test
    public void hdfsRejectsAuthenticationHaAndUnknownFilesystemOptions() {
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedHdfsBackend(Collections.emptyMap()));
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("fs.defaultFS", "hdfs://namenode")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("hadoop.security.authentication", "kerberos")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("dfs.nameservices", "cluster")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("dfs.client.failover.proxy.provider.cluster", "provider")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("hadoop.username", "alice")));
    }

    @Test
    public void orcTimestampLtzAndCrossFilesystemFilesUseJni() throws Exception {
        FileStoreTable table = table(fileLocation("timestamp-ltz"), Collections.emptyMap(),
                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3));
        PaimonRustReadChecks selector = selector(enabledSession(), true, table,
                Collections.emptyMap(), false, false, false);

        Assertions.assertFalse(selector.canRead(split(file("data.orc", table.schema().id(), null))));
        Assertions.assertTrue(selector.canRead(split(file("data.parquet", table.schema().id(), null))));
        Assertions.assertFalse(selector.canRead(split(
                file("data.parquet", table.schema().id(), "s3://external/data.parquet"))));
    }

    @Test
    public void externalPathsMustShareTheTableFileSystem() throws Exception {
        FileStoreTable table = table(fileLocation("external"), Collections.emptyMap(), DataTypes.INT());
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, false);
        long id = table.schema().id();
        DataFileMeta external = file("a.parquet", id, fileLocation("other") + "a.parquet");
        Assertions.assertTrue(reader.canRead(split(file("data.parquet", id, null), external)));
        for (String path : List.of("s3://other/a.parquet", "file://other/a.parquet",
                "invalid uri", "relative/a.parquet")) {
            Assertions.assertFalse(reader.canRead(split(external, file("b.parquet", id, path))), path);
        }
    }

    @Test
    public void unsupportedMergeOptionsAreRejectedByEngine() {
        Map<String, String> options = new HashMap<>();
        options.put("fields.v.ignore-delete", "true");
        Assertions.assertTrue(PaimonRustReadChecks.hasRustUnsupportedMergeOption(
                options, CoreOptions.MergeEngine.PARTIAL_UPDATE));
        Assertions.assertTrue(PaimonRustReadChecks.hasRustUnsupportedMergeOption(
                Collections.singletonMap("fields.v.sequence-group", "v"), CoreOptions.MergeEngine.AGGREGATE));
        Assertions.assertFalse(PaimonRustReadChecks.hasRustUnsupportedMergeOption(
                Collections.singletonMap("partial-update.ignore-delete", "true"),
                CoreOptions.MergeEngine.PARTIAL_UPDATE));
    }

    @Test
    public void timestampLtzDetectionTraversesNestedTypes() {
        DataType nested = DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(),
                DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)))));
        Assertions.assertTrue(PaimonRustReadChecks.containsTimestampLtz(nested));
        Assertions.assertFalse(PaimonRustReadChecks.containsTimestampLtz(
                DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP(3)))));
    }

    @Test
    public void year3000CurrentHighPrecisionTimestampUsesJniIncludingNestedFields() throws Exception {
        LocalDateTime year3000 = LocalDateTime.parse("3000-01-02T03:04:05.123456789");
        Assertions.assertEquals(year3000, Timestamp.fromLocalDateTime(year3000).toLocalDateTime());
        FileStoreTable timestamp9 = table(fileLocation("timestamp-9"), Collections.emptyMap(),
                DataTypes.TIMESTAMP(9));
        Assertions.assertFalse(selector(enabledSession(), true, timestamp9, Collections.emptyMap(),
                false, false, false).canRead(split(file("data.parquet", timestamp9.schema().id(), null))));

        FileStoreTable nestedTimestamp9 = table(fileLocation("nested-timestamp-9"), Collections.emptyMap(),
                DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP(9)))));
        Assertions.assertFalse(selector(enabledSession(), true, nestedTimestamp9, Collections.emptyMap(),
                false, false, false)
                .canRead(split(file("data.parquet", nestedTimestamp9.schema().id(), null))));

        FileStoreTable timestamp6 = table(fileLocation("timestamp-6"), Collections.emptyMap(),
                DataTypes.TIMESTAMP(6));
        Assertions.assertTrue(selector(enabledSession(), true, timestamp6, Collections.emptyMap(),
                false, false, false).canRead(split(file("data.parquet", timestamp6.schema().id(), null))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"deduplicate", "partial-update"})
    public void ignoreDeleteRequiresZeroDeletesInEveryFile(String engine) throws Exception {
        Path location = new Path(fileLocation("ignore-delete-" + engine));
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("deletion-vectors.enabled", "false")
                .option("merge-engine", engine).option(engine + ".ignore-delete", "true").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, false);
        long id = table.schema().id();
        DataFileMeta clean = keyedFile("clean.parquet", id, 0L);
        Assertions.assertEquals("partial-update".equals(engine), reader.canPlanVectorSearch());
        Assertions.assertTrue(reader.canRead(split(clean)));
        // A raw snapshot rejects retracts independently. Use a merge to isolate the ignore-delete check.
        Assertions.assertTrue(reader.canRead(expandedSplit(keyedFile("next.parquet", id, 0L))));
        Assertions.assertFalse(reader.canRead(expandedSplit(keyedFile("deleted.parquet", id, 1L))));
        Assertions.assertFalse(reader.canRead(expandedSplit(keyedFile("unknown.parquet", id, null))));
    }

    @ParameterizedTest
    @ValueSource(strings = {"aggregation", "partial-update"})
    public void auditRequiresJavaForLookupReducers(String engine) throws Exception {
        Path location = new Path(fileLocation("audit-lookup-" + engine));
        LocalFileIO io = LocalFileIO.create();
        new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("deletion-vectors.enabled", "false")
                .option("merge-engine", engine)
                .option("changelog-producer", "lookup").build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Map.of(), false, false, false);
        DataSplit split = expandedSplit(keyedFile("b.parquet", 0, 0L));
        Assertions.assertTrue(reader.canRead(split));
        // Even level-zero inputs can turn a singleton UPDATE_AFTER into INSERT in Rust audit.
        Assertions.assertFalse(reader.canReadAudit(split));
    }

    @ParameterizedTest
    @ValueSource(strings = {"aggregation", "partial-update"})
    public void auditRequiresKnownZeroDeletesForReducers(String engine) throws Exception {
        Path location = new Path(fileLocation("audit-" + engine));
        LocalFileIO io = LocalFileIO.create();
        new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("deletion-vectors.enabled", "false")
                .option("merge-engine", engine).build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Map.of(), false, false, false);
        DataFileMeta clean = keyedFile("clean.parquet", 0, 0L);
        Assertions.assertTrue(reader.canReadAudit(split(false, false, clean)));
        Assertions.assertFalse(reader.canReadAudit(split(true, clean)));
        for (Long deletes : Arrays.asList(1L, null)) {
            DataSplit change = expandedSplit(keyedFile("change.parquet", 0, deletes));
            Assertions.assertTrue(reader.canRead(change));
            Assertions.assertFalse(reader.canReadAudit(change));
        }
    }

    @Test
    public void normalizationPreservesFallbackBranchOnTheWire() throws Exception {
        for (boolean fallback : List.of(false, true)) {
            DataSplit raw = split(keyedFile("legacy.parquet", 0, null));
            DataSplit wrapped = (DataSplit) FallbackReadFileStoreTable.toFallbackSplit(raw, fallback);
            DataSplit normalized = PaimonRowScan.normalizePrimaryKeySplit(wrapped);
            DataSplit decoded = InstantiationUtil.deserializeObject(InstantiationUtil.serializeObject(normalized),
                    getClass().getClassLoader());
            Assertions.assertFalse(decoded.rawConvertible());
            Assertions.assertEquals(fallback, ((FallbackReadFileStoreTable.FallbackSplit) decoded).isFallback());
            Assertions.assertEquals(raw.dataFiles(), decoded.dataFiles());
        }
    }

    @Test
    public void requiredParentsNeedFullInsertsEvenWithAnotherFirstValue() throws Exception {
        Path location = new Path(fileLocation("required-parent"));
        LocalFileIO io = LocalFileIO.create();
        DataType array = DataTypes.ARRAY(DataTypes.INT().notNull());
        new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", array.notNull()).column("w", array)
                .primaryKey("id").option("bucket", "1").option("merge-engine", "aggregation")
                .option("fields.w.aggregate-function", "first_value")
                .option("deletion-vectors.enabled", "false").build());
        PaimonRustReaderCapabilities reader =
                new PaimonRustReaderCapabilities(FileStoreTableFactory.create(io, location));
        DataFileMeta full = aggregateInput("full.parquet", 0L, null);
        // The later first_value cannot relax the source requirement for v.
        for (DataFileMeta other : List.of(aggregateInput("part.parquet", 0L, List.of("id", "w")),
                aggregateInput("delete.parquet", 1L, null), aggregateInput("unknown.parquet", null, null))) {
            Assertions.assertFalse(reader.canRead(expandedSplit(other)));
        }
        Assertions.assertTrue(reader.canRead(expandedSplit(full)));
        DataFileMeta projected = aggregateInput("projected.parquet", 0L, List.of("id", "v", "w"));
        Assertions.assertTrue(reader.canRead(expandedSplit(projected)));

        // Explicit write columns use the name at write time, even after a rename.
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.commitChanges(List.of(SchemaChange.renameColumn("v", "renamed")));
        reader = new PaimonRustReaderCapabilities(FileStoreTableFactory.create(io, location));
        Assertions.assertTrue(reader.canRead(expandedSplit(projected)));
        DataFileMeta wrongName = aggregateInput("other.parquet", 0L, List.of("id", "renamed", "w"));
        Assertions.assertFalse(reader.canRead(expandedSplit(wrongName)));
        // Reusing the old name cannot supply a missing field ID or make a nullable source required.
        manager.commitChanges(List.of(SchemaChange.addColumn("v", array),
                SchemaChange.setOption("alter-column-null-to-not-null.disabled", "false")));
        manager.commitChanges(List.of(SchemaChange.updateColumnNullability("v", false)));
        reader = new PaimonRustReaderCapabilities(FileStoreTableFactory.create(io, location));
        Assertions.assertFalse(reader.canRead(expandedSplit(full)));
        Assertions.assertFalse(reader.canRead(expandedSplit(keyedFile("nullable.parquet", 2, 0L))));
    }

    private static DataSplit expandedSplit(DataFileMeta file) {
        // Cross the file limit without changing delete statistics or the historical schema.
        DataFileMeta[] files = new DataFileMeta[5];
        Arrays.setAll(files, i -> aggregateInput("base-" + i + ".parquet", 0L, null));
        files[4] = file;
        return split(false, false, files);
    }

    private static DataFileMeta aggregateInput(String name, Long deletes, List<String> writeCols) {
        return DataFileMeta.create(name, 1024, 1, BinaryRow.EMPTY_ROW, BinaryRow.EMPTY_ROW,
                SimpleStats.EMPTY_STATS, SimpleStats.EMPTY_STATS, 1, 1, 0, 0, deletes, null,
                FileSource.APPEND, List.of(), null, writeCols);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fields.v.aggregate-function", "fields.default-aggregate-function"})
    public void distinctMapEqualityKeepsSmallMergeBounds(String option) throws Exception {
        for (boolean map : List.of(false, true)) {
            Path location = new Path(fileLocation("distinct-" + map));
            LocalFileIO io = LocalFileIO.create();
            DataType child = map ? DataTypes.MAP(DataTypes.INT(), DataTypes.INT()) : DataTypes.DOUBLE();
            DataType row = DataTypes.ROW(DataTypes.FIELD(2, "k", child));
            new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                    .column("id", DataTypes.INT().notNull()).column("v", DataTypes.ARRAY(row)).primaryKey("id")
                    .option("bucket", "1").option("merge-engine", "aggregation")
                    .option(option, "collect").option("fields.v.distinct", "true")
                    .option("deletion-vectors.enabled", "false").build());
            PaimonRustReaderCapabilities reader =
                    new PaimonRustReaderCapabilities(FileStoreTableFactory.create(io, location));
            DataFileMeta[] files = new DataFileMeta[5];
            Arrays.setAll(files, i -> keyedFile("part-" + i + ".parquet", 0, 0L, 256, 256 * 1024));
            // Four files exactly fill both limits. A fifth may be tiny, so
            // check file count independently from each cumulative budget.
            Assertions.assertTrue(reader.canRead(split(false, false, Arrays.copyOf(files, 4))));
            files[0] = keyedFile("a.parquet", 0, 0L);
            files[4] = keyedFile("b.parquet", 0, 0L);
            Assertions.assertEquals(!map, reader.canRead(split(false, false, files)));
            Assertions.assertTrue(reader.canRead(split(true, files)));
            for (DataFileMeta large : List.of(keyedFile("rows.parquet", 0, 0L, 1024, 1),
                    keyedFile("wide.parquet", 0, 0L, 1, 1023 * 1024 + 1))) {
                Assertions.assertEquals(!map, reader.canRead(split(false, false, files[0], large)));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"required", "collect", "orc", "lookup"})
    public void smallSequenceMergeKeepsHiddenChildren(String variant) throws Exception {
        Path location = new Path(fileLocation("sequence-children"));
        LocalFileIO io = LocalFileIO.create();
        boolean orc = "orc".equals(variant);
        DataType child = "required".equals(variant) ? DataTypes.INT().notNull() : DataTypes.INT();
        DataType ordering = orc ? DataTypes.TIMESTAMP(3) : DataTypes.DOUBLE();
        if ("lookup".equals(variant)) {
            ordering = DataTypes.INT();
        }
        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.INT()).column("seq", DataTypes.ROW(
                        DataTypes.FIELD(3, "a", child),
                        DataTypes.FIELD(4, "b", ordering)))
                .primaryKey("id").option("bucket", "1").option("sequence.field", "seq")
                .option("merge-engine", "aggregation").option("fields.v.aggregate-function", "last_value")
                .option("deletion-vectors.enabled", "false");
        if ("lookup".equals(variant)) {
            schema.option("force-lookup", "true").option("write-only", "true");
        }
        if ("collect".equals(variant)) {
            schema.column("w", DataTypes.ARRAY(DataTypes.INT())).option("fields.w.aggregate-function", "collect");
        }
        new FileSystemSchemaManager(io, location).createTable(schema.build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Map.of(), false, false, false);
        DataFileMeta[] files = new DataFileMeta[5];
        String suffix = orc ? ".orc" : ".parquet";
        Arrays.setAll(files, i -> keyedFile("data-" + i + suffix, 0, 0L));
        Assertions.assertTrue(reader.canRead(split(false, false, Arrays.copyOf(files, 2))));
        Assertions.assertFalse(reader.canRead(split(false, false, files)));
    }

    @Test
    public void nestedMergeDoesNotRelaxLimitsOrAdmitNewCasts() throws Exception {
        Path location = new Path(fileLocation("nested-sequence"));
        LocalFileIO io = LocalFileIO.create();
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("v", DataTypes.VARCHAR(10))
                .column("seq", DataTypes.ROW(DataTypes.FIELD(3, "k", DataTypes.DOUBLE())))
                .primaryKey("id").option("bucket", "1").option("sequence.field", "seq")
                .option("deletion-vectors.enabled", "false").build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Map.of(), false, false, false);
        DataFileMeta[] files = new DataFileMeta[5];
        Arrays.setAll(files, i -> keyedFile("data-" + i + ".parquet", 0, 0L));
        DataSplit small = split(false, false, Arrays.copyOf(files, 4));
        Assertions.assertTrue(reader.canRead(small));
        Assertions.assertFalse(reader.canRead(split(false, false, files)));
        Assertions.assertFalse(reader.canRead(split(false, false, files[0],
                keyedFile("rows.parquet", 0, 0L, 1024, 1))));
        Assertions.assertFalse(reader.canRead(split(false, false, files[0],
                keyedFile("bytes.parquet", 0, 0L, 1, 1024 * 1024))));
        Assertions.assertFalse(selector(session(true, true, true), true, table, Map.of(), false, false, false)
                .canRead(small));

        // A cast admitted by the expanded path still needs compatible sequence ordering.
        manager.commitChanges(List.of(SchemaChange.updateColumnType("v", DataTypes.VARCHAR(3), true)));
        FileStoreTable evolved = FileStoreTableFactory.create(io, location);
        reader = selector(enabledSession(), true, evolved, Map.of(), false, false, false);
        Assertions.assertFalse(reader.canRead(small));
        Assertions.assertTrue(reader.canRead(split(false, false, keyedFile("current.parquet", 1, 0L))));
    }

    @Test
    public void fixedWidthCastsShareTheSplitBudget() throws Exception {
        Path location = new Path(fileLocation("fixed-width"));
        LocalFileIO io = LocalFileIO.create();
        FileSystemSchemaManager manager = new FileSystemSchemaManager(io, location);
        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT().notNull())
                .column("a", DataTypes.BYTES()).column("b", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("deletion-vectors.enabled", "false").build());
        manager.commitChanges(List.of(SchemaChange.updateColumnType("a", DataTypes.BINARY(65536), true),
                SchemaChange.updateColumnType("b", DataTypes.CHAR(128), true)));
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        PaimonRustReaderCapabilities reader = new PaimonRustReaderCapabilities(table);
        // Both old columns need padding, including in versions superseded by the current file.
        long remaining = 64L * 1024 * 1024 - 1000L * (65536 + 128);
        DataFileMeta old = keyedFile("a.parquet", 0, 0L, 500, 1024);
        DataFileMeta other = keyedFile("b.parquet", 0, 0L, 500, 1024);
        DataFileMeta current = keyedFile("current.parquet", table.schema().id(), 0L, 500, remaining - 2048);
        Assertions.assertTrue(reader.canRead(split(false, false, old, other, current)));
        Assertions.assertFalse(reader.canRead(split(false, false, old, other,
                keyedFile("larger.parquet", table.schema().id(), 0L, 500, remaining - 2047))));
        DataFileMeta third = keyedFile("c.parquet", 0, 0L, 500, 1024);
        Assertions.assertFalse(reader.canRead(split(false, false, old, other, third)));
        Assertions.assertFalse(reader.canRead(split(old, other, third)));
        Assertions.assertTrue(reader.canRead(split(old, other, current)));
        Assertions.assertFalse(reader.canRead(split(keyedFile("large.parquet", 0, 0L, Long.MAX_VALUE, 1))));
    }

    @Test
    public void mergeFanInAndInputBoundsDoNotApplyToDirectReads() throws Exception {
        Path location = new Path(fileLocation("bounded-merge"));
        LocalFileIO io = LocalFileIO.create();
        new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).primaryKey("id").option("bucket", "1")
                .option("deletion-vectors.enabled", "false").build());
        PaimonRustReaderCapabilities reader =
                new PaimonRustReaderCapabilities(FileStoreTableFactory.create(io, location));
        DataFileMeta[] runs = new DataFileMeta[257];
        Arrays.setAll(runs, i -> keyedFile("run-" + i + ".parquet", 0, 0L));
        Assertions.assertTrue(reader.canRead(split(false, false, Arrays.copyOf(runs, 256))));
        Assertions.assertFalse(reader.canRead(split(false, false, runs)));
        Assertions.assertTrue(reader.canRead(split(runs)));
        long half = 32L * 1024 * 1024;
        DataFileMeta first = keyedFile("first.parquet", 0, 0L, 32768, half);
        Assertions.assertTrue(reader.canRead(split(false, false, first,
                keyedFile("last.parquet", 0, 0L, 32768, half))));
        Assertions.assertFalse(reader.canRead(split(false, false, first,
                keyedFile("extra-row.parquet", 0, 0L, 32769, half))));
        Assertions.assertFalse(reader.canRead(split(false, false, first,
                keyedFile("extra-byte.parquet", 0, 0L, 32768, half + 1))));
        for (DataFileMeta file : List.of(keyedFile("large.parquet", 0, 0L, 65537, 1),
                keyedFile("wide.parquet", 0, 0L, 1, 64L * 1024 * 1024 + 1))) {
            Assertions.assertFalse(reader.canRead(split(false, false, file)));
            Assertions.assertTrue(reader.canRead(split(file)));
            Assertions.assertTrue(reader.canRead(split(true, file)));
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {1, 5})
    public void onlySnapshotFilesWithKnownZeroDeletesCanStayRaw(Long deletes) {
        DataFileMeta clean = keyedFile("clean.parquet", 0, 0L);
        DataFileMeta other = keyedFile("other.parquet", 0, deletes);
        for (DataSplit unchanged : List.of(split(clean), split(true, other), split(false, false, other))) {
            Assertions.assertSame(unchanged, PaimonRowScan.normalizePrimaryKeySplit(unchanged));
        }
        for (DataSplit raw : List.of(split(other), split(clean, other), split(other, clean))) {
            DataSplit planned = PaimonRowScan.normalizePrimaryKeySplit(raw);
            Assertions.assertTrue(raw.rawConvertible());
            Assertions.assertFalse(planned.rawConvertible());
            Assertions.assertEquals(raw.dataFiles(), planned.dataFiles());
            Assertions.assertSame(planned, PaimonRowScan.normalizePrimaryKeySplit(planned));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"deduplicate", "first-row", "aggregation", "partial-update"})
    public void normalizedSplitsRetainOriginalMergeDecision(String engine) throws Exception {
        Path location = new Path(fileLocation("normalize-" + engine));
        LocalFileIO io = LocalFileIO.create();
        new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("ts", DataTypes.TIMESTAMP(3))
                .primaryKey("id").option("bucket", "1").option("merge-engine", engine)
                .option("deletion-vectors.enabled", "false").build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Map.of(), false, false, false);
        // Only reducers already merged these raw splits. A new ORC merge must check timestamp range.
        boolean reducer = "aggregation".equals(engine) || "partial-update".equals(engine);
        for (Long deletes : Arrays.asList(null, 1L)) {
            DataSplit original = split(keyedFile("data.orc", 0, deletes));
            IndexedSplit indexed = new IndexedSplit(original, List.of(new Range(0, 0)), new float[] {0.5f});
            IndexedSplit normalized = (IndexedSplit) PaimonRowScan.normalizePrimaryKeySplit(indexed);
            Assertions.assertEquals(reducer, reader.canRead(original, normalized.dataSplit()));
            Assertions.assertTrue(reader.canRead(normalized.dataSplit()));
        }
    }

    @Test
    public void indexedMergePreservesRangesScoresAndDeletionFiles() {
        DataSplit raw = DataSplit.builder().withSnapshot(42).withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(3).withTotalBuckets(8).withBucketPath("bucket-3")
                .withDataFiles(List.of(keyedFile("a.parquet", 0, 0L), keyedFile("b.parquet", 1, null)))
                .withDataDeletionFiles(Arrays.asList(null, new DeletionFile("deletes.bin", 10L, 16L, 1L)))
                .rawConvertible(true).build();
        IndexedSplit indexed = new IndexedSplit(raw, List.of(new Range(3, 4)), new float[] {0.5f, 0.25f});
        IndexedSplit planned = (IndexedSplit) PaimonRowScan.normalizePrimaryKeySplit(indexed);
        Assertions.assertEquals(indexed.rowRanges(), planned.rowRanges());
        Assertions.assertArrayEquals(indexed.scores(), planned.scores());
        DataSplit data = planned.dataSplit();
        Assertions.assertFalse(data.rawConvertible());
        Assertions.assertEquals(raw.snapshotId(), data.snapshotId());
        Assertions.assertEquals(raw.partition(), data.partition());
        Assertions.assertEquals(raw.bucket(), data.bucket());
        Assertions.assertEquals(raw.bucketPath(), data.bucketPath());
        Assertions.assertEquals(raw.totalBuckets(), data.totalBuckets());
        Assertions.assertEquals(raw.dataFiles(), data.dataFiles());
        Assertions.assertEquals(raw.deletionFiles(), data.deletionFiles());
        Assertions.assertSame(planned, PaimonRowScan.normalizePrimaryKeySplit(planned));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {1})
    public void sparseMergeBudgetIncludesCleanFilesInAnyOrder(Long deletes) throws Exception {
        Path location = new Path(fileLocation("sparse-merge"));
        LocalFileIO io = LocalFileIO.create();
        new FileSystemSchemaManager(io, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).primaryKey("id").option("bucket", "1").build());
        FileStoreTable table = FileStoreTableFactory.create(io, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Map.of(), false, false, false);
        DataFileMeta change = keyedFile("change.parquet", 0, deletes);
        DataFileMeta boundary = keyedFile("boundary.parquet", 0, 0L, 1023, 1023 * 1024);
        Assertions.assertTrue(reader.canRead(split(false, false, change, boundary)));
        for (DataFileMeta large : List.of(keyedFile("rows.parquet", 0, 0L, 1024, 1024),
                keyedFile("wide.parquet", 0, 0L, 1, 1023 * 1024 + 1))) {
            Assertions.assertFalse(reader.canRead(split(false, false, change, large)));
            Assertions.assertFalse(reader.canRead(split(false, false, large, change)));
            Assertions.assertTrue(reader.canRead(split(true, change, large)));
            Assertions.assertTrue(reader.canRead(split(false, false, large, boundary)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"deduplicate", "aggregation", "partial-update"})
    public void mergeOnReadRespectsSdkStreamLimit(String engine) throws Exception {
        Path location = new Path(fileLocation(engine + "-mor"));
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("write-only", "true")
                .option("file.format", "parquet").option("merge-engine", engine)
                .option("deletion-vectors.enabled", "true")
                .option("deletion-vectors.merge-on-read", "true").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonRustReadChecks selector = selector(enabledSession(), true, table,
                Collections.emptyMap(),
                false, false, false);
        DataFileMeta data = file("data.parquet", table.schema().id(), null);
        Assertions.assertTrue(selector.canRead(split(data)));
        DataFileMeta[] files = new DataFileMeta[257];
        Arrays.setAll(files, i -> keyedFile("run-" + i + ".parquet", table.schema().id(), 0L));
        Assertions.assertTrue(selector.canRead(split(false, false, Arrays.copyOf(files, 255))));
        Assertions.assertTrue(selector.canRead(split(false, false, Arrays.copyOf(files, 256))));
        Assertions.assertFalse(selector.canRead(split(false, false, files)));
        Assertions.assertFalse(selector.canRead(split(files)));
        Assertions.assertTrue(selector.canRead(split(true, files)));
    }

    @Test
    public void rustMetadataKeepsResolvedBranchAndReaderOptionsWithoutTimeTravelSelectors() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BRANCH.key(), "audit");
        options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), "7");
        options.put(CoreOptions.SCAN_MODE.key(), "from-snapshot");
        options.put(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "17");
        FileStoreTable table = table(fileLocation("branch-metadata"), options, DataTypes.INT());
        TPaimonTableDesc metadata =
                PaimonTableDescriptor.describeForScan(table, "db", "t", Collections.emptyMap());
        TableSchema schema = JsonSerdeUtil.fromJson(metadata.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("audit", metadata.getBranch());
        Assertions.assertEquals(table.location().toString(), metadata.getTablePath());
        Assertions.assertEquals("17", schema.options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
        Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_SNAPSHOT_ID.key()));
        Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_MODE.key()));
    }

    @Test
    public void exactVectorReadOverridesFastOnlyInTheTransportedSchema() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("vector-index.search-mode", "fast");
        options.put(CoreOptions.BRANCH.key(), "audit");
        options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), "7");
        FileStoreTable table = table(fileLocation("exact-vector-metadata"), options, DataTypes.INT());
        TPaimonTableDesc original =
                PaimonTableDescriptor.describeForScan(table, "db", "t", Collections.emptyMap());
        TPaimonTableDesc exact =
                PaimonVectorScanPlanner.vectorTableDescriptor(original, false);
        TableSchema schema = JsonSerdeUtil.fromJson(exact.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("full", schema.options().get("vector-index.search-mode"));
        Assertions.assertEquals("audit", exact.getBranch());
        Assertions.assertEquals(table.schema().id(), schema.id());
        Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_SNAPSHOT_ID.key()));
        Assertions.assertEquals("fast", table.options().get("vector-index.search-mode"));
        TableSchema ordinary = JsonSerdeUtil.fromJson(
                original.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("fast", ordinary.options().get("vector-index.search-mode"));
        Assertions.assertSame(original, PaimonVectorScanPlanner.vectorTableDescriptor(original, true));
        Assertions.assertEquals(original.getStorageOptions(), exact.getStorageOptions());
    }

    private String fileLocation(String name) throws Exception {
        java.nio.file.Path path = Files.createDirectories(tempDir.resolve(name));
        return path.toUri().toString();
    }

    private static FileStoreTable table(String location, Map<String, String> options, DataType valueType) {
        List<DataField> fields = Collections.singletonList(new DataField(0, "v", valueType));
        TableSchema schema = new TableSchema(0, fields, 0, Collections.emptyList(),
                Collections.emptyList(), options, null);
        return FileStoreTableFactory.create(LocalFileIO.create(), new Path(location), schema,
                CatalogEnvironment.empty());
    }

    private static DataFileMeta keyedFile(String name, long schemaId, Long deletes) {
        return keyedFile(name, schemaId, deletes, 1, 1024);
    }

    private static DataFileMeta keyedFile(String name, long schemaId, Long deletes, long rows, long bytes) {
        return DataFileMeta.create(name, bytes, rows, BinaryRow.EMPTY_ROW, BinaryRow.EMPTY_ROW,
                SimpleStats.EMPTY_STATS, SimpleStats.EMPTY_STATS, 1, 1, schemaId, 0, deletes, null,
                FileSource.APPEND, Collections.emptyList(), null, Collections.emptyList());
    }

    private static DataFileMeta file(String name, long schemaId, String externalPath) {
        return DataFileMeta.forAppend(name, 1024, 1, SimpleStats.EMPTY_STATS,
                1, 1, schemaId, Collections.emptyList(), null, FileSource.APPEND,
                Collections.emptyList(), externalPath, null, Collections.emptyList());
    }

    @Test
    public void incrementalReadsUseOnlyStreamingDataSplits() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "1,2");
        options.put("incremental-between-scan-mode", "delta");
        FileStoreTable table = table(fileLocation("delta"), options, DataTypes.INT());
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Collections.emptyMap(),
                false, true, false);
        DataFileMeta file = file("data.parquet", table.schema().id(), null);
        Assertions.assertTrue(reader.canRead(split(true, file)));
        Assertions.assertFalse(reader.canRead(split(file)));
        Assertions.assertFalse(reader.canPlanVectorSearch());
        TableSchema schema = PaimonScanParams.withoutTimeTravelSelectors(table.schema());
        Assertions.assertFalse(schema.options().containsKey("incremental-between"));
        Assertions.assertFalse(schema.options().containsKey("incremental-between-scan-mode"));
        Assertions.assertEquals("1,2", table.schema().options().get("incremental-between"));
    }

    private static DataSplit split(DataFileMeta... files) {
        return split(false, files);
    }

    private static DataSplit split(boolean streaming, DataFileMeta... files) {
        return split(streaming, true, files);
    }

    private static DataSplit split(boolean streaming, boolean rawConvertible, DataFileMeta... files) {
        return DataSplit.builder()
                .withSnapshot(1)
                .withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(0)
                .withBucketPath("bucket-0")
                .withDataFiles(Arrays.asList(files))
                .isStreaming(streaming)
                .rawConvertible(rawConvertible)
                .build();
    }

    private static PaimonRustReadChecks selector(ConnectorSession session,
            boolean backendsSupportRust, FileStoreTable table,
            Map<String, String> storageProperties, boolean usesFallbackRead,
            boolean incrementalRead, boolean projectedVariant) {
        return new PaimonRustReadChecks(session, backendsSupportRust, table,
                storageProperties, usesFallbackRead, incrementalRead, projectedVariant);
    }

    private static ConnectorSession enabledSession() {
        return session(true, true);
    }

    private static ConnectorSession session(boolean rustReader, boolean fileScannerV2) {
        return session(rustReader, fileScannerV2, false);
    }

    private static ConnectorSession session(boolean rustReader, boolean fileScannerV2, boolean forceJniScanner) {
        Map<String, String> properties = new HashMap<>();
        properties.put("enable_paimon_rust_reader", Boolean.toString(rustReader));
        properties.put("enable_file_scanner_v2", Boolean.toString(fileScannerV2));
        properties.put("force_jni_scanner", Boolean.toString(forceJniScanner));
        return new ConnectorSession() {
            @Override
            public String getQueryId() {
                return "query";
            }

            @Override
            public String getUser() {
                return "user";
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
                return 1;
            }

            @Override
            public String getCatalogName() {
                return "catalog";
            }

            @Override
            public <T> T getProperty(String name, Class<T> type) {
                return null;
            }

            @Override
            public Map<String, String> getCatalogProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> getSessionProperties() {
                return properties;
            }
        };
    }
}
