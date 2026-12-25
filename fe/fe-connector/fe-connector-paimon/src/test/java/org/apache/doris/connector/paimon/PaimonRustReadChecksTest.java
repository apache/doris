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
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

    @Test
    public void deduplicateIgnoreDeleteRequiresZeroDeletesInEveryFile() throws Exception {
        Path location = new Path(fileLocation("ignore-delete"));
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("deletion-vectors.enabled", "false")
                .option("deduplicate.ignore-delete", "true").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonRustReadChecks reader = selector(enabledSession(), true, table, Collections.emptyMap(),
                false, false, false);
        long id = table.schema().id();
        DataFileMeta clean = keyedFile("clean.parquet", id, 0L);
        Assertions.assertTrue(reader.canRead(split(clean)));
        // A raw snapshot rejects retracts independently. Use a merge to isolate the ignore-delete check.
        Assertions.assertTrue(reader.canRead(split(false, false, clean, keyedFile("next.parquet", id, 0L))));
        Assertions.assertFalse(reader.canRead(split(false, false, clean, keyedFile("deleted.parquet", id, 1L))));
        Assertions.assertFalse(reader.canRead(split(false, false, clean, keyedFile("unknown.parquet", id, null))));
    }

    @Test
    public void deduplicateMergeOnReadDoesNotRejectAnOtherwiseCompatibleSplit() throws Exception {
        Path location = new Path(fileLocation("deduplicate-mor"));
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("write-only", "true")
                .option("file.format", "parquet").option("merge-engine", "deduplicate")
                .option("deletion-vectors.enabled", "true")
                .option("deletion-vectors.merge-on-read", "true").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonRustReadChecks selector = selector(enabledSession(), true, table,
                Collections.emptyMap(),
                false, false, false);
        DataFileMeta data = file("data.parquet", table.schema().id(), null);
        Assertions.assertTrue(selector.canRead(split(data)));
        DataFileMeta[] files = {data, data, data, data, data};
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
        return DataFileMeta.create(name, 1024, 1, BinaryRow.EMPTY_ROW, BinaryRow.EMPTY_ROW,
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
