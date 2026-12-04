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
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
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
import java.util.concurrent.atomic.AtomicInteger;

public class PaimonRustReaderSelectorTest {
    @TempDir
    java.nio.file.Path tempDir;

    @Test
    public void compatibleSplitUsesRustOnlyWhenEveryPlanGateIsEnabled() throws Exception {
        FileStoreTable table = table(fileLocation("compatible"), Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertTrue(selector(enabledSession(), true, table, columns(), Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(session(false, true), true, table, columns(), Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertTrue(selector(session(true, false), true, table, columns(), Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(session(true, true, true), true, table, columns(), Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), false, table, columns(), Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), Collections.emptyMap(),
                true, false, false).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), Collections.emptyMap(),
                false, true, false).canRead(split));
        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), Collections.emptyMap(),
                false, false, true).canRead(split));
    }

    @Test
    public void nonDefaultScanModeUsesJni() throws Exception {
        FileStoreTable table = table(fileLocation("latest-full"),
                Collections.singletonMap(CoreOptions.SCAN_MODE.key(), "latest-full"), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), Collections.emptyMap(),
                false, false, false).canRead(split));
    }

    @Test
    public void locationSchemeAndCredentialsStayOnTheVerifiedAllowlist() {
        Assertions.assertTrue(PaimonRustReaderSelector.isRustVerifiedLocationScheme("file:///warehouse/t"));
        Assertions.assertTrue(PaimonRustReaderSelector.isRustVerifiedLocationScheme("s3://bucket/t"));
        Assertions.assertTrue(PaimonRustReaderSelector.isRustVerifiedLocationScheme("relative/path"));
        Assertions.assertFalse(PaimonRustReaderSelector.isRustVerifiedLocationScheme("gs://bucket/t"));
        Assertions.assertFalse(PaimonRustReaderSelector.isRustVerifiedLocationScheme(null));
    }

    @Test
    public void s3RequiresTranslatableCredentials() throws Exception {
        FileStoreTable table = table("s3://bucket/table", Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), Collections.emptyMap(),
                false, false, false).canRead(split));

        Map<String, String> staticKeys = new HashMap<>();
        staticKeys.put("AWS_ACCESS_KEY", "access");
        staticKeys.put("AWS_SECRET_KEY", "secret");
        Assertions.assertTrue(selector(enabledSession(), true, table, columns(), staticKeys,
                false, false, false).canRead(split));

        Map<String, String> anonymous = Collections.singletonMap("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        Assertions.assertTrue(selector(enabledSession(), true, table, columns(), anonymous,
                false, false, false).canRead(split));

        Map<String, String> conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), conflicting,
                false, false, false).canRead(split));

        conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/example");
        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), conflicting,
                false, false, false).canRead(split));

        conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_TOKEN", "session-token");
        Assertions.assertFalse(selector(enabledSession(), true, table, columns(), conflicting,
                false, false, false).canRead(split));
    }

    @Test
    public void storageBindingIsLazyAndEffectiveCredentialsControlRouting() throws Exception {
        FileStoreTable table = table("s3://bucket/table", Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));
        PaimonRustReaderSelector disabled = new PaimonRustReaderSelector(session(false, true), true,
                table, columns(), false, false, false, () -> {
                    throw new AssertionError("disabled reader must not bind storage");
                });
        Assertions.assertEquals(PaimonRustReaderReason.DISABLED, disabled.rejectionReason(split));
        PaimonRustReaderSelector unknownBackend = new PaimonRustReaderSelector(enabledSession(), false,
                table, columns(), false, false, false, () -> {
                    throw new AssertionError("unsupported backend must not bind storage");
                });
        Assertions.assertEquals(PaimonRustReaderReason.BACKEND_CAPABILITY,
                unknownBackend.rejectionReason(split));

        AtomicInteger calls = new AtomicInteger();
        PaimonRustReaderSelector effective = new PaimonRustReaderSelector(enabledSession(), true,
                table, columns(), false, false, false, () -> {
                    calls.incrementAndGet();
                    Map<String, String> properties = new HashMap<>();
                    properties.put("AWS_ACCESS_KEY", "vended-access");
                    properties.put("AWS_SECRET_KEY", "vended-secret");
                    properties.put("AWS_TOKEN", "vended-token");
                    return properties;
                });
        Assertions.assertEquals(PaimonRustReaderReason.STORAGE_CREDENTIALS, effective.rejectionReason(split));
        Assertions.assertEquals(1, calls.get());
    }

    @Test
    public void hdfsRejectsAuthenticationHaAndUnknownFilesystemOptions() {
        Assertions.assertTrue(PaimonRustReaderSelector.isRustVerifiedHdfsBackend(Collections.emptyMap()));
        Assertions.assertTrue(PaimonRustReaderSelector.isRustVerifiedHdfsBackend(
                Collections.singletonMap("fs.defaultFS", "hdfs://namenode")));
        Assertions.assertFalse(PaimonRustReaderSelector.isRustVerifiedHdfsBackend(
                Collections.singletonMap("hadoop.security.authentication", "kerberos")));
        Assertions.assertFalse(PaimonRustReaderSelector.isRustVerifiedHdfsBackend(
                Collections.singletonMap("dfs.nameservices", "cluster")));
        Assertions.assertFalse(PaimonRustReaderSelector.isRustVerifiedHdfsBackend(
                Collections.singletonMap("dfs.client.failover.proxy.provider.cluster", "provider")));
        Assertions.assertFalse(PaimonRustReaderSelector.isRustVerifiedHdfsBackend(
                Collections.singletonMap("hadoop.username", "alice")));
    }

    @Test
    public void orcTimestampLtzAndExternalFilesUseJni() throws Exception {
        FileStoreTable table = table(fileLocation("timestamp-ltz"), Collections.emptyMap(),
                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3));
        PaimonRustReaderSelector selector = selector(enabledSession(), true, table, columns(),
                Collections.emptyMap(), false, false, false);

        Assertions.assertFalse(selector.canRead(split(file("data.orc", table.schema().id(), null))));
        Assertions.assertTrue(selector.canRead(split(file("data.parquet", table.schema().id(), null))));
        Assertions.assertFalse(selector.canRead(split(
                file("data.parquet", table.schema().id(), "s3://external/data.parquet"))));
    }

    @Test
    public void recursiveProjectionRequiresNewBackendAndKnownFieldIds() throws Exception {
        FileStoreTable table = table(fileLocation("recursive-v2"), Collections.emptyMap(),
                DataTypes.ROW(DataTypes.FIELD(11, "first", DataTypes.INT()),
                        DataTypes.FIELD(12, "last", DataTypes.STRING())));
        ConnectorColumnHandle projected = new PaimonColumnHandle("v", 0)
                .withProjectedFieldIds(new java.util.HashSet<>(Arrays.asList(0, 12)));
        DataSplit split = split(file("data.parquet", table.schema().id(), null));
        Assertions.assertFalse(selector(enabledSession(), true, table, Collections.singletonList(projected),
                Collections.emptyMap(), false, false, false).canRead(split));
        Assertions.assertTrue(new PaimonRustReaderSelector(enabledSession(), true, true, table,
                Collections.singletonList(projected), false, false, false, Collections::emptyMap).canRead(split));
        Assertions.assertTrue(new PaimonRustReaderSelector(enabledSession(), true, true, table,
                columns(), false, false, true, Collections::emptyMap).canRead(split));
    }

    @Test
    public void streamingSplitsStayOnJniEvenWithoutIncrementalHandleOptions() throws Exception {
        FileStoreTable table = table(fileLocation("streaming-v2"), Collections.emptyMap(), DataTypes.INT());
        DataSplit streaming = DataSplit.builder().withSnapshot(1).withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(0).withBucketPath("bucket-0")
                .withDataFiles(Collections.singletonList(file("data.parquet", table.schema().id(), null)))
                .isStreaming(true).build();
        Assertions.assertEquals(PaimonRustReaderReason.INCREMENTAL_READ, new PaimonRustReaderSelector(
                enabledSession(), true, true, table, columns(), false, false, false,
                Collections::emptyMap).rejectionReason(streaming));
    }

    @Test
    public void nestedProjectionUsesJni() throws Exception {
        FileStoreTable table = table(fileLocation("nested-projection"), Collections.emptyMap(),
                DataTypes.ROW(DataTypes.FIELD(1, "nested", DataTypes.INT())));
        ConnectorColumnHandle projected = new PaimonColumnHandle("v", 0)
                .withProjectedFieldIds(Collections.emptySet());

        Assertions.assertFalse(selector(enabledSession(), true, table, Collections.singletonList(projected),
                Collections.emptyMap(), false, false, false)
                .canRead(split(file("data.parquet", table.schema().id(), null))));
    }

    @Test
    public void unsupportedMergeOptionsAreRejectedByEngine() {
        Map<String, String> options = new HashMap<>();
        options.put("fields.v.distinct", "true");
        Assertions.assertTrue(PaimonRustReaderSelector.hasRustUnsupportedMergeOption(
                options, CoreOptions.MergeEngine.PARTIAL_UPDATE));
        Assertions.assertTrue(PaimonRustReaderSelector.hasRustUnsupportedMergeOption(
                Collections.singletonMap("ignore-delete", "true"), CoreOptions.MergeEngine.AGGREGATE));
        Assertions.assertFalse(PaimonRustReaderSelector.hasRustUnsupportedMergeOption(
                Collections.singletonMap("partial-update.ignore-delete", "true"),
                CoreOptions.MergeEngine.PARTIAL_UPDATE));
    }

    @Test
    public void timestampLtzDetectionTraversesNestedTypes() {
        DataType nested = DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(),
                DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)))));
        Assertions.assertTrue(PaimonRustReaderSelector.containsTimestampLtz(nested));
        Assertions.assertFalse(PaimonRustReaderSelector.containsTimestampLtz(
                DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP(3)))));
    }

    @Test
    public void year3000CurrentHighPrecisionTimestampUsesJniIncludingNestedFields() throws Exception {
        LocalDateTime year3000 = LocalDateTime.parse("3000-01-02T03:04:05.123456789");
        Assertions.assertEquals(year3000, Timestamp.fromLocalDateTime(year3000).toLocalDateTime());
        FileStoreTable timestamp9 = table(fileLocation("timestamp-9"), Collections.emptyMap(),
                DataTypes.TIMESTAMP(9));
        Assertions.assertFalse(selector(enabledSession(), true, timestamp9, columns(), Collections.emptyMap(),
                false, false, false).canRead(split(file("data.parquet", timestamp9.schema().id(), null))));

        FileStoreTable nestedTimestamp9 = table(fileLocation("nested-timestamp-9"), Collections.emptyMap(),
                DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP(9)))));
        Assertions.assertFalse(selector(enabledSession(), true, nestedTimestamp9, columns(), Collections.emptyMap(),
                false, false, false)
                .canRead(split(file("data.parquet", nestedTimestamp9.schema().id(), null))));

        FileStoreTable timestamp6 = table(fileLocation("timestamp-6"), Collections.emptyMap(),
                DataTypes.TIMESTAMP(6));
        Assertions.assertTrue(selector(enabledSession(), true, timestamp6, columns(), Collections.emptyMap(),
                false, false, false).canRead(split(file("data.parquet", timestamp6.schema().id(), null))));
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
        PaimonRustReaderSelector selector = selector(enabledSession(), true, table,
                Collections.singletonList(new PaimonColumnHandle("v", 1)), Collections.emptyMap(),
                false, false, false);
        Assertions.assertTrue(selector.canRead(split(file("data.parquet", table.schema().id(), null))));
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
                PaimonScanPlanProvider.vectorTableDescriptor(original, false);
        TableSchema schema = JsonSerdeUtil.fromJson(exact.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("full", schema.options().get("vector-index.search-mode"));
        Assertions.assertEquals("audit", exact.getBranch());
        Assertions.assertEquals(table.schema().id(), schema.id());
        Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_SNAPSHOT_ID.key()));
        Assertions.assertEquals("fast", table.options().get("vector-index.search-mode"));
        TableSchema ordinary = JsonSerdeUtil.fromJson(
                original.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("fast", ordinary.options().get("vector-index.search-mode"));
        Assertions.assertSame(original, PaimonScanPlanProvider.vectorTableDescriptor(original, true));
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

    private static List<ConnectorColumnHandle> columns() {
        return Collections.singletonList(new PaimonColumnHandle("v", 0));
    }

    private static DataFileMeta file(String name, long schemaId, String externalPath) {
        return DataFileMeta.forAppend(name, 1024, 1, SimpleStats.EMPTY_STATS,
                1, 1, schemaId, Collections.emptyList(), null, FileSource.APPEND,
                Collections.emptyList(), externalPath, null, Collections.emptyList());
    }

    private static DataSplit split(DataFileMeta... files) {
        return DataSplit.builder()
                .withSnapshot(1)
                .withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(0)
                .withBucketPath("bucket-0")
                .withDataFiles(Arrays.asList(files))
                .rawConvertible(true)
                .build();
    }

    private static PaimonRustReaderSelector selector(ConnectorSession session,
            boolean backendsSupportRust, FileStoreTable table, List<ConnectorColumnHandle> columns,
            Map<String, String> storageProperties, boolean usesFallbackRead,
            boolean incrementalRead, boolean projectedVariant) {
        return new PaimonRustReaderSelector(session, backendsSupportRust, table, columns,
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
