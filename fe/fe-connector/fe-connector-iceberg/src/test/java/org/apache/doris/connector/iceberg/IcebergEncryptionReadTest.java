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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptedInputFile;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/** Real SDK tables exercise scan, metadata and COUNT entry points without reading data files. */
public class IcebergEncryptionReadTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final IcebergTableHandle HANDLE = new IcebergTableHandle("db", "tbl");

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void encryptedReadsAreDisabledAcrossPlanningRoutes(String flavor) throws Exception {
        for (boolean populated : new boolean[] {false, true}) {
            for (boolean cached : new boolean[] {false, true}) {
                IcebergTableCache cache = new IcebergTableCache(100, 10);
                try (InMemoryCatalog catalog = catalog()) {
                    Table table = encryptedView(table(catalog, populated), 3);
                    RecordingIcebergCatalogOps ops = ops(table);
                    IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor),
                            ignored -> ops, context(Map.of()), null, cached ? cache : null);
                    for (ConnectorStatementScope scope : List.of(ConnectorStatementScope.NONE,
                            new TestStatementScope())) {
                        ConnectorSession session = new IcebergStatementScopeTest.ScopeSession(1L, "query", scope);
                        try {
                            reject("READ_DISABLED", () -> provider.planScan(session, request(HANDLE, false)));
                            reject("READ_DISABLED", () -> provider.planScan(session, request(HANDLE, true)));
                            reject("READ_DISABLED", () -> provider.canServeMetadataOnlyCount(
                                    session, HANDLE, Optional.empty()));
                            reject("READ_DISABLED", () -> provider.streamingSplitEstimate(
                                    session, HANDLE, Optional.empty(), false));
                            reject("READ_DISABLED", () -> provider.streamSplits(session, request(HANDLE, false)));
                            for (String name : List.of("files", "snapshots", "position_deletes", "labels")) {
                                IcebergTableHandle sys = IcebergTableHandle.forSystemTable(
                                        "db", "tbl", name, -1L, null, -1L);
                                reject("READ_DISABLED", () -> provider.planScan(session, request(sys, false)));
                            }
                        } finally {
                            scope.closeAll();
                        }
                    }
                } finally {
                    cache.close();
                }
            }
        }
    }

    @Test
    public void enablingReadStillRequiresSupportedCatalogAndBackendCapability() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = encryptedView(table(catalog, true), 3);
            for (String flavor : List.of("hms", "rest", "hadoop", "jdbc", "glue", "dlf", "s3tables")) {
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor),
                        ops(table), context(Map.of("enable_encryption_read", "true")));
                reject(flavor.equals("hms") || flavor.equals("rest")
                                ? "BACKEND_CAPABILITY_UNAVAILABLE" : "UNSUPPORTED_CATALOG",
                        () -> provider.planScan(null, request(HANDLE, true)));
            }
        }
    }

    @Test
    public void unexpectedPerFileKeysCannotBypassTheTableAdmissionContract() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = table(catalog, false);
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath("memory:///encrypted.parquet")
                    .withFormat("parquet").withFileSizeInBytes(128).withRecordCount(10)
                    .withEncryptionKeyMetadata(ByteBuffer.wrap(new byte[] {1})).build()).commit();
            IcebergScanPlanProvider disabled = new IcebergScanPlanProvider(properties("hms"),
                    ops(table), context(Map.of(), true));
            reject("READ_DISABLED", () -> disabled.planScan(null, request(HANDLE, false)));
            IcebergScanPlanProvider enabled = new IcebergScanPlanProvider(properties("hms"),
                    ops(table), context(Map.of("enable_encryption_read", "true"), true));
            reject("UNSUPPORTED_ENCRYPTION_MANAGER", () -> enabled.planScan(null, request(HANDLE, false)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void encryptedRootedLegacyListRejectsOnlyDefinitiveRelativeFormatMismatches(String flavor) throws Exception {
        for (byte[] shadow : new byte[][] {new byte[] {0}, new byte[8],
                new byte[] {'A', 'G', 'S', '1', 1, 0, 0, 0}}) {
            try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
                Table table = fixture.rootedLegacyManifestList(shadow, true);
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor),
                        ops(table), context(Map.of("enable_encryption_read", "true"), true));
                Assertions.assertEquals(1, provider.planScan(null, request(HANDLE, false)).size());
                try (ConnectorSplitSource source = provider.streamSplits(null, request(HANDLE, false))) {
                    Assertions.assertTrue(source.hasNext());
                    source.next();
                    Assertions.assertFalse(source.hasNext());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void rootedLegacyFallbackCannotHideEncryptedBodyOrSnapshotFailures(String flavor) throws Exception {
        byte[] truncated = new byte[] {'A', 'G', 'S', '1', 0, 0, 16, 0, 0};
        byte[] unauthenticated = new byte[36];
        System.arraycopy(truncated, 0, unauthenticated, 0, 8);
        for (byte[] shadow : new byte[][] {truncated, unauthenticated, new byte[] {0}}) {
            try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
                Table table = fixture.rootedLegacyManifestList(shadow, shadow.length != 1);
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor),
                        ops(table), context(Map.of("enable_encryption_read", "true"), true));
                Assertions.assertThrows(RuntimeException.class,
                        () -> provider.planScan(null, request(HANDLE, false)));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void encryptedMetadataRequiresPhysicalCountPlanningAndSanitizedJniSplits(String flavor) {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor),
                    ops(fixture.queryTable()), context(Map.of("enable_encryption_read", "true"), true));
            Assertions.assertFalse(provider.canServeMetadataOnlyCount(null, HANDLE, Optional.empty()));
            Assertions.assertEquals(-1, provider.planScan(null, request(HANDLE, true)).get(0).getPushDownRowCount());
            Assertions.assertFalse(provider.planScan(null,
                    request(IcebergTableHandle.forSystemTable("db", "tbl", "files", -1L, null, -1L), false)).isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    public void encryptedReadOnlyTablesCanUseLazyPhysicalCountPlanning(int version) throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(version)) {
            fixture.appendEncryptedFiles(2);
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties("hms"),
                    ops(fixture.queryTable()), context(Map.of("enable_encryption_read", "true"), true));
            ConnectorSession session = batchSession();
            Assertions.assertEquals(3, provider.streamingSplitEstimate(session, HANDLE, Optional.empty(), true));
            int count = 0;
            try (ConnectorSplitSource source = provider.streamSplits(session, request(HANDLE, true))) {
                while (source.hasNext()) {
                    Assertions.assertEquals(-1, source.next().getPushDownRowCount());
                    count++;
                }
            }
            Assertions.assertEquals(3, count);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    public void mixedLazyCountIsProtectedBeforeTheFirstPlaintextSplit(int version) throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(version)) {
            // Either manifest may arrive first, but both must start with a plaintext split.
            fixture.appendEncryptedFiles(1, true);
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties("hms"),
                    ops(fixture.queryTable()), context(Map.of("enable_encryption_read", "true"), true));
            ConnectorSession session = batchSession();
            Assertions.assertEquals(3, provider.streamingSplitEstimate(session, HANDLE, Optional.empty(), true));
            Assertions.assertEquals("parquet_pme", provider.getScanNodeProperties(
                    session, HANDLE, List.of(), Optional.empty()).get(ScanNodePropertyKeys.FILE_FORMAT_TYPE));
            try (ConnectorSplitSource source = provider.streamSplits(session, request(HANDLE, true))) {
                TTableFormatFileDesc first = new TTableFormatFileDesc();
                source.next().populateRangeParams(first, new TFileRangeDesc());
                Assertions.assertFalse(first.getIcebergParams().isSetEncryptionInfo());
                boolean encrypted = false;
                while (source.hasNext()) {
                    TTableFormatFileDesc next = new TTableFormatFileDesc();
                    source.next().populateRangeParams(next, new TFileRangeDesc());
                    encrypted |= next.getIcebergParams().isSetEncryptionInfo();
                }
                Assertions.assertTrue(encrypted);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    public void encryptedMetadataRowsAreSanitizedBeforeStreamingToJni(int version) throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(version)) {
            fixture.appendEncryptedFiles(600);
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties("hms"),
                    ops(fixture.queryTable()), context(Map.of("enable_encryption_read", "true"), true));
            IcebergTableHandle files = IcebergTableHandle.forSystemTable("db", "tbl", "files", -1L, null, -1L);
            Assertions.assertTrue(provider.streamingSplitEstimate(batchSession(), files, Optional.empty(), false) > 0);
            int rows = 0;
            int batches = 0;
            try (ConnectorSplitSource source = provider.streamSplits(batchSession(), request(files, false))) {
                while (source.hasNext()) {
                    ConnectorScanRange range = source.next();
                    TTableFormatFileDesc format = new TTableFormatFileDesc();
                    range.populateRangeParams(format, new TFileRangeDesc());
                    String serialized = format.getIcebergParams().getSerializedSplit();
                    String wire = new String(Base64.getMimeDecoder().decode(serialized), StandardCharsets.ISO_8859_1);
                    Assertions.assertFalse(wire.contains("StandardEncryptionManager"));
                    Assertions.assertFalse(wire.contains("synthetic-secret-no-wire"));
                    Assertions.assertFalse(wire.contains("FileIO"));
                    FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(serialized);
                    Assertions.assertNull(task.file().keyMetadata());
                    int batchRows = 0;
                    try (CloseableIterable<StructLike> values = task.asDataTask().rows()) {
                        for (StructLike row : values) {
                            int keyPosition = task.schema().columns().indexOf(
                                    task.schema().findField(DataFile.KEY_METADATA.fieldId()));
                            Assertions.assertNull(row.get(keyPosition, Object.class));
                            batchRows++;
                        }
                    }
                    Assertions.assertTrue(batchRows <= 256);
                    rows += batchRows;
                    batches++;
                }
            }
            Assertions.assertEquals(601, rows);
            Assertions.assertTrue(batches >= 3);
        }
    }

    private static ConnectorSession batchSession() {
        ConnectorSession delegate = new IcebergStatementScopeTest.ScopeSession(1L, "query", ConnectorStatementScope.NONE);
        return (ConnectorSession) Proxy.newProxyInstance(ConnectorSession.class.getClassLoader(),
                new Class<?>[] {ConnectorSession.class}, (proxy, method, args) -> {
                    if (method.getName().equals("getSessionProperties")) {
                        return Map.of("num_files_in_batch_mode", "1", "enable_external_table_batch_mode", "true");
                    }
                    return method.invoke(delegate, args);
                });
    }

    @Test
    public void backendInventoryProofIsNotRepeatedForEachEncryptedFile() {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            fixture.appendEncryptedFiles(3);
            AtomicInteger capabilityChecks = new AtomicInteger();
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties("hms"),
                    ops(fixture.queryTable()), context(Map.of("enable_encryption_read", "true"), true, capabilityChecks));
            Assertions.assertEquals(4, provider.planScan(null, request(HANDLE, false)).size());
            Assertions.assertEquals(1, capabilityChecks.get(),
                    "Table admission snapshots the backend inventory; dispatch rechecks each selected target");
        }
    }

    @Test
    public void verifiedNativeExecutionCanPlanEncryptedSdkManifests() {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties("hms"),
                    ops(fixture.queryTable()), context(Map.of("enable_encryption_read", "true"), true));
            Assertions.assertEquals(1, provider.planScan(null, request(HANDLE, false)).size());
            Assertions.assertTrue(fixture.unwraps.get() > 0, "Planning must authorize the current SDK manifest keys");
        }
    }

    @Test
    public void verifiedNativeRestExecutionCanPlanEncryptedSdkManifests() throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties("rest"),
                    ops(fixture.queryTable()), context(Map.of("enable_encryption_read", "true"), true));
            Assertions.assertEquals(1, provider.planScan(null, request(HANDLE, false)).size());
            Assertions.assertTrue(fixture.unwraps.get() > 0,
                    "REST planning must authorize the same SDK manifest keys as HMS");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void unsupportedTableVersionHasAnExplicitError(String flavor) throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = encryptedView(table(catalog, false), 2);
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor),
                    ops(table), context(Map.of("enable_encryption_read", "true")));
            reject("UNSUPPORTED_TABLE_FORMAT", () -> provider.planScan(null, request(HANDLE, false)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void metadataBindingCannotBypassReadChecks(String flavor) throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = encryptedView(table(catalog, true), 3);
            IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(
                    ops(table), properties(flavor), context(Map.of()));
            reject("READ_DISABLED", () -> metadata.getTableSchema(null, HANDLE));
            reject("READ_DISABLED", () -> metadata.beginQuerySnapshot(null, HANDLE));
            IcebergTableHandle sys = IcebergTableHandle.forSystemTable("db", "tbl", "files", -1L, null, -1L);
            reject("READ_DISABLED", () -> metadata.getTableSchema(null, sys));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void retainedEncryptionKeysAndEmptySnapshotPinsCannotBypassReadChecks(String flavor) throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = table(catalog, false);
            ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(
                    TableMetadataParser.toJson(((BaseTable) table).operations().current()));
            ObjectNode key = json.putArray("encryption-keys").addObject();
            key.put("key-id", "test-key");
            key.put("encrypted-key-metadata", "AA==");
            Table retained = new BaseTable(new StaticTableOperations(
                    TableMetadataParser.fromJson(json.toString()), table.io()), "db.tbl");
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor), ops(retained));
            IcebergTableHandle empty = HANDLE.withSnapshot(-1L, null, 0L);
            reject("READ_DISABLED", () -> provider.planScan(null, request(empty, false)));
            reject("READ_DISABLED", () -> provider.streamSplits(null, request(empty, false)));
            reject("READ_DISABLED", () -> provider.planScan(null, request(HANDLE, true)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void customEncryptionManagerIsDetectedWithoutTableProperties(String flavor) throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = table(catalog, false);
            StaticTableOperations operations = new StaticTableOperations(
                    ((BaseTable) table).operations().current(), new NoReadFileIO()) {
                @Override
                public EncryptionManager encryption() {
                    return new EncryptionManager() {
                        @Override
                        public InputFile decrypt(EncryptedInputFile input) {
                            throw new AssertionError("Admission must not decrypt files");
                        }

                        @Override
                        public EncryptedOutputFile encrypt(OutputFile output) {
                            throw new AssertionError("Read admission must not encrypt files");
                        }
                    };
                }
            };
            Table custom = new BaseTable(operations, "db.tbl");
            reject("READ_DISABLED", () -> new IcebergScanPlanProvider(properties(flavor), ops(custom))
                    .planScan(null, request(HANDLE, false)));
            reject("UNSUPPORTED_ENCRYPTION_MANAGER", () -> new IcebergScanPlanProvider(properties(flavor),
                    ops(custom), context(Map.of("enable_encryption_read", "true")))
                    .planScan(null, request(HANDLE, false)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hms", "rest"})
    public void unverifiedBackendRejectsBeforeKmsManagerInitialization(String flavor) throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            BaseTable encrypted = (BaseTable) encryptedView(table(catalog, false), 3);
            Table table = new BaseTable(new StaticTableOperations(
                    encrypted.operations().current(), new NoReadFileIO()) {
                @Override
                public EncryptionManager encryption() {
                    throw new AssertionError("Unverified execution must not initialize a KMS client");
                }
            }, "db.tbl");
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor), ops(table),
                    context(Map.of("enable_encryption_read", "true")));
            reject("BACKEND_CAPABILITY_UNAVAILABLE", () -> provider.planScan(null, request(HANDLE, false)));
        }
    }

    @Test
    public void plaintextScansAndCountsKeepWorkingWithEitherSwitchValue() throws Exception {
        try (InMemoryCatalog catalog = catalog()) {
            Table table = table(catalog, true);
            for (String enabled : List.of("false", "true")) {
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties("hadoop"),
                        ops(table), context(Map.of("enable_encryption_read", enabled)));
                Assertions.assertEquals(1, provider.planScan(null, request(HANDLE, false)).size());
                Assertions.assertEquals(10L, provider.planScan(null, request(HANDLE, true))
                        .get(0).getPushDownRowCount());
                Assertions.assertTrue(provider.canServeMetadataOnlyCount(null, HANDLE, Optional.empty()));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    public void snapshotlessEncryptedPartitionsIsEmptyInEagerAndLazyPlanning(int version) {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(version, false)) {
            Table table = fixture.queryTable();
            Assertions.assertNull(table.currentSnapshot());
            for (String flavor : List.of("hms", "rest")) {
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties(flavor),
                        ops(table), context(Map.of("enable_encryption_read", "true"), true));
                IcebergTableHandle partitions = IcebergTableHandle.forSystemTable(
                        "db", "tbl", "partitions", -1L, null, -1L);
                // A key declaration does not imply a snapshot; neither planning route may open a manifest.
                Assertions.assertTrue(provider.planScan(null, request(partitions, false)).isEmpty());
                try (ConnectorSplitSource source = provider.streamSplits(batchSession(), request(partitions, false))) {
                    Assertions.assertFalse(source.hasNext());
                } catch (java.io.IOException failure) {
                    throw new AssertionError(failure);
                }
            }
            Assertions.assertEquals(0, fixture.unwraps.get());
        }
    }

    private static InMemoryCatalog catalog() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of());
        catalog.createNamespace(Namespace.of("db"));
        return catalog;
    }

    private static Table table(InMemoryCatalog catalog, boolean populated) {
        Table table = catalog.createTable(TableIdentifier.of("db", "tbl"), SCHEMA, PartitionSpec.unpartitioned(),
                null, Map.of("format-version", "3"));
        if (populated) {
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath("memory:///data.parquet")
                    .withFormat("parquet").withFileSizeInBytes(128).withRecordCount(10).build()).commit();
        }
        return table;
    }

    private static Table encryptedView(Table table, int version) throws Exception {
        // Metadata-only fixtures must not need a KMS or a usable key to exercise admission control.
        TableMetadata metadata = ((BaseTable) table).operations().current();
        ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(metadata));
        json.put("format-version", version);
        json.with("properties").put(TableProperties.ENCRYPTION_TABLE_KEY, "test-key");
        metadata = TableMetadataParser.fromJson(json.toString());
        return new BaseTable(new StaticTableOperations(metadata, new NoReadFileIO()), "db.tbl");
    }

    private static RecordingIcebergCatalogOps ops(Table table) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        ops.tableExists = true;
        return ops;
    }

    private static IcebergCatalogProperties properties(String flavor) {
        return IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", flavor));
    }

    private static ConnectorContext context(Map<String, String> config) {
        return context(config, false);
    }

    private static ConnectorContext context(Map<String, String> config, boolean nativeEncryptionSupported) {
        return context(config, nativeEncryptionSupported, new AtomicInteger());
    }

    private static ConnectorContext context(Map<String, String> config, boolean nativeEncryptionSupported,
            AtomicInteger capabilityChecks) {
        return new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "test";
            }

            @Override
            public long getCatalogId() {
                return 1L;
            }

            @Override
            public Map<String, String> getConnectorConfig() {
                return config;
            }

            @Override
            public ConnectorStorageContext getStorageContext() {
                return new ConnectorStorageContext() {
                    @Override
                    public boolean supportsNativeFileEncryption() {
                        capabilityChecks.incrementAndGet();
                        return nativeEncryptionSupported;
                    }
                };
            }
        };
    }

    private static ConnectorScanRequest request(IcebergTableHandle handle, boolean count) {
        return ConnectorScanRequest.builder(handle, List.of()).countPushdown(count).build();
    }

    private static void reject(String classification, Executable action) {
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class, action);
        Assertions.assertTrue(failure.getMessage().contains("Iceberg encryption [" + classification + "]"),
                failure::getMessage);
        Assertions.assertFalse(failure.getMessage().contains("test-key"), "key identifiers must not be disclosed");
    }

    private static final class NoReadFileIO implements FileIO {
        @Override
        public InputFile newInputFile(String path) {
            throw new AssertionError("Admission must precede manifest and data I/O");
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new AssertionError("Read admission must not write files");
        }

        @Override
        public void deleteFile(String path) {
            throw new AssertionError("Read admission must not delete files");
        }
    }
}
