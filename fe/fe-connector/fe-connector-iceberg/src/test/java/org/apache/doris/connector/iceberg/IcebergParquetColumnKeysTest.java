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

import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.ColumnDecryptionProperties;
import org.apache.parquet.crypto.ColumnEncryptionProperties;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class IcebergParquetColumnKeysTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lazyCancellationStopsFurtherColumnProvidersAndDeleteFooters(boolean duringKms) throws Exception {
        exerciseDeleteKeyPlanning(duringKms, false);
    }

    @Test
    void cumulativeKeyBudgetStopsBeforeLaterDeleteFooters() throws Exception {
        exerciseDeleteKeyPlanning(false, true);
    }

    @Test
    void cumulativeKeyBudgetRejectsPlaintextPrefixBeforeKeyResolution() throws Exception {
        exerciseDeleteKeyPlanning(false, true, true);
    }

    private void exerciseDeleteKeyPlanning(boolean duringKms, boolean limitKeys) throws Exception {
        exerciseDeleteKeyPlanning(duringKms, limitKeys, false);
    }

    private void exerciseDeleteKeyPlanning(boolean duringKms, boolean limitKeys, boolean plaintextPrefix)
            throws Exception {
        Path first = write(false, ParquetCipher.AES_GCM_V1);
        Path second = temporary.resolve("second-delete.parquet");
        java.nio.file.Files.copy(first, second);
        Path third = temporary.resolve("third-delete.parquet");
        java.nio.file.Files.copy(first, third);
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "unused", 16, new UnusedKms());
        org.apache.doris.connector.spi.scan.ConnectorScanContext scan =
                new org.apache.doris.connector.spi.scan.ConnectorScanContext();
        CancellingProvider.scan = scan;
        CancellingProvider.duringKms = duringKms;
        CancellingProvider.calls.set(0);
        BudgetProvider.calls.set(0);
        CancellingKms.calls.set(0);
        CancellingKms.closed.set(0);
        RecordingProvider.closed.set(0);
        AtomicInteger opened = new AtomicInteger();
        try (org.apache.iceberg.inmemory.InMemoryCatalog catalog = new org.apache.iceberg.inmemory.InMemoryCatalog();
                HadoopFileIO raw = new HadoopFileIO(new Configuration(false))) {
            catalog.initialize("cancel", Map.of());
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            org.apache.iceberg.Schema schema = new org.apache.iceberg.Schema(
                    org.apache.iceberg.types.Types.NestedField.required(1, "id",
                            org.apache.iceberg.types.Types.IntegerType.get()));
            org.apache.iceberg.Table original = catalog.createTable(
                    org.apache.iceberg.catalog.TableIdentifier.of("db", "table"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "3", "encryption.key-id", "fixture"));
            org.apache.iceberg.io.FileIO encrypted = EncryptingFileIO.combine(raw, manager);
            org.apache.iceberg.io.FileIO observed = (org.apache.iceberg.io.FileIO) java.lang.reflect.Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[] {org.apache.iceberg.io.FileIO.class},
                    (proxy, method, arguments) -> {
                        if (method.getName().equals("newInputFile")) {
                            opened.incrementAndGet();
                        }
                        try {
                            return method.invoke(encrypted, arguments);
                        } catch (java.lang.reflect.InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
            org.apache.iceberg.TableOperations operations =
                    ((org.apache.iceberg.HasTableOperations) original).operations();
            org.apache.iceberg.TableOperations wrapped = (org.apache.iceberg.TableOperations)
                    java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                            new Class<?>[] {org.apache.iceberg.TableOperations.class}, (proxy, method, arguments) -> {
                                if (method.getName().equals("io")) {
                                    return observed;
                                }
                                try {
                                    return method.invoke(operations, arguments);
                                } catch (java.lang.reflect.InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
            org.apache.iceberg.Table table = new org.apache.iceberg.BaseTable(wrapped, "db.table");
            java.util.ArrayList<org.apache.iceberg.DeleteFile> deletes = new java.util.ArrayList<>();
            for (Path path : List.of(first, second, third)) {
                NativeEncryptionKeyMetadata key = manager.encrypt(Files.localOutput(path.toFile())).keyMetadata();
                key.encryptionKey().duplicate().put(FOOTER_KEY);
                key.aadPrefix().duplicate().put(PREFIX);
                org.apache.iceberg.FileMetadata.Builder builder =
                        org.apache.iceberg.FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                                .ofEqualityDeletes(1).withPath(path.toUri().toString()).withRecordCount(8)
                                .withFileSizeInBytes(java.nio.file.Files.size(path));
                if (!plaintextPrefix || !deletes.isEmpty()) {
                    builder.withEncryptionKeyMetadata(key.copyWithLength(java.nio.file.Files.size(path)));
                }
                deletes.add(builder.build());
            }
            DataFile data;
            long keyBudget;
            if (limitKeys && !plaintextPrefix) {
                Path dataPath = temporary.resolve("encrypted-data.parquet");
                java.nio.file.Files.copy(first, dataPath);
                NativeEncryptionKeyMetadata key = manager.encrypt(Files.localOutput(dataPath.toFile())).keyMetadata();
                key.encryptionKey().duplicate().put(FOOTER_KEY);
                key.aadPrefix().duplicate().put(PREFIX);
                data = DataFiles.builder(PartitionSpec.unpartitioned()).withPath(dataPath.toUri().toString())
                        .withRecordCount(8).withFileSizeInBytes(java.nio.file.Files.size(dataPath))
                        .withEncryptionKeyMetadata(key.copyWithLength(java.nio.file.Files.size(dataPath))).build();
                int groups = IcebergParquetFooter.read(Files.localInput(first.toFile()), FOOTER_KEY, PREFIX)
                        .metadata().getRow_groupsSize();
                Map<Integer, byte[]> columns = new java.util.LinkedHashMap<>();
                for (int group = 0; group < groups; group++) {
                    columns.put((group << 16) | 1, FIRST_KEY);
                    columns.put((group << 16) | 2, SECOND_KEY);
                }
                keyBudget = IcebergEncryptionPlanBudget.carrierBytes(data)
                        + IcebergEncryptionPlanBudget.carrierBytes(deletes.get(0))
                        + IcebergFileEncryption.fromMetadata(data.keyMetadata()).withColumnKeys(columns).cacheWeight()
                        + IcebergFileEncryption.fromMetadata(deletes.get(0).keyMetadata())
                                .withColumnKeys(columns).cacheWeight();
            } else {
                data = DataFiles.builder(PartitionSpec.unpartitioned()).withPath("memory:///data.parquet")
                        .withRecordCount(8).withFileSizeInBytes(1024).build();
                keyBudget = plaintextPrefix ? IcebergEncryptionPlanBudget.carrierBytes(data)
                        + IcebergEncryptionPlanBudget.carrierBytes(deletes.get(0)) - 1
                        : IcebergEncryptionPlanBudget.MAX_RETAINED_BYTES;
            }
            org.apache.iceberg.FileScanTask task = (org.apache.iceberg.FileScanTask)
                    java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                            new Class<?>[] {org.apache.iceberg.FileScanTask.class}, (proxy, method, arguments) -> {
                                switch (method.getName()) {
                                    case "file": return data;
                                    case "deletes": return deletes;
                                    case "start": return 0L;
                                    case "length": return 1024L;
                                    default: throw new AssertionError(method.getName());
                                }
                            });
            RecordingConnectorContext context = new RecordingConnectorContext();
            context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG,
                    (limitKeys ? BudgetProvider.class : CancellingProvider.class).getName());
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("encryption.kms-impl", CancellingKms.class.getName())),
                    new RecordingIcebergCatalogOps(), context) {
                @Override
                IcebergEncryptionPlanBudget newEncryptionPlanBudget(boolean encryptedFiles) {
                    return new IcebergEncryptionPlanBudget(keyBudget, encryptedFiles);
                }
            };
            Class<?> controlType = Class.forName(IcebergScanPlanProvider.class.getName() + "$ManifestReadControl");
            java.lang.reflect.Constructor<?> control = controlType.getDeclaredConstructor(boolean.class);
            control.setAccessible(true);
            Class<?> sourceType = Class.forName(IcebergScanPlanProvider.class.getName() + "$IcebergStreamingSplitSource");
            java.lang.reflect.Constructor<?> constructor = sourceType.getDeclaredConstructors()[0];
            constructor.setAccessible(true);
            // Parquet-only tasks do not require Avro support, but admission is an explicit source input.
            try (org.apache.doris.connector.spi.scan.ConnectorSplitSource source =
                    (org.apache.doris.connector.spi.scan.ConnectorSplitSource) constructor.newInstance(provider,
                            org.apache.iceberg.io.CloseableIterable.withNoopClose(List.of(task)), table,
                            table.currentSnapshot(), schema, 3, false, List.of(), java.time.ZoneOffset.UTC,
                            java.util.function.UnaryOperator.identity(), 64L << 20, -1L, null,
                            new IcebergTableHandle("db", "table"), control.newInstance(false), false, scan, false)) {
                if (limitKeys) {
                    IllegalArgumentException failure = Assertions.assertThrows(
                            IllegalArgumentException.class, source::hasNext);
                    Assertions.assertTrue(failure.getMessage().contains("ENCRYPTION_PLAN_TOO_LARGE"));
                    Assertions.assertTrue(failure.getMessage().contains("per-task planning budget"));
                } else {
                    Assertions.assertThrows(java.util.concurrent.CancellationException.class, source::hasNext);
                }
            }
            Assertions.assertEquals(plaintextPrefix ? 0 : limitKeys ? 4 : 0, BudgetProvider.calls.get());
            Assertions.assertEquals(limitKeys ? 0 : 1, CancellingProvider.calls.get());
            Assertions.assertEquals(plaintextPrefix ? 0 : limitKeys ? 2 : 1, opened.get(),
                    "A stopped task must not open the next delete footer");
            Assertions.assertEquals(plaintextPrefix ? 0 : 1, RecordingProvider.closed.get(),
                    "One source owns one provider across distinct file footers and closes it once");
            Assertions.assertEquals(duringKms ? 1 : 0, CancellingKms.calls.get());
            Assertions.assertEquals(duringKms ? 1 : 0, CancellingKms.closed.get());
        } finally {
            CancellingProvider.scan = null;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void eagerScanChargesResolvedColumnKeysAndClosesProvider(boolean reject) throws Exception {
        Path file = write(false, ParquetCipher.AES_GCM_V1);
        byte[] bytes = java.nio.file.Files.readAllBytes(file);
        int groups = IcebergParquetFooter.read(Files.localInput(file.toFile()), FOOTER_KEY, PREFIX)
                .metadata().getRow_groupsSize();
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(3, false)) {
            AppendFiles append = new BaseTable(fixture, "writer").newFastAppend();
            long weight = 0;
            for (int i = 0; i < 2; i++) {
                OutputFile output = fixture.io().newOutputFile(fixture.current().location() + "/" + i + ".parquet");
                try (var stream = output.create()) {
                    stream.write(bytes);
                }
                NativeEncryptionKeyMetadata key = ((StandardEncryptionManager) fixture.encryption())
                        .encrypt(output).keyMetadata();
                key.encryptionKey().duplicate().put(FOOTER_KEY);
                key.aadPrefix().duplicate().put(PREFIX);
                DataFile data = DataFiles.builder(PartitionSpec.unpartitioned()).withPath(output.location())
                        .withRecordCount(8).withFileSizeInBytes(bytes.length)
                        .withEncryptionKeyMetadata(key.copyWithLength(bytes.length)).build();
                append.appendFile(data);
                // Each row group resolves two independent column keys. Both file keys alone fit either limit.
                weight += IcebergFileEncryption.fromMetadata(data.keyMetadata()).cacheWeight() + groups * 2L * 128;
            }
            append.commit();
            long limit = reject ? weight - 1 : weight;
            RecordingConnectorContext context = new RecordingConnectorContext();
            context.nativeFileEncryptionSupported = true;
            context.connectorConfig = Map.of("enable_encryption_read", "true",
                    IcebergParquetColumnKeys.PROVIDER_CONFIG, BudgetProvider.class.getName());
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = fixture.queryTable();
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")), ops, context) {
                @Override
                IcebergEncryptionPlanBudget newEncryptionPlanBudget(boolean encryptedFiles) {
                    return new IcebergEncryptionPlanBudget(limit, encryptedFiles);
                }
            };
            ConnectorScanRequest request = ConnectorScanRequest.builder(
                    new IcebergTableHandle("db", "table"), List.of()).build();
            BudgetProvider.calls.set(0);
            RecordingProvider.closed.set(0);
            if (reject) {
                IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> provider.planScan(null, request));
                Assertions.assertTrue(error.getMessage().contains("eager scan planning budget"), error.getMessage());
            } else {
                Assertions.assertEquals(2, provider.planScan(null, request).size());
            }
            Assertions.assertEquals(4, BudgetProvider.calls.get());
            Assertions.assertEquals(1, RecordingProvider.closed.get());
        }
    }

    @Test
    void nativePositionDeleteSlicesShareUncachedColumnKeyMaterial() throws Exception {
        Path path = write(false, ParquetCipher.AES_GCM_V1);
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "unused", 16, new UnusedKms());
        NativeEncryptionKeyMetadata key = manager.encrypt(Files.localOutput(path.toFile())).keyMetadata();
        key.encryptionKey().duplicate().put(FOOTER_KEY);
        key.aadPrefix().duplicate().put(PREFIX);
        org.apache.iceberg.DeleteFile delete = org.apache.iceberg.FileMetadata
                .deleteFileBuilder(PartitionSpec.unpartitioned()).ofPositionDeletes()
                .withPath(path.toUri().toString()).withRecordCount(8)
                .withFileSizeInBytes(java.nio.file.Files.size(path)).withSplitOffsets(List.of(4L, 64L, 128L, 192L))
                .withEncryptionKeyMetadata(key.copyWithLength(java.nio.file.Files.size(path))).build();
        AtomicInteger opened = new AtomicInteger();
        BudgetProvider.calls.set(0);
        RecordingProvider.closed.set(0);
        try (org.apache.iceberg.inmemory.InMemoryCatalog catalog = new org.apache.iceberg.inmemory.InMemoryCatalog();
                HadoopFileIO raw = new HadoopFileIO(new Configuration(false))) {
            catalog.initialize("native-keys", Map.of());
            catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("db"));
            org.apache.iceberg.Schema schema = new org.apache.iceberg.Schema(
                    org.apache.iceberg.types.Types.NestedField.required(1, "id",
                            org.apache.iceberg.types.Types.IntegerType.get()));
            org.apache.iceberg.Table original = catalog.createTable(
                    org.apache.iceberg.catalog.TableIdentifier.of("db", "table"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "3", "encryption.key-id", "fixture"));
            org.apache.iceberg.io.FileIO encrypted = EncryptingFileIO.combine(raw, manager);
            org.apache.iceberg.io.FileIO observed = (org.apache.iceberg.io.FileIO) java.lang.reflect.Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[] {org.apache.iceberg.io.FileIO.class},
                    (proxy, method, arguments) -> {
                        if (method.getName().equals("newInputFile")) {
                            opened.incrementAndGet();
                        }
                        try {
                            return method.invoke(encrypted, arguments);
                        } catch (java.lang.reflect.InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                    });
            org.apache.iceberg.TableOperations operations =
                    ((org.apache.iceberg.HasTableOperations) original).operations();
            org.apache.iceberg.TableOperations wrapped = (org.apache.iceberg.TableOperations)
                    java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                            new Class<?>[] {org.apache.iceberg.TableOperations.class}, (proxy, method, arguments) -> {
                                if (method.getName().equals("io")) {
                                    return observed;
                                }
                                try {
                                    return method.invoke(operations, arguments);
                                } catch (java.lang.reflect.InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
            // An uncached owner makes reuse independent of the bounded statement cache or its eviction timing.
            org.apache.iceberg.BaseTable table = new org.apache.iceberg.BaseTable(wrapped, "db.table");
            Assertions.assertFalse(table.operations() instanceof IcebergSnapshotTableOperations);
            java.lang.reflect.Constructor<?> constructor = Class.forName(
                    "org.apache.iceberg.BasePositionDeletesScanTask").getDeclaredConstructor(
                            org.apache.iceberg.DeleteFile.class, String.class, String.class,
                            org.apache.iceberg.expressions.ResidualEvaluator.class);
            constructor.setAccessible(true);
            org.apache.iceberg.PositionDeletesScanTask task = (org.apache.iceberg.PositionDeletesScanTask)
                    constructor.newInstance(delete, org.apache.iceberg.SchemaParser.toJson(schema),
                            org.apache.iceberg.PartitionSpecParser.toJson(PartitionSpec.unpartitioned()),
                            org.apache.iceberg.expressions.ResidualEvaluator.unpartitioned(
                                    org.apache.iceberg.expressions.Expressions.alwaysTrue()));
            RecordingConnectorContext context = new RecordingConnectorContext();
            context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG, BudgetProvider.class.getName());
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Map.of()),
                    new RecordingIcebergCatalogOps(), context);
            List<org.apache.doris.connector.spi.scan.ConnectorScanRange> ranges = new java.util.ArrayList<>();
            provider.appendPositionDeleteRanges(task, Long.MAX_VALUE, table, List.of(), false,
                    java.time.ZoneOffset.UTC, java.util.function.UnaryOperator.identity(), () -> { }, ranges);
            Assertions.assertEquals(4, ranges.size(), "The SDK preserves row-group slices even with a large target");
            Assertions.assertEquals(1, opened.get(), "Native slices must not reopen their parent's encrypted footer");
            Assertions.assertEquals(2, BudgetProvider.calls.get());
            Assertions.assertEquals(1, RecordingProvider.closed.get());
            Map<Integer, ByteBuffer> shared = null;
            for (org.apache.doris.connector.spi.scan.ConnectorScanRange range : ranges) {
                org.apache.doris.thrift.TTableFormatFileDesc format = new org.apache.doris.thrift.TTableFormatFileDesc();
                range.populateRangeParams(format, new org.apache.doris.thrift.TFileRangeDesc());
                Map<Integer, ByteBuffer> keys = format.getIcebergParams().getDeleteFiles().get(0)
                        .getEncryptionInfo().getColumnKeys();
                if (shared == null) {
                    shared = keys;
                } else {
                    Assertions.assertTrue(shared == keys, "Native slices must share immutable parent key storage");
                }
            }
        }
    }

    public static final class BudgetProvider extends RecordingProvider {
        static final AtomicInteger calls = new AtomicInteger();

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            calls.incrementAndGet();
            return super.keyFor(request, kms);
        }
    }

    public static final class CancellingProvider extends RecordingProvider {
        static org.apache.doris.connector.spi.scan.ConnectorScanContext scan;
        static boolean duringKms;
        static final AtomicInteger calls = new AtomicInteger();

        public CancellingProvider() {
        }

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            byte[] key = super.keyFor(request, kms);
            calls.incrementAndGet();
            if (duringKms) {
                // One provider invocation can issue multiple independent KMS unwrap requests.
                key = kms.unwrap(key, "fixture-wrapping-key");
                kms.unwrap(key, "fixture-wrapping-key");
                return key;
            }
            scan.cancel();
            return key;
        }
    }

    public static final class CancellingKms implements KeyManagementClient {
        static final AtomicInteger calls = new AtomicInteger();
        static final AtomicInteger closed = new AtomicInteger();

        public CancellingKms() {
        }

        @Override
        public void initialize(Map<String, String> properties) {
        }

        @Override
        public ByteBuffer wrapKey(ByteBuffer key, String id) {
            throw new AssertionError("read-only fixture");
        }

        @Override
        public ByteBuffer unwrapKey(ByteBuffer key, String id) {
            calls.incrementAndGet();
            CancellingProvider.scan.cancel();
            return key.duplicate();
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }

    private static final byte[] FOOTER_KEY = "footer-key-12345".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FIRST_KEY = "column-key-12345".getBytes(StandardCharsets.UTF_8);
    private static final byte[] SECOND_KEY = "column-key-67890".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PREFIX = "fixture-prefix!!".getBytes(StandardCharsets.UTF_8);
    private static final byte[] FIRST_METADATA = {0, 1, (byte) 255};
    private static final ColumnPath FIRST_PATH = ColumnPath.get("nested", "value");
    private static final ColumnPath SECOND_PATH = ColumnPath.get("literal.dot");
    private static final MessageType SCHEMA = MessageTypeParser.parseMessageType(
            "message schema { required int32 id; optional group nested { optional binary value (STRING); } "
                    + "optional binary literal.dot (STRING); }");
    @TempDir
    Path temporary;

    @ParameterizedTest
    @CsvSource({"false,AES_GCM_V1", "true,AES_GCM_V1", "false,AES_GCM_CTR_V1", "true,AES_GCM_CTR_V1"})
    void nativeAndSignedFootersResolveIndependentKeysWithPhysicalPaths(boolean plaintext, ParquetCipher cipher)
            throws Exception {
        Path path = write(plaintext, cipher);
        IcebergParquetFooter footer = IcebergParquetFooter.read(Files.localInput(path.toFile()), FOOTER_KEY, PREFIX);
        try (RecordingProvider provider = new RecordingProvider()) {
            Map<Integer, byte[]> keys = IcebergParquetColumnKeys.resolve(footer, "fixture.parquet", provider,
                    (wrapped, keyId) -> {
                        throw new AssertionError("This provider resolves public fixture keys");
                    });
            Assertions.assertEquals(2 * footer.metadata().getRow_groupsSize(), keys.size());
            Assertions.assertEquals(2, provider.calls);
            for (int group = 0; group < footer.metadata().getRow_groupsSize(); group++) {
                Assertions.assertArrayEquals(FIRST_KEY, keys.get((group << 16) | 1));
                Assertions.assertArrayEquals(SECOND_KEY, keys.get((group << 16) | 2));
            }
        }
        FileDecryptionProperties decryption = FileDecryptionProperties.builder().withFooterKey(FOOTER_KEY)
                .withAADPrefix(PREFIX).withColumnKeys(Map.of(
                        FIRST_PATH, ColumnDecryptionProperties.builder(FIRST_PATH).withKey(FIRST_KEY).build(),
                        SECOND_PATH, ColumnDecryptionProperties.builder(SECOND_PATH).withKey(SECOND_KEY).build())).build();
        try (ParquetFileReader reference = ParquetFileReader.open(HadoopInputFile.fromPath(
                new org.apache.hadoop.fs.Path(path.toUri()), new Configuration(false)),
                ParquetReadOptions.builder().withDecryption(decryption).build())) {
            long rows = 0;
            for (org.apache.parquet.hadoop.metadata.BlockMetaData group : reference.getFooter().getBlocks()) {
                rows += group.getRowCount();
                group.getColumns().forEach(column -> Assertions.assertTrue(column.getTotalSize() > 0));
            }
            Assertions.assertEquals(8, rows);
        }
    }

    @Test
    void alteredFooterOrAadFailsBeforeAnyProviderCall() throws Exception {
        for (boolean plaintext : List.of(false, true)) {
            Path path = write(plaintext, ParquetCipher.AES_GCM_V1);
            byte[] bytes = java.nio.file.Files.readAllBytes(path);
            bytes[bytes.length - 9] ^= 1;
            Path corrupted = temporary.resolve("corrupted-" + plaintext + ".parquet");
            java.nio.file.Files.write(corrupted, bytes);
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergParquetFooter.read(Files.localInput(corrupted.toFile()), FOOTER_KEY, PREFIX));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergParquetFooter.read(Files.localInput(path.toFile()), FOOTER_KEY, new byte[] {1}));
        }
    }

    @Test
    void providerSelectionIsOperatorOnlyAndResourcesCloseAfterFailure() throws Exception {
        Path path = write(false, ParquetCipher.AES_GCM_V1);
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "unused", 16, new UnusedKms());
        NativeEncryptionKeyMetadata key = manager.encrypt(Files.localOutput(path.toFile())).keyMetadata();
        key.encryptionKey().duplicate().put(FOOTER_KEY);
        key.aadPrefix().duplicate().put(PREFIX);
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned()).withPath(path.toUri().toString())
                .withFileSizeInBytes(java.nio.file.Files.size(path)).withRecordCount(8)
                .withEncryptionKeyMetadata(key.copyWithLength(java.nio.file.Files.size(path))).build();
        RecordingConnectorContext context = new RecordingConnectorContext();
        try (HadoopFileIO raw = new HadoopFileIO(new Configuration(false))) {
            org.apache.iceberg.io.FileIO io = EncryptingFileIO.combine(raw, manager);
            Assertions.assertTrue(IcebergParquetColumnKeys.read(io, file, context).isEmpty());
            context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG, RecordingProvider.class.getName());
            RecordingProvider.closed.set(0);
            Assertions.assertFalse(IcebergParquetColumnKeys.read(io, file, context).isEmpty());
            Assertions.assertEquals(1, RecordingProvider.closed.get());
            context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG, FailingProvider.class.getName());
            RecordingProvider.closed.set(0);
            IllegalArgumentException failure = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergParquetColumnKeys.read(io, file, context));
            Assertions.assertEquals("Iceberg encryption [COLUMN_KEY_RESOLUTION_FAILED]", failure.getMessage());
            Assertions.assertNull(failure.getCause());
            Assertions.assertEquals(1, RecordingProvider.closed.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void defaultHadoopIoRetainsCatalogKmsAndHonorsIoOverrides(boolean ioOverride) throws Exception {
        Path path = write(false, ParquetCipher.AES_GCM_V1);
        StandardEncryptionManager manager = new StandardEncryptionManager(List.of(), "unused", 16, new UnusedKms());
        NativeEncryptionKeyMetadata key = manager.encrypt(Files.localOutput(path.toFile())).keyMetadata();
        key.encryptionKey().duplicate().put(FOOTER_KEY);
        key.aadPrefix().duplicate().put(PREFIX);
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned()).withPath(path.toUri().toString())
                .withFileSizeInBytes(java.nio.file.Files.size(path)).withRecordCount(8)
                .withEncryptionKeyMetadata(key.copyWithLength(java.nio.file.Files.size(path))).build();
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.connectorConfig = Map.of(IcebergParquetColumnKeys.PROVIDER_CONFIG, CallbackProvider.class.getName());
        CallbackProvider.atUnwrap.set(false);
        CallbackKms.requests.set(0);
        CallbackKms.initialized.set(null);
        CallbackKms.created.set(0);
        CallbackKms.closed.set(0);
        try (HadoopFileIO raw = new HadoopFileIO(new Configuration(false))) {
            Assertions.assertTrue(raw.properties().isEmpty(), "default HMS FileIO has no catalog KMS options");
            if (ioOverride) {
                raw.initialize(Map.of("fixture.kms.context", "io"));
            }
            org.apache.iceberg.io.FileIO io = EncryptingFileIO.combine(raw, manager);
            Path secondPath = temporary.resolve("second-kms-file.parquet");
            java.nio.file.Files.copy(path, secondPath);
            DataFile secondFile = DataFiles.builder(PartitionSpec.unpartitioned())
                    .withPath(secondPath.toUri().toString()).withFileSizeInBytes(java.nio.file.Files.size(secondPath))
                    .withRecordCount(8).withEncryptionKeyMetadata(key.copyWithLength(
                            java.nio.file.Files.size(secondPath))).build();
            try (IcebergParquetColumnKeys.Reader reader = new IcebergParquetColumnKeys.Reader(io, context, Map.of(
                    "encryption.kms-impl", CallbackKms.class.getName(), "fixture.kms.context", "catalog"))) {
                Assertions.assertFalse(reader.read(file, () -> { }).isEmpty());
                int requests = CallbackKms.requests.get();
                var cancelled = new java.util.concurrent.atomic.AtomicBoolean();
                Assertions.assertTrue(requests > 0);
                Assertions.assertThrows(java.util.concurrent.CancellationException.class,
                        () -> reader.read(secondFile, () -> {
                            if (CallbackProvider.atUnwrap.get()) {
                                cancelled.set(true);
                            }
                            if (cancelled.get()) {
                                throw new java.util.concurrent.CancellationException();
                            }
                        }), "The reused client must check this read's cancellation immediately before unwrap");
                Assertions.assertEquals(requests, CallbackKms.requests.get());
                Assertions.assertFalse(reader.read(secondFile, () -> { }).isEmpty());
                Assertions.assertEquals(1, CallbackKms.created.get(), "Distinct files reuse the scan-owned client");
                Assertions.assertEquals(0, CallbackKms.closed.get(), "The client lives until scan close");
            }
            Assertions.assertEquals(ioOverride ? "io" : "catalog",
                    CallbackKms.initialized.get().get("fixture.kms.context"));
            Assertions.assertEquals("urlconnection", CallbackKms.initialized.get().get("http-client.type"));
            Assertions.assertEquals(1, CallbackKms.closed.get());
        }
    }

    public static class CallbackProvider implements IcebergParquetColumnKeyProvider {
        static final java.util.concurrent.atomic.AtomicBoolean atUnwrap = new java.util.concurrent.atomic.AtomicBoolean();

        public CallbackProvider() {
        }

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            byte[] wrapped = request.physicalPath().equals(List.of("nested", "value")) ? FIRST_KEY : SECOND_KEY;
            atUnwrap.set(true);
            try {
                return kms.unwrap(wrapped, "fixture-wrapping-key");
            } finally {
                atUnwrap.set(false);
            }
        }
    }

    public static class CallbackKms implements KeyManagementClient {
        static final AtomicInteger requests = new AtomicInteger();
        static final AtomicReference<Map<String, String>> initialized = new AtomicReference<>();
        static final AtomicInteger created = new AtomicInteger();
        static final AtomicInteger closed = new AtomicInteger();

        public CallbackKms() {
        }

        @Override
        public void initialize(Map<String, String> properties) {
            Assertions.assertNotNull(properties.get("fixture.kms.context"));
            initialized.set(Map.copyOf(properties));
            created.incrementAndGet();
        }

        @Override
        public ByteBuffer wrapKey(ByteBuffer value, String keyId) {
            throw new AssertionError("read-only callback");
        }

        @Override
        public ByteBuffer unwrapKey(ByteBuffer value, String keyId) {
            requests.incrementAndGet();
            Assertions.assertEquals("fixture-wrapping-key", keyId);
            return value.duplicate();
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }

    @Test
    void requestPreservesAbsentMetadataAndOwnsBinaryAndPathSnapshots() {
        byte[] metadata = FIRST_METADATA.clone();
        IcebergParquetColumnKeyProvider.Request request = new IcebergParquetColumnKeyProvider.Request(
                "fixture.parquet", List.of("literal.dot"), metadata);
        metadata[0] = 99;
        Assertions.assertArrayEquals(FIRST_METADATA, request.metadata());
        request.metadata()[0] = 98;
        Assertions.assertArrayEquals(FIRST_METADATA, request.metadata());
        Assertions.assertEquals(List.of("literal.dot"), request.physicalPath());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> request.physicalPath().add("other"));
        Assertions.assertNull(new IcebergParquetColumnKeyProvider.Request("fixture", List.of("id"), null).metadata());
        Assertions.assertEquals(0, new IcebergParquetColumnKeyProvider.Request(
                "fixture", List.of("id"), new byte[0]).metadata().length);
        Assertions.assertEquals("IcebergParquetColumnKeyProvider.Request(<redacted>)", request.toString());
    }

    private Path write(boolean plaintext, ParquetCipher cipher) throws Exception {
        Path path = temporary.resolve("columns-" + plaintext + "-" + cipher + ".parquet");
        FileEncryptionProperties.Builder encryption = FileEncryptionProperties.builder(FOOTER_KEY)
                .withAADPrefix(PREFIX).withoutAADPrefixStorage().withAlgorithm(cipher)
                .withEncryptedColumns(Map.of(
                        FIRST_PATH, ColumnEncryptionProperties.builder(FIRST_PATH).withKey(FIRST_KEY)
                                .withKeyMetaData(FIRST_METADATA).build(),
                        SECOND_PATH, ColumnEncryptionProperties.builder(SECOND_PATH).withKey(SECOND_KEY)
                                .withKeyMetaData(new byte[0]).build()));
        if (plaintext) {
            encryption.withPlaintextFooter();
        }
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new org.apache.hadoop.fs.Path(path.toUri()))
                .withConf(new Configuration(false)).withType(SCHEMA).withEncryption(encryption.build())
                .withRowGroupRowCountLimit(2).withMinRowCountForPageSizeCheck(1)
                .withMaxRowCountForPageSizeCheck(1).build()) {
            SimpleGroupFactory groups = new SimpleGroupFactory(SCHEMA);
            for (int id = 1; id <= 8; id++) {
                Group row = groups.newGroup().append("id", id).append("literal.dot", "second");
                row.addGroup("nested").append("value", "first");
                writer.write(row);
            }
        }
        return path;
    }

    public static class RecordingProvider implements IcebergParquetColumnKeyProvider {
        static final AtomicInteger closed = new AtomicInteger();
        private int calls;

        public RecordingProvider() {
        }

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            calls++;
            if (request.physicalPath().equals(List.of("nested", "value"))) {
                Assertions.assertArrayEquals(FIRST_METADATA, request.metadata());
                return FIRST_KEY.clone();
            }
            Assertions.assertEquals(List.of("literal.dot"), request.physicalPath());
            Assertions.assertEquals(0, request.metadata().length);
            return SECOND_KEY.clone();
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }

    public static final class FailingProvider extends RecordingProvider {
        public FailingProvider() {
        }

        @Override
        public byte[] keyFor(Request request, KeyUnwrapper kms) {
            throw new IllegalArgumentException("synthetic-secret-provider-message");
        }
    }

    private static final class UnusedKms implements KeyManagementClient {
        @Override
        public ByteBuffer wrapKey(ByteBuffer key, String wrappingKeyId) {
            throw new AssertionError("Fixture does not wrap keys");
        }

        @Override
        public ByteBuffer unwrapKey(ByteBuffer key, String wrappingKeyId) {
            throw new AssertionError("Fixture does not unwrap keys");
        }

        @Override
        public void initialize(Map<String, String> properties) {
        }
    }
}
