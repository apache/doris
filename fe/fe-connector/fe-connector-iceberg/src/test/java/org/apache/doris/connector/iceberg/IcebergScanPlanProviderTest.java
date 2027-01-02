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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTaskScheduler;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.filesystem.FileSystemType;
import org.apache.doris.filesystem.properties.BackendStorageKind;
import org.apache.doris.filesystem.properties.BackendStorageProperties;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TIcebergDeleteFileDesc;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.ManifestReaderAccess;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteManifests;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaAwareDataTableScan;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.SupportsDistributedScanPlanning;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.ThreadPools;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/**
 * Tests for {@link IcebergScanPlanProvider}. T01 pinned the capability constants + that {@code planScan}
 * resolves the table through the {@link IcebergCatalogOps} seam inside the auth context. T02 adds the real
 * split planning: predicate pushdown ({@link IcebergPredicateConverter}), {@code createTableScan}, and
 * {@code TableScanUtil}-based split enumeration. The provider is exercised against a REAL in-memory iceberg
 * table ({@link InMemoryCatalog} + appended {@link DataFile} metadata — no Parquet I/O, fully offline) so
 * {@code table.newScan().planFiles()} returns genuine {@code FileScanTask}s. No Mockito.
 */
public class IcebergScanPlanProviderTest {

    @TempDir
    Path tempDir;

    @Test
    public void selectFeSplitSizeRetainsLegacySizeForDeleteFilesAndUnsupportedFormats() throws Exception {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        DataFile file = dataFile(table.spec(), "s3://b/db/t1/data.parquet", 96L << 20, null, null);
        table.newAppend().appendFile(file).commit();
        DeleteFile deletion = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                .withPath("s3://b/db/t1/delete.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(100).withRecordCount(1).build();
        table.newRowDelta().addDeletes(deletion).commit();
        try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
                table.newScan().planFiles()) {
            org.apache.iceberg.FileScanTask task = tasks.iterator().next();
            Assertions.assertFalse(task.deletes().isEmpty());
            Assertions.assertEquals(16L << 20,
                    IcebergScanPlanProvider.selectFeSplitSize(task, 16L << 20, 64L << 20));
        }
        Table avro = createTable("avro_table", SCHEMA, PartitionSpec.unpartitioned());
        avro.newAppend().appendFile(DataFiles.builder(avro.spec()).withPath("s3://b/db/a.avro")
                .withFormat(FileFormat.AVRO).withFileSizeInBytes(100).withRecordCount(1).build()).commit();
        try (org.apache.iceberg.io.CloseableIterable<org.apache.iceberg.FileScanTask> tasks =
                avro.newScan().planFiles()) {
            Assertions.assertEquals(16L << 20,
                    IcebergScanPlanProvider.selectFeSplitSize(tasks.iterator().next(), 16L << 20, 64L << 20));
        }
    }

    @Test
    public void coarseSizesOverrideLegacySplitSizeInSynchronousAndStreamingPlans() throws Exception {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        long mb = 1024L * 1024L;
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/big.parquet", 96 * mb,
                null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC", Map.of(
                "file_split_size", Long.toString(16 * mb), "enable_external_scan_task_reuse", "true"))
                .withScope(new TestStatementScope());
        ConnectorScanRequest request = ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "t1"), Collections.emptyList()).coarseSplitSize(64 * mb).build();
        List<ConnectorScanRange> synchronous = provider.planScan(session, request);
        List<ConnectorScanRange> streaming = new ArrayList<>();
        try (ConnectorSplitSource source = provider.streamSplits(session, request)) {
            while (source.hasNext()) {
                streaming.add(source.next());
            }
        }
        List<ConnectorScanRange> smaller = provider.planScan(session, ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "t1"), Collections.emptyList()).coarseSplitSize(32 * mb).build());
        Assertions.assertEquals(3, smaller.size());
        Assertions.assertSame(synchronous, provider.planScan(session, request));
        for (List<ConnectorScanRange> ranges : Arrays.asList(synchronous, streaming)) {
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertEquals(64 * mb, ranges.get(0).getLength());
            Assertions.assertEquals(64 * mb, ranges.get(0).getTargetSplitSize());
            Assertions.assertEquals(64 * mb, ranges.get(1).getStart());
            Assertions.assertEquals(32 * mb, ranges.get(1).getLength());
            Assertions.assertTrue(ranges.get(0).supportsBeSplitRefinement());
        }
    }

    @Test
    public void coarseSplitsKeepSmallParquetFilesWithStoredOffsetsWhole() throws Exception {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        long mb = 1024L * 1024L;
        long fileSize = 32 * mb;
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/data.parquet", fileSize,
                List.of(4L, 16 * mb), null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC", Map.of("file_split_size", Long.toString(16 * mb)));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");

        ConnectorScanRequest coarse = ConnectorScanRequest.builder(handle, Collections.emptyList())
                .coarseSplitSize(64 * mb).build();
        for (List<ConnectorScanRange> ranges : List.of(
                provider.planScan(session, coarse), drain(provider.streamSplits(session, coarse)))) {
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertEquals(0, ranges.get(0).getStart());
            Assertions.assertEquals(fileSize, ranges.get(0).getLength());
            Assertions.assertTrue(ranges.get(0).supportsBeSplitRefinement());
        }

        for (long coarseSize : new long[] {0, 16 * mb}) {
            ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList())
                    .coarseSplitSize(coarseSize).build();
            assertStoredParquetSplitRanges(provider.planScan(session, request), 16 * mb, fileSize);
            assertStoredParquetSplitRanges(drain(provider.streamSplits(session, request)), 16 * mb, fileSize);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void coarseSplitsKeepEncryptedParquetStoredOffsets(boolean streaming) throws Exception {
        Table table = createTable("encrypted_offsets", SCHEMA, PartitionSpec.unpartitioned());
        long mb = 1024L * 1024L;
        long fileSize = 96 * mb;
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("s3://bucket/encrypted.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(fileSize).withRecordCount(4)
                .withSplitOffsets(List.of(4L, 48 * mb))
                .withEncryptionKeyMetadata(ByteBuffer.wrap(testKeyMetadata())).build()).commit();
        ConnectorSession session = new FakeScanSession("UTC", Map.of("file_split_size", Long.toString(16 * mb)));
        ConnectorScanRequest request = ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "encrypted_offsets"), List.of()).coarseSplitSize(512 * mb).build();
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext());
            List<ConnectorScanRange> ranges = streaming
                    ? drain(provider.streamSplits(session, request)) : provider.planScan(session, request);
            assertStoredParquetSplitRanges(ranges, 48 * mb, fileSize);
            for (ConnectorScanRange range : ranges) {
                TTableFormatFileDesc desc = new TTableFormatFileDesc();
                range.populateRangeParams(desc, new TFileRangeDesc());
                Assertions.assertTrue(desc.getIcebergParams().isSetEncryptionInfo());
            }
        }
    }

    private static void assertStoredParquetSplitRanges(List<ConnectorScanRange> ranges,
            long secondOffset, long fileSize) {
        // The first row group starts after the four-byte Parquet magic prefix.
        Assertions.assertEquals(2, ranges.size());
        Assertions.assertEquals(4L, ranges.get(0).getStart());
        Assertions.assertEquals(secondOffset - 4, ranges.get(0).getLength());
        Assertions.assertEquals(secondOffset, ranges.get(1).getStart());
        Assertions.assertEquals(fileSize - secondOffset, ranges.get(1).getLength());
    }

    @Test
    public void avroSplitCountIsBoundedWithAndWithoutSdkOffsets() throws Exception {
        long mb = 1024L * 1024L;
        for (List<Long> offsets : Arrays.asList(Collections.<Long>emptyList(), List.of(64L, 256 * mb, 768 * mb))) {
            Table table = createTable("bounded_avro_" + offsets.size(), SCHEMA, PartitionSpec.unpartitioned());
            DataFiles.Builder file = DataFiles.builder(table.spec()).withPath("s3://b/db/bounded.avro")
                    .withFormat(FileFormat.AVRO).withFileSizeInBytes(1024 * mb).withRecordCount(100);
            if (!offsets.isEmpty()) {
                file.withSplitOffsets(offsets);
            }
            table.newAppend().appendFile(file.build()).commit();
            for (IcebergScanPlanProvider provider : Arrays.asList(
                    new IcebergScanPlanProvider(IcebergCatalogProperties.of(Map.of()), opsReturning(table)),
                    manifestProvider(manifestCacheProps(), table, new IcebergManifestCache()))) {
                for (long target : new long[] {64 * mb, 768 * mb, 2048 * mb}) {
                    ConnectorSession session = new FakeScanSession("UTC", Map.of("file_split_size", "" + target));
                    ConnectorScanRequest request = ConnectorScanRequest.builder(
                            new IcebergTableHandle("db1", "bounded_avro_" + offsets.size()), List.of()).backendCapabilities(Collections.singleton("native-avro-reader")).build();
                    List<ConnectorScanRange> synchronous = provider.planScan(session, request);
                    List<ConnectorScanRange> streaming = drain(provider.streamSplits(session, request));
                    for (List<ConnectorScanRange> ranges : Arrays.asList(synchronous, streaming)) {
                        Assertions.assertTrue(ranges.size() >= 1 && ranges.size() <= 2,
                                "Avro prefix traversal must be bounded independently of SDK offsets");
                        if (!offsets.isEmpty()) {
                            Assertions.assertEquals(1, ranges.size());
                        } else if (target < 1024 * mb) {
                            Assertions.assertEquals(2, ranges.size());
                        }
                        // Manifest planning uses its table-size heuristic instead of the explicit
                        // file_split_size; both it and streaming must obey the same per-file cap.
                        long end = 0;
                        for (ConnectorScanRange range : ranges) {
                            Assertions.assertEquals(end, range.getStart());
                            end += range.getLength();
                        }
                        Assertions.assertEquals(1024 * mb, end);
                    }
                }
            }
        }
    }

    @Test
    public void coarseSizeRetainsMaxFileSplitNumInSdkAndManifestPlans() {
        long mb = 1024L * 1024L;
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/big.parquet",
                2048 * mb, null, null)).commit();
        ConnectorSession session = new FakeScanSession("UTC", Map.of("max_file_split_num", "1"));
        ConnectorScanRequest request = ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "t1"), Collections.emptyList()).coarseSplitSize(512 * mb).build();
        for (IcebergScanPlanProvider provider : Arrays.asList(
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table)),
                manifestProvider(manifestCacheProps(), table, new IcebergManifestCache()))) {
            List<ConnectorScanRange> ranges = provider.planScan(session, request);
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertEquals(0, ranges.get(0).getStart());
            Assertions.assertEquals(2048 * mb, ranges.get(0).getLength());
            Assertions.assertEquals(2048 * mb, ranges.get(0).getTargetSplitSize());
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void boundedManifestStreamingPreservesCoarseSplits(boolean cached, boolean withDelete) throws IOException {
        long mb = 1024L * 1024L;
        Table table = createTable("coarse_manifests", SCHEMA, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        for (FileFormat format : Arrays.asList(FileFormat.PARQUET, FileFormat.ORC)) {
            table.newFastAppend().appendFile(dataFile(table.spec(), "/d/coarse." + format.name().toLowerCase(
                    java.util.Locale.ROOT), 96 * mb, null, null, format)).commit();
        }
        if (withDelete) {
            Map<Integer, ByteBuffer> deleteBounds = Map.of(MetadataColumns.DELETE_FILE_PATH.fieldId(),
                    Conversions.toByteBuffer(Types.StringType.get(), "/d/coarse.parquet"));
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("/d/coarse_delete.parquet").withFormat(FileFormat.PARQUET)
                    .withReferencedDataFile("/d/coarse.parquet").withFileSizeInBytes(100)
                    .withMetrics(new Metrics(1L, null, null, null, null, deleteBounds, deleteBounds)).build()).commit();
        }
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cached ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), context, cache);
        ConnectorSession session = new FakeScanSession("UTC", Map.of("file_split_size", Long.toString(16 * mb)));
        ConnectorScanRequest request = scanOf(new IcebergTableHandle("db1", "coarse_manifests"))
                .coarseSplitSize(64 * mb).build();
        try (ConnectorSplitSource source = provider.streamSplits(session, request)) {
            source.onMoreSplitsRequested();
            List<ConnectorScanRange> ranges = drain(source);
            Assertions.assertEquals(withDelete ? 8 : 4, ranges.size());
            for (ConnectorScanRange range : ranges) {
                boolean hasDelete = withDelete && range.getPath().get().endsWith("coarse.parquet");
                Assertions.assertEquals((hasDelete ? 16 : 64) * mb, range.getTargetSplitSize());
                Assertions.assertEquals(hasDelete ? 1 : 0, deleteCount(range));
                Assertions.assertEquals(!hasDelete, range.supportsBeSplitRefinement());
            }
        }
        Assertions.assertTrue(context.metadataSubmissions.get() > 0,
                "coarse splitting must retain bounded manifest scheduling");
        int expectedEntries = withDelete ? 3 : 2;
        Assertions.assertEquals(cached ? expectedEntries : 0, cache.size());
    }

    @Test
    public void scanReuseNamespaceUsesConnectorType() {
        String prefix = new IcebergConnectorProvider().getType() + ".";
        Assertions.assertTrue(IcebergScanPlanProvider.SCAN_REUSE_NAMESPACE.startsWith(prefix));
    }

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

    private static final Schema PART_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "p", Types.IntegerType.get()));

    @Test
    public void oneEagerEncryptedFileFitsTheRetainedKeyBudget() {
        exerciseEagerKeyBudget(1, true, false, 1024);
    }

    @Test
    public void eagerKeyBudgetAccumulatesAcrossDistinctFiles() {
        exerciseEagerKeyBudget(8, true, false, 1024);
    }

    @Test
    public void oneNativePositionDeleteFileFitsTheRetainedKeyBudget() {
        exerciseNativePositionDeleteKeyBudget(1);
    }

    @Test
    public void nativePositionDeleteKeyBudgetAccumulatesAcrossDistinctFiles() {
        exerciseNativePositionDeleteKeyBudget(8);
    }

    private void exerciseNativePositionDeleteKeyBudget(int files) {
        String name = "native_key_budget_" + files;
        Table table = createTable(name, SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath("s3://bucket/data.parquet")
                .withFileSizeInBytes(128).withRecordCount(8).withFormat("parquet").build()).commit();
        byte[] metadata = testKeyMetadata();
        org.apache.iceberg.RowDelta delta = table.newRowDelta();
        for (int index = 0; index < files; index++) {
            delta.addDeletes(org.apache.iceberg.FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("s3://bucket/delete-" + index + ".parquet").withFileSizeInBytes(128L << 20)
                    .withRecordCount(1).withFormat(org.apache.iceberg.FileFormat.PARQUET)
                    .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata)).build());
        }
        delta.commit();
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext()) {
                @Override
                IcebergEncryptionPlanBudget newEncryptionPlanBudget(boolean encryptedFiles) {
                    return new IcebergEncryptionPlanBudget(1024, encryptedFiles);
                }
            };
            ConnectorScanRequest request = ConnectorScanRequest.builder(IcebergTableHandle.forSystemTable(
                    "db1", name, "position_deletes", -1L, null, -1L), List.of()).build();
            if (files == 1) {
                // Four independent 273-byte charges would exceed 1 KiB.
                Assertions.assertTrue(provider.planScan(null, request).size() >= 4,
                        "Slices of one parent retain one shared key carrier");
            } else {
                IllegalArgumentException failure = Assertions.assertThrows(
                        IllegalArgumentException.class, () -> provider.planScan(null, request));
                Assertions.assertTrue(failure.getMessage().contains("ENCRYPTION_PLAN_TOO_LARGE"));
            }
        }
    }

    @Test
    public void eagerBudgetCountsSharedKeyIdentityOnlyOnce() {
        byte[] metadata = testKeyMetadata();
        IcebergFileEncryption shared = IcebergFileEncryption.fromMetadata(ByteBuffer.wrap(metadata));
        IcebergEncryptionPlanBudget budget = new IcebergEncryptionPlanBudget(shared.cacheWeight(), false);
        budget.addRetainedEncryption(shared);
        budget.addRetainedEncryption(shared);
        // A reload owns separate buffers even when the bytes match the original key.
        IcebergFileEncryption reloaded = IcebergFileEncryption.fromMetadata(ByteBuffer.wrap(metadata));
        Assertions.assertNotSame(shared, reloaded);
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> budget.addRetainedEncryption(reloaded));
        Assertions.assertTrue(error.getMessage().contains("ENCRYPTION_PLAN_TOO_LARGE"));
    }

    @Test
    public void exhaustedEagerBudgetStopsBeforeResolvingTheNextDelete() {
        String name = "eager_key_order";
        Table table = createTable(name, SCHEMA, PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
        String path = "s3://bucket/data.parquet";
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFileSizeInBytes(100)
                .withRecordCount(4).withEncryptionKeyMetadata(ByteBuffer.wrap(testKeyMetadata())).build()).commit();
        // Invalid metadata makes any attempt to resolve this delete observable.
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                .withReferencedDataFile(path).withPath("s3://bucket/dv.puffin").withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(100).withRecordCount(1).withContentOffset(4L).withContentSizeInBytes(40L)
                .withEncryptionKeyMetadata(ByteBuffer.wrap(new byte[] {1})).build()).commit();
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext()) {
                private boolean firstBudget = true;

                @Override
                IcebergEncryptionPlanBudget newEncryptionPlanBudget(boolean encryptedFiles) {
                    if (firstBudget) {
                        // Earlier ranges have used all but one byte of the eager scan's budget.
                        firstBudget = false;
                        return new IcebergEncryptionPlanBudget(1, true);
                    }
                    return super.newEncryptionPlanBudget(encryptedFiles);
                }
            };
            ConnectorScanRequest request = ConnectorScanRequest.builder(
                    new IcebergTableHandle("db1", name), List.of()).build();
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> provider.planScan(null, request));
            Assertions.assertTrue(error.getMessage().contains("ENCRYPTION_PLAN_TOO_LARGE"), error.getMessage());
            Assertions.assertTrue(error.getMessage().contains("eager scan planning budget"));
        }
    }

    @Test
    public void eagerBudgetIncludesDeletionVectorKeysOnPlaintextData() {
        exerciseEagerKeyBudget(1, false, true, 1024);
        exerciseEagerKeyBudget(8, false, true, 1024);
    }

    @Test
    public void eagerBudgetCombinesDataAndDeletionVectorKeys() {
        // Each class of four keys fits in 2 KiB alone, but the scan retains all eight together.
        exerciseEagerKeyBudget(4, true, true, 2048);
    }

    private void exerciseEagerKeyBudget(int files, boolean encryptedData, boolean encryptedDeletes, int limit) {
        String name = "eager_key_budget_" + files + "_" + encryptedData + "_" + encryptedDeletes;
        Table table = createTable(name, SCHEMA, PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
        org.apache.iceberg.AppendFiles append = table.newAppend();
        for (int index = 0; index < files; index++) {
            DataFiles.Builder data = DataFiles.builder(table.spec()).withPath("s3://bucket/key-" + index + ".parquet")
                    .withFileSizeInBytes(128L << 20).withRecordCount(4).withFormat("parquet");
            if (encryptedData) {
                data.withEncryptionKeyMetadata(ByteBuffer.wrap(testKeyMetadata()));
            }
            append.appendFile(data.build());
        }
        append.commit();
        if (encryptedDeletes) {
            // Each parent fits by itself. Only accounting for attached deletes can exceed the scan limit.
            org.apache.iceberg.RowDelta delta = table.newRowDelta();
            for (int index = 0; index < files; index++) {
                byte[] key = testKeyMetadata();
                key[2] = (byte) index;
                delta.addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                        .withReferencedDataFile("s3://bucket/key-" + index + ".parquet")
                        .withPath("s3://bucket/dv-" + index + ".puffin").withFormat(FileFormat.PUFFIN)
                        .withFileSizeInBytes(100).withRecordCount(1).withContentOffset(4L).withContentSizeInBytes(40L)
                        .withEncryptionKeyMetadata(ByteBuffer.wrap(key)).build());
            }
            delta.commit();
        }
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext()) {
                @Override
                IcebergEncryptionPlanBudget newEncryptionPlanBudget(boolean encryptedFiles) {
                    return new IcebergEncryptionPlanBudget(limit, encryptedFiles);
                }
            };
            ConnectorScanRequest request = ConnectorScanRequest.builder(
                    new IcebergTableHandle("db1", name), List.of()).build();
            if (files == 1) {
                // Four independent 273-byte charges would exceed 1 KiB.
                Assertions.assertTrue(provider.planScan(null, request).size() >= 4,
                        "Slices of one parent retain one shared key carrier");
            } else {
                IllegalArgumentException failure = Assertions.assertThrows(
                        IllegalArgumentException.class, () -> provider.planScan(null, request));
                Assertions.assertTrue(failure.getMessage().contains("ENCRYPTION_PLAN_TOO_LARGE"));
            }
        }
    }

    @Test
    public void encryptedFileMetadataReachesEverySplitWithoutAffectingPlainFiles() {
        Table table = createTable("file_keys", SCHEMA, PartitionSpec.unpartitioned());
        byte[] metadata = testKeyMetadata();
        DataFile encrypted = DataFiles.builder(table.spec()).withPath("s3://bucket/encrypted.parquet")
                .withFileSizeInBytes(96L << 20).withRecordCount(4).withFormat("parquet")
                .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata)).build();
        byte[] otherMetadata = metadata.clone();
        Arrays.fill(otherMetadata, 2, 18, (byte) 13);
        DataFile other = DataFiles.builder(table.spec()).withPath("s3://bucket/other.parquet")
                .withFileSizeInBytes(96L << 20).withRecordCount(4).withFormat("parquet")
                .withEncryptionKeyMetadata(ByteBuffer.wrap(otherMetadata)).build();
        table.newAppend().appendFile(encrypted)
                .appendFile(dataFile(table.spec(), "s3://bucket/plain.parquet", 512, null, null))
                .appendFile(other).commit();
        List<ConnectorScanRange> ranges;
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext());
            ranges = provider.planScan(null,
                    ConnectorScanRequest.builder(new IcebergTableHandle("db1", "file_keys"), List.of()).build());
        }
        int encryptedSplits = 0;
        for (ConnectorScanRange range : ranges) {
            TTableFormatFileDesc desc = new TTableFormatFileDesc();
            range.populateRangeParams(desc, new TFileRangeDesc());
            String path = range.getPath().orElseThrow();
            if (!path.endsWith("plain.parquet")) {
                Assertions.assertTrue(desc.getIcebergParams().isSetEncryptionInfo());
                Assertions.assertArrayEquals(new byte[] {9}, desc.getIcebergParams().getEncryptionInfo().getAadPrefix());
                byte[] key = new byte[16];
                Arrays.fill(key, path.endsWith("other.parquet") ? (byte) 13 : (byte) 7);
                Assertions.assertArrayEquals(key, desc.getIcebergParams().getEncryptionInfo().getKey());
                encryptedSplits++;
            } else {
                Assertions.assertFalse(desc.getIcebergParams().isSetEncryptionInfo());
            }
        }
        Assertions.assertTrue(encryptedSplits > 2);
    }

    private static byte[] testKeyMetadata() {
        // StandardKeyMetadata v1: a synthetic 16-byte key, a one-byte AAD, and no file length.
        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 7);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        return metadata;
    }

    @Test
    public void encryptedDeleteDescriptorsKeepTheirOwnKeyAndAad() {
        Table table = createTable("independent_delete_keys", SCHEMA, PartitionSpec.unpartitioned());
        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 13);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        for (boolean equality : new boolean[] {false, true}) {
            FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(table.spec());
            if (equality) {
                builder.ofEqualityDeletes(1);
            } else {
                builder.ofPositionDeletes();
            }
            DeleteFile delete = builder.withPath("s3://bucket/delete.parquet").withFormat("parquet")
                    .withFileSizeInBytes(100).withRecordCount(1)
                    .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata)).build();
            TIcebergDeleteFileDesc first = Assertions.assertDoesNotThrow(
                    () -> provider().convertDelete(delete, UnaryOperator.identity()).toThrift());
            Assertions.assertTrue(first.isSetEncryptionInfo());
            byte[] expected = new byte[16];
            Arrays.fill(expected, (byte) 13);
            Assertions.assertArrayEquals(expected, first.getEncryptionInfo().getKey());
            Assertions.assertArrayEquals(new byte[] {9}, first.getEncryptionInfo().getAadPrefix());
            Arrays.fill(first.getEncryptionInfo().getKey(), (byte) 0);
            TIcebergDeleteFileDesc second = provider().convertDelete(delete, UnaryOperator.identity()).toThrift();
            Assertions.assertArrayEquals(expected, second.getEncryptionInfo().getKey());
        }
    }

    @Test
    public void encryptedDeleteFormatsAndPositionDeleteSystemTableAreValidated() {
        Table table = createTable("encrypted_delete_formats", SCHEMA, PartitionSpec.unpartitioned());
        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 13);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        for (FileFormat format : new FileFormat[] {FileFormat.ORC, FileFormat.AVRO, FileFormat.PUFFIN}) {
            FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("s3://bucket/delete").withFormat(format).withFileSizeInBytes(100).withRecordCount(1)
                    .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata));
            if (format == FileFormat.PUFFIN) {
                builder.withContentOffset(16L).withContentSizeInBytes(64L)
                        .withReferencedDataFile("s3://bucket/data.parquet");
            }
            DeleteFile delete = builder.build();
            if (format == FileFormat.PUFFIN || format == FileFormat.AVRO) {
                TIcebergDeleteFileDesc encoded = provider().convertDelete(delete, UnaryOperator.identity()).toThrift();
                Assertions.assertTrue(encoded.isSetEncryptionInfo());
                if (format == FileFormat.PUFFIN) {
                    Assertions.assertEquals(16L, encoded.getContentOffset());
                    Assertions.assertEquals(64L, encoded.getContentSizeInBytes());
                } else {
                    Assertions.assertEquals(TFileFormatType.FORMAT_AVRO, encoded.getFileFormat());
                }
                continue;
            }
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> provider().convertDelete(delete, UnaryOperator.identity()));
            Assertions.assertEquals("Iceberg encryption [UNSUPPORTED_FILE_FORMAT]", error.getMessage());
        }
        DeleteFile delete = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                .withPath("s3://bucket/delete.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(100).withRecordCount(1)
                .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata)).build();
        Table withDeletes = tableWithPositionDelete(delete);
        List<ConnectorScanRange> ranges = planEncryptedPositionDeletes(withDeletes);
        Assertions.assertFalse(ranges.isEmpty());
        for (ConnectorScanRange range : ranges) {
            TTableFormatFileDesc desc = new TTableFormatFileDesc();
            range.populateRangeParams(desc, new TFileRangeDesc());
            TIcebergDeleteFileDesc encoded = desc.getIcebergParams().getDeleteFiles().get(0);
            Assertions.assertTrue(encoded.isSetEncryptionInfo());
            byte[] key = new byte[16];
            Arrays.fill(key, (byte) 13);
            Assertions.assertArrayEquals(key, encoded.getEncryptionInfo().getKey());
            Assertions.assertArrayEquals(new byte[] {9}, encoded.getEncryptionInfo().getAadPrefix());
        }
        IcebergScanPlanProvider countProvider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(withDeletes));
        ConnectorSession countSession = new FakeScanSession("UTC",
                Collections.singletonMap("ignore_iceberg_dangling_delete", "true"));
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> planCount(countProvider, countSession, true));
        Assertions.assertEquals("Iceberg encryption [COUNT_READ_UNAVAILABLE]", error.getMessage());
    }

    @ParameterizedTest
    @CsvSource({"PARQUET,false,false", "PARQUET,true,false", "PUFFIN,false,false", "PUFFIN,true,false",
            "PARQUET,false,true", "PARQUET,true,true", "PUFFIN,false,true", "PUFFIN,true,true"})
    public void orcDataWithEncryptedDeletesRetainsItsPhysicalReader(FileFormat deleteFormat,
            boolean streaming, boolean encryptedData) throws Exception {
        Table table = createTable("orc_encrypted_deletes", SCHEMA, PartitionSpec.unpartitioned(),
                Map.of("format-version", deleteFormat == FileFormat.PUFFIN ? "3" : "2"));
        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 13);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        String dataPath = "s3://bucket/data.orc";
        DataFiles.Builder data = DataFiles.builder(table.spec()).withPath(dataPath).withFormat(FileFormat.ORC)
                .withFileSizeInBytes(100).withRecordCount(4);
        if (encryptedData) {
            data.withEncryptionKeyMetadata(ByteBuffer.wrap(metadata));
        }
        table.newAppend().appendFile(data.build()).commit();
        FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                .withPath("s3://bucket/delete." + deleteFormat.name().toLowerCase(Locale.ROOT))
                .withFormat(deleteFormat).withFileSizeInBytes(100).withRecordCount(1)
                .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata));
        if (deleteFormat == FileFormat.PUFFIN) {
            delete.withReferencedDataFile(dataPath).withContentOffset(4L).withContentSizeInBytes(40L);
        }
        table.newRowDelta().addDeletes(delete.build()).commit();
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext());
            ConnectorScanRequest request = ConnectorScanRequest.builder(
                    new IcebergTableHandle("db1", "orc_encrypted_deletes"), List.of()).build();
            ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap())
                    .withScope(new TestStatementScope());
            org.junit.jupiter.api.function.ThrowingSupplier<List<ConnectorScanRange>> plan = () -> {
                if (!streaming) {
                    return provider.planScan(session, request);
                }
                try (ConnectorSplitSource source = provider.streamSplits(session, request)) {
                    return drain(source);
                }
            };
            if (encryptedData) {
                RuntimeException failure = Assertions.assertThrows(RuntimeException.class, plan::get);
                Assertions.assertTrue(failure.getMessage().contains("UNSUPPORTED_FILE_FORMAT"));
                return;
            }
            List<ConnectorScanRange> ranges = Assertions.assertDoesNotThrow(plan);
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertTrue(IcebergStatementScope.rewritableDeleteSupply(session).isEmpty(),
                    "Read-only encrypted scans must not retain a second copy of deletion vector keys");
            TFileRangeDesc range = populate(ranges.get(0));
            Assertions.assertEquals(TFileFormatType.FORMAT_ORC_ENCRYPTED_DELETES, range.getFormatType());
            Assertions.assertFalse(range.getTableFormatParams().getIcebergParams().isSetEncryptionInfo());
            Assertions.assertTrue(range.getTableFormatParams().getIcebergParams()
                    .getDeleteFiles().get(0).isSetEncryptionInfo());
        }
    }

    @ParameterizedTest
    @CsvSource({"AVRO,false", "AVRO,true", "PARQUET,false", "PARQUET,true", "PUFFIN,false", "PUFFIN,true"})
    public void avroEncryptionKeepsItsPhysicalFormatAndIndependentKeys(FileFormat deleteFormat,
            boolean streaming) throws Exception {
        for (int mode = 0; mode < 4; mode++) {
            Table table = createTable("avro_encryption_" + mode, SCHEMA, PartitionSpec.unpartitioned(),
                    Map.of("format-version", deleteFormat == FileFormat.PUFFIN ? "3" : "2"));
            // Synthetic StandardKeyMetadata V1 with distinct data and delete keys/AADs.
            byte[] metadata = new byte[22];
            metadata[0] = 1;
            metadata[1] = 32;
            Arrays.fill(metadata, 2, 18, (byte) 7);
            metadata[18] = 2;
            metadata[19] = 2;
            metadata[20] = 9;
            byte[] deleteMetadata = metadata.clone();
            Arrays.fill(deleteMetadata, 2, 18, (byte) 13);
            deleteMetadata[20] = 11;
            String path = "s3://bucket/data.avro";
            DataFiles.Builder data = DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.AVRO)
                    .withFileSizeInBytes(100).withRecordCount(4);
            if ((mode & 1) != 0) {
                data.withEncryptionKeyMetadata(ByteBuffer.wrap(metadata));
            }
            table.newAppend().appendFile(data.build()).commit();
            FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("s3://bucket/delete." + deleteFormat.name().toLowerCase(Locale.ROOT))
                    .withFormat(deleteFormat).withFileSizeInBytes(100).withRecordCount(1);
            if ((mode & 2) != 0) {
                delete.withEncryptionKeyMetadata(ByteBuffer.wrap(deleteMetadata));
            }
            if (deleteFormat == FileFormat.PUFFIN) {
                delete.withReferencedDataFile(path).withContentOffset(4L).withContentSizeInBytes(40L);
            }
            table.newRowDelta().addDeletes(delete.build()).commit();
            try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                        IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                        opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext());
                ConnectorScanRequest request = ConnectorScanRequest.builder(
                        new IcebergTableHandle("db1", "avro_encryption_" + mode), List.of())
                        .backendCapabilities(Collections.singleton("native-avro-reader")).build();
                List<ConnectorScanRange> ranges;
                if (streaming) {
                    try (ConnectorSplitSource source = provider.streamSplits(emptySession(), request)) {
                        ranges = drain(source);
                    }
                } else {
                    ranges = provider.planScan(emptySession(), request);
                }
                Assertions.assertEquals(1, ranges.size());
                TFileRangeDesc range = populate(ranges.get(0));
                Assertions.assertEquals(mode == 0 ? TFileFormatType.FORMAT_AVRO
                        : TFileFormatType.FORMAT_AVRO_ENCRYPTED, range.getFormatType());
                org.apache.doris.thrift.TIcebergFileDesc iceberg = range.getTableFormatParams().getIcebergParams();
                Assertions.assertEquals((mode & 1) != 0, iceberg.isSetEncryptionInfo());
                TIcebergDeleteFileDesc encoded = iceberg.getDeleteFiles().get(0);
                Assertions.assertEquals((mode & 2) != 0, encoded.isSetEncryptionInfo());
                if ((mode & 1) != 0) {
                    Assertions.assertArrayEquals(new byte[] {9}, iceberg.getEncryptionInfo().getAadPrefix());
                }
                if ((mode & 2) != 0) {
                    Assertions.assertArrayEquals(new byte[] {11}, encoded.getEncryptionInfo().getAadPrefix());
                    Assertions.assertEquals((byte) 13, encoded.getEncryptionInfo().getKey()[0]);
                }
                Assertions.assertEquals(-1L, range.getTableFormatParams().getTableLevelRowCount());
            }
        }
    }

    @Test
    public void encryptedAvroPositionSystemTableKeepsItsProtectedPhysicalMarker() {
        Table table = createTable("encrypted_avro_position_system", SCHEMA, PartitionSpec.unpartitioned());
        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 13);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        DeleteFile delete = FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                .withPath("s3://bucket/delete.avro").withFormat(FileFormat.AVRO)
                .withFileSizeInBytes(100).withRecordCount(1)
                .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata)).build();
        List<ConnectorScanRange> ranges = planEncryptedPositionDeletes(tableWithPositionDelete(delete));
        Assertions.assertFalse(ranges.isEmpty());
        for (ConnectorScanRange scan : ranges) {
            TFileRangeDesc range = populate(scan);
            Assertions.assertEquals(TFileFormatType.FORMAT_AVRO_ENCRYPTED, range.getFormatType());
            TIcebergDeleteFileDesc file = range.getTableFormatParams().getIcebergParams().getDeleteFiles().get(0);
            Assertions.assertEquals(TFileFormatType.FORMAT_AVRO, file.getFileFormat());
            Assertions.assertTrue(file.isSetEncryptionInfo());
            Assertions.assertEquals((byte) 13, file.getEncryptionInfo().getKey()[0]);
        }
    }

    @Test
    public void malformedEncryptedDeleteMetadataCannotBecomePlaintext() {
        for (boolean equality : new boolean[] {false, true}) {
            Table table = createTable("encrypted_deletes_" + equality, SCHEMA, PartitionSpec.unpartitioned());
            FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(table.spec());
            if (equality) {
                builder.ofEqualityDeletes(1);
            } else {
                builder.ofPositionDeletes();
            }
            DeleteFile delete = builder.withPath("s3://bucket/delete.parquet").withFormat("parquet")
                    .withFileSizeInBytes(100).withRecordCount(1)
                    .withEncryptionKeyMetadata(ByteBuffer.wrap(new byte[] {1})).build();
            if (!equality) {
                Table withDeletes = tableWithPositionDelete(delete);
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> planEncryptedPositionDeletes(withDeletes));
                IcebergScanPlanProvider countProvider = new IcebergScanPlanProvider(
                        IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(withDeletes));
                ConnectorSession countSession = new FakeScanSession("UTC",
                        Collections.singletonMap("ignore_iceberg_dangling_delete", "true"));
                DorisConnectorException countError = Assertions.assertThrows(DorisConnectorException.class,
                        () -> planCount(countProvider, countSession, true));
                Assertions.assertEquals("Iceberg encryption [COUNT_READ_UNAVAILABLE]", countError.getMessage());
            }
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> provider().convertDelete(delete, UnaryOperator.identity()));
            Assertions.assertEquals("Iceberg encryption [INVALID_KEY_METADATA]", error.getMessage());
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,1", "false,true,1", "true,false,1", "true,true,1",
            "false,false,8", "false,true,8", "true,false,8", "true,true,8"})
    public void mixedEncryptedFilesCannotCollapseMetadataCount(boolean cached, boolean missingManifestRows,
            int manifestConcurrency) {
        Table table = createTable("mixed_count", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "2"));
        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 7);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        DataFile encrypted = DataFiles.builder(table.spec()).withPath("s3://bucket/encrypted.parquet")
                .withFileSizeInBytes(512).withRecordCount(4).withFormat("parquet")
                .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata)).build();
        // New manifests precede old ones, leaving an unread tail after the encrypted manifest.
        table.newFastAppend()
                .appendFile(dataFile(table.spec(), "s3://bucket/tail.parquet", 512, null, null)).commit();
        table.newFastAppend().appendFile(encrypted).commit();
        table.newFastAppend()
                .appendFile(dataFile(table.spec(), "s3://bucket/plain.parquet", 512, null, null)).commit();
        Table plannedTable = missingManifestRows
                ? tableWithMissingManifestRowsAndIo(table, table.io()) : table;
        AtomicInteger sdkPlans = new AtomicInteger();
        AtomicBoolean tasksClosed = new AtomicBoolean();
        AtomicBoolean encryptedConsumed = new AtomicBoolean();
        Table observed = (Table) observeCountPlanning(plannedTable, sdkPlans, tasksClosed, encryptedConsumed);
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = manifestProvider(
                cached ? manifestCacheProps() : Collections.emptyMap(), observed, cache);
        ConnectorSession session = new FakeScanSession("UTC",
                ImmutableMap.of("num_files_in_batch_mode", "1",
                        "iceberg_manifest_load_concurrency", Integer.toString(manifestConcurrency)));
        Assertions.assertEquals(3, provider.streamingSplitEstimate(session,
                new IcebergTableHandle("db1", "mixed_count"), Optional.empty(), false));
        Assertions.assertEquals(-1, provider.streamingSplitEstimate(session,
                new IcebergTableHandle("db1", "mixed_count"), Optional.empty(), true));

        // COUNT has already disabled streaming. Reject during bounded validation, before a normal scan
        // can retain every task/range or treat this deterministic refusal as a cache failure.
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> planCount(provider, session, true));
        Assertions.assertEquals("Iceberg encryption [COUNT_READ_UNAVAILABLE]", error.getMessage());
        Assertions.assertEquals(cached ? 0 : 1, sdkPlans.get(), "must not restart file planning");
        Assertions.assertEquals(0L, cache.takeStats("q")[2], "encryption rejection is not a cache failure");
        if (cached) {
            Assertions.assertTrue(cache.size() > 0, "must exercise the manifest-cache planner");
            if (manifestConcurrency == 1) {
                // The encrypted descriptor is statement-owned and cannot count as a retained entry.
                // Probe the plaintext tail directly to prove serial planning stops before loading it.
                List<ManifestFile> manifests = table.currentSnapshot().dataManifests(table.io());
                Assertions.assertNotNull(cache.getCachedManifestValue(manifests.get(0), null));
                Assertions.assertNull(cache.getCachedManifestValue(manifests.get(1), null));
                Assertions.assertNull(cache.getCachedManifestValue(manifests.get(2), null),
                        "must stop before reading the tail manifest");
                Assertions.assertEquals(1, cache.size());
            }
        } else {
            Assertions.assertTrue(encryptedConsumed.get());
            Assertions.assertTrue(tasksClosed.get(), "early rejection must close SDK tasks");
        }
    }

    @SuppressWarnings("unchecked")
    private static Object observeCountPlanning(Object value, AtomicInteger sdkPlans, AtomicBoolean tasksClosed,
            AtomicBoolean encryptedConsumed) {
        if (!(value instanceof Table) && !(value instanceof TableScan)) {
            return value;
        }
        Class<?> type = value instanceof Table ? Table.class : TableScan.class;
        return Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            Object result = invoke(method, value, args);
            if (method.getName().equals("planFiles")) {
                sdkPlans.incrementAndGet();
                CloseableIterable<FileScanTask> tasks = (CloseableIterable<FileScanTask>) result;
                return CloseableIterable.whenComplete(CloseableIterable.transform(tasks, task -> {
                    Assertions.assertFalse(encryptedConsumed.get(), "must stop consuming after an encrypted file");
                    encryptedConsumed.set(task.file().keyMetadata() != null);
                    return task;
                }), () -> tasksClosed.set(true));
            }
            return observeCountPlanning(result, sdkPlans, tasksClosed, encryptedConsumed);
        });
    }

    // --- in-memory iceberg table helpers (offline; DataFile metadata only, no real data files) ---

    private static Table createTable(String name, Schema schema, PartitionSpec spec) {
        return createTable(name, schema, spec, Collections.emptyMap());
    }

    private static Table createTable(String name, Schema schema, PartitionSpec spec, Map<String, String> props) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        return catalog.createTable(TableIdentifier.of("db1", name), schema, spec, null, props);
    }

    private Table createPersistedTable(String name, Schema schema, PartitionSpec spec, Map<String, String> props) {
        return new HadoopTables(new Configuration()).create(
                schema, spec, props, tempDir.resolve(name).toUri().toString());
    }

    private static Table reloadPersistedTable(Table table) {
        return new HadoopTables(new Configuration()).load(table.location());
    }

    private static DataFile dataFile(PartitionSpec spec, String path, long sizeBytes, List<Long> splitOffsets,
            String partitionPath) {
        return dataFile(spec, path, sizeBytes, splitOffsets, partitionPath, FileFormat.PARQUET);
    }

    private static DataFile dataFile(PartitionSpec spec, String path, long sizeBytes, List<Long> splitOffsets,
            String partitionPath, FileFormat format) {
        DataFiles.Builder builder = DataFiles.builder(spec)
                .withPath(path)
                .withFileSizeInBytes(sizeBytes)
                .withRecordCount(Math.max(1, sizeBytes / 100))
                .withFormat(format);
        if (splitOffsets != null) {
            builder.withSplitOffsets(splitOffsets);
        }
        if (partitionPath != null) {
            builder.withPartitionPath(partitionPath);
        }
        return builder.build();
    }

    private static Table tableWithSnapshotSummary(Table table, Map<String, String> summaryOverrides) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> wrapSnapshotSummary(invoke(method, table, args), summaryOverrides));
    }

    private static Table tableWithIo(Table table, FileIO fileIO) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> method.getName().equals("io") ? fileIO : invoke(method, table, args));
    }

    private static Table tableWithSchemas(Table table, Schema... schemas) {
        Map<Integer, Schema> schemasById = new HashMap<>();
        for (Schema schema : schemas) {
            schemasById.put(schema.schemaId(), schema);
        }
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> method.getName().equals("schemas")
                        ? schemasById : invoke(method, table, args));
    }

    private static Table serverPlannedTable(Table table, AtomicBoolean localMetadataAccessed) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class<?>[] {Table.class, SupportsDistributedScanPlanning.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("allowDistributedPlanning")) {
                        return false;
                    }
                    if (method.getName().equals("newScan") || method.getName().equals("io")) {
                        localMetadataAccessed.set(true);
                    }
                    return invoke(method, table, args);
                });
    }

    private static Table tableWithMissingManifestRowsAndIo(Table table, FileIO fileIO) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("io")) {
                        return fileIO;
                    }
                    return wrapMissingManifestRows(invoke(method, table, args));
                });
    }

    private static Object wrapMissingManifestRows(Object value) {
        if (value instanceof TableScan) {
            TableScan scan = (TableScan) value;
            return Proxy.newProxyInstance(TableScan.class.getClassLoader(), new Class<?>[] {TableScan.class},
                    (proxy, method, args) -> wrapMissingManifestRows(invoke(method, scan, args)));
        }
        if (value instanceof Snapshot) {
            Snapshot snapshot = (Snapshot) value;
            return Proxy.newProxyInstance(Snapshot.class.getClassLoader(), new Class<?>[] {Snapshot.class},
                    (proxy, method, args) -> {
                        Object result = invoke(method, snapshot, args);
                        if (!method.getName().equals("dataManifests")) {
                            return result;
                        }
                        List<ManifestFile> manifests = new ArrayList<>();
                        for (Object manifestValue : (List<?>) result) {
                            ManifestFile manifest = (ManifestFile) manifestValue;
                            manifests.add((ManifestFile) Proxy.newProxyInstance(ManifestFile.class.getClassLoader(),
                                    new Class<?>[] {ManifestFile.class}, (manifestProxy, manifestMethod, manifestArgs) -> {
                                        if (manifestMethod.getName().equals("addedRowsCount")
                                                || manifestMethod.getName().equals("existingRowsCount")) {
                                            return null;
                                        }
                                        return invoke(manifestMethod, manifest, manifestArgs);
                                    }));
                        }
                        return manifests;
                    });
        }
        return value;
    }

    private static Object wrapSnapshotSummary(Object value, Map<String, String> summaryOverrides) {
        if (value instanceof TableScan) {
            TableScan scan = (TableScan) value;
            return Proxy.newProxyInstance(TableScan.class.getClassLoader(), new Class<?>[] {TableScan.class},
                    (proxy, method, args) -> wrapSnapshotSummary(invoke(method, scan, args), summaryOverrides));
        }
        if (value instanceof Snapshot) {
            Snapshot snapshot = (Snapshot) value;
            return Proxy.newProxyInstance(Snapshot.class.getClassLoader(), new Class<?>[] {Snapshot.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("summary")) {
                            Map<String, String> summary = new HashMap<>(snapshot.summary());
                            summary.putAll(summaryOverrides);
                            return summary;
                        }
                        return invoke(method, snapshot, args);
                    });
        }
        return value;
    }

    private static Object invoke(java.lang.reflect.Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /** Run a range's BE-param population end-to-end (the generic node pre-sets table_format_type). */
    private static TFileRangeDesc populate(ConnectorScanRange range) {
        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        formatDesc.setTableFormatType(range.getTableFormatType());
        TFileRangeDesc rangeDesc = new TFileRangeDesc();
        range.populateRangeParams(formatDesc, rangeDesc);
        rangeDesc.setTableFormatParams(formatDesc);
        return rangeDesc;
    }

    private static ConnectorScanRange byPath(List<ConnectorScanRange> ranges, String suffix) {
        return ranges.stream().filter(r -> r.getPath().get().endsWith(suffix)).findFirst()
                .orElseThrow(() -> new AssertionError("no range ending in " + suffix));
    }

    /** Round-trip the scan properties onto real params and return the top-level fields of the dictionary. */
    private static List<TFieldPtr> dictRootFields(IcebergScanPlanProvider provider, Map<String, String> props) {
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        return params.getHistorySchemaInfo().get(0).getRootField().getFields();
    }

    private static TField dictFieldById(List<TFieldPtr> fields, int fieldId) {
        return fields.stream().map(TFieldPtr::getFieldPtr).filter(field -> field.getId() == fieldId)
                .findFirst().orElseThrow(() -> new AssertionError("no dictionary field with ID " + fieldId));
    }

    /** The rolling-upgrade fence the scan properties carry for the projected columns, or null when absent. */
    private static String requiredBackendSemantics(IcebergScanPlanProvider provider, IcebergTableHandle handle,
            ConnectorColumnHandle... columns) {
        return provider.getScanNodeProperties(null, handle, Arrays.asList(columns), Optional.empty())
                .get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS);
    }

    private static RecordingIcebergCatalogOps opsReturning(Table table) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        return ops;
    }

    private static ConnectorExpression eqInt(String col, int value) {
        return new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef(col, ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("INT"), (long) value));
    }

    // --- T01 capability + seam/auth tests (unchanged contract; now backed by a real empty table) ---

    @Test
    public void ignorePartitionPruneShortCircuitIsTrue() {
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingIcebergCatalogOps());
        // WHY: iceberg is predicate-driven — it re-plans through its own SDK from the pushed predicate and
        // never consults requiredPartitions (same as the legacy IcebergScanNode / paimon). So a GENUINE FE
        // prune-to-zero must scan-all rather than short-circuit to zero rows. MUTATION: default false -> red.
        Assertions.assertTrue(provider.ignorePartitionPruneShortCircuit());
    }

    @Test
    public void doesNotUseHiveParquetInt96TimeZone() {
        // Iceberg INT96 values are UTC instants; Hive's session-zone rule would shift them.
        Assertions.assertFalse(new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()),
                new RecordingIcebergCatalogOps()).usesHiveParquetInt96TimeZone());
    }

    @Test
    public void supportsSystemTableTimeTravelIsTrue() {
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingIcebergCatalogOps());
        // WHY: iceberg metadata tables legally time-travel (t$snapshots FOR TIME AS OF ..., t$files@branch).
        // legacy IcebergScanNode.createTableScan honors useRef/useSnapshot for sys tables with no
        // isSystemTable gate, and this provider retains+honors the pin. So the generic
        // PluginDrivenScanNode sys-table guard must let pinned iceberg sys reads through — unlike paimon,
        // whose binlog/audit_log sys tables keep the SPI default false. MUTATION: drop the override
        // (inherit default false) -> the fe-core guard would reject t$snapshots FOR TIME AS OF -> red.
        Assertions.assertTrue(provider.supportsSystemTableTimeTravel());
    }

    @Test
    public void planScanResolvesTableViaSeamAndEmptyTableReturnsNoSplits() {
        // An empty table (no snapshot) plans no files -> no ranges; proves the (db, table) coordinates were
        // threaded through the seam to loadTable, and the real scan path tolerates an empty table.
        RecordingIcebergCatalogOps ops = opsReturning(createTable("t1", SCHEMA, PartitionSpec.unpartitioned()));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops);

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        Assertions.assertTrue(ranges.isEmpty());
        Assertions.assertEquals("db1", ops.lastLoadDb);
        Assertions.assertEquals("t1", ops.lastLoadTable);
    }

    @Test
    public void planScanRejectsServerPlanningBeforeReplacingHistoricalScan() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(
                table.spec(), "s3://b/db1/t1/f.parquet", 100, null, null)).commit();
        long historicalSnapshotId = table.currentSnapshot().snapshotId();
        int historicalSchemaId = table.schema().schemaId();
        table.updateSchema().renameColumn("name", "renamed_name").commit();
        AtomicBoolean localMetadataAccessed = new AtomicBoolean();
        IcebergScanPlanProvider provider = providerOver(serverPlannedTable(table, localMetadataAccessed));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1")
                .withSnapshot(historicalSnapshotId, null, historicalSchemaId);

        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList()).build()));

        Assertions.assertTrue(failure.getMessage().contains("server-side scan planning"), failure.getMessage());
        Assertions.assertFalse(localMetadataAccessed.get(),
                "rejection must happen before replacing the native scan or opening local metadata");
    }

    @Test
    public void streamingEstimateRejectsServerPlanningBeforeReadingLocalManifests() {
        Table table = threeFileTable();
        AtomicBoolean localMetadataAccessed = new AtomicBoolean();
        IcebergScanPlanProvider provider = providerOver(serverPlannedTable(table, localMetadataAccessed));

        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.streamingSplitEstimate(batchSession(1, true),
                        new IcebergTableHandle("db1", "t1"), Optional.empty(), false));

        Assertions.assertTrue(failure.getMessage().contains("server-side scan planning"), failure.getMessage());
        Assertions.assertFalse(localMetadataAccessed.get(),
                "streaming dispatch must reject before table.io() reads local manifests");
    }

    @Test
    public void scanPropertiesRejectServerPlanningBeforeReadingTableCredentials() {
        Table table = threeFileTable();
        AtomicBoolean localMetadataAccessed = new AtomicBoolean();
        IcebergScanPlanProvider provider = providerOver(serverPlannedTable(table, localMetadataAccessed));

        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.getScanNodeProperties(emptySession(), new IcebergTableHandle("db1", "t1"),
                        Collections.emptyList(), Optional.empty()));

        Assertions.assertTrue(failure.getMessage().contains("server-side scan planning"), failure.getMessage());
        Assertions.assertFalse(localMetadataAccessed.get(),
                "scan properties must reject before reading table.io() instead of planned-scan credentials");
    }

    @Test
    public void planScanMissingMetadataFileHasStableTableError() {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.loadTableFailure = new RuntimeException(
                "Failed to open input stream", new FileNotFoundException("missing metadata file"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), ops);

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(null, ConnectorScanRequest.builder(
                        new IcebergTableHandle("default", "missing_table"), Collections.emptyList()).build()));
        Assertions.assertTrue(ex.getMessage().contains(
                "Metadata not found in metadata location for table default.missing_table"), ex.getMessage());
    }

    @Test
    public void planScanMissingManifestListHasStableTableError() {
        Table table = createPersistedTable(
                "missing_manifest_list", SCHEMA, PartitionSpec.unpartitioned(), Collections.emptyMap());
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/missing_manifest_list/f1.parquet", 1024, null, null)).commit();
        table.io().deleteFile(table.currentSnapshot().manifestListLocation());
        // Iceberg 1.11 caches parsed manifests on Snapshot; reload from metadata to exercise the missing file.
        IcebergScanPlanProvider provider = providerOver(reloadPersistedTable(table));

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(emptySession(), ConnectorScanRequest.builder(
                        new IcebergTableHandle("db1", "missing_manifest_list"), Collections.emptyList()).build()));
        Assertions.assertTrue(ex.getMessage().contains(
                "Metadata not found in metadata location for table db1.missing_manifest_list"), ex.getMessage());
    }

    @Test
    public void streamingMissingManifestListHasStableTableError() {
        Table table = createPersistedTable(
                "missing_stream_manifest", SCHEMA, PartitionSpec.unpartitioned(), Collections.emptyMap());
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/missing_stream_manifest/f1.parquet", 1024, null, null)).commit();
        table.io().deleteFile(table.currentSnapshot().manifestListLocation());
        // Iceberg 1.11 caches parsed manifests on Snapshot; reload from metadata to exercise the missing file.
        IcebergScanPlanProvider provider = providerOver(reloadPersistedTable(table));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "missing_stream_manifest");

        DorisConnectorException estimate = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.streamingSplitEstimate(batchSession(1, true), handle, Optional.empty(), false));
        Assertions.assertTrue(estimate.getMessage().contains(
                "Metadata not found in metadata location for table db1.missing_stream_manifest"),
                estimate.getMessage());

        DorisConnectorException lazy = Assertions.assertThrows(DorisConnectorException.class, () -> {
            try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                    ConnectorScanRequest.builder(handle, Collections.emptyList())
                            .filter(Optional.empty()).limit(-1L).build())) {
                source.hasNext();
            }
        });
        Assertions.assertTrue(lazy.getMessage().contains(
                "Metadata not found in metadata location for table db1.missing_stream_manifest"),
                lazy.getMessage());
    }

    @Test
    public void scanPropertiesMissingDeleteManifestHasStableTableError() {
        Schema schema = new Schema(
                Arrays.asList(
                        Types.NestedField.required(1, "id", Types.IntegerType.get()),
                        Types.NestedField.optional(2, "name", Types.StringType.get())),
                Collections.singleton(1));
        Table table = createTable("missing_delete_manifest", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/missing_delete_manifest/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/missing_delete_manifest/eq.parquet", FileFormat.PARQUET, 1)).commit();
        String deleteManifest = table.currentSnapshot().deleteManifests(table.io()).get(0).path().toString();
        table.io().deleteFile(deleteManifest);
        IcebergScanPlanProvider provider = providerOver(table);

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.getScanNodeProperties(emptySession(),
                        new IcebergTableHandle("db1", "missing_delete_manifest"),
                        Collections.singletonList(new IcebergColumnHandle("name", 2)), Optional.empty()));
        Assertions.assertTrue(ex.getMessage().contains(
                "Metadata not found in metadata location for table db1.missing_delete_manifest"), ex.getMessage());
    }

    @Test
    public void planScanResolvesTableInsideAuthContext() {
        // The remote loadTable must sit INSIDE context.executeAuthenticated so the FE-injected Kerberos UGI
        // applies (mirrors IcebergConnectorMetadata + paimon's PaimonScanPlanProvider.resolveTable).
        RecordingIcebergCatalogOps ops = opsReturning(createTable("t1", SCHEMA, PartitionSpec.unpartitioned()));
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops, context);

        provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        // MUTATION: resolving the table OUTSIDE the auth wrap -> authCount stays 0 -> red.
        Assertions.assertEquals(1, context.authCount);
        Assertions.assertEquals("db1", ops.lastLoadDb);
    }

    @Test
    public void planningPassLoadsSameTableOnceViaSharedScope() {
        // PERF-07 metric gate: a statement's metadata read (getColumnHandles) and scan planning (planScan) resolve
        // the SAME table. Sharing ONE per-statement scope across both (same session) collapses BOTH remote reads
        // onto a single loadTable RPC. This is the deterministic core claim — one remote loadTable per table per
        // statement, independent of the cross-query cache (off here: disabled metadata cache, null-cache provider).
        // MUTATION: not routing through the scope (each resolve re-loads) -> 2 loadTable log entries -> red.
        Table empty = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        RecordingIcebergCatalogOps ops = opsReturning(empty);
        IcebergConnectorMetadata metadata =
                new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");
        ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap())
                .withScope(new TestStatementScope());

        metadata.getColumnHandles(session, handle);
        provider.planScan(session, ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        long remoteLoads = ops.log.stream().filter("loadTable:db1.t1"::equals).count();
        Assertions.assertEquals(1, remoteLoads,
                "the per-statement scope must collapse the metadata + provider reads to one remote loadTable");
    }

    @Test
    public void planningPassSystemTableLoadsSameBaseOnceViaSharedScope() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        RecordingIcebergCatalogOps ops = opsReturning(table);
        IcebergConnectorMetadata metadata =
                new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops);
        IcebergTableHandle handle = IcebergTableHandle.forSystemTable(
                "db1", "t1", "snapshots", -1L, null, -1L);
        ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap())
                .withScope(new TestStatementScope());

        metadata.getColumnHandles(session, handle);
        provider.planScan(session, ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        // The metadata schema and serialized scan task must derive from one base generation. Two independent
        // loads can expose different nested metadata-table schemas in a session catalog after a refresh.
        long remoteLoads = ops.log.stream().filter("loadTable:db1.t1"::equals).count();
        Assertions.assertEquals(1, remoteLoads,
                "a system-table planning pass must share one base-table generation");
    }

    @Test
    public void planningPassWithoutSharedScopeLoadsEachTime() {
        // Contrast to the shared-scope gate: with NONE (no live statement scope) each resolver loads independently
        // (byte-identical to the pre-scope offline behavior). MUTATION: memoizing under NONE -> 1 load -> red.
        Table empty = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        RecordingIcebergCatalogOps ops = opsReturning(empty);
        IcebergConnectorMetadata metadata =
                new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");
        ConnectorSession none = new FakeScanSession("UTC", Collections.emptyMap());

        metadata.getColumnHandles(none, handle);
        provider.planScan(none, ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        long remoteLoads = ops.log.stream().filter("loadTable:db1.t1"::equals).count();
        Assertions.assertEquals(2, remoteLoads, "under NONE each resolver loads (no memo)");
    }

    @Test
    public void statementReusePlansAnIdenticalScanOnce() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("enable_external_scan_task_reuse", "true"))
                .withScope(new TestStatementScope());
        ConnectorScanRequest request = ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "t1"), Collections.emptyList()).build();

        List<ConnectorScanRange> first = provider.planScan(session, request);
        List<ConnectorScanRange> second = provider.planScan(session, request);

        Assertions.assertSame(first, second, "an identical scan must reuse the statement's planned range list");
        Assertions.assertEquals(1, first.size());
    }

    @Test
    public void statementReuseLastsOnlyWhilePlanning() {
        // Identical scans share their ranges only within one plan, so the memo is kept for planning only: once the
        // engine ends planning no range is held, and a later plan of the statement plans the scan again.
        // MUTATION: keeping the memo for the whole statement (computeIfAbsent) -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        TestStatementScope scope = new TestStatementScope();
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("enable_external_scan_task_reuse", "true"))
                .withScope(scope);
        ConnectorScanRequest request = ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "t1"), Collections.emptyList()).build();
        List<ConnectorScanRange> planned = provider.planScan(session, request);

        scope.endPlanning();

        Assertions.assertFalse(scope.contains(IcebergScanPlanProvider.SCAN_REUSE_NAMESPACE + ":0:q"),
                "the planned ranges must not outlive planning");
        List<ConnectorScanRange> replanned = provider.planScan(session, request);
        Assertions.assertNotSame(planned, replanned, "a scan planned after planning ended plans again");
        Assertions.assertEquals(1, replanned.size());
    }

    @Test
    public void statementReuseMatchesStructurallyEqualFilters() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("enable_external_scan_task_reuse", "true"))
                .withScope(new TestStatementScope());
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");
        ConnectorScanRequest firstRequest = ConnectorScanRequest.builder(handle, Collections.emptyList())
                .filter(Optional.of(equalIdFilter(1)))
                .build();
        ConnectorScanRequest secondRequest = ConnectorScanRequest.builder(handle, Collections.emptyList())
                .filter(Optional.of(equalIdFilter(1)))
                .build();

        Assertions.assertNotSame(firstRequest.getFilter().get(), secondRequest.getFilter().get());
        List<ConnectorScanRange> first = provider.planScan(session, firstRequest);
        List<ConnectorScanRange> second = provider.planScan(session, secondRequest);

        Assertions.assertSame(first, second,
                "independently built but structurally equal filters must share one statement plan");
        Assertions.assertEquals(1, first.size());
    }

    @Test
    public void statementReuseStillValidatesMetadataColumnReader() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        ConnectorSession session = new FakeScanSession("UTC", Map.of(
                "enable_external_scan_task_reuse", "true",
                "force_jni_scanner", "true"))
                .withScope(new TestStatementScope());
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");

        provider.planScan(session, ConnectorScanRequest.builder(handle,
                Collections.singletonList(new IcebergColumnHandle("id", 1))).build());

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(session, ConnectorScanRequest.builder(handle,
                        Collections.singletonList(new IcebergColumnHandle("_file", -1))).build()));
        Assertions.assertEquals(
                "Iceberg metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro reader; "
                        + "actual reader is JNI",
                ex.getMessage());
    }

    @Test
    public void statementReuseKeepsScansWithDifferentPlanningInputsApart() {
        // The memo caches the final range list, so every handle or request fact those ranges depend on must be
        // in the reuse key. COUNT pushdown, the ref and the rewrite scope change the ranges themselves: sharing
        // the plan would hand a COUNT's single collapsed range, the latest snapshot's files, or the whole table
        // to a scan that must read something else. MUTATION: dropping any fact from IcebergScanReuseKey (or the
        // catalog id from the memo key) makes that scan return an earlier plan -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createTag("tag1", s1).commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2000, null, null)).commit();
        long s2 = table.currentSnapshot().snapshotId();
        int schemaAtS2 = table.schema().schemaId();
        table.updateSchema().addColumn("extra", Types.IntegerType.get()).commit();
        int laterSchema = table.schema().schemaId();
        IcebergScanPlanProvider provider = providerOver(table);
        TestStatementScope scope = new TestStatementScope();
        ConnectorSession session = reuseSession(scope, 0L);
        IcebergTableHandle latest = new IcebergTableHandle("db1", "t1");
        IcebergTableHandle pinnedS2 = latest.withSnapshot(s2, null, schemaAtS2);

        List<ConnectorScanRange> plain = provider.planScan(session, scanOf(latest).build());
        Assertions.assertEquals(2, plain.size());
        Assertions.assertSame(plain, provider.planScan(session, scanOf(latest).build()));
        List<ConnectorScanRange> atS2 = provider.planScan(session, scanOf(pinnedS2).build());
        Assertions.assertEquals(2, atS2.size());
        List<ConnectorScanRange> atS1 = provider.planScan(session,
                scanOf(latest.withSnapshot(s1, null, schemaAtS2)).build());
        Assertions.assertEquals(1, atS1.size());
        List<ConnectorScanRange> viaTag = provider.planScan(session,
                scanOf(latest.withSnapshot(s2, "tag1", schemaAtS2)).build());
        Assertions.assertEquals(1, viaTag.size(), "the tag reads only f1 although the handle names s2");
        List<ConnectorScanRange> laterSchemaAtS2 = provider.planScan(session,
                scanOf(latest.withSnapshot(s2, null, laterSchema)).build());
        List<ConnectorScanRange> filtered = provider.planScan(session,
                scanOf(latest).filter(Optional.of(equalIdFilter(1))).build());
        List<ConnectorScanRange> otherFilter = provider.planScan(session,
                scanOf(latest).filter(Optional.of(equalIdFilter(2))).build());
        List<ConnectorScanRange> otherTable = provider.planScan(session,
                scanOf(new IcebergTableHandle("db1", "t2")).build());
        List<ConnectorScanRange> count = provider.planScan(session, scanOf(latest).countPushdown(true).build());
        Assertions.assertEquals(1, count.size());
        Assertions.assertEquals(30L, count.get(0).getPushDownRowCount());
        List<ConnectorScanRange> rewriteGroup = provider.planScan(session,
                scanOf(latest.withRewriteFileScope(ImmutableSet.of("s3://b/db/t1/f1.parquet"))).build());
        Assertions.assertEquals(1, rewriteGroup.size());
        Assertions.assertEquals("s3://b/db/t1/f1.parquet",
                ((IcebergScanRange) rewriteGroup.get(0)).getOriginalPath());
        List<ConnectorScanRange> otherCatalog = provider.planScan(reuseSession(scope, 1L), scanOf(latest).build());

        List<List<ConnectorScanRange>> plans = Arrays.asList(plain, atS2, atS1, viaTag, laterSchemaAtS2,
                filtered, otherFilter, otherTable, count, rewriteGroup, otherCatalog);
        Set<List<ConnectorScanRange>> distinct = Collections.newSetFromMap(new IdentityHashMap<>());
        distinct.addAll(plans);
        Assertions.assertEquals(plans.size(), distinct.size(), "scans with different inputs must not share a plan");
    }

    @Test
    public void statementReuseNeverMemoizesSystemTables() {
        // System tables plan through their own readers and are never reused. MUTATION: dropping the system-table
        // bypass in planScan -> the statement scope gains the reuse memo -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        for (String systemTable : new String[] {"snapshots", "position_deletes"}) {
            TestStatementScope scope = new TestStatementScope();
            ConnectorSession session = reuseSession(scope, 0L);
            ConnectorScanRequest request = scanOf(
                    IcebergTableHandle.forSystemTable("db1", "t1", systemTable, -1L, null, -1L)).build();

            provider.planScan(session, request);
            provider.planScan(session, request);

            Assertions.assertFalse(scope.contains(IcebergScanPlanProvider.SCAN_REUSE_NAMESPACE + ":0:q"),
                    systemTable + " must not be planned through the statement reuse memo");
        }
    }

    @Test
    public void statementReuseDoesNotKeepAFailedPlan() {
        // A plan that fails is not memoized: the next equivalent scan plans again and its result is reused.
        // MUTATION: memoizing a failed plan as empty -> the retry returns no ranges -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        RecordingIcebergCatalogOps ops = opsReturning(table);
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops);
        ConnectorSession session = reuseSession(new TestStatementScope(), 0L);
        ConnectorScanRequest request = scanOf(new IcebergTableHandle("db1", "t1")).build();

        ops.throwOnLoadTable = true;
        Assertions.assertThrows(RuntimeException.class, () -> provider.planScan(session, request));
        ops.throwOnLoadTable = false;
        List<ConnectorScanRange> retried = provider.planScan(session, request);

        Assertions.assertEquals(1, retried.size());
        Assertions.assertSame(retried, provider.planScan(session, request));
    }

    private static ConnectorSession reuseSession(TestStatementScope scope, long catalogId) {
        return new FakeScanSession("UTC", Collections.singletonMap("enable_external_scan_task_reuse", "true"))
                .withScope(scope)
                .withCatalogId(catalogId);
    }

    private static ConnectorScanRequest.Builder scanOf(IcebergTableHandle handle) {
        return ConnectorScanRequest.builder(handle, Collections.emptyList());
    }

    private static ConnectorExpression equalIdFilter(long value) {
        return new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("INT"), value));
    }

    // --- T02 split-enumeration + predicate-pushdown tests ---

    @Test
    public void planScanEnumeratesOneRangePerDataFile() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        // Small files (< target split size) are not sub-split: one range per data file carrying the file's
        // path / size and the whole-file byte range. MUTATION: returning emptyList (T01 skeleton) -> red.
        Assertions.assertEquals(2, ranges.size());
        ranges.sort((a, b) -> a.getPath().get().compareTo(b.getPath().get()));
        Assertions.assertEquals("s3://b/db/t1/f1.parquet", ranges.get(0).getPath().get());
        Assertions.assertEquals(0L, ranges.get(0).getStart());
        Assertions.assertEquals(1024L, ranges.get(0).getLength());
        Assertions.assertEquals(1024L, ranges.get(0).getFileSize());
        Assertions.assertEquals(2048L, ranges.get(1).getLength());
    }

    @Test
    public void explicitEmptySnapshotDoesNotDriftToFirstConcurrentCommit() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergTableHandle emptyPin = new IcebergTableHandle("db1", "t1")
                .withSnapshot(-1L, null, -1L);
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/concurrent.parquet", 1024, null, null)).commit();
        // Keep construction behind the shared helper so catalog-property API migrations do not break this test.
        IcebergScanPlanProvider provider = providerOver(table);

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(emptyPin, Collections.emptyList()).build());

        Assertions.assertTrue(ranges.isEmpty(),
                "an explicit empty MVCC pin must not be replaced by the table's first snapshot");
    }

    @Test
    public void planScanRewriteFileScopeKeepsOnlyRawScopedFiles() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        // oss:// data-file paths: the context normalizes oss:// -> s3:// for the BE-facing range path, so this
        // test proves the rewrite scope matches the RAW iceberg path (oss://) and NOT the normalized BE path.
        table.newAppend()
                .appendFile(dataFile(table.spec(), "oss://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "oss://b/db/t1/f2.parquet", 2048, null, null))
                .appendFile(dataFile(table.spec(), "oss://b/db/t1/f3.parquet", 4096, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), new RecordingConnectorContext());

        // A rewrite group bin-packed to f1 + f3 only; f2 must be dropped.
        IcebergTableHandle scoped = new IcebergTableHandle("db1", "t1").withRewriteFileScope(
                ImmutableSet.of("oss://b/db/t1/f1.parquet", "oss://b/db/t1/f3.parquet"));
        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(scoped, Collections.emptyList())
                .build());

        // WHY: each rewrite group's INSERT-SELECT must scan EXACTLY its bin-packed files, identified by the raw
        // iceberg path. MUTATION: dropping the `scope != null && !scope.contains(...)` guard -> f2 leaks in
        // (3 files) -> red, an over-read whose RewriteFiles commit would replace more than the group (duplicate
        // rows). MUTATION (the normalization landmine): matching the normalized BE path (range .path(), s3://)
        // instead of dataFile.path() (oss://) -> the oss:// scope matches NOTHING -> 0 ranges -> red.
        Set<String> keptRawPaths = ranges.stream()
                .map(r -> ((IcebergScanRange) r).getOriginalPath())
                .collect(ImmutableSet.toImmutableSet());
        Assertions.assertEquals(
                ImmutableSet.of("oss://b/db/t1/f1.parquet", "oss://b/db/t1/f3.parquet"), keptRawPaths,
                "rewrite scope must keep ONLY its files, matched by raw path; f2 dropped");
        // The kept files are still normalized for BE (the scope filter runs on the raw path BEFORE normalize).
        Assertions.assertTrue(ranges.stream().allMatch(r -> r.getPath().get().startsWith("s3://")),
                "kept ranges still carry the scheme-normalized BE path");
    }

    @Test
    public void planScanNullRewriteScopeReadsAllFiles() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // WHY: a bare handle (no rewrite scope) is EVERY normal scan; it must read all files, not zero. MUTATION:
        // the scope guard firing on a null scope (e.g. `scope.isEmpty()` instead of `scope != null`) -> 0 ranges
        // -> red.
        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());
        Assertions.assertEquals(2, ranges.size());
    }

    @Test
    public void planScanSplitsLargeFileByFileSplitSizeSessionVar() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        long mb = 1024L * 1024L;
        // 96MB file with row-group split offsets at 0 / 32MB / 64MB.
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/big.parquet", 96 * mb,
                        Arrays.asList(0L, 32 * mb, 64 * mb), null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        // file_split_size = 32MB forces splitting at that granularity (mirrors SessionVariable override path).
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("file_split_size", Long.toString(32 * mb)));

        List<ConnectorScanRange> ranges = provider.planScan(session,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        // The iceberg SDK TableScanUtil tiles the file into contiguous byte ranges covering the whole file.
        // MUTATION: ignoring file_split_size (always whole file) -> single range -> red.
        Assertions.assertTrue(ranges.size() > 1, "expected the 96MB file to split, got " + ranges.size());
        long expectedStart = 0;
        long totalLength = 0;
        for (ConnectorScanRange r : ranges) {
            Assertions.assertEquals("s3://b/db/t1/big.parquet", r.getPath().get());
            Assertions.assertEquals(96 * mb, r.getFileSize());
            Assertions.assertEquals(expectedStart, r.getStart(), "ranges must tile contiguously from 0");
            expectedStart += r.getLength();
            totalLength += r.getLength();
        }
        Assertions.assertEquals(96 * mb, totalLength, "the split ranges must cover the whole file exactly");
    }

    @Test
    public void planScanMemoizesPerFileInvariantsAcrossByteSlices() {
        // PERF-11 (C12/C15a): a data file split into k byte-slices must compute its per-file invariants
        // (partition JSON, ordered partition values, delete carriers, format, normalized path) exactly ONCE,
        // not once per slice — while each slice keeps its own byte start/length. MUTATION: recomputing per slice
        // (dropping the PerFileScratch reuse) -> perFileInvariantComputeCount == k -> red; memoizing start/length
        // into the scratch -> the contiguous-tiling assertion -> red.
        long mb = 1024L * 1024L;
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p=7/big.parquet", 96 * mb,
                        Arrays.asList(0L, 32 * mb, 64 * mb), "p=7"))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("file_split_size", Long.toString(32 * mb)));

        List<ConnectorScanRange> ranges = provider.planScan(session,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .build());

        Assertions.assertTrue(ranges.size() > 1, "expected the 96MB file to split, got " + ranges.size());
        // The per-file invariants were computed ONCE for the whole file — the memo gate.
        Assertions.assertEquals(1, provider.perFileInvariantComputeCount,
                "per-file invariants must be computed once per file, not once per byte-slice");
        // Every slice carries byte-identical per-file params (partition values + JSON) but its own tiling range.
        long expectedStart = 0;
        for (ConnectorScanRange r : ranges) {
            Assertions.assertEquals(expectedStart, r.getStart(), "slices must tile contiguously from 0");
            Assertions.assertEquals(Collections.singletonMap("p", "7"), r.getPartitionValues(),
                    "every slice of the file carries the same identity partition values");
            Assertions.assertEquals("[\"7\"]",
                    populate(r).getTableFormatParams().getIcebergParams().getPartitionDataJson(),
                    "every slice carries the same partition_data_json");
            expectedStart += r.getLength();
        }
        Assertions.assertEquals(96 * mb, expectedStart, "the split ranges must cover the whole file exactly");
    }

    @Test
    public void planScanComputesPerFileInvariantsOncePerDistinctFile() {
        // The memo recomputes on each file change and never returns a stale file's invariants: two split files
        // -> perFileInvariantComputeCount == 2 (once per DISTINCT data file), regardless of total slice count,
        // and each file's slices carry that file's OWN partition values.
        long mb = 1024L * 1024L;
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p=1/a.parquet", 96 * mb,
                        Arrays.asList(0L, 32 * mb, 64 * mb), "p=1"))
                .appendFile(dataFile(spec, "s3://b/db/pt/p=2/b.parquet", 96 * mb,
                        Arrays.asList(0L, 32 * mb, 64 * mb), "p=2"))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("file_split_size", Long.toString(32 * mb)));

        List<ConnectorScanRange> ranges = provider.planScan(session,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .build());

        Assertions.assertTrue(ranges.size() >= 4,
                "two 96MB files at 32MB splits -> >=4 slices, got " + ranges.size());
        Assertions.assertEquals(2, provider.perFileInvariantComputeCount,
                "per-file invariants must be computed once per distinct data file, not per slice");
        Assertions.assertEquals(Collections.singletonMap("p", "1"),
                byPath(ranges, "p=1/a.parquet").getPartitionValues(),
                "file a's slices carry p=1 (no cross-file staleness)");
        Assertions.assertEquals(Collections.singletonMap("p", "2"),
                byPath(ranges, "p=2/b.parquet").getPartitionValues(),
                "file b's slices carry p=2 (no cross-file staleness)");
    }

    @Test
    public void planScanKeepsOldSpecIdentityValuesAfterEvolvingToUnpartitioned() {
        // DORIS-29056 repro: a file written under identity(p) must still carry p=7 after the table's default
        // spec evolves to unpartitioned; otherwise BE fills p with NULL when the file does not store p.
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p=7/old.parquet", 1024, null, "p=7"))
                .commit();
        table.updateSpec().removeField("p").commit();
        Assertions.assertTrue(table.spec().isUnpartitioned());

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .build());

        Assertions.assertEquals(1, ranges.size());
        ConnectorScanRange range = ranges.get(0);
        Assertions.assertEquals(Collections.singletonMap("p", "7"), range.getPartitionValues());
        TFileRangeDesc desc = populate(range);
        Assertions.assertEquals(Collections.singletonList("p"), desc.getColumnsFromPathKeys());
        Assertions.assertEquals(Collections.singletonList("7"), desc.getColumnsFromPath());
        Assertions.assertEquals(0, desc.getTableFormatParams().getIcebergParams().getPartitionSpecId());
        Assertions.assertEquals("[\"7\"]", desc.getTableFormatParams().getIcebergParams().getPartitionDataJson());
        // Display parity: the table's CURRENT spec is unpartitioned, so it still reports no scanned
        // partitions — the read fix must not change EXPLAIN partition=N/M or sql_block_rule partition_num.
        Assertions.assertEquals(OptionalLong.empty(), provider.scannedPartitionCount(ranges));
    }

    @Test
    public void planScanSendsIdentityPartitionsInSpecOrderWithNullFlags() {
        // From branch-4.x #66012: a range carries its identity partition values keyed and ordered by the partition
        // spec, and a NULL value travels as an explicit null flag, not as a string.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "Region", Types.StringType.get()),
                Types.NestedField.optional(2, "Dt", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("Region").identity("Dt").build();
        Table table = createTable("aligned", schema, spec);
        table.newAppend().appendFile(partitionedFile(spec, "s3://b/db/aligned/a.parquet", "cn", null)).commit();

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "aligned"), Collections.emptyList())
                .build());

        Assertions.assertEquals(1, ranges.size());
        TFileRangeDesc desc = populate(ranges.get(0));
        Assertions.assertEquals(Arrays.asList("Region", "Dt"), desc.getColumnsFromPathKeys());
        Assertions.assertEquals(Arrays.asList("cn", ""), desc.getColumnsFromPath());
        Assertions.assertEquals(Arrays.asList(false, true), desc.getColumnsFromPathIsNull());
    }

    @Test
    public void planScanSendsEachFilesOwnIdentityPartitionsAfterSpecEvolution() {
        // From branch-4.x #66012: after the spec evolves from (Region, Dt) to (Dt, Category), a file of either spec
        // carries the identity values of its own spec, in that spec's order.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "Region", Types.StringType.get()),
                Types.NestedField.optional(2, "Dt", Types.StringType.get()),
                Types.NestedField.optional(3, "Category", Types.StringType.get()));
        PartitionSpec oldSpec = PartitionSpec.builderFor(schema).identity("Region").identity("Dt").build();
        Table table = createTable("evolved", schema, oldSpec, Collections.singletonMap("format-version", "2"));
        table.newAppend().appendFile(partitionedFile(oldSpec, "s3://b/db/evolved/old.parquet", "us", "2024-01-01"))
                .commit();
        table.updateSpec().removeField("Region").addField("Category").commit();
        table.newAppend().appendFile(partitionedFile(table.spec(), "s3://b/db/evolved/new.parquet", null, "books"))
                .commit();

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "evolved"), Collections.emptyList())
                .build());

        TFileRangeDesc oldDesc = populate(byPath(ranges, "old.parquet"));
        Assertions.assertEquals(Arrays.asList("Region", "Dt"), oldDesc.getColumnsFromPathKeys());
        Assertions.assertEquals(Arrays.asList("us", "2024-01-01"), oldDesc.getColumnsFromPath());
        Assertions.assertEquals(Arrays.asList(false, false), oldDesc.getColumnsFromPathIsNull());
        TFileRangeDesc newDesc = populate(byPath(ranges, "new.parquet"));
        Assertions.assertEquals(Arrays.asList("Dt", "Category"), newDesc.getColumnsFromPathKeys());
        Assertions.assertEquals(Arrays.asList("", "books"), newDesc.getColumnsFromPath());
        Assertions.assertEquals(Arrays.asList(true, false), newDesc.getColumnsFromPathIsNull());
    }

    /** A data file whose partition values, in the spec's field order, may be null. */
    private static DataFile partitionedFile(PartitionSpec spec, String path, String... values) {
        PartitionData data = new PartitionData(spec.partitionType());
        for (int i = 0; i < values.length; i++) {
            data.set(i, values[i]);
        }
        return DataFiles.builder(spec).withPath(path).withFormat(FileFormat.PARQUET).withPartition(data)
                .withFileSizeInBytes(1024).withRecordCount(1).build();
    }

    @Test
    public void planScanCountsScannedPartitionsWhileCurrentSpecStaysPartitioned() {
        // The other side of the display gate: with a partitioned CURRENT spec, files of an older spec keep
        // counting toward selectedPartitionNum exactly as before (legacy partitionMapInfos parity).
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p=7/a.parquet", 1024, null, "p=7"))
                .appendFile(dataFile(spec, "s3://b/db/pt/p=8/b.parquet", 1024, null, "p=8"))
                .commit();
        Assertions.assertTrue(table.spec().isPartitioned());

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .build());

        Assertions.assertEquals(OptionalLong.of(2L), provider.scannedPartitionCount(ranges));
    }

    @Test
    public void streamSplitsKeepsOldSpecIdentityValuesAfterEvolvingToUnpartitioned() throws IOException {
        // The lazy (batch-mode) source computes its own partitioned flag, so the eager test above does not
        // pin it: reverting only streamSplits' gate to the current spec would silently bring the NULL read
        // back for batch-mode scans. Drain the source and assert the same per-file partition metadata.
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p=7/old.parquet", 1024, null, "p=7"))
                .commit();
        table.updateSpec().removeField("p").commit();
        Assertions.assertTrue(table.spec().isUnpartitioned());

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = new ArrayList<>();
        try (ConnectorSplitSource source = provider.streamSplits(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                        .filter(Optional.empty()).limit(-1L).build())) {
            while (source.hasNext()) {
                ranges.add(source.next());
            }
        }

        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(Collections.singletonMap("p", "7"), ranges.get(0).getPartitionValues());
        TFileRangeDesc desc = populate(ranges.get(0));
        Assertions.assertEquals(Collections.singletonList("p"), desc.getColumnsFromPathKeys());
        Assertions.assertEquals(Collections.singletonList("7"), desc.getColumnsFromPath());
        Assertions.assertEquals(0, desc.getTableFormatParams().getIcebergParams().getPartitionSpecId());
        Assertions.assertEquals("[\"7\"]", desc.getTableFormatParams().getIcebergParams().getPartitionDataJson());
    }

    @Test
    public void rowIdScanRejectsFilesWhosePartitionSourceColumnWasDropped() {
        // From branch-4.x #68481: dropping the source column of a historical partition field leaves the field with
        // no type, so the file's partition tuple cannot be serialized. An ordinary read does not need it and keeps
        // working. A scan producing row IDs (DELETE / UPDATE / MERGE) is rejected: the row IDs carry the partition
        // of the delete files BE writes, and a NULL partition there leaves a delete file Doris cannot read back.
        IcebergScanPlanProvider provider = providerOver(droppedPartitionSourceTable());
        ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap());
        IcebergTableHandle handle = new IcebergTableHandle("db1", "pt");

        List<ConnectorScanRange> ranges = provider.planScan(session, scanOf(handle).build());

        Assertions.assertEquals(1, ranges.size());
        TFileRangeDesc desc = populate(ranges.get(0));
        Assertions.assertEquals(0, desc.getTableFormatParams().getIcebergParams().getPartitionSpecId());
        Assertions.assertFalse(desc.getTableFormatParams().getIcebergParams().isSetPartitionDataJson());
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(session, rowIdScanOf(handle).build()));
        Assertions.assertEquals("Cannot produce Iceberg row IDs with unsupported partition types in spec 0. "
                + "Rewrite historical data files before DELETE or UPDATE.", ex.getMessage());
    }

    @Test
    public void statementReuseStillRejectsRowIdScanWithoutPartitionData() {
        // The reuse key leaves the projection out, so a row-ID scan served from an ordinary scan's memoized ranges
        // must still be checked. MUTATION: checking only freshly planned ranges -> the second call returns -> red.
        IcebergScanPlanProvider provider = providerOver(droppedPartitionSourceTable());
        ConnectorSession session = reuseSession(new TestStatementScope(), 0L);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "pt");

        provider.planScan(session, scanOf(handle).build());

        Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(session, rowIdScanOf(handle).build()));
    }

    @Test
    public void streamSplitsRejectsRowIdScanWithoutPartitionData() throws IOException {
        // Batch mode builds its ranges lazily on the split-pump thread, so it checks each range as it is built.
        IcebergScanPlanProvider provider = providerOver(droppedPartitionSourceTable());
        try (ConnectorSplitSource source = provider.streamSplits(new FakeScanSession("UTC", Collections.emptyMap()),
                rowIdScanOf(new IcebergTableHandle("db1", "pt")).filter(Optional.empty()).limit(-1L).build())) {
            DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, source::hasNext);
            Assertions.assertTrue(ex.getMessage().contains("unsupported partition types in spec 0"), ex.getMessage());
        }
    }

    /** A file written under identity(p), after p is removed from the spec and then dropped from the schema. */
    private static Table droppedPartitionSourceTable() {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p=7/old.parquet", 1024, null, "p=7"))
                .commit();
        table.updateSpec().removeField("p").commit();
        table.updateSchema().deleteColumn("p").commit();
        return table;
    }

    private static ConnectorScanRequest.Builder rowIdScanOf(IcebergTableHandle handle) {
        return ConnectorScanRequest.builder(handle, Arrays.asList(new IcebergColumnHandle("id", 1),
                new IcebergColumnHandle("__DORIS_ICEBERG_ROWID_COL__", -1)));
    }

    @Test
    public void rowIdScanKeepsNullOfRetainedVoidFieldWhoseSourceColumnWasDropped() {
        // A v1 table keeps a removed partition field as void(p), whose value is always null. Dropping p leaves the
        // field without a type, but a null needs none: DML must keep working on files written under the void spec,
        // which rewriting historical files cannot get rid of. MUTATION: serializing a null by its type -> red.
        Table table = retainedVoidFieldTable("pv", true);
        IcebergScanPlanProvider provider = providerOver(table);

        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                rowIdScanOf(new IcebergTableHandle("db1", "pv")).build());

        Assertions.assertEquals(1, ranges.size());
        TIcebergFileDesc desc = populate(ranges.get(0)).getTableFormatParams().getIcebergParams();
        Assertions.assertEquals(1, desc.getPartitionSpecId());
        Assertions.assertEquals("[null,\"5\"]", desc.getPartitionDataJson());
    }

    @Test
    public void rowIdScanAcceptsAllVoidSpecWhoseSourceColumnWasDropped() {
        // The same evolution when void(p) is the only field left: the spec is no longer partitioned.
        Table table = retainedVoidFieldTable("pav", false);
        IcebergScanPlanProvider provider = providerOver(table);

        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                rowIdScanOf(new IcebergTableHandle("db1", "pav")).build());

        Assertions.assertEquals(1, ranges.size());
        TIcebergFileDesc desc = populate(ranges.get(0)).getTableFormatParams().getIcebergParams();
        Assertions.assertEquals(1, desc.getPartitionSpecId());
    }

    @Test
    public void scannedPartitionCountKeepsPartitionsWhoseSourceColumnWasDropped() {
        // Files of a historical identity(p) whose source column was dropped have no partition_data_json, but they
        // are still scanned partitions: EXPLAIN partition=N/M and sql_block_rule partition_num must count them,
        // each distinct tuple once, as legacy IcebergScanNode did by keying on PartitionData.
        // MUTATION: counting only ranges with partition_data_json -> 1 -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get()),
                Types.NestedField.optional(3, "q", Types.IntegerType.get()));
        PartitionSpec byP = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = createTable("pc", schema, byP);
        table.newAppend()
                .appendFile(dataFile(byP, "s3://b/db/pc/p=7/a.parquet", 1024, null, "p=7"))
                .appendFile(dataFile(byP, "s3://b/db/pc/p=7/b.parquet", 1024, null, "p=7"))
                .appendFile(dataFile(byP, "s3://b/db/pc/p=8/c.parquet", 1024, null, "p=8"))
                .commit();
        table.updateSpec().removeField("p").addField("q").commit();
        table.updateSchema().deleteColumn("p").commit();
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/pc/q=1/d.parquet", 1024, null, "q=1"))
                .commit();
        IcebergScanPlanProvider provider = providerOver(table);

        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                scanOf(new IcebergTableHandle("db1", "pc")).build());

        Assertions.assertEquals(4, ranges.size());
        Assertions.assertEquals(OptionalLong.of(3), provider.scannedPartitionCount(ranges));
    }

    /**
     * A v1 table partitioned by p (and q when {@code keepQ}): p is removed from the spec, which v1 keeps as
     * void(p), a file is written under that spec, p is dropped from the schema and the table is upgraded to v2.
     */
    private static Table retainedVoidFieldTable(String name, boolean keepQ) {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get()),
                Types.NestedField.optional(3, "q", Types.IntegerType.get()));
        PartitionSpec.Builder spec = PartitionSpec.builderFor(schema).identity("p");
        if (keepQ) {
            spec.identity("q");
        }
        Table table = createTable(name, schema, spec.build(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "1"));
        table.updateSpec().removeField("p").commit();
        PartitionSpec voidSpec = table.spec();
        PartitionData partition = new PartitionData(voidSpec.partitionType());
        if (keepQ) {
            partition.set(1, 5);
        }
        table.newAppend()
                .appendFile(DataFiles.builder(voidSpec)
                        .withPath("s3://b/db/" + name + "/new.parquet")
                        .withFileSizeInBytes(1024)
                        .withRecordCount(10)
                        .withFormat(FileFormat.PARQUET)
                        .withPartition(partition)
                        .build())
                .commit();
        table.updateSchema().deleteColumn("p").commit();
        table.updateProperties().set(TableProperties.FORMAT_VERSION, "2").commit();
        return table;
    }

    @Test
    public void planScanKeepsUnpartitionedSpecIdentityAfterEvolvingToPartitioned() {
        // Guard for the DML $row_id contract: a file written before identity(p) was added must still report
        // spec 0 with an (empty) partition_data_json, so BE commits its delete file under spec 0 instead of
        // falling back to the current partitioned spec.
        Table table = createTable("pt", PART_SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/pt/old.parquet", 1024, null, null))
                .commit();
        table.updateSpec().addField("p").commit();
        Assertions.assertTrue(table.spec().isPartitioned());

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .build());

        Assertions.assertEquals(1, ranges.size());
        TFileRangeDesc desc = populate(ranges.get(0));
        Assertions.assertTrue(ranges.get(0).getPartitionValues().isEmpty());
        Assertions.assertEquals(0, desc.getTableFormatParams().getIcebergParams().getPartitionSpecId());
        Assertions.assertEquals("[]", desc.getTableFormatParams().getIcebergParams().getPartitionDataJson());
    }

    // ── M-2: size-proportional BE scheduling weight (selfSplitWeight / targetSplitSize) ──

    @Test
    public void planScanRangesCarrySizeProportionalWeight() {
        // M-2: each data-file range must carry a size-based weight numerator (selfSplitWeight == the split byte
        // length when there are no deletes) and a positive scan-level denominator (targetSplitSize ==
        // determineTargetFileSplitSize) so FederationBackendPolicy schedules by bytes, not by split count. Two
        // differently-sized files -> different weights, identical denominator -> proportional (NOT standard()).
        // MUTATION: dropping .selfSplitWeight / .targetSplitSize in buildRange (range stays -1/-1) -> red.
        long mb = 1024L * 1024L;
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        ranges.sort((a, b) -> a.getPath().get().compareTo(b.getPath().get()));
        // selfSplitWeight == the whole-file byte length (small files are not sub-split, no deletes). The two
        // differ -> the weight tracks bytes. MUTATION: dropping the += delete or the .selfSplitWeight set -> red.
        Assertions.assertEquals(1024L, ranges.get(0).getSelfSplitWeight());
        Assertions.assertEquals(2048L, ranges.get(1).getSelfSplitWeight());
        // denominator == determineTargetFileSplitSize: a ~3KB table stays at the 32MB max_initial_file_split_size
        // default, identical across ranges so the weights are comparable. A positive denominator is also what
        // flips PluginDrivenSplit off SplitWeight.standard(). MUTATION: -1 (unset) -> red.
        Assertions.assertEquals(32 * mb, ranges.get(0).getTargetSplitSize());
        Assertions.assertEquals(32 * mb, ranges.get(1).getTargetSplitSize());
    }

    @Test
    public void planScanSelfSplitWeightIncludesDeleteFileSizes() {
        // M-2 parity: legacy IcebergSplit.setDeleteFileFilters adds each merge-on-read delete file's byte size to
        // selfSplitWeight (a data file carrying deletes costs more to read). data 512 + one 128-byte position
        // delete -> weight 640. MUTATION: selfSplitWeight = task.length() only (drop the += delete size) -> 512.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 512, null, null))
                .commit();
        table.newRowDelta()
                .addDeletes(positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        // The position delete attaches to f1's scan task (higher sequence number, same partition).
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(640L, ranges.get(0).getSelfSplitWeight(),
                "selfSplitWeight must be data-file length (512) + delete file size (128)");
    }

    @Test
    public void planScanFileSplitSizeUsesFileSplitSizeAsWeightDenominator() {
        // M-2: in the file_split_size>0 path the splits are sliced to that granularity, so file_split_size is the
        // weight denominator. (Legacy left targetSplitSize=0 here -> divide-by-zero -> clamp 1.0; the generic
        // PluginDrivenSplit guards target>0, and file_split_size gives correct proportional weighting.) Using
        // 16MB != the 32MB heuristic default pins that the path does NOT fall back to determineTargetFileSplitSize.
        // MUTATION: denominator -1 (unset) or determineTargetFileSplitSize (32MB) -> red.
        long mb = 1024L * 1024L;
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/big.parquet", 96 * mb,
                        Arrays.asList(0L, 32 * mb, 64 * mb), null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("file_split_size", Long.toString(16 * mb)));

        List<ConnectorScanRange> ranges = provider.planScan(session,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        Assertions.assertFalse(ranges.isEmpty());
        for (ConnectorScanRange r : ranges) {
            Assertions.assertEquals(16 * mb, r.getTargetSplitSize(),
                    "file_split_size path must use file_split_size as the weight denominator");
        }
    }

    @Test
    public void planScanPushesPredicateAndPrunesPartition() {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p1.parquet", 512, null, "p=1"))
                .appendFile(dataFile(spec, "s3://b/db/pt/p2.parquet", 512, null, "p=2"))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // WHERE p = 1 must push to the scan and prune the p=2 file -> only the p=1 data file is enumerated.
        // This proves the converted predicate reaches scan.filter and is honoured by iceberg planning.
        // MUTATION: not applying the filter (scan all) -> 2 ranges -> red.
        List<ConnectorScanRange> filtered = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .filter(Optional.of(eqInt("p", 1))).build());
        Assertions.assertEquals(1, filtered.size());
        Assertions.assertEquals("s3://b/db/pt/p1.parquet", filtered.get(0).getPath().get());
        Assertions.assertTrue(provider.supportsPartitionEnforcedFilters());
        Assertions.assertEquals(Collections.singleton(0), filtered.get(0).getPartitionEnforcedConjuncts());

        // Sanity: with no predicate, both partitions' files are enumerated.
        List<ConnectorScanRange> all = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .build());
        Assertions.assertEquals(2, all.size());
    }

    @Test
    public void planScanUnpushablePredicateScansAllFiles() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // A predicate the converter drops (id = 'abc' : string -> INTEGER fails) leaves no filter on the scan,
        // so all files are scanned (safe over-approximation) rather than crashing or pruning everything.
        ConnectorExpression unpushable = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                new ConnectorLiteral(ConnectorType.of("VARCHAR"), "abc"));
        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .filter(Optional.of(unpushable)).build());
        Assertions.assertEquals(1, ranges.size());
    }

    @Test
    public void resolveSessionZoneHonorsDorisTimezoneAliases() {
        // Doris stores SET time_zone='CST' un-canonicalized; legacy resolves it via the alias map to +08:00
        // (Asia/Shanghai), NOT America/Chicago. A plain ZoneId.of("CST") would throw -> UTC fallback ->
        // 8h-shifted timestamptz pushdown -> wrong file pruning. MUTATION: dropping the alias map -> red.
        Assertions.assertEquals(ZoneId.of("Asia/Shanghai"),
                IcebergScanPlanProvider.resolveSessionZone(new FakeScanSession("CST", Collections.emptyMap())));
        Assertions.assertEquals(ZoneId.of("Asia/Shanghai"),
                IcebergScanPlanProvider.resolveSessionZone(new FakeScanSession("PRC", Collections.emptyMap())));
        // A JDK SHORT_ID alias still resolves (mirrors TimeUtils putAll(ZoneId.SHORT_IDS)).
        Assertions.assertEquals(ZoneId.of(ZoneId.SHORT_IDS.get("EST")),
                IcebergScanPlanProvider.resolveSessionZone(new FakeScanSession("EST", Collections.emptyMap())));
        // A plain IANA name resolves as-is.
        Assertions.assertEquals(ZoneId.of("America/New_York"),
                IcebergScanPlanProvider.resolveSessionZone(
                        new FakeScanSession("America/New_York", Collections.emptyMap())));
        // null / blank / genuinely-invalid -> UTC (no crash).
        Assertions.assertEquals(ZoneOffset.UTC,
                IcebergScanPlanProvider.resolveSessionZone(new FakeScanSession(null, Collections.emptyMap())));
        Assertions.assertEquals(ZoneOffset.UTC,
                IcebergScanPlanProvider.resolveSessionZone(
                        new FakeScanSession("Not/AZone", Collections.emptyMap())));
    }

    // --- T03 BE-ready range params: per-file carriers + path_partition_keys + native format ---

    @Test
    public void planScanPopulatesPerFilePartitionAndFormatCarriers() {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/pt/p=1/a.parquet", 512, null, "p=1", FileFormat.PARQUET))
                .appendFile(dataFile(spec, "s3://b/db/pt/p=2/b.orc", 512, null, "p=2", FileFormat.ORC))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .build());
        Assertions.assertEquals(2, ranges.size());

        // parquet file -> per-file FORMAT_PARQUET + its own partition spec-id/data-json/columns-from-path.
        // MUTATION: T02's bare range (no carriers) -> iceberg_params unset / format JNI -> red.
        TFileRangeDesc parquet = populate(byPath(ranges, "a.parquet"));
        TIcebergFileDesc fdp = parquet.getTableFormatParams().getIcebergParams();
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, parquet.getFormatType());
        Assertions.assertEquals(2, fdp.getFormatVersion());
        Assertions.assertEquals("s3://b/db/pt/p=1/a.parquet", fdp.getOriginalFilePath());
        Assertions.assertTrue(fdp.isSetPartitionSpecId());
        Assertions.assertEquals("[\"1\"]", fdp.getPartitionDataJson());
        Assertions.assertEquals(Collections.singletonList("p"), parquet.getColumnsFromPathKeys());
        Assertions.assertEquals(Collections.singletonList("1"), parquet.getColumnsFromPath());
        Assertions.assertEquals(Collections.singletonList(false), parquet.getColumnsFromPathIsNull());

        // orc file -> per-file FORMAT_ORC (proves the format is taken per data file, not table-uniform) +
        // its own partition value "2".
        TFileRangeDesc orc = populate(byPath(ranges, "b.orc"));
        Assertions.assertEquals(TFileFormatType.FORMAT_ORC, orc.getFormatType());
        Assertions.assertEquals("[\"2\"]", orc.getTableFormatParams().getIcebergParams().getPartitionDataJson());
        Assertions.assertEquals(Collections.singletonList("2"), orc.getColumnsFromPath());
    }

    @Test
    public void getScanNodePropertiesEmitsPathPartitionKeysAndNativeDefault() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "P", Types.IntegerType.get()),
                Types.NestedField.required(3, "region", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("P").identity("region").build();
        Table table = createTable("pt", schema, spec);
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "pt"), Collections.emptyList(), Optional.empty());

        // path_partition_keys = case-preserved, comma-joined identity columns (the CI #968880 double-fill guard);
        // MUTATION: omitting path_partition_keys -> BE double-fills partition columns -> DCHECK -> this red.
        // MUTATION: re-lowercasing "P" -> "p,region" != "P,region" -> red.
        Assertions.assertEquals("P,region", props.get("path_partition_keys"));
        // A native default avoids a format-discovery scan. The physical format belongs to each range.
        Assertions.assertEquals("parquet", props.get("file_format_type"));
    }

    @Test
    public void getScanNodePropertiesDoesNotUseWriteFormatForRead() {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Table table = createTable("orct", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.DEFAULT_FILE_FORMAT, "orc"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "orct"), Collections.emptyList(), Optional.empty());

        Assertions.assertEquals("parquet", props.get("file_format_type"));
        // An ORC write default does not describe old retained files; no data file is needed here.
        Assertions.assertTrue(provider.planScan(null, ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "orct"), Collections.emptyList()).build()).isEmpty());
    }

    @Test
    public void metadataColumnsRejectForceJniBeforePlanning() {
        IcebergScanPlanProvider provider = providerOver(
                createTable("t1", SCHEMA, PartitionSpec.unpartitioned()));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("force_jni_scanner", "true"));
        List<ConnectorColumnHandle> columns = Collections.singletonList(new IcebergColumnHandle("_file", -1));

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(session, ConnectorScanRequest.builder(
                        new IcebergTableHandle("db1", "t1"), columns).build()));
        Assertions.assertEquals(
                "Iceberg metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro reader; "
                        + "actual reader is JNI",
                ex.getMessage());
    }

    @Test
    public void metadataColumnsIgnoreDeprecatedScannerOptionDuringPlanning() {
        IcebergScanPlanProvider provider = providerOver(
                createTable("t1", SCHEMA, PartitionSpec.unpartitioned()));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("enable_file_scanner_v2", "false"));
        List<ConnectorColumnHandle> columns = Collections.singletonList(new IcebergColumnHandle("_pos", -1));

        Assertions.assertDoesNotThrow(() -> provider.planScan(session, ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "t1"), columns).build()));
    }

    @Test
    public void metadataColumnsRequireCurrentBackendSemantics() {
        IcebergScanPlanProvider provider = providerOver(
                createTable("metadata_semantics", SCHEMA, PartitionSpec.unpartitioned()));
        List<ConnectorColumnHandle> columns = Arrays.asList(
                new IcebergColumnHandle("id", 1),
                new IcebergColumnHandle("_pos", -1));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "metadata_semantics"), columns, Optional.empty());

        Assertions.assertEquals("Current Iceberg scan semantics",
                props.get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
    }

    @Test
    public void metadataColumnsRejectForceJniInStreamingPath() throws IOException {
        IcebergScanPlanProvider provider = providerOver(
                createTable("stream_metadata", SCHEMA, PartitionSpec.unpartitioned()));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("force_jni_scanner", "true"));
        List<ConnectorColumnHandle> columns = Collections.singletonList(new IcebergColumnHandle("_file", -1));

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.streamSplits(session,
                        ConnectorScanRequest.builder(new IcebergTableHandle("db1", "stream_metadata"), columns)
                                .filter(Optional.empty()).limit(-1L).build()));
        Assertions.assertEquals(
                "Iceberg metadata columns are only supported by FileScannerV2 native Parquet/ORC/Avro reader; "
                        + "actual reader is JNI",
                ex.getMessage());
    }

    @Test
    public void metadataColumnsIgnoreDeprecatedScannerOptionInStreamingPath() throws IOException {
        IcebergScanPlanProvider provider = providerOver(
                createTable("stream_metadata_v2", SCHEMA, PartitionSpec.unpartitioned()));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("enable_file_scanner_v2", "false"));
        List<ConnectorColumnHandle> columns = Collections.singletonList(new IcebergColumnHandle("_pos", -1));

        Assertions.assertDoesNotThrow(() -> {
            try (ConnectorSplitSource source = provider.streamSplits(session,
                    ConnectorScanRequest.builder(new IcebergTableHandle("db1", "stream_metadata_v2"), columns)
                            .filter(Optional.empty()).limit(-1L).build())) {
                Assertions.assertNotNull(source);
            }
        });
    }

    @Test
    public void ordinaryColumnsAllowDisabledFileScannerV2InProperties() {
        IcebergScanPlanProvider provider = providerOver(
                createTable("t1", SCHEMA, PartitionSpec.unpartitioned()));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("enable_file_scanner_v2", "false"));

        Assertions.assertDoesNotThrow(() -> provider.getScanNodeProperties(session,
                new IcebergTableHandle("db1", "t1"),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty()));
    }

    @Test
    public void getScanNodePropertiesOmitsPathPartitionKeysForUnpartitionedTable() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        // No identity partition columns -> the key must be absent (NOT an empty string, which the parent would
        // split into a single "" key). MUTATION: always emitting the key -> red.
        Assertions.assertFalse(props.containsKey("path_partition_keys"));
    }

    @Test
    public void getScanNodePropertiesEmitsFieldIdSchemaEvolutionDictKeyedOffRequestedColumns() throws Exception {
        // T06: the provider must emit iceberg.schema_evolution (the field-id dict) UNCONDITIONALLY, keyed off the
        // pruned requested columns, and populateScanLevelParams must round-trip it onto the real params. Without
        // it BE name-matches schema-evolved files (NULL/garbage on rename) or DCHECK-aborts. MUTATION: not
        // emitting the prop -> absent -> red. MUTATION: keying off all columns -> the entry includes "name" -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorColumnHandle> columns =
                Collections.singletonList(new IcebergColumnHandle("id", 1));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), columns, Optional.empty());
        Assertions.assertTrue(props.containsKey("iceberg.schema_evolution"));

        // Round-trip through populateScanLevelParams (the exact path PluginDrivenScanNode drives).
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        Assertions.assertEquals(-1L, params.getCurrentSchemaId());
        Assertions.assertEquals(1, params.getHistorySchemaInfoSize());
        // Keyed off the requested column "id" only (CI #969249: the -1 entry == the scan slots).
        Assertions.assertEquals(1, params.getHistorySchemaInfo().get(0).getRootField().getFieldsSize());
        Assertions.assertEquals("id", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(0).getFieldPtr().getName());
    }

    @Test
    public void getScanNodePropertiesLeavesHiddenRowIdOutOfDict() throws Exception {
        // getColumnHandles returns a handle for the hidden DML row-id column so a DML scan request carries it, but
        // the column is synthesized by the reader and not in the schema. MUTATION: keeping it in the requested
        // names -> "requested column ... not found in the table schema" -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = providerOver(table);
        List<ConnectorColumnHandle> columns = Arrays.asList(new IcebergColumnHandle("id", 1),
                new IcebergColumnHandle("__DORIS_ICEBERG_ROWID_COL__", -1));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), columns, Optional.empty());

        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        Assertions.assertEquals(1, params.getHistorySchemaInfo().get(0).getRootField().getFieldsSize());
        Assertions.assertEquals("id", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(0).getFieldPtr().getName());
    }

    @Test
    public void populateScanLevelParamsAdvertisesIcebergScanSemanticsV2() throws Exception {
        // #65784: every iceberg scan this connector plans must stamp iceberg_scan_semantics_version=2 on the
        // real params. BE gates authoritative name mapping + recursive logical initial-default materialization
        // on it, while an OLD-FE plan (marker absent) keeps legacy behavior on a NEW BE. Mirrors legacy
        // IcebergScanNode
        // .enableCurrentIcebergScanSemantics(). MUTATION: drop the setIcebergScanSemanticsVersion call -> unset
        // -> red. The marker must be stamped independently of the dict, so exercise it with an EMPTY props map.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, Collections.emptyMap());

        Assertions.assertTrue(params.isSetIcebergScanSemanticsVersion());
        Assertions.assertEquals(2, params.getIcebergScanSemanticsVersion());
    }

    @Test
    public void getScanNodePropertiesForcesEqualityDeleteKeyColumnIntoDict() throws Exception {
        // #65502: an applicable equality-delete KEY column is a hidden scan dependency — BE resolves a key missing
        // from an OLD data file via the field-id dict (to get the column type + iceberg initial default); without
        // the entry it backfills the key as NULL and mis-applies the delete. So a query that does NOT project
        // the key column must still ship the exact task's equality field ids in the dict.
        Schema schema = new Schema(
                Arrays.asList(
                        Types.NestedField.required(1, "id", Types.IntegerType.get()),
                        Types.NestedField.optional(2, "name", Types.StringType.get())),
                Collections.singleton(1));
        Table table = createTable("eqdel", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/eqdel/f1.parquet", 1024, null, null))
                .commit();
        table.newRowDelta()
                .addDeletes(equalityDeleteFile(
                        "s3://b/db/eqdel/eq.parquet", FileFormat.PARQUET, 1))
                .commit();
        // Sanity: the identifier field must survive table creation (iceberg reassigns ids but keeps the key).
        Assertions.assertFalse(table.schema().identifierFieldIds().isEmpty(),
                "the declared identifier field must be preserved on the created table");
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // Project ONLY the non-key data column "name".
        List<ConnectorColumnHandle> columns = Collections.singletonList(new IcebergColumnHandle("name", 2));
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "eqdel"), columns, Optional.empty());
        Assertions.assertTrue(props.containsKey(
                ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));

        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        List<String> top = new ArrayList<>();
        for (TFieldPtr ptr : params.getHistorySchemaInfo().get(0).getRootField().getFields()) {
            top.add(ptr.getFieldPtr().getName());
        }
        Assertions.assertTrue(top.contains("name"), "the projected column must be present, got " + top);
        Assertions.assertTrue(top.contains("id"),
                "the unprojected equality-delete key column must be force-included (#65502), got " + top);
    }

    @Test
    public void getScanNodePropertiesCachesEqualityDeleteFieldIdsWithManifestCacheDisabled() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "value", Types.StringType.get()));
        Table table = createTable("cached_eq_ids", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/cached_eq_ids/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/cached_eq_ids/eq.parquet", FileFormat.PARQUET, 1)).commit();
        IcebergManifestCache cache = new IcebergManifestCache();
        // Keep construction behind the shared helper so catalog-property API migrations do not break this test.
        IcebergScanPlanProvider provider = manifestProvider(Collections.emptyMap(), table, cache);

        provider.getScanNodeProperties(null, new IcebergTableHandle("db1", "cached_eq_ids"),
                Collections.singletonList(new IcebergColumnHandle("value", 2)), Optional.empty());

        Set<Integer> cached = cache.getOrLoadEqualityDeleteFieldIds(
                table.location(), table.currentSnapshot().snapshotId(), () -> {
                    throw new AssertionError("the provider must populate the snapshot-scoped projection cache");
                });
        Assertions.assertEquals(Collections.singleton(1), cached);
    }

    @Test
    public void equalityCarrierAllowsUnrelatedDropAndReaddNames() throws Exception {
        Schema schema = new Schema(
                Arrays.asList(
                        Types.NestedField.required(1, "id", Types.IntegerType.get()),
                        Types.NestedField.optional(2, "same_name", Types.IntegerType.get()),
                        Types.NestedField.optional(3, "payload", Types.StructType.of(
                                Types.NestedField.optional(4, "same_name", Types.IntegerType.get())))),
                Collections.singleton(1));
        Table table = createTable("drop_readd", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/drop_readd/f1.parquet", 1024, null, null))
                .commit();
        table.newRowDelta()
                .addDeletes(equalityDeleteFile(
                        "s3://b/db/drop_readd/eq.parquet", FileFormat.PARQUET, 1))
                .commit();

        table.updateSchema().deleteColumn("same_name").deleteColumn("payload.same_name").commit();
        table.updateSchema()
                .addColumn("same_name", Types.IntegerType.get())
                .addColumn("payload", "same_name", Types.IntegerType.get())
                .commit();
        int currentTopLevelId = table.schema().findField("same_name").fieldId();
        int currentNestedId = table.schema().findField("payload.same_name").fieldId();

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "drop_readd"),
                Arrays.asList(
                        new IcebergColumnHandle("same_name", currentTopLevelId),
                        new IcebergColumnHandle("payload", table.schema().findField("payload").fieldId())),
                Optional.empty());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);

        List<TFieldPtr> topLevelFields = params.getHistorySchemaInfo().get(0).getRootField().getFields();
        List<Integer> sameNameIds = new ArrayList<>();
        TFieldPtr payload = null;
        for (TFieldPtr field : topLevelFields) {
            if (field.getFieldPtr().getName().equals("same_name")) {
                sameNameIds.add(field.getFieldPtr().getId());
            } else if (field.getFieldPtr().getName().equals("payload")) {
                payload = field;
            }
        }
        Assertions.assertEquals(Collections.singletonList(currentTopLevelId), sameNameIds,
                "unrelated historical fields must not inflate the equality-delete schema carrier");
        Assertions.assertNotNull(payload);
        List<Integer> nestedSameNameIds = new ArrayList<>();
        for (TFieldPtr field : payload.getFieldPtr().getNestedField().getStructField().getFields()) {
            if (field.getFieldPtr().getName().equals("same_name")) {
                nestedSameNameIds.add(field.getFieldPtr().getId());
            }
        }
        Assertions.assertEquals(Collections.singletonList(currentNestedId), nestedSameNameIds,
                "only field IDs referenced by live equality deletes may be retained");
    }

    @Test
    public void equalityCarrierResolvesDroppedLiveEqualityKeyFromSchemaHistory() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "old_key", Types.StringType.get()));
        Table table = createTable("dropped_eq_key", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/dropped_eq_key/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/dropped_eq_key/eq.parquet", FileFormat.PARQUET, 2)).commit();
        table.updateSchema().deleteColumn("old_key").commit();

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "dropped_eq_key"),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);

        List<TFieldPtr> fields = params.getHistorySchemaInfo().get(0).getRootField().getFields();
        Assertions.assertTrue(fields.stream().anyMatch(field -> field.getFieldPtr().getId() == 2),
                "a dropped field still referenced by a live equality delete must remain resolvable by ID");
    }

    @Test
    public void equalityCarrierKeepsLatestDefinitionOfDroppedEqualityKey() throws Exception {
        // BE fills an equality key that an old data file lacks from the key's carrier entry, so a dropped key must
        // resolve to the latest definition on the scan's lineage: its last name, its optionality and its initial
        // default. Each schema change is followed by a write, as on a table that keeps ingesting.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional("k").withId(2).ofType(Types.IntegerType.get())
                        .withInitialDefault(7).build());
        Table table = createTable("renamed_dropped_eq_key", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        int keyId = table.schema().findField("k").fieldId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/renamed_dropped_eq_key/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/renamed_dropped_eq_key/eq.parquet", FileFormat.PARQUET, keyId)).commit();
        table.updateSchema().renameColumn("k", "k2").commit();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/renamed_dropped_eq_key/f2.parquet", 1024, null, null)).commit();
        table.updateSchema().deleteColumn("k2").commit();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/renamed_dropped_eq_key/f3.parquet", 1024, null, null)).commit();

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "renamed_dropped_eq_key"),
                Collections.singletonList(new IcebergColumnHandle("id", table.schema().findField("id").fieldId())),
                Optional.empty());

        TField key = dictFieldById(dictRootFields(provider, props), keyId);
        Assertions.assertEquals("k2", key.getName());
        Assertions.assertTrue(key.isIsOptional());
        Assertions.assertEquals("7", key.getInitialDefaultValue());
    }

    @Test
    public void equalityCarrierRestoresDroppedNestedEqualityKeyInsideItsParent() throws Exception {
        // A dropped nested equality key must come back inside the struct that still exists, after the current
        // children and with its own initial default, so BE resolves the key's full field-ID path.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "payload", Types.StructType.of(
                        Types.NestedField.optional(3, "existing", Types.IntegerType.get()),
                        Types.NestedField.optional("k").withId(4).ofType(Types.IntegerType.get())
                                .withInitialDefault(7).build())));
        Table table = createTable("dropped_nested_eq_key", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        int payloadId = table.schema().findField("payload").fieldId();
        int existingId = table.schema().findField("payload.existing").fieldId();
        int keyId = table.schema().findField("payload.k").fieldId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/dropped_nested_eq_key/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/dropped_nested_eq_key/eq.parquet", FileFormat.PARQUET, keyId)).commit();
        table.updateSchema().deleteColumn("payload.k").commit();

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the nested key must not add a second payload column");
        NestedField payload = carrier.get(1);
        Assertions.assertEquals(payloadId, payload.fieldId());
        Assertions.assertTrue(payload.isOptional());
        Assertions.assertEquals(Arrays.asList(existingId, keyId), payload.type().asStructType().fields()
                .stream().map(NestedField::fieldId).collect(Collectors.toList()));

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "dropped_nested_eq_key"),
                Collections.singletonList(new IcebergColumnHandle("id", table.schema().findField("id").fieldId())),
                Optional.empty());
        TField payloadField = dictFieldById(dictRootFields(provider, props), payloadId);
        TField key = dictFieldById(payloadField.getNestedField().getStructField().getFields(), keyId);
        Assertions.assertEquals("7", key.getInitialDefaultValue());
    }

    @Test
    public void equalityCarrierKeepsDroppedNanosecondEqualityKeyAsTimestampNs() throws Exception {
        // Unzoned nanosecond timestamps are readable, so a dropped nanosecond equality key stays in the carrier as
        // TIMESTAMP_NS instead of the STRING placeholder that stands in for types Doris cannot read.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "equality_nanos", Types.TimestampNanoType.withoutZone()));
        Table table = createTable("dropped_nanos_eq_key", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        int keyId = table.schema().findField("equality_nanos").fieldId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/dropped_nanos_eq_key/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/dropped_nanos_eq_key/eq.parquet", FileFormat.PARQUET, keyId)).commit();
        table.updateSchema().deleteColumn("equality_nanos").commit();

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "dropped_nanos_eq_key"),
                Collections.singletonList(new IcebergColumnHandle("id", table.schema().findField("id").fieldId())),
                Optional.empty());

        TField key = dictFieldById(dictRootFields(provider, props), keyId);
        Assertions.assertEquals("equality_nanos", key.getName());
        Assertions.assertEquals(TPrimitiveType.TIMESTAMP_NS, key.getType().getType());
    }

    @Test
    public void equalityCarrierTakesOnlyReferencedFieldsFromAHistoricalSchema() throws Exception {
        // Only the historical fields that live equality deletes reference may enter the carrier. A sibling
        // dropped in the same change, here a TIME column Doris cannot read, must stay out of it.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "equality_key", Types.IntegerType.get()),
                Types.NestedField.optional(3, "dropped_time", Types.TimeType.get()));
        Table table = createTable("dropped_unreferenced_sibling", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        int idId = table.schema().findField("id").fieldId();
        int keyId = table.schema().findField("equality_key").fieldId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/dropped_unreferenced_sibling/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/dropped_unreferenced_sibling/eq.parquet", FileFormat.PARQUET, keyId)).commit();
        table.updateSchema().deleteColumn("equality_key").deleteColumn("dropped_time").commit();

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "dropped_unreferenced_sibling"),
                Collections.singletonList(new IcebergColumnHandle("id", idId)), Optional.empty());

        Assertions.assertEquals(Arrays.asList(idId, keyId), dictRootFields(provider, props).stream()
                .map(field -> field.getFieldPtr().getId()).collect(Collectors.toList()));
    }

    @Test
    public void equalityCarrierSizeDoesNotGrowWithUnrelatedSchemaHistory() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "churn", Types.IntegerType.get()));
        Table table = createTable("bounded_eq_carrier", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/bounded_eq_carrier/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/bounded_eq_carrier/eq.parquet", FileFormat.PARQUET, 1)).commit();
        for (int index = 0; index < 64; index++) {
            table.updateSchema().deleteColumn("churn").commit();
            table.updateSchema().addColumn("churn", Types.IntegerType.get()).commit();
        }

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(),
                "unrelated schema churn must not increase FE heap or schema RPC size");
        Assertions.assertEquals(table.schema().columns(), carrier);
    }

    @Test
    public void equalityCarrierResolvesDroppedKeyWhenSchemaIdIsReused() throws Exception {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Table table = createTable("reused_schema_id_eq_key", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        int initialSchemaId = table.schema().schemaId();
        table.updateSchema().addColumn("k", Types.StringType.get()).commit();
        int keyId = table.schema().findField("k").fieldId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/reused_schema_id_eq_key/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/reused_schema_id_eq_key/eq.parquet", FileFormat.PARQUET, keyId)).commit();
        // Dropping k makes the schema equal to the initial one, so Iceberg reuses the initial schema ID, which the
        // metadata list holds before the schema that still defines the equality key. The next snapshot carries the
        // reused ID; only its parent records the schema with k.
        table.updateSchema().deleteColumn("k").commit();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/reused_schema_id_eq_key/f2.parquet", 1024, null, null)).commit();
        Assertions.assertEquals(initialSchemaId, table.schema().schemaId());
        Assertions.assertEquals(initialSchemaId, table.currentSnapshot().schemaId());

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(keyId, carrier.get(1).fieldId());
        Assertions.assertEquals("k", carrier.get(1).name());

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "reused_schema_id_eq_key"),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        List<TFieldPtr> fields = params.getHistorySchemaInfo().get(0).getRootField().getFields();
        Assertions.assertTrue(fields.stream().anyMatch(field -> field.getFieldPtr().getId() == keyId),
                "the scan dictionary must carry the dropped equality key after the schema ID is reused");
    }

    @Test
    public void equalityCarrierKeepsPromotedTypeOfKeyDroppedBeforeItsDeleteCommits() throws Exception {
        // A writer started after a schema-only promotion of k to LONG writes LONG tombstones, and k is dropped before
        // its delete commits. The delete snapshot records the schema without k and its parent the INT one, so only
        // the metadata list knows LONG; an INT carrier would narrow 2147483648 to NULL and match NULL keys.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.IntegerType.get()));
        Table table = createTable("promoted_dropped_eq_key", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/promoted_dropped_eq_key/f1.parquet", 1024, null, null)).commit();
        int intSchemaId = table.currentSnapshot().schemaId();
        table.updateSchema().updateColumn("k", Types.LongType.get()).commit();
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/promoted_dropped_eq_key/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        pendingDelete.commit();
        Assertions.assertNull(table.schemas().get(table.currentSnapshot().schemaId()).findField(2));
        Assertions.assertEquals(intSchemaId, table.snapshot(table.currentSnapshot().parentId()).schemaId());

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(2, carrier.get(1).fieldId());
        Assertions.assertEquals("k", carrier.get(1).name());
        Assertions.assertEquals(Types.LongType.get(), carrier.get(1).type());
    }

    @Test
    public void equalityCarrierKeepsLineageTimestampOfPromotedDateKey() throws Exception {
        // v3 promotes DATE to an unzoned TIMESTAMP, which TypeUtil.isPromotionAllowed does not know. The delete
        // snapshot records the TIMESTAMP schema; a DATE carrier would truncate a noon tombstone to its date and
        // delete the midnight row.
        Table table = createTable("promoted_date_lineage_eq_key", new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.DateType.get())), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/promoted_date_lineage_eq_key/f1.parquet", 1024, null, null)).commit();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.TimestampType.withoutZone())), 2);
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/promoted_date_lineage_eq_key/eq.parquet", FileFormat.PARQUET, 2)).commit();
        table.updateSchema().deleteColumn("k").commit();
        Assertions.assertEquals(Types.TimestampType.withoutZone(),
                table.schemas().get(table.currentSnapshot().schemaId()).findType(2));

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(Types.TimestampType.withoutZone(), carrier.get(1).type());
    }

    @Test
    public void equalityCarrierWidensDateKeyPromotedWithoutASnapshot() throws Exception {
        // A writer started after a schema-only v3 promotion of k to TIMESTAMP_NS writes TIMESTAMP_NS tombstones,
        // and k is dropped before its delete commits, so only the metadata list knows the promotion.
        Table table = createTable("promoted_date_dropped_eq_key", new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.DateType.get())), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/promoted_date_dropped_eq_key/f1.parquet", 1024, null, null)).commit();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.TimestampNanoType.withoutZone())), 2);
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/promoted_date_dropped_eq_key/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        pendingDelete.commit();
        Assertions.assertEquals(Types.DateType.get(), table.schemas()
                .get(table.snapshot(table.currentSnapshot().parentId()).schemaId()).findType(2));

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(Types.TimestampNanoType.withoutZone(), carrier.get(1).type());
    }

    @Test
    public void equalityCarrierFollowsUnknownKeyPromotedWithoutASnapshot() throws Exception {
        // v3 lets UNKNOWN become any type, which TypeUtil.isPromotionAllowed does not know. k is promoted to DATE and
        // then TIMESTAMP_NS without snapshots, and a pending append and a pending delete commit after k is dropped,
        // so the only snapshot that records k has it as UNKNOWN. An UNKNOWN carrier is sent as STRING, and V2 would
        // compare 2024-01-02 with 2024-01-02 00:00:00.000000000 and keep the deleted row.
        Table table = createTable("promoted_unknown_dropped_eq_key", new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.UnknownType.get())), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/promoted_unknown_dropped_eq_key/f1.parquet", 1024, null, null)).commit();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.DateType.get())), 2);
        AppendFiles pendingAppend = table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/promoted_unknown_dropped_eq_key/f2.parquet", 1024, null, null));
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.TimestampNanoType.withoutZone())), 2);
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/promoted_unknown_dropped_eq_key/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        pendingAppend.commit();
        pendingDelete.commit();
        Assertions.assertEquals(Types.UnknownType.get(), table.schemas().get(table.snapshot(table.snapshot(
                table.currentSnapshot().parentId()).parentId()).schemaId()).findType(2));

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(Types.TimestampNanoType.withoutZone(), carrier.get(1).type());
        Assertions.assertTrue(carrier.get(1).isOptional(), carrier.toString());

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(null,
                new IcebergTableHandle("db1", "promoted_unknown_dropped_eq_key"),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());
        Assertions.assertEquals(TPrimitiveType.TIMESTAMP_NS,
                dictFieldById(dictRootFields(provider, props), 2).getType().getType());
    }

    @Test
    public void equalityCarrierConvertsDefaultsOfDateKeyPromotedToTimestamp() throws Exception {
        assertPromotedDateKeyDefaults("promoted_date_default_eq_key", Types.TimestampType.withoutZone());
    }

    @Test
    public void equalityCarrierConvertsDefaultsOfDateKeyPromotedToTimestampNs() throws Exception {
        assertPromotedDateKeyDefaults("promoted_date_nanos_default_eq_key", Types.TimestampNanoType.withoutZone());
    }

    /**
     * Gives a v3 DATE key both defaults, promotes it to {@code promotedType} without a snapshot and drops it while an
     * equality delete on it is pending. The lineage selects the DATE definition and the carrier rebuilds it in the
     * promoted type, which casts its initial default; a DATE literal converts only to DATE, so an unconverted
     * initial default fails planning with "Cannot cast default value". The rebuilt field has no write default.
     */
    private static void assertPromotedDateKeyDefaults(String name, Type promotedType) {
        Literal<Integer> date = Literal.of("2024-01-02").to(Types.DateType.get());
        Literal<Long> midnight = Literal.of("2024-01-02T00:00:00").to(promotedType);
        Table table = createTable(name, new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional("k").withId(2).ofType(Types.DateType.get())
                        .withInitialDefault(date).withWriteDefault(date).build()), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/" + name + "/f1.parquet", 1024, null, null))
                .commit();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional("k").withId(2).ofType(promotedType)
                        .withInitialDefault(midnight).withWriteDefault(midnight).build()), 2);
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/" + name + "/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        pendingDelete.commit();
        Assertions.assertEquals(Types.DateType.get(), table.schemas()
                .get(table.snapshot(table.currentSnapshot().parentId()).schemaId()).findType(2));

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(promotedType, carrier.get(1).type());
        Assertions.assertEquals(midnight, carrier.get(1).initialDefaultLiteral());
        Assertions.assertNull(carrier.get(1).writeDefaultLiteral());

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(null, new IcebergTableHandle("db1", name),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());
        Assertions.assertEquals("2024-01-02 00:00:00",
                dictFieldById(dictRootFields(provider, props), 2).getInitialDefaultValue());
    }

    @Test
    public void equalityCarrierDropsStaleWriteDefaultOfPromotedDateKey() throws Exception {
        // The snapshot that records k has a DATE write default outside the TIMESTAMP_NS range. The write default is
        // cleared and k is promoted to TIMESTAMP_NS without snapshots, then k is dropped while a delete on it is
        // pending. No reader uses a write default, so the carrier must not convert the stale one, which overflows.
        Literal<Integer> outOfRange = Literal.of("1000-01-01").to(Types.DateType.get());
        Table table = createTable("stale_write_default_eq_key", new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional("k").withId(2).ofType(Types.DateType.get())
                        .withWriteDefault(outOfRange).build()), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/stale_write_default_eq_key/f1.parquet", 1024, null, null)).commit();
        table.updateSchema().updateColumnDefault("k", null).commit();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.TimestampNanoType.withoutZone())), 2);
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/stale_write_default_eq_key/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        pendingDelete.commit();
        Assertions.assertEquals(outOfRange.value(), table.schemas()
                .get(table.snapshot(table.currentSnapshot().parentId()).schemaId()).findField(2).writeDefault());

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(Types.TimestampNanoType.withoutZone(), carrier.get(1).type());
        Assertions.assertNull(carrier.get(1).initialDefaultLiteral());
        Assertions.assertNull(carrier.get(1).writeDefaultLiteral());

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(null,
                new IcebergTableHandle("db1", "stale_write_default_eq_key"),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());
        Assertions.assertFalse(dictFieldById(dictRootFields(provider, props), 2).isSetInitialDefaultValue());
    }

    @Test
    public void equalityCarrierRejectsDateKeyPromotedToTimestampThenTimestampNs() throws Exception {
        assertUnrelatedDateKeyPromotionsFailPlanning("date_ts_then_ns_eq_key", Types.TimestampType.withoutZone(),
                Types.TimestampNanoType.withoutZone());
    }

    @Test
    public void equalityCarrierRejectsDateKeyPromotedToTimestampNsThenTimestamp() throws Exception {
        assertUnrelatedDateKeyPromotionsFailPlanning("date_ns_then_ts_eq_key", Types.TimestampNanoType.withoutZone(),
                Types.TimestampType.withoutZone());
    }

    /**
     * Promotes a v3 DATE key to {@code first} without a snapshot, sets the DATE schema current again (publishing the
     * identical schema reuses its ID), promotes the key to {@code second} and drops it while an equality delete on
     * it is pending. TIMESTAMP and TIMESTAMP_NS do not promote to each other and the metadata does not record which
     * one the delete was written in, so planning must fail in either order: a TIMESTAMP carrier would round the
     * tombstone 2024-01-02T00:00:00.000000001 to midnight and delete the DATE row.
     */
    private static void assertUnrelatedDateKeyPromotionsFailPlanning(String name, Type first, Type second) {
        Schema dateSchema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.DateType.get()));
        Table table = createTable(name, dateSchema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/" + name + "/f1.parquet", 1024, null, null))
                .commit();
        int dateSchemaId = table.schema().schemaId();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", first)), 2);
        publishSchema(table, dateSchema, 2);
        Assertions.assertEquals(dateSchemaId, table.schema().schemaId());
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", second)), 2);
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/" + name + "/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        pendingDelete.commit();
        Assertions.assertEquals(Types.DateType.get(), table.schemas()
                .get(table.snapshot(table.currentSnapshot().parentId()).schemaId()).findType(2));

        IllegalStateException error = Assertions.assertThrows(IllegalStateException.class, () ->
                IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(table, table.newScan(), table.schema()));
        Assertions.assertEquals("Iceberg equality-delete field 2 (k) was promoted to both " + first + " and "
                + second + " in schema history", error.getMessage());
        IcebergScanPlanProvider provider = providerOver(table);
        Assertions.assertThrows(IllegalStateException.class, () -> provider.getScanNodeProperties(null,
                new IcebergTableHandle("db1", name), Collections.singletonList(new IcebergColumnHandle("id", 1)),
                Optional.empty()));
    }

    @Test
    public void equalityCarrierKeepsLineagePromotionBesideAnAbandonedOne() throws Exception {
        // The schemas of the rollback history above, but the delete commits while TIMESTAMP_NS is current, so the
        // lineage records TIMESTAMP_NS. The abandoned TIMESTAMP schema is not a promotion of that definition and
        // must not fail planning.
        Schema dateSchema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.DateType.get()));
        Table table = createTable("date_ns_lineage_beside_ts_eq_key", dateSchema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/date_ns_lineage_beside_ts_eq_key/f1.parquet", 1024, null, null)).commit();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.TimestampType.withoutZone())), 2);
        publishSchema(table, dateSchema, 2);
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.TimestampNanoType.withoutZone())), 2);
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/date_ns_lineage_beside_ts_eq_key/eq.parquet", FileFormat.PARQUET, 2)).commit();
        table.updateSchema().deleteColumn("k").commit();
        Assertions.assertEquals(Types.TimestampNanoType.withoutZone(),
                table.schemas().get(table.currentSnapshot().schemaId()).findType(2));

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(Types.TimestampNanoType.withoutZone(), carrier.get(1).type());
    }

    @Test
    public void equalityCarrierRejectsUnknownKeyPromotedToUnrelatedTypes() throws Exception {
        // v3 lets UNKNOWN become any type. k is promoted to INT, set back to UNKNOWN and promoted to STRING without
        // snapshots, so INT and STRING are both promotions of the lineage's UNKNOWN. An INT carrier would turn a
        // non-numeric STRING tombstone into NULL, which matches every row written while k was UNKNOWN.
        Schema unknownSchema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.UnknownType.get()));
        Table table = createTable("unknown_int_then_string_eq_key", unknownSchema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/unknown_int_then_string_eq_key/f1.parquet", 1024, null, null)).commit();
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.IntegerType.get())), 2);
        publishSchema(table, unknownSchema, 2);
        publishSchema(table, new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "k", Types.StringType.get())), 2);
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/unknown_int_then_string_eq_key/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        pendingDelete.commit();
        Assertions.assertEquals(Types.UnknownType.get(), table.schemas()
                .get(table.snapshot(table.currentSnapshot().parentId()).schemaId()).findType(2));

        IllegalStateException error = Assertions.assertThrows(IllegalStateException.class, () ->
                IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(table, table.newScan(), table.schema()));
        Assertions.assertEquals("Iceberg equality-delete field 2 (k) was promoted to both int and string"
                + " in schema history", error.getMessage());
    }

    @Test
    public void equalityCarrierKeepsSchemaOnlyOptionalityOfDroppedKey() throws Exception {
        // k becomes optional without a snapshot, and both a pending delete and an append without k commit after k
        // is dropped, so every snapshot on the lineage records either no k or the required one. A required carrier
        // would make both readers reject the appended file for a missing required field.
        Table table = droppedRequiredKeyTable("optional_dropped_eq_key", true);
        Assertions.assertTrue(table.schemas().get(table.snapshot(table.snapshot(
                table.currentSnapshot().parentId()).parentId()).schemaId()).findField(2).isRequired());

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertTrue(carrier.get(1).isOptional(), carrier.toString());
        Assertions.assertEquals(Types.IntegerType.get(), carrier.get(1).type());
    }

    @Test
    public void equalityCarrierKeepsAlwaysRequiredDroppedKeyRequired() throws Exception {
        Table table = droppedRequiredKeyTable("required_dropped_eq_key", false);

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertTrue(carrier.get(1).isRequired(), carrier.toString());
    }

    /**
     * Appends a file with a required k, optionally makes k optional without a snapshot, then drops k while an
     * equality delete on it is pending and commits an append without k before the delete.
     */
    private static Table droppedRequiredKeyTable(String name, boolean makeOptional) {
        Table table = createTable(name, new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "k", Types.IntegerType.get())), PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/" + name + "/f1.parquet", 1024, null, null))
                .commit();
        if (makeOptional) {
            table.updateSchema().makeColumnOptional("k").commit();
        }
        RowDelta pendingDelete = table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/" + name + "/eq.parquet", FileFormat.PARQUET, 2));
        table.updateSchema().deleteColumn("k").commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/" + name + "/f2.parquet", 1024, null, null))
                .commit();
        pendingDelete.commit();
        Assertions.assertNull(table.schemas().get(table.currentSnapshot().schemaId()).findField(2));
        return table;
    }

    /** Publishes a schema directly: SchemaUpdate in Iceberg 1.12.0 rejects the v3 DATE promotions. */
    private static void publishSchema(Table table, Schema schema, int lastColumnId) {
        org.apache.iceberg.TableOperations operations = ((org.apache.iceberg.HasTableOperations) table).operations();
        org.apache.iceberg.TableMetadata base = operations.current();
        operations.commit(base, org.apache.iceberg.TableMetadata.buildFrom(base)
                .setCurrentSchema(schema, lastColumnId).build());
        table.refresh();
    }

    @Test
    public void equalityCarrierResolvesReusedSchemaIdAfterParentSnapshotsExpire() throws Exception {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Table table = createTable("reused_schema_id_expired_parent", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.updateSchema().addColumn("k", Types.StringType.get()).commit();
        int keyId = table.schema().findField("k").fieldId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/reused_schema_id_expired_parent/f1.parquet", 1024, null, null)).commit();
        long appendSnapshotId = table.currentSnapshot().snapshotId();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/reused_schema_id_expired_parent/eq.parquet", FileFormat.PARQUET, keyId)).commit();
        long deleteSnapshotId = table.currentSnapshot().snapshotId();
        table.updateSchema().deleteColumn("k").commit();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/reused_schema_id_expired_parent/f2.parquet", 1024, null, null)).commit();
        // With the snapshots that recorded k expired, the scan lineage ends at the reused-ID snapshot, so the key
        // can only come from the metadata schema list, where it sits after the reused schema.
        table.expireSnapshots().expireSnapshotId(appendSnapshotId).expireSnapshotId(deleteSnapshotId)
                .cleanExpiredFiles(false).commit();
        Assertions.assertNull(table.snapshot(table.currentSnapshot().parentId()));

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, table.newScan(), table.schema());
        Assertions.assertEquals(2, carrier.size(), "the dropped equality key must stay resolvable: " + carrier);
        Assertions.assertEquals(keyId, carrier.get(1).fieldId());
        Assertions.assertEquals("k", carrier.get(1).name());

        List<ConnectorScanRange> ranges = providerOver(table).planScan(null,
                ConnectorScanRequest.builder(
                        new IcebergTableHandle("db1", "reused_schema_id_expired_parent"),
                        List.of(new IcebergColumnHandle("id", 1))).build());
        Assertions.assertEquals(1, ranges.stream().mapToInt(IcebergScanPlanProviderTest::deleteCount).sum());
    }

    @Test
    public void equalityCarrierPrefersScanLineageOverLaterRenameForTimeTravel() {
        // The metadata list also holds schemas committed after a time-travel target. A later schema that renames
        // the key must not win over the definition recorded on the target's own lineage.
        NestedField id = Types.NestedField.required(1, "id", Types.LongType.get());
        Schema schemaWithEqualityKey = new Schema(100, Arrays.asList(id, intKeyWithDefault("k")));
        Schema timeTravelSchema = new Schema(1, Collections.singletonList(id));
        Schema laterSchema = new Schema(2, Arrays.asList(id, intKeyWithDefault("k2")));
        Snapshot timeTravelSnapshot = snapshotOf(1001L, 1000L, timeTravelSchema);
        Table table = tableWithHistory(Arrays.asList(schemaWithEqualityKey, timeTravelSchema, laterSchema),
                snapshotOf(1000L, null, schemaWithEqualityKey), timeTravelSnapshot);

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, timeTravelSnapshot, timeTravelSchema, Collections.singleton(7));
        Assertions.assertEquals(2, carrier.size());
        Assertions.assertEquals(7, carrier.get(1).fieldId());
        Assertions.assertEquals("k", carrier.get(1).name());
    }

    @Test
    public void equalityCarrierKeepsDefaultWhenTimeTravelParentExpiredBeforeLaterRename() {
        // Once the lineage that recorded the key has expired, the metadata list is the only source left. Its newest
        // definition may come from a later rename, but the field ID and its initial default stay the same.
        NestedField id = Types.NestedField.required(1, "id", Types.LongType.get());
        Schema schemaWithEqualityKey = new Schema(100, Arrays.asList(id, intKeyWithDefault("k")));
        Schema timeTravelSchema = new Schema(1, Collections.singletonList(id));
        Schema laterSchema = new Schema(2, Arrays.asList(id, intKeyWithDefault("k2")));
        Snapshot timeTravelSnapshot = snapshotOf(1001L, 1000L, timeTravelSchema);
        Table table = tableWithHistory(Arrays.asList(schemaWithEqualityKey, timeTravelSchema, laterSchema),
                timeTravelSnapshot);

        List<NestedField> carrier = IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                table, timeTravelSnapshot, timeTravelSchema, Collections.singleton(7));
        Assertions.assertEquals(2, carrier.size());
        Assertions.assertEquals(7, carrier.get(1).fieldId());
        Assertions.assertEquals(7, carrier.get(1).initialDefault());
    }

    private static NestedField intKeyWithDefault(String name) {
        return Types.NestedField.optional(name).withId(7).ofType(Types.IntegerType.get())
                .withInitialDefault(7).build();
    }

    /** A snapshot double exposing only its lineage and the ID of the schema it was written with. */
    private static Snapshot snapshotOf(long snapshotId, Long parentId, Schema schema) {
        return (Snapshot) Proxy.newProxyInstance(Snapshot.class.getClassLoader(), new Class<?>[] {Snapshot.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "snapshotId":
                            return snapshotId;
                        case "parentId":
                            return parentId;
                        case "schemaId":
                            return schema.schemaId();
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
    }

    /**
     * A table double exposing only schema history, in metadata-list order, and the retained snapshots. It allows
     * schema histories that the SDK cannot build, such as a later schema that renames a dropped field ID.
     */
    private static Table tableWithHistory(List<Schema> schemas, Snapshot... snapshots) {
        Map<Integer, Schema> schemasById = new LinkedHashMap<>();
        for (Schema schema : schemas) {
            schemasById.put(schema.schemaId(), schema);
        }
        Map<Long, Snapshot> snapshotsById = new HashMap<>();
        for (Snapshot snapshot : snapshots) {
            snapshotsById.put(snapshot.snapshotId(), snapshot);
        }
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "schemas":
                            return schemasById;
                        case "snapshot":
                            return snapshotsById.get((Long) args[0]);
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
    }

    @Test
    public void loadsHistoricalEqualityKeySnapshotsOnlyWhenNeeded() {
        NestedField recentKey = Types.NestedField.optional(2, "recent_key", Types.IntegerType.get());
        NestedField olderKey = Types.NestedField.optional(3, "older_key", Types.IntegerType.get());
        NestedField secondOlderKey = Types.NestedField.optional(4, "second_older_key", Types.IntegerType.get());
        Schema older = new Schema(1, List.of(olderKey, secondOlderKey));
        Schema recent = new Schema(2, List.of(recentKey));
        Snapshot scanSnapshot = snapshotOf(200L, 100L, recent);
        Table delegate = tableWithHistory(List.of(older, recent), scanSnapshot, snapshotOf(100L, null, older));
        AtomicInteger snapshotLoads = new AtomicInteger();
        Table table = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("snapshot")) {
                        snapshotLoads.incrementAndGet();
                    }
                    return invoke(method, delegate, args);
                });
        IcebergScanPlanProvider.PerFileScratch scratch = new IcebergScanPlanProvider.PerFileScratch();

        Assertions.assertEquals(recentKey, scratch.findHistoricalEqualityKey(table, scanSnapshot, 2));
        Assertions.assertEquals(0, snapshotLoads.get());
        Assertions.assertEquals(olderKey, scratch.findHistoricalEqualityKey(table, scanSnapshot, 3));
        Assertions.assertEquals(1, snapshotLoads.get());
        Assertions.assertEquals(secondOlderKey, scratch.findHistoricalEqualityKey(table, scanSnapshot, 4));
        Assertions.assertEquals(recentKey, scratch.findHistoricalEqualityKey(table, scanSnapshot, 2));
        Assertions.assertEquals(1, snapshotLoads.get());
    }

    @ParameterizedTest
    @CsvSource({"true,true,false", "true,true,true", "true,false,true", "false,true,false"})
    public void checksNanosecondEqualityKeyTypesOnApplicableTasks(boolean nanos, boolean withZone, boolean dropped)
            throws IOException {
        Type keyType = nanos
                ? (withZone ? Types.TimestampNanoType.withZone() : Types.TimestampNanoType.withoutZone())
                : Types.TimestampType.withZone();
        NestedField timestampKey = Types.NestedField.optional(3, "ts", keyType);
        NestedField timestampColumn = dropped ? Types.NestedField.required(5, "payload", Types.StructType.of(
                timestampKey, Types.NestedField.optional(6, "retained", Types.IntegerType.get()))) : timestampKey;
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.IntegerType.get()),
                timestampColumn,
                Types.NestedField.optional(4, "old_id", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = createTable("nanosecond_equality_key", schema, spec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        int timestampFieldId = table.schema().findField(dropped ? "payload.ts" : "ts").fieldId();
        int oldIdFieldId = table.schema().findField("old_id").fieldId();
        String root = "s3://b/db/nanosecond_equality_key";
        String affectedDataPath = root + "/p=2/data.parquet";
        String deletePath = root + "/p=2/delete.parquet";
        table.newAppend()
                .appendFile(dataFile(spec, root + "/p=1/data.parquet", 1024, null, "p=1"))
                .appendFile(dataFile(spec, affectedDataPath, 1024, null, "p=2"))
                .commit();
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(spec)
                .ofEqualityDeletes(oldIdFieldId, timestampFieldId)
                .withPartitionPath("p=2")
                .withPath(deletePath)
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L)
                .withRecordCount(1L)
                .build()).commit();
        if (dropped) {
            table.updateSchema().deleteColumn("old_id").deleteColumn("payload.ts").commit();
        }

        IcebergScanPlanProvider provider = providerOver(table);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "nanosecond_equality_key");
        List<ConnectorColumnHandle> columns = List.of(new IcebergColumnHandle("id", 1));
        List<ConnectorScanRange> pruned = provider.planScan(null, ConnectorScanRequest.builder(handle, columns)
                .filter(Optional.of(eqInt("p", 1))).build());
        Assertions.assertEquals(1, pruned.size());
        Assertions.assertEquals(0, deleteCount(pruned.get(0)));

        ConnectorScanRequest affected = ConnectorScanRequest.builder(handle, columns)
                .filter(Optional.of(eqInt("p", 2))).build();
        if (nanos && withZone) {
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, affected));
            Assertions.assertTrue(failure.getMessage().contains("equality deletes on timestamptz_ns"));
            Assertions.assertTrue(failure.getMessage().contains("field ID " + timestampFieldId));
            Assertions.assertTrue(failure.getMessage().contains(affectedDataPath));
            Assertions.assertTrue(failure.getMessage().contains(deletePath));

            ConnectorScanRequest count = ConnectorScanRequest.builder(handle, Collections.emptyList())
                    .countPushdown(true).build();
            DorisConnectorException countFailure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> provider.planScan(null, count));
            Assertions.assertTrue(countFailure.getMessage().contains("equality deletes on timestamptz_ns"));

            try (ConnectorSplitSource source = provider.streamSplits(null, affected)) {
                DorisConnectorException streamFailure = Assertions.assertThrows(DorisConnectorException.class,
                        source::hasNext);
                Assertions.assertTrue(streamFailure.getMessage().contains("equality deletes on timestamptz_ns"));
            }
        } else {
            List<ConnectorScanRange> ranges = provider.planScan(null, affected);
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertEquals(1, deleteCount(ranges.get(0)));
        }
    }

    @Test
    public void allowsHistoricalIntegerKeyBesideAnAbandonedZonedNanosecondType() {
        Schema unknown = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "old_key", Types.UnknownType.get()));
        Table table = createTable("abandoned_zoned_nanos_key", unknown, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        publishSchema(table, new Schema(unknown.findField("id"),
                Types.NestedField.optional(2, "old_key", Types.TimestampNanoType.withZone())), 2);
        publishSchema(table, unknown, 2);
        publishSchema(table, new Schema(unknown.findField("id"),
                Types.NestedField.optional(2, "old_key", Types.IntegerType.get())), 2);

        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/abandoned_zoned_nanos_key/data.parquet", 1024, null, null)).commit();
        int keyId = table.schema().findField("old_key").fieldId();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/abandoned_zoned_nanos_key/delete.parquet", FileFormat.PARQUET, keyId)).commit();
        table.updateSchema().deleteColumn("old_key").commit();

        List<ConnectorScanRange> ranges = providerOver(table).planScan(null, ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "abandoned_zoned_nanos_key"),
                List.of(new IcebergColumnHandle("id", 1))).build());
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(1, deleteCount(ranges.get(0)));
    }

    @Test
    public void partitionPrunedEqualityDeleteConservativelyRequiresCurrentBackendSemantics() {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("partition_pruned_eqdel", PART_SCHEMA, spec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/partition_pruned_eqdel/p=1/f1.parquet",
                        1024, null, "p=1"))
                .appendFile(dataFile(spec, "s3://b/db/partition_pruned_eqdel/p=2/f2.parquet",
                        1024, null, "p=2"))
                .commit();
        DeleteFile equalityDelete = FileMetadata.deleteFileBuilder(spec)
                .ofEqualityDeletes(1)
                .withPartitionPath("p=2")
                .withPath("s3://b/db/partition_pruned_eqdel/p=2/eq.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L)
                .withRecordCount(1L)
                .build();
        table.newRowDelta().addDeletes(equalityDelete).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        List<ConnectorColumnHandle> columns =
                Collections.singletonList(new IcebergColumnHandle("id", 1));

        Map<String, String> prunedProps = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "partition_pruned_eqdel"),
                columns, Optional.of(eqInt("p", 1)));
        Assertions.assertTrue(prunedProps.containsKey(
                ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS),
                "delete-manifest inspection must stay conservative without enumerating data tasks");

        Map<String, String> applicableProps = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "partition_pruned_eqdel"),
                columns, Optional.of(eqInt("p", 2)));
        Assertions.assertTrue(applicableProps.containsKey(
                ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS),
                "the partition whose task carries the equality delete must retain the rolling-upgrade fence");

        List<ConnectorScanRange> ranges = provider.planScan(null, ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "partition_pruned_eqdel"), columns)
                .filter(Optional.of(eqInt("p", 2))).build());
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(1, deleteCount(ranges.get(0)));
        Assertions.assertTrue(ranges.get(0).getPartitionEnforcedConjuncts().isEmpty());
    }

    @Test
    public void sequencePrunedEqualityDeleteConservativelyRequiresCurrentBackendSemantics() {
        Table table = createTable("sequence_pruned_eqdel", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        DataFile oldFile = dataFile(table.spec(),
                "s3://b/db/sequence_pruned_eqdel/old.parquet", 1024, null, null);
        table.newAppend().appendFile(oldFile).commit();
        table.newRowDelta()
                .addDeletes(equalityDeleteFile(
                        "s3://b/db/sequence_pruned_eqdel/eq.parquet", FileFormat.PARQUET, 1))
                .commit();
        DataFile newFile = dataFile(table.spec(),
                "s3://b/db/sequence_pruned_eqdel/new.parquet", 1024, null, null);
        table.newOverwrite().deleteFile(oldFile).addFile(newFile).commit();
        Assertions.assertNotEquals("0",
                table.currentSnapshot().summary().get("total-equality-deletes"),
                "the snapshot-wide counter must still expose the stale equality delete");

        IcebergScanPlanProvider provider = providerOver(table);
        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "sequence_pruned_eqdel"),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());
        Assertions.assertTrue(props.containsKey(
                ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS),
                "snapshot metadata must gate conservatively without synchronously replanning all files");
    }

    @Test
    public void equalityDeleteCarrierKeepsLargeByteSplitScanLazyAndBatchEligible() throws Exception {
        // A single large file with many row-group offsets represents 20,000 byte-split tasks. Building scan
        // properties may inspect the lazy whole-file task to prove delete applicability, but it must not expand
        // or retain those byte-split tasks before dispatch. The unprojected equality key also proves that the
        // bounded planning path still produces the required carrier.
        // MUTATION: restoring preplanScan() materializes every split here and leaves a retained plan whose
        // streamingSplitEstimate() result is -1 instead of 1.
        int splitCount = 20_000;
        long splitSize = 1024L;
        List<Long> splitOffsets = new ArrayList<>(splitCount);
        for (int index = 0; index < splitCount; index++) {
            splitOffsets.add(index * splitSize);
        }
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "old_key", Types.IntegerType.get()),
                Types.NestedField.optional(3, "name", Types.StringType.get()));
        Map<String, String> tableProperties = new HashMap<>();
        tableProperties.put("format-version", "2");
        tableProperties.put(TableProperties.DEFAULT_FILE_FORMAT, "parquet");
        Table table = createTable("large_eqdel", schema, PartitionSpec.unpartitioned(), tableProperties);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/large_eqdel/f1.parquet",
                        splitCount * splitSize, splitOffsets, null))
                .commit();
        table.newRowDelta()
                .addDeletes(equalityDeleteFile(
                        "s3://b/db/large_eqdel/eq.parquet", FileFormat.PARQUET, 2))
                .commit();
        Map<String, String> sessionProperties = new HashMap<>();
        sessionProperties.put("enable_external_table_batch_mode", "true");
        sessionProperties.put("num_files_in_batch_mode", "1");
        sessionProperties.put("file_split_size", Long.toString(splitSize));
        FakeScanSession session = new FakeScanSession("UTC", sessionProperties)
                .withScope(new TestStatementScope());
        IcebergTableHandle handle = new IcebergTableHandle("db1", "large_eqdel");
        IcebergScanPlanProvider provider = providerOver(table);

        Map<String, String> props = provider.getScanNodeProperties(
                session, handle,
                Collections.singletonList(new IcebergColumnHandle("name", 3)), Optional.empty());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        TFieldPtr oldKey = params.getHistorySchemaInfo().get(0).getRootField().getFields().stream()
                .filter(field -> field.getFieldPtr().getId() == 2).findFirst()
                .orElseThrow(() -> new AssertionError("unprojected equality key is absent from schema carrier"));
        Assertions.assertEquals("old_key", oldKey.getFieldPtr().getName());
        Assertions.assertFalse(oldKey.getFieldPtr().isSetInitialDefaultValue());

        Assertions.assertEquals(1L,
                provider.streamingSplitEstimate(session, handle, Optional.empty(), false),
                "schema-carrier planning must not retain tasks or disable streaming batch dispatch");
        try (ConnectorSplitSource source = provider.streamSplits(session,
                ConnectorScanRequest.builder(handle, Collections.emptyList())
                        .filter(Optional.empty()).limit(-1L).build())) {
            Assertions.assertTrue(source.hasNext(),
                    "the first split must be dispatchable without draining all remaining byte splits");
            Assertions.assertEquals(0L, source.next().getStart());
        }
    }

    @Test
    public void schemaHistoryPlanningSkipsSnapshotChainWhenOneSchemaResolvesEverything() {
        Table table = createTable("one_schema_history", SCHEMA, PartitionSpec.unpartitioned());
        int snapshotCount = 64;
        for (int index = 0; index < snapshotCount; index++) {
            table.newAppend()
                    .appendFile(dataFile(table.spec(),
                            "s3://b/db/one_schema_history/f" + index + ".parquet",
                            128, null, null))
                    .commit();
        }
        Assertions.assertEquals(snapshotCount, table.history().size());

        FakeIcebergTable countingTable = new FakeIcebergTable(
                table.name(), table.schema(), table.spec(), table.location(), table.properties());
        countingTable.setScanTable(table);
        Assertions.assertFalse(
                IcebergScanPlanProvider.selectedHistoryRequiresMissingRequiredFieldRejection(
                        countingTable, table.schema(), Collections.singleton(1),
                        table.currentSnapshot()));
        Assertions.assertEquals(0, countingTable.getSnapshotLookupCount(),
                "ordinary scans must stop at the schema set instead of walking same-schema snapshots");

        countingTable.resetSnapshotLookupCount();
        Assertions.assertEquals(table.schema().columns(),
                IcebergScanPlanProvider.schemaForPotentialEqualityDeletes(
                        countingTable, table.newScan(), table.schema()));
        Assertions.assertEquals(0, countingTable.getSnapshotLookupCount(),
                "the equality carrier must not walk snapshots when no historical field is missing");
    }

    @Test
    public void schemaHistoryPlanningStaysBoundedWhenHistoricalRequirednessNeedsTheFence() {
        Schema oldSchema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()));
        Table table = createTable("requiredness_history", oldSchema, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/requiredness_history/old.parquet", 128, null, null)).commit();
        table.updateSchema().allowIncompatibleChanges().requireColumn("id").commit();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/requiredness_history/new.parquet", 128, null, null)).commit();

        FakeIcebergTable countingTable = new FakeIcebergTable(
                table.name(), table.schema(), table.spec(), table.location(), table.properties());
        countingTable.setScanTable(table);
        Assertions.assertTrue(
                IcebergScanPlanProvider.selectedHistoryRequiresMissingRequiredFieldRejection(
                        countingTable, table.schema(), Collections.singleton(1),
                        table.currentSnapshot()));
        Assertions.assertEquals(0, countingTable.getSnapshotLookupCount(),
                "the upgrade fence must be conservative and bounded by schema history, not snapshot count");
    }

    @Test
    public void missingRequiredFieldFenceFollowsProjection() {
        // Older files cannot contain a required field added later, and only current backends reject such a file
        // instead of reading NULL. The fence must therefore follow the projection, nested paths included.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "payload", Types.StructType.of(
                        Types.NestedField.optional(3, "existing", Types.IntegerType.get()))));
        Table table = createTable("required_projection_fence", schema, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/required_projection_fence/old.parquet", 128, null, null)).commit();
        table.updateSchema().allowIncompatibleChanges()
                .addRequiredColumn("required_added", Types.IntegerType.get())
                .addRequiredColumn("payload", "required_nested", Types.IntegerType.get())
                .commit();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/required_projection_fence/new.parquet", 128, null, null)).commit();
        Schema current = table.schema();
        int payloadId = current.findField("payload").fieldId();
        ConnectorColumnHandle payload = new IcebergColumnHandle("payload", payloadId);
        IcebergScanPlanProvider provider = providerOver(table);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "required_projection_fence");

        Assertions.assertNull(requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("id", current.findField("id").fieldId())));
        Assertions.assertEquals("Current Iceberg scan semantics", requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("required_added", current.findField("required_added").fieldId())));
        Assertions.assertNull(requiredBackendSemantics(provider, handle, payload.withProjectedFieldIds(
                ImmutableSet.of(payloadId, current.findField("payload.existing").fieldId()))));
        Assertions.assertEquals("Current Iceberg scan semantics", requiredBackendSemantics(provider, handle,
                payload.withProjectedFieldIds(ImmutableSet.of(
                        payloadId, current.findField("payload.required_nested").fieldId()))));
    }

    @Test
    public void requiredCollectionWrappersDoNotTriggerMissingRequiredFieldFence() {
        // A list element or a map key/value has no value of its own without its collection, so a required wrapper
        // missing from an older schema never needs the fence; a required struct field inside the element does.
        Types.NestedField existing = Types.NestedField.optional(32, "existing", Types.IntegerType.get());
        Schema historicalSchema = new Schema(0, Arrays.asList(
                Types.NestedField.optional(10, "items", Types.ListType.ofOptional(90, Types.IntegerType.get())),
                Types.NestedField.optional(20, "entries", Types.MapType.ofOptional(
                        91, 92, Types.StringType.get(), Types.IntegerType.get())),
                Types.NestedField.optional(30, "struct_items", Types.ListType.ofOptional(
                        31, Types.StructType.of(existing)))));
        Schema scanSchema = new Schema(1, Arrays.asList(
                Types.NestedField.optional(10, "items", Types.ListType.ofRequired(11, Types.IntegerType.get())),
                Types.NestedField.optional(20, "entries", Types.MapType.ofRequired(
                        21, 22, Types.StringType.get(), Types.IntegerType.get())),
                Types.NestedField.optional(30, "struct_items", Types.ListType.ofOptional(
                        31, Types.StructType.of(existing,
                                Types.NestedField.required(33, "required_nested", Types.IntegerType.get()))))));
        Table snapshotTable = createTable("required_collection_wrappers", SCHEMA, PartitionSpec.unpartitioned());
        snapshotTable.newAppend().appendFile(dataFile(snapshotTable.spec(),
                "s3://b/db/required_collection_wrappers/f1.parquet", 128, null, null)).commit();
        Table table = tableWithSchemas(snapshotTable, historicalSchema, scanSchema);
        Snapshot snapshot = snapshotTable.currentSnapshot();
        ConnectorColumnHandle structItems = new IcebergColumnHandle("struct_items", 30);

        Assertions.assertFalse(IcebergScanPlanProvider.selectedHistoryRequiresMissingRequiredFieldRejection(
                table, scanSchema, IcebergScanPlanProvider.projectedFieldIds(scanSchema, Arrays.asList(
                        new IcebergColumnHandle("items", 10), new IcebergColumnHandle("entries", 20))),
                snapshot));
        // The access path struct_items.*.existing selects the element's child without the element wrapper ID.
        Assertions.assertFalse(IcebergScanPlanProvider.selectedHistoryRequiresMissingRequiredFieldRejection(
                table, scanSchema, IcebergScanPlanProvider.projectedFieldIds(scanSchema, Collections.singletonList(
                        structItems.withProjectedFieldIds(ImmutableSet.of(30, 32)))),
                snapshot));
        Assertions.assertTrue(IcebergScanPlanProvider.selectedHistoryRequiresMissingRequiredFieldRejection(
                table, scanSchema, IcebergScanPlanProvider.projectedFieldIds(scanSchema, Collections.singletonList(
                        structItems.withProjectedFieldIds(ImmutableSet.of(30, 33)))),
                snapshot));
    }

    @Test
    public void missingRequiredFieldFenceCoversSchemaOnlyTarget() {
        // A schema-only change has no snapshot of its own, so every selected file predates the required field it
        // adds; projecting that field still needs the fence.
        Table table = createTable("schema_only_required", new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get())), PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/schema_only_required/f1.parquet", 128, null, null)).commit();
        table.updateSchema().allowIncompatibleChanges()
                .addRequiredColumn("required_value", Types.IntegerType.get()).commit();
        Assertions.assertNotEquals(table.schema().schemaId(), table.currentSnapshot().schemaId(),
                "the selected snapshot must predate the scanned schema");
        IcebergScanPlanProvider provider = providerOver(table);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "schema_only_required");

        Assertions.assertEquals("Current Iceberg scan semantics", requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("required_value", table.schema().findField("required_value").fieldId())));
        Assertions.assertNull(requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("id", table.schema().findField("id").fieldId())));
    }

    @Test
    public void missingRequiredFieldFenceCoversCherryPickedSourceAncestry() {
        // A cherry-picked snapshot has no parent on the target branch, but its files come from a source branch
        // whose ancestors were written before the required field existed; projecting that field needs the fence.
        Table table = createTable("cherry_picked_required", new Schema(
                Types.NestedField.required(1, "id", Types.LongType.get())), PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/cherry_picked_required/old.parquet", 128, null, null)).toBranch("audit").commit();
        table.updateSchema().allowIncompatibleChanges()
                .addRequiredColumn("required_value", Types.IntegerType.get()).commit();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/cherry_picked_required/new.parquet", 128, null, null)).toBranch("audit").commit();
        long sourceSnapshotId = table.refs().get("audit").snapshotId();
        table.manageSnapshots().cherrypick(sourceSnapshotId).commit();
        Snapshot target = table.currentSnapshot();
        Assertions.assertNull(target.parentId(), "the target branch must have no snapshot before the picked one");
        Assertions.assertEquals(String.valueOf(sourceSnapshotId),
                target.summary().get(SnapshotSummary.SOURCE_SNAPSHOT_ID_PROP));
        IcebergScanPlanProvider provider = providerOver(table);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "cherry_picked_required");

        Assertions.assertEquals("Current Iceberg scan semantics", requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("required_value", table.schema().findField("required_value").fieldId())));
        Assertions.assertNull(requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("id", table.schema().findField("id").fieldId())));
    }

    @Test
    public void nestedInitialDefaultRequiresCurrentBackendSemanticsOnlyWhenProjected() {
        // Older backends cannot materialize an initial default below the top level. The fence follows the
        // projected subtree: a top-level scalar default and a struct path that skips the defaulted child stay
        // schedulable on every backend.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "payload", Types.StructType.of(
                        Types.NestedField.optional(3, "existing", Types.IntegerType.get()))));
        Table table = createTable("nested_default_fence", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/nested_default_fence/f1.parquet", 1024, null, null)).commit();
        table.updateSchema()
                .addColumn("scalar", Types.IntegerType.get(), Literal.of(5))
                .addColumn("payload", "added", Types.IntegerType.get(), Literal.of(7))
                .commit();
        Schema current = table.schema();
        int payloadId = current.findField("payload").fieldId();
        ConnectorColumnHandle payload = new IcebergColumnHandle("payload", payloadId);
        IcebergScanPlanProvider provider = providerOver(table);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "nested_default_fence");

        Assertions.assertNull(requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("scalar", current.findField("scalar").fieldId())));
        Assertions.assertEquals("Current Iceberg scan semantics",
                requiredBackendSemantics(provider, handle, payload));
        Assertions.assertNull(requiredBackendSemantics(provider, handle, payload.withProjectedFieldIds(
                ImmutableSet.of(payloadId, current.findField("payload.existing").fieldId()))));
        Assertions.assertEquals("Current Iceberg scan semantics", requiredBackendSemantics(provider, handle,
                payload.withProjectedFieldIds(ImmutableSet.of(
                        payloadId, current.findField("payload.added").fieldId()))));
    }

    @Test
    public void nestedInitialDefaultLeavesSmoothUpgradeRejectionToTheEngine() {
        // The connector plans the scan and only names the semantics it needs. The engine then refuses to schedule
        // it with "Current Iceberg scan semantics are unavailable while backend <id> is a smooth upgrade source".
        Schema schema = new Schema(Types.NestedField.optional(1, "payload", Types.StructType.of(
                Types.NestedField.optional(2, "existing", Types.IntegerType.get()))));
        Table table = createTable("nested_default_engine_fence", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/nested_default_engine_fence/f1.parquet", 1024, null, null)).commit();
        table.updateSchema().addColumn("payload", "added", Types.IntegerType.get(), Literal.of(5)).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("enable_file_scanner_v2", "true"));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "nested_default_engine_fence");
        List<ConnectorColumnHandle> columns = Collections.singletonList(
                new IcebergColumnHandle("payload", table.schema().findField("payload").fieldId()));

        Assertions.assertEquals(1,
                provider.planScan(session, ConnectorScanRequest.builder(handle, columns).build()).size());
        Assertions.assertEquals("Current Iceberg scan semantics",
                provider.getScanNodeProperties(session, handle, columns, Optional.empty())
                        .get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
    }

    @Test
    public void nameMappingAliasCollisionRequiresCurrentBackendSemanticsOnlyWhenProjected() {
        // When a name-mapping alias equals a sibling's current name, older backends may bind the wrong physical
        // column of an ID-less file. The fence applies when a colliding field is projected and spares the rest.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "root", Types.StructType.of(
                        Types.NestedField.optional(3, "renamed_payload",
                                Types.ListType.ofOptional(4, Types.IntegerType.get())),
                        Types.NestedField.optional(5, "payload", Types.MapType.ofOptional(
                                6, 7, Types.StringType.get(), Types.IntegerType.get())),
                        Types.NestedField.optional(8, "safe", Types.IntegerType.get()))));
        Table table = createTable("name_alias_collision", schema, PartitionSpec.unpartitioned());
        Schema current = table.schema();
        int rootId = current.findField("root").fieldId();
        int renamedPayloadId = current.findField("root.renamed_payload").fieldId();
        int payloadId = current.findField("root.payload").fieldId();
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/name_alias_collision/f1.parquet", 1024, null, null)).commit();
        // Mapped names are unique per level, so the collision is the renamed field's old name that the newer,
        // unmapped sibling now uses as its current name.
        table.updateProperties().set(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(
                NameMapping.of(MappedField.of(rootId, "root", MappedFields.of(
                        MappedField.of(renamedPayloadId, Arrays.asList("payload", "renamed_payload"))))))).commit();
        ConnectorColumnHandle root = new IcebergColumnHandle("root", rootId);
        IcebergScanPlanProvider provider = providerOver(table);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "name_alias_collision");

        Assertions.assertNull(requiredBackendSemantics(provider, handle,
                new IcebergColumnHandle("id", current.findField("id").fieldId())));
        Assertions.assertEquals("Current Iceberg scan semantics",
                requiredBackendSemantics(provider, handle, root));
        Assertions.assertNull(requiredBackendSemantics(provider, handle, root.withProjectedFieldIds(
                ImmutableSet.of(rootId, current.findField("root.safe").fieldId()))));
        Assertions.assertEquals("Current Iceberg scan semantics", requiredBackendSemantics(provider, handle,
                root.withProjectedFieldIds(ImmutableSet.of(rootId, renamedPayloadId))));

        // An alias that no sibling currently uses as its name is not a collision.
        table.updateProperties().set(TableProperties.DEFAULT_NAME_MAPPING, NameMappingParser.toJson(
                NameMapping.of(MappedField.of(rootId, "root", MappedFields.of(
                        MappedField.of(renamedPayloadId, Arrays.asList("legacy_payload", "renamed_payload")),
                        MappedField.of(payloadId, "payload")))))).commit();
        Assertions.assertNull(requiredBackendSemantics(provider, handle, root));
    }

    @Test
    public void getScanNodePropertiesEmitsSchemaEvolutionDictForPartitionedTableToo() {
        // The dict is emitted alongside path_partition_keys (it is unconditional, like legacy
        // createScanRangeLocations). MUTATION: gating the dict on unpartitioned -> absent here -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "p", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = createTable("pt", schema, spec);
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "pt"), Collections.emptyList(), Optional.empty());

        Assertions.assertTrue(props.containsKey("iceberg.schema_evolution"));
        Assertions.assertEquals("p", props.get("path_partition_keys"));
    }

    // --- T06 [D-065]: getScanNodeProperties sys-handle guard (skip dict + path_partition_keys) ---

    @Test
    public void getScanNodePropertiesForUnpinnedSysHandleSkipsDictAndPathKeysWithoutThrowing() {
        // [D-065] A system-table handle ($snapshots/$files/...) must NOT take the base-table props path:
        // its requested columns are METADATA columns (committed_at/snapshot_id/...) absent from the base
        // data schema, so building the field-id dict from the base schema throws "requested column not
        // found" (IcebergSchemaUtils.buildCurrentSchema). The metadata-table schema travels inside the
        // serialized JNI split (planSystemTableScan), so BE needs neither the dict nor base
        // path_partition_keys. MUTATION: removing the isSystemTable() guard -> the no-pin else branch
        // throws here -> red.
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        // Requested columns are metadata-table columns, NOT present in the base (id, p) schema.
        List<ConnectorColumnHandle> metaColumns = Arrays.asList(
                new IcebergColumnHandle("committed_at", 1),
                new IcebergColumnHandle("snapshot_id", 2));

        Map<String, String> props = provider.getScanNodeProperties(
                null, IcebergTableHandle.forSystemTable("db1", "pt", "snapshots", -1L, null, -1L),
                metaColumns, Optional.empty());

        Assertions.assertFalse(props.containsKey("iceberg.schema_evolution"),
                "a sys handle must not emit the field-id schema-evolution dict (BE sys JNI reader ignores it; "
                        + "building it from the base schema + meta columns throws)");
        Assertions.assertFalse(props.containsKey("path_partition_keys"),
                "a sys (metadata) table is not base-spec partitioned -> no path_partition_keys");
        Assertions.assertEquals("jni", props.get("file_format_type"),
                "sys scan still flows through the JNI path");
    }

    @Test
    public void getScanNodePropertiesForPinnedSysHandleSkipsDict() {
        // A sys handle RETAINS its time-travel pin (forSystemTable), so without the guard the dict branch
        // takes the hasSnapshotPin() path and silently builds a BASE-schema dict (no throw, but wrong/
        // meaningless for a metadata scan). The guard must suppress it for the pinned case too.
        // MUTATION: guarding only the unpinned branch -> the pinned base-schema dict leaks here -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, IcebergTableHandle.forSystemTable("db1", "t1", "files", s1, null, -1L),
                Collections.emptyList(), Optional.empty());

        Assertions.assertFalse(props.containsKey("iceberg.schema_evolution"),
                "a pinned sys handle must also skip the schema-evolution dict (a base-schema dict is wrong "
                        + "for a metadata scan)");
        Assertions.assertEquals("jni", props.get("file_format_type"));
    }

    @Test
    public void getScanNodePropertiesForSysHandleStillEmitsLocationCreds() {
        // T07 gap-fill: both existing sys getScanNodeProperties tests run context==null, so the location.*
        // credential blocks (which sit OUTSIDE the two if(!systemTable) skips, D-065) never execute -> cred
        // SURVIVAL for a sys handle is never positively asserted. BE still needs creds to read the metadata
        // files (legacy IcebergScanNode.getLocationProperties has no isSystemTable branch). MUTATION: folding
        // the location.* blocks inside if(!systemTable) (a plausible "tidy-up") strips creds from sys
        // metadata scans -> BE 403 -> every existing test stays green, this one -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        RecordingConnectorContext context = new RecordingConnectorContext();
        Map<String, String> beStatic = new HashMap<>();
        beStatic.put("AWS_ACCESS_KEY", "ak");
        beStatic.put("AWS_SECRET_KEY", "sk");
        context.storageProperties = Collections.singletonList(fakeBackendStorage(beStatic));
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);
        // Requested columns are metadata columns absent from the base schema (the dict-throw trap).
        List<ConnectorColumnHandle> metaColumns = Arrays.asList(
                new IcebergColumnHandle("committed_at", 1),
                new IcebergColumnHandle("snapshot_id", 2));

        Map<String, String> props = provider.getScanNodeProperties(
                null, IcebergTableHandle.forSystemTable("db1", "t1", "snapshots", -1L, null, -1L),
                metaColumns, Optional.empty());

        Assertions.assertEquals("ak", props.get("location.AWS_ACCESS_KEY"),
                "a sys handle must still emit location.* creds (BE reads the metadata files; legacy parity)");
        Assertions.assertEquals("sk", props.get("location.AWS_SECRET_KEY"));
        Assertions.assertFalse(props.containsKey("iceberg.schema_evolution"), "sys still skips the dict");
        Assertions.assertFalse(props.containsKey("path_partition_keys"), "sys still skips path_partition_keys");
        Assertions.assertEquals("jni", props.get("file_format_type"));
    }

    @Test
    public void planSystemTableScanProjectsRequestedColumnsExcludingReadableMetrics() {
        // WHY (regression — External Regression build 1000131, test_iceberg_system_table_projection): a
        // $data_files/$files sys scan MUST be projected to only the requested columns. Without the
        // scan.select(...) projection in doPlanSystemTableScan the iceberg SDK materialises EVERY metadata
        // column per row — including readable_metrics, whose bound conversion
        // (MetricsUtil.readableMetricsStruct -> Conversions.fromByteBuffer) throws BufferUnderflowException on
        // complex/boolean bound columns — even when the query selects only a scalar such as file_size_in_bytes.
        // The projected schema travels INSIDE the serialized FileScanTask that BE's IcebergSysTableJniScanner
        // deserializes and iterates (asDataTask().rows()). MUTATION: dropping scan.select(projectedColumns) in
        // doPlanSystemTableScan -> readable_metrics stays in the task schema -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "data_files", -1L, null, -1L),
                        Collections.singletonList(new IcebergColumnHandle("file_size_in_bytes", 1)))
                .build());

        Assertions.assertEquals(1, ranges.size(), "one data file -> one metadata split");
        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(
                ((IcebergScanRange) ranges.get(0)).getSerializedSplit());
        Assertions.assertNotNull(task.schema().findField("file_size_in_bytes"),
                "the requested column must survive in the projected task schema");
        Assertions.assertNull(task.schema().findField("readable_metrics"),
                "readable_metrics must NOT be in the projected task schema: its bound conversion "
                        + "BufferUnderflows on complex/boolean bound columns when materialised unrequested");
    }

    @Test
    public void planSystemTableScanKeepsSplitOffsetsWithTheirFileSizeDependency() throws Exception {
        List<Long> offsets = Arrays.asList(4L, 2048L);
        for (PartitionSpec spec : Arrays.asList(PartitionSpec.unpartitioned(),
                PartitionSpec.builderFor(SCHEMA).identity("id").build())) {
            Table table = createTable("t1", SCHEMA, spec);
            table.newAppend().appendFile(dataFile(table.spec(), "data.parquet", 4096, offsets,
                    spec.isPartitioned() ? "id=1" : null)).commit();
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
            for (String type : Arrays.asList("files", "data_files", "all_files", "all_data_files")) {
                for (List<String> names : Arrays.asList(Collections.singletonList("split_offsets"),
                        Arrays.asList("content", "split_offsets"), Arrays.asList("split_offsets", "content"),
                        Arrays.asList("split_offsets", "file_size_in_bytes"),
                        Arrays.asList("file_size_in_bytes", "split_offsets"))) {
                    List<ConnectorColumnHandle> columns = names.stream()
                            .map(name -> (ConnectorColumnHandle) new IcebergColumnHandle(name, 1))
                            .collect(Collectors.toList());
                    List<ConnectorScanRange> ranges = provider.planScan(null, ConnectorScanRequest.builder(
                            IcebergTableHandle.forSystemTable("db1", "t1", type, -1L, null, -1L), columns).build());
                    int rowCount = 0;
                    for (ConnectorScanRange range : ranges) {
                        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(
                                ((IcebergScanRange) range).getSerializedSplit());
                        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
                            for (StructLike row : rows) {
                                Assertions.assertEquals(offsets, row.get(names.indexOf("split_offsets"), List.class),
                                        type + " " + names);
                                if (names.contains("content")) {
                                    Assertions.assertEquals(0, row.get(names.indexOf("content"), Integer.class));
                                }
                                if (names.contains("file_size_in_bytes")) {
                                    Assertions.assertEquals(4096L,
                                            row.get(names.indexOf("file_size_in_bytes"), Long.class));
                                }
                                rowCount++;
                            }
                        }
                        Assertions.assertNull(task.schema().findField("readable_metrics"));
                    }
                    Assertions.assertEquals(1, rowCount);
                }
            }
        }
    }

    @Test
    public void planSystemTableScanProjectionPreservesRequestedColumnOrderForPositionalBeRead() throws Exception {
        // WHY (regression — External Regression build 1000283): BE's IcebergSysTableJniScanner reads the
        // projected metadata rows POSITIONALLY (row.get(i) for i in 0..required_fields-1), relying on the i-th
        // projected row field being the i-th BE-requested column. doPlanSystemTableScan can break that in two
        // ways, both pinned here for a $snapshots scan whose requested order DIFFERS from table order:
        //   1. For a metadata table whose rows() is a StructProjection ($snapshots/$refs/$history), task.schema()
        //      stays the FULL schema while the row is narrowed. row.size() below == the requested count proves
        //      the row is narrow, so a full-schema ordinal (e.g. operation at ordinal 3) would overrun it — that
        //      was the ArrayIndexOutOfBoundsException. BE MUST read positionally, not by scanTask.schema() index.
        //   2. scan.select(names) re-emits the projection in TABLE order (ids -> Set -> TypeUtil.project), so
        //      row.get(0) would be snapshot_id, not operation. scan.project(orderedSchema) preserves the
        //      requested order. MUTATION: swapping scan.project(...) back to scan.select(...) -> row.get(0) is
        //      the snapshot_id, not "append" -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // $snapshots table order is committed_at, snapshot_id, parent_id, operation, ...; request operation
        // BEFORE snapshot_id so a table-order projection would visibly disagree with the requested order.
        List<ConnectorColumnHandle> columns = Arrays.asList(
                new IcebergColumnHandle("operation", 4),
                new IcebergColumnHandle("snapshot_id", 2));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "snapshots", -1L, null, -1L),
                        columns)
                .build());

        Assertions.assertEquals(1, ranges.size(), "one commit -> one $snapshots metadata split");
        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(
                ((IcebergScanRange) ranges.get(0)).getSerializedSplit());
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
            Iterator<StructLike> it = rows.iterator();
            Assertions.assertTrue(it.hasNext(), "the $snapshots table must have one row");
            StructLike row = it.next();
            Assertions.assertEquals(2, row.size(),
                    "the row must be narrowed to the 2 requested columns, so BE's positional read stays in "
                            + "bounds (a full-schema ordinal would overrun it -- the build 1000283 AIOOBE)");
            Assertions.assertEquals("append", row.get(0, Object.class).toString(),
                    "field 0 must be the 1st REQUESTED column (operation), NOT the table-order column: "
                            + "scan.project preserves request order, scan.select would reorder to table order");
            Assertions.assertEquals(snapshotId, ((Number) row.get(1, Object.class)).longValue(),
                    "field 1 must be the 2nd requested column (snapshot_id)");
        }
    }

    // ---------------------------------------------------------------------
    // $position_deletes (upstream #65135 port): the ONE sys table BE reads with a native reader
    // ---------------------------------------------------------------------

    private static Table tableWithPositionDelete(DeleteFile deleteFile) {
        return tableWithPositionDelete(deleteFile, Collections.emptyMap());
    }

    /** Deletion vectors are a v3 feature — a DV commit on a v2 table is rejected by the SDK. */
    private static Table tableWithPositionDeleteV3(DeleteFile deleteFile) {
        return tableWithPositionDelete(deleteFile, Collections.singletonMap("format-version", "3"));
    }

    private static Table tableWithPositionDelete(DeleteFile deleteFile, Map<String, String> props) {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(), props);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 512, null, null))
                .commit();
        table.newRowDelta().addDeletes(deleteFile).commit();
        return table;
    }

    private static TFileRangeDesc positionDeleteRangeDesc(List<ConnectorScanRange> ranges) {
        Assertions.assertEquals(1, ranges.size(), "one delete file -> exactly one range");
        TFileRangeDesc rangeDesc = new TFileRangeDesc();
        rangeDesc.setPath(ranges.get(0).getPath().orElse(null));
        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        ((IcebergScanRange) ranges.get(0)).populateRangeParams(formatDesc, rangeDesc);
        rangeDesc.setTableFormatParams(formatDesc);
        return rangeDesc;
    }

    private static List<ConnectorScanRange> planEncryptedPositionDeletes(Table table) {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext());
            return provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                    ConnectorScanRequest.builder(IcebergTableHandle.forSystemTable(
                            "db1", "t1", "position_deletes", -1L, null, -1L), List.of())
                            .backendCapabilities(Collections.singleton("native-avro-reader")).build());
        }
    }

    private static List<ConnectorScanRange> planPositionDeletes(Table table, List<ConnectorColumnHandle> cols) {
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        return provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "position_deletes", -1L, null, -1L),
                        cols)
                .backendCapabilities(Collections.singleton("native-avro-reader")).build());
    }

    @Test
    public void positionDeletesMissingManifestListHasStableTableError() {
        DeleteFile deleteFile = FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofPositionDeletes()
                .withPath("s3://b/db/t1/pos-delete.parquet")
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .build();
        Table table = createPersistedTable(
                "missing_position_delete_manifest", SCHEMA, PartitionSpec.unpartitioned(), Collections.emptyMap());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 512, null, null))
                .commit();
        table.newRowDelta().addDeletes(deleteFile).commit();
        table.io().deleteFile(table.currentSnapshot().manifestListLocation());
        // Iceberg 1.11 caches parsed manifests on Snapshot; reload from metadata to exercise the missing file.
        Table reloaded = reloadPersistedTable(table);

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> planPositionDeletes(reloaded, Collections.emptyList()));
        Assertions.assertTrue(ex.getMessage().contains(
                "Metadata not found in metadata location for table db1.t1"), ex.getMessage());
    }

    @Test
    public void planScanPositionDeletesEmitsNativeRangeMatchingTheBeRoutingContract() {
        // WHY: this is THE contract. BE routes a range into iceberg_position_delete_sys_table_reader iff
        // table_format_type=="iceberg" AND the TOP-LEVEL iceberg_params.content is 1 or 3 AND the range
        // format_type is PARQUET/ORC (file_scanner.cpp:103-113). Miss any one and the range silently falls
        // back to the ordinary iceberg reader, which parses the delete file AS A DATA FILE — wrong rows, no
        // error. It also asserts delete_files.size()==1, which BE DCHECKs (reader :179).
        // MUTATION: not setting the top-level content (only the delete-file one) -> BE misroutes -> red;
        // leaving the range on the FORMAT_JNI default -> red; emitting serialized_split (the other sys
        // tables' shape) -> red; emitting 2+ delete descriptors -> red.
        Table table = tableWithPositionDelete(
                positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null));

        TFileRangeDesc rangeDesc = positionDeleteRangeDesc(planPositionDeletes(table, Collections.emptyList()));
        TIcebergFileDesc fileDesc = rangeDesc.getTableFormatParams().getIcebergParams();

        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, rangeDesc.getFormatType(),
                "a native position-delete range must NOT stay on the FORMAT_JNI default");
        Assertions.assertTrue(fileDesc.isSetContent(), "top-level content is BE's sole routing key");
        Assertions.assertEquals(1, fileDesc.getContent(), "1 = POSITION_DELETES");
        Assertions.assertFalse(fileDesc.isSetSerializedSplit(),
                "the native path must not emit the JNI serialized_split");
        Assertions.assertEquals(-1L, rangeDesc.getTableFormatParams().getTableLevelRowCount());
        Assertions.assertEquals(1, fileDesc.getDeleteFilesSize(),
                "BE asserts exactly one delete descriptor");
        TIcebergDeleteFileDesc deleteDesc = fileDesc.getDeleteFiles().get(0);
        Assertions.assertEquals(1, deleteDesc.getContent(), "the delete descriptor's content must agree");
        Assertions.assertEquals("s3://b/db/t1/pos.parquet", deleteDesc.getOriginalPath(),
                "original_path is the RAW delete-file path (the delete_file_path output column)");
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, deleteDesc.getFileFormat());
        // A path-parsed "partition" key would collide with the metadata table's own `partition` slot.
        Assertions.assertFalse(rangeDesc.isSetColumnsFromPath(), "columns-from-path must be unset");
        Assertions.assertFalse(rangeDesc.isSetColumnsFromPathKeys());
    }

    @Test
    public void planScanPositionDeletesDeletionVectorEmitsContent3AndBlobLocation() {
        // WHY: a V3 deletion vector is a puffin blob, and BE distinguishes it from a plain position-delete
        // file by content==3 ALONE — never by file format, which is why a DV still travels as FORMAT_PARQUET
        // (legacy getNativePositionDeleteFileFormat). BE then expands one output row per set bit, reading the
        // blob at content_offset/content_size_in_bytes and reporting file_path = referenced_data_file_path;
        // without those three fields it cannot materialize a single row.
        // MUTATION: mapping PUFFIN to a "FORMAT_PUFFIN"/JNI instead of FORMAT_PARQUET -> red; emitting
        // content=1 for a DV -> BE runs the parquet position-delete branch on a puffin file -> red;
        // dropping referenced_data_file_path/offset/size -> red.
        Table table = tableWithPositionDeleteV3(deletionVectorFile("s3://b/db/t1/dv.puffin", 4L, 40L));

        TFileRangeDesc rangeDesc = positionDeleteRangeDesc(planPositionDeletes(table, Collections.emptyList()));
        TIcebergFileDesc fileDesc = rangeDesc.getTableFormatParams().getIcebergParams();

        Assertions.assertEquals(3, fileDesc.getContent(), "3 = DELETION_VECTOR (top-level routing)");
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, rangeDesc.getFormatType(),
                "a puffin DV still travels as FORMAT_PARQUET; BE keys on content, not format");
        TIcebergDeleteFileDesc deleteDesc = fileDesc.getDeleteFiles().get(0);
        Assertions.assertEquals(3, deleteDesc.getContent());
        Assertions.assertEquals("s3://b/db/t1/f1.parquet", deleteDesc.getReferencedDataFilePath(),
                "BE reports file_path from the referenced data file for DV rows");
        Assertions.assertEquals(4L, deleteDesc.getContentOffset());
        Assertions.assertEquals(40L, deleteDesc.getContentSizeInBytes());
    }

    @Test
    public void positionDeleteAvroSplitCountIsBoundedIncludingStoredOffsets() {
        long mb = 1024L * 1024L;
        List<Long> storedOffsets = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            storedOffsets.add(64L + i * 64 * mb);
        }
        for (List<Long> offsets : Arrays.asList(Collections.<Long>emptyList(), storedOffsets)) {
            FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                    .ofPositionDeletes().withPath("s3://b/db/t1/bounded-pos.avro").withFormat(FileFormat.AVRO)
                    .withFileSizeInBytes(1024 * mb).withRecordCount(100);
            if (!offsets.isEmpty()) {
                builder.withSplitOffsets(offsets);
            }
            Table table = tableWithPositionDelete(builder.build());
            for (long target : new long[] {64 * mb, 2048 * mb}) {
                IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                        IcebergCatalogProperties.of(Map.of()), opsReturning(table));
                ConnectorSession session = new FakeScanSession("UTC", Map.of("file_split_size", "" + target));
                ConnectorScanRequest request = ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "position_deletes", -1L, null, -1L),
                        Collections.emptyList()).backendCapabilities(Collections.singleton("native-avro-reader")).build();
                Assertions.assertEquals(-1, provider.streamingSplitEstimate(
                        session, request.getTableHandle(), Optional.empty(), false));
                List<ConnectorScanRange> ranges = provider.planScan(session, request);
                Assertions.assertTrue(ranges.size() >= 1 && ranges.size() <= 2,
                        "Avro metadata delete scans must share the data-file prefix traversal limit");
                long end = 0;
                for (ConnectorScanRange range : ranges) {
                    Assertions.assertEquals(end, range.getStart());
                    end += range.getLength();
                    TFileRangeDesc descriptor = new TFileRangeDesc();
                    TTableFormatFileDesc format = new TTableFormatFileDesc();
                    ((IcebergScanRange) range).populateRangeParams(format, descriptor);
                    Assertions.assertEquals(TFileFormatType.FORMAT_AVRO, descriptor.getFormatType());
                }
                Assertions.assertEquals(1024 * mb, end);
                Assertions.assertEquals(offsets.isEmpty() && target < 1024 * mb ? 2 : 1, ranges.size());
            }
        }
    }

    @Test
    public void positionDeleteParquetRetainsOffsetBasedSplits() {
        long mb = 1024L * 1024L;
        List<Long> offsets = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            offsets.add(64L + i * 64 * mb);
        }
        Table table = tableWithPositionDelete(FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofPositionDeletes().withPath("s3://b/db/t1/offset-pos.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(1024 * mb).withRecordCount(100).withSplitOffsets(offsets).build());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Map.of()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(
                new FakeScanSession("UTC", Map.of("file_split_size", "" + 2048 * mb)),
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "position_deletes", -1L, null, -1L),
                        Collections.emptyList()).build());
        Assertions.assertEquals(16, ranges.size());
    }

    @Test
    public void planScanPositionDeletesPreservesAvroFileFormat() {
        Table table = tableWithPositionDelete(
                positionDeleteFile("s3://b/db/t1/pos.avro", FileFormat.AVRO, null, null));
        TFileRangeDesc range = positionDeleteRangeDesc(planPositionDeletes(table, Collections.emptyList()));
        Assertions.assertEquals(TFileFormatType.FORMAT_AVRO, range.getFormatType());
        Assertions.assertEquals(TFileFormatType.FORMAT_AVRO,
                range.getTableFormatParams().getIcebergParams().getDeleteFiles().get(0).getFileFormat());
    }

    @Test
    public void getScanNodePropertiesForPositionDeletesSysHandleEmitsDict() {
        // WHY (D-065 narrowed): every OTHER sys table rides the JNI serialized-split path, where the
        // metadata-table schema travels inside the serialized FileScanTask — so the field-id dict is
        // correctly skipped. $position_deletes has no serialized task: the native reader resolves the `row`
        // column through params.history_schema_info. Without the dict, name matching can misread renamed
        // columns under schema evolution. The dict must also be built from the
        // METADATA table's own schema — feeding the base schema keyed off meta columns is exactly what makes
        // IcebergSchemaUtils throw "requested column not found".
        // MUTATION: widening the guard back to `if (!systemTable)` -> no dict -> red.
        Table table = tableWithPositionDelete(
                positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        // Metadata-table columns, absent from the base (id, name) schema — the dict-throw trap.
        List<ConnectorColumnHandle> metaColumns = Arrays.asList(
                new IcebergColumnHandle("file_path", 1),
                new IcebergColumnHandle("pos", 2));

        Map<String, String> props = provider.getScanNodeProperties(
                null, IcebergTableHandle.forSystemTable("db1", "t1", "position_deletes", -1L, null, -1L),
                metaColumns, Optional.empty());

        Assertions.assertTrue(props.containsKey("iceberg.schema_evolution"),
                "position_deletes reads natively and needs the field-id dict to resolve `row`");
        Assertions.assertFalse(props.containsKey(
                        ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS),
                "metadata-only projections do not depend on position_deletes.row semantics");
        Assertions.assertFalse(props.containsKey("path_partition_keys"),
                "a metadata table is still not base-spec partitioned -> no path_partition_keys");
    }

    @Test
    public void jniSystemTableNeedsNoRollingUpgradeFence() {
        Table table = createTable("sys_upgrade", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = providerOver(table);

        Map<String, String> props = provider.getScanNodeProperties(
                null, IcebergTableHandle.forSystemTable("db1", "sys_upgrade", "snapshots", -1L, null, -1L),
                Collections.emptyList(), Optional.empty());

        Assertions.assertFalse(props.containsKey(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
    }

    @Test
    public void getScanNodePropertiesForPositionDeletesRowRequiresCurrentBackendSemantics() {
        Table table = tableWithPositionDelete(
                positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null));
        // The helper follows the active catalog-property wrapper while this test stays focused on scan semantics.
        IcebergScanPlanProvider provider = providerOver(table);

        Map<String, String> props = provider.getScanNodeProperties(
                null, IcebergTableHandle.forSystemTable("db1", "t1", "position_deletes", -1L, null, -1L),
                Collections.singletonList(new IcebergColumnHandle("row", 3)), Optional.empty());

        Assertions.assertTrue(props.containsKey(
                        ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS),
                "projecting position_deletes.row depends on current nested-default semantics");
    }

    @Test
    public void getScanNodePropertiesForPositionDeletesLoadsTheBaseTableOnlyOnce() {
        // WHY: the dict branch needs the METADATA table, and the obvious way to get one is resolveSysTable().
        // That helper carries NO auth wrap on purpose — its javadoc pins that its sole caller
        // (planSystemTableScan) owns the executeAuthenticated scope. getScanNodeProperties has no such scope,
        // so calling it here would issue an UNAUTHENTICATED loadTable and fail a kerberized catalog at plan
        // time (and pay a second round-trip). Building the metadata table from the base table this method
        // already resolved — a pure local construction — avoids both. Counting loads is the observable proxy:
        // a second load here means resolveSysTable (or any other fresh resolve) crept back in.
        // MUTATION: reverting to resolveSysTable(session, iceHandle) -> loadCount 2 -> red.
        Table table = tableWithPositionDelete(
                positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null));
        RecordingIcebergCatalogOps ops = opsReturning(table);
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops);

        Map<String, String> props = provider.getScanNodeProperties(
                null, IcebergTableHandle.forSystemTable("db1", "t1", "position_deletes", -1L, null, -1L),
                Collections.singletonList(new IcebergColumnHandle("row", 1)), Optional.empty());

        Assertions.assertTrue(props.containsKey("iceberg.schema_evolution"), "the dict must still be emitted");
        Assertions.assertEquals(1, Collections.frequency(ops.log, "loadTable:db1.t1"),
                "the base table must be loaded exactly once (no unauthenticated second resolve)");
    }

    // --- T07: MVCC / time-travel scan-time pin + Option-A field-id dict ---

    @Test
    public void planScanPinnedToOlderSnapshotReadsOnlyThatSnapshotsFiles() {
        // S1 appends f1; S2 appends f2 (appends accumulate, so S2 sees both). A pin to S1 must read ONLY f1
        // (legacy createTableScan -> scan.useSnapshot(id)). MUTATION: ignoring the pin (reading latest) -> 2
        // ranges -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        long schemaIdS1 = table.currentSnapshot().schemaId();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> latest = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());
        Assertions.assertEquals(2, latest.size());

        List<ConnectorScanRange> pinned = provider.planScan(null,
                ConnectorScanRequest.builder(
                        new IcebergTableHandle("db1", "t1").withSnapshot(s1, null, schemaIdS1),
                        Collections.emptyList())
                .build());
        Assertions.assertEquals(1, pinned.size());
        Assertions.assertTrue(pinned.get(0).getPath().get().endsWith("f1.parquet"));
    }

    @Test
    public void planScanHistoricalPredicateSurvivesColumnRename() throws IOException {
        assertHistoricalPredicatePlansAfterSchemaEvolution(false, false);
    }

    @Test
    public void planScanHistoricalPredicateSurvivesColumnDrop() throws IOException {
        assertHistoricalPredicatePlansAfterSchemaEvolution(true, false);
    }

    @Test
    public void historicalPlanningIgnoresUnusedConflictingPartitionSpecs() throws IOException {
        assertHistoricalPredicatePlansAfterSchemaEvolution(false, true);
    }

    @Test
    public void historicalSchemaScanReportsToTheTableMetricsReporter() throws IOException {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                Types.NestedField.optional(2, "y", Types.IntegerType.get()));
        Table table = createTable("historical_metrics_reporter", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newFastAppend().appendFile(dataFile(table.spec(), "s3://b/db/historical.parquet",
                1024, null, null)).commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        int schemaId = table.currentSnapshot().schemaId();
        table.updateSchema().renameColumn("x", "renamed_x").commit();
        List<ScanReport> reports = new ArrayList<>();
        ((BaseTable) table).combineMetricsReporter(report -> {
            if (report instanceof ScanReport) {
                reports.add((ScanReport) report);
            }
        });
        IcebergScanPlanProvider provider = providerOver(table);

        // Control: a scan of the current schema goes through table.newScan() and reports to the table's reporter.
        provider.planScan(emptySession(), ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "t1"), Collections.emptyList()).build());
        Assertions.assertEquals(1, reports.size());

        // WHY: a scan of a historical schema is built by SchemaAwareDataTableScan instead of table.newScan(), and it
        // must keep the table's scan context, or a catalog's metrics reporter (for example a REST catalog's scan
        // reports) misses the scans of an old snapshot or tag. branch-4.x DorisDataTableScan.wrap() kept it (#67479).
        // MUTATION: building the historical scan from an empty context -> no second report -> red.
        IcebergTableHandle historical = new IcebergTableHandle("db1", "t1").withSnapshot(snapshotId, null, schemaId);
        List<ConnectorScanRange> ranges = provider.planScan(emptySession(), ConnectorScanRequest.builder(
                historical, Collections.emptyList()).filter(Optional.of(eqInt("x", 1))).build());
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(2, reports.size());
        Assertions.assertEquals(snapshotId, reports.get(1).snapshotId());
        Assertions.assertEquals(schemaId, reports.get(1).schemaId());
    }

    private void assertHistoricalPredicatePlansAfterSchemaEvolution(boolean dropColumn, boolean evolveSpec)
            throws IOException {
        for (boolean partitioned : new boolean[] {false, true}) {
            Schema historicalSchema = new Schema(
                    Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                    Types.NestedField.optional(2, "y", Types.IntegerType.get()),
                    Types.NestedField.optional(3, "part", Types.IntegerType.get()));
            PartitionSpec spec = partitioned ? PartitionSpec.builderFor(historicalSchema).identity("part").build()
                    : PartitionSpec.unpartitioned();
            Table table = createTable("historical_predicate_" + dropColumn + "_" + partitioned,
                    historicalSchema, spec, Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
            table.newFastAppend().appendFile(dataFile(table.spec(), "s3://b/db/historical.parquet",
                    1024, null, partitioned ? "part=2" : null)).commit();
            if (partitioned) {
                // Both manifests belong to the selected snapshot; snapshot selection alone cannot prune this one.
                table.newFastAppend().appendFile(dataFile(table.spec(), "s3://b/db/nonmatching.parquet",
                        1024, null, "part=3")).commit();
            }
            long snapshotId = table.currentSnapshot().snapshotId();
            int schemaId = table.currentSnapshot().schemaId();
            if (dropColumn) {
                table.updateSchema().deleteColumn("x").commit();
            } else {
                table.updateSchema().renameColumn("x", "renamed_x").commit();
            }
            if (evolveSpec) {
                // This newer spec is unused by the snapshot and conflicts with its old column name.
                table.updateSpec().addField("x", Expressions.ref("y")).commit();
            }
            Assertions.assertEquals(snapshotId, table.currentSnapshot().snapshotId());
            assertHistoricalPredicatePlans(table, snapshotId, schemaId, partitioned);
            if (evolveSpec) {
                continue;
            }
            table.newFastAppend().appendFile(dataFile(table.spec(), "s3://b/db/current.parquet",
                    1024, null, partitioned ? "part=3" : null)).commit();
            assertHistoricalPredicatePlans(table, snapshotId, schemaId, partitioned);
            // A reused name has a different field ID and must not change historical predicate binding.
            table.updateSchema().addColumn("x", Types.IntegerType.get()).commit();
            assertHistoricalPredicatePlans(table, snapshotId, schemaId, partitioned);
        }
    }

    private static void assertHistoricalPredicatePlans(
            Table table, long snapshotId, int schemaId, boolean partitioned) throws IOException {
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1").withSnapshot(snapshotId, null, schemaId);
        Optional<ConnectorExpression> filter = Optional.of(new ConnectorAnd(
                Arrays.asList(eqInt("x", 1), eqInt("part", 2))));
        for (boolean cacheEnabled : new boolean[] {false, true}) {
            IcebergManifestCache cache = new IcebergManifestCache();
            IcebergScanPlanProvider provider = cacheEnabled
                    ? manifestProvider(manifestCacheProps(), table, cache) : providerOver(table);
            ConnectorSession session = emptySession();
            List<ConnectorScanRange> ranges = provider.planScan(session,
                    ConnectorScanRequest.builder(handle, Collections.emptyList()).filter(filter).build());
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertTrue(ranges.get(0).getPath().get().endsWith("historical.parquet"));
            if (cacheEnabled) {
                // Correct rows alone do not prove the cache path succeeded instead of falling back to the SDK.
                long[] stats = cache.takeStats(session.getQueryId());
                Assertions.assertTrue(stats[0] + stats[1] > 0);
                Assertions.assertEquals(0L, stats[2]);
            }
            Assertions.assertEquals(1L, provider.streamingSplitEstimate(batchSession(1, true), handle, filter, false));
            if (partitioned) {
                Assertions.assertEquals(2, table.snapshot(snapshotId).dataManifests(table.io()).size());
                Assertions.assertEquals(-1L,
                        provider.streamingSplitEstimate(batchSession(2, true), handle, filter, false),
                        "the nonmatching manifest must not enable streaming at a two-file threshold");
            }
            List<ConnectorScanRange> streamed = drain(provider.streamSplits(batchSession(1, true),
                    ConnectorScanRequest.builder(handle, Collections.emptyList())
                            .filter(filter).limit(-1L).build()));
            Assertions.assertEquals(sortedPaths(ranges), sortedPaths(streamed));
        }
    }

    @Test
    public void streamingDispatchRebindsPartitionSpecsForHistoricalSchemaBeforeAndAfterSnapshotAdvance()
            throws IOException {
        Schema historicalSchema = new Schema(
                Types.NestedField.optional(1, "x", Types.IntegerType.get()),
                Types.NestedField.optional(2, "value", Types.StringType.get()));
        PartitionSpec historicalSpec = PartitionSpec.builderFor(historicalSchema).identity("x").build();
        Table table = createTable("historical_batch_estimate", historicalSchema, historicalSpec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/historical_batch_estimate/old.parquet", 1024, null, "x=1")).commit();
        long historicalSnapshotId = table.currentSnapshot().snapshotId();
        int historicalSchemaId = table.currentSnapshot().schemaId();
        table.updateSchema().renameColumn("x", "renamed_x").commit();

        assertHistoricalStreamingDispatch(table, historicalSnapshotId, historicalSchemaId);

        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/historical_batch_estimate/new.parquet", 1024, null, "x=2")).commit();
        assertHistoricalStreamingDispatch(table, historicalSnapshotId, historicalSchemaId);
    }

    @Test
    public void cachedStreamingScansKeepPartitionTypesAcrossIntToBigintPromotion() throws IOException {
        // WHY: the manifest cache shares one decoded manifest across scans, but a scan pinned to the schema before an
        // INT -> BIGINT promotion of an identity partition binds its residual to INT, while a current scan binds it to
        // LONG. Values decoded for one binding must not reach the other: the historical scan failed with
        // "Wrong class, expected java.lang.Integer, but was java.lang.Long" (and the reverse for the current scan).
        // The position delete in p=1 runs the same partitions through the delete index. MUTATION: reading cached
        // manifests with table.specs() (or the manifest's own spec) for every scan -> one of the two orders -> red.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "p", Types.IntegerType.get()),
                Types.NestedField.optional(2, "value", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = createTable("promoted_partition", schema, spec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        String location = "s3://b/db/promoted_partition/";
        table.newRowDelta()
                .addRows(dataFile(table.spec(), location + "old.parquet", 1024, null, "p=1"))
                .addDeletes(FileMetadata.deleteFileBuilder(table.spec())
                        .ofPositionDeletes()
                        .withPath(location + "old-deletes.parquet")
                        .withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(128L)
                        .withRecordCount(1L)
                        .withPartitionPath("p=1")
                        .build())
                .commit();
        long historicalSnapshotId = table.currentSnapshot().snapshotId();
        int historicalSchemaId = table.currentSnapshot().schemaId();
        table.updateSchema().updateColumn("p", Types.LongType.get()).commit();
        table.newAppend().appendFile(dataFile(table.spec(), location + "new.parquet", 1024, null, "p=2")).commit();

        IcebergTableHandle historical = new IcebergTableHandle("db1", "promoted_partition")
                .withSnapshot(historicalSnapshotId, null, historicalSchemaId);
        IcebergTableHandle current = new IcebergTableHandle("db1", "promoted_partition")
                .withSnapshot(table.currentSnapshot().snapshotId(), null, table.schema().schemaId());
        ConnectorExpression intFilter = eqInt("p", 1);
        ConnectorExpression bigintFilter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("p", ConnectorType.of("BIGINT")),
                new ConnectorLiteral(ConnectorType.of("BIGINT"), 1L));

        for (boolean historicalFirst : new boolean[] {true, false}) {
            IcebergScanPlanProvider provider =
                    manifestProvider(manifestCacheProps(), table, new IcebergManifestCache());
            for (int i = 0; i < 2; i++) {
                boolean scanHistorical = (i == 0) == historicalFirst;
                List<ConnectorScanRange> ranges = drain(provider.streamSplits(batchSession(1, true),
                        ConnectorScanRequest.builder(scanHistorical ? historical : current, Collections.emptyList())
                                .filter(Optional.of(scanHistorical ? intFilter : bigintFilter)).limit(-1L).build()));
                Assertions.assertEquals(Collections.singletonList(location + "old.parquet"), sortedPaths(ranges),
                        (scanHistorical ? "historical" : "current") + " scan, historical first=" + historicalFirst);
            }
        }
    }

    private static void assertHistoricalStreamingDispatch(
            Table table, long historicalSnapshotId, int historicalSchemaId) throws IOException {
        IcebergTableHandle handle = new IcebergTableHandle("db1", "historical_batch_estimate")
                .withSnapshot(historicalSnapshotId, null, historicalSchemaId);
        IcebergScanPlanProvider provider = providerOver(table);
        ConnectorSession session = batchSession(1, true);
        Optional<ConnectorExpression> filter = Optional.of(eqInt("x", 1));

        Assertions.assertEquals(1L, provider.streamingSplitEstimate(session, handle, filter, false));
        List<ConnectorScanRange> ranges = drain(provider.streamSplits(session,
                ConnectorScanRequest.builder(handle, Collections.emptyList())
                        .filter(filter).limit(-1L).build()));
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertTrue(ranges.get(0).getPath().get().endsWith("old.parquet"));
    }

    @Test
    public void planScanResolvedEmptySnapshotIgnoresConcurrentFirstAppend() {
        // MERGE may resolve its read snapshot while the target has no snapshots, then race with the first append.
        // The -1 marker is a real MVCC boundary: treating it as "latest" lets MERGE miss the new row and insert a
        // duplicate, so both the ordinary scan and COUNT pushdown must remain empty after the concurrent commit.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergTableHandle emptyRead = new IcebergTableHandle("db1", "t1")
                .withSnapshot(-1L, null, table.schema().schemaId());

        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/concurrent.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> rows = provider.planScan(null,
                ConnectorScanRequest.builder(emptyRead, Collections.emptyList()).build());
        List<ConnectorScanRange> count = provider.planScan(null,
                ConnectorScanRequest.builder(emptyRead, Collections.emptyList())
                        .requiredPartitions(Collections.emptyList()).countPushdown(true).build());

        Assertions.assertTrue(rows.isEmpty(), "an explicitly empty read must not see the first concurrent append");
        Assertions.assertTrue(count.isEmpty(), "COUNT over an explicitly empty read must remain zero");
    }

    @Test
    public void streamSplitsResolvedEmptySnapshotIgnoresConcurrentFirstAppend() throws IOException {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergTableHandle emptyRead = new IcebergTableHandle("db1", "t1")
                .withSnapshot(-1L, null, table.schema().schemaId());
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/concurrent.parquet", 1024, null, null)).commit();

        Assertions.assertEquals(1, provider.streamingSplitEstimate(batchSession(1, true),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), false),
                "the pre-pin batch decision must observe the concurrent first append");
        List<ConnectorScanRange> ranges = drain(provider.streamSplits(emptySession(),
                ConnectorScanRequest.builder(emptyRead, Collections.emptyList())
                        .filter(Optional.empty()).limit(-1L).build()));
        Assertions.assertTrue(ranges.isEmpty(),
                "the post-pin streaming path must preserve the explicitly empty read boundary");
    }

    @Test
    public void resolvedEmptyMetadataLogEntriesStillReturnsCreationEntry() throws Exception {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        IcebergTableHandle handle = IcebergTableHandle.forSystemTable(
                "db1", "t1", "metadata_log_entries", -1L, null, table.schema().schemaId(), true);

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        Assertions.assertEquals(1L, countSerializedSplitRows(ranges),
                "metadata history exists before the first data snapshot and must not be hidden by the data fence");
    }

    @Test
    public void resolvedEmptySnapshotDerivedMetadataTablesIgnoreConcurrentFirstAppend() {
        for (String systemTable : Arrays.asList("snapshots", "history", "refs")) {
            Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
            IcebergTableHandle emptyRead = IcebergTableHandle.forSystemTable(
                    "db1", "t1", systemTable, -1L, null, table.schema().schemaId(), true);
            table.newAppend().appendFile(
                    dataFile(table.spec(), "s3://b/db/t1/concurrent.parquet", 1024, null, null)).commit();
            IcebergScanPlanProvider provider =
                    new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

            Assertions.assertTrue(provider.planScan(null,
                    ConnectorScanRequest.builder(emptyRead, Collections.emptyList()).build()).isEmpty(),
                    systemTable + " must preserve the resolved-empty boundary across the first append");
        }
    }

    @Test
    public void resolvedEmptyAllFilesDoesNotExposeConcurrentFirstAppend() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergTableHandle emptyAllFiles = IcebergTableHandle.forSystemTable(
                "db1", "t1", "all_files", -1L, null, table.schema().schemaId(), true);
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/concurrent.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Assertions.assertTrue(provider.planScan(null,
                ConnectorScanRequest.builder(emptyAllFiles, Collections.emptyList()).build()).isEmpty(),
                "snapshot-derived history must preserve the empty boundary across a concurrent first append");
    }

    @Test
    public void planScanPinnedToTagReadsViaUseRefNotSnapshotId() {
        // The handle carries BOTH a ref (tag1 -> S1) AND the LATEST snapshot id (s2). The scan must pin by REF
        // (useRef), so it reads only f1. MUTATION: pinning by snapshotId (useSnapshot(s2)) -> reads both -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        long schemaIdS1 = table.currentSnapshot().schemaId();
        table.manageSnapshots().createTag("tag1", s1).commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 1024, null, null)).commit();
        long s2 = table.currentSnapshot().snapshotId();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> pinned = provider.planScan(null,
                ConnectorScanRequest.builder(
                        new IcebergTableHandle("db1", "t1").withSnapshot(s2, "tag1", schemaIdS1),
                        Collections.emptyList())
                .build());
        Assertions.assertEquals(1, pinned.size());
        Assertions.assertTrue(pinned.get(0).getPath().get().endsWith("f1.parquet"));
    }

    @Test
    public void planScanPinnedToBranchBindsPredicateToCurrentSchema() {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "score", Types.IntegerType.get()));
        Table table = createTable("branch_predicate", schema, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(
                table.spec(), "s3://b/db/branch_predicate/f1.parquet", 1024, null, null)).commit();
        long branchSnapshotId = table.currentSnapshot().snapshotId();
        table.manageSnapshots().createBranch("b1", branchSnapshotId).commit();
        table.updateSchema().renameColumn("score", "grade").commit();
        IcebergTableHandle branchHandle = new IcebergTableHandle("db1", "branch_predicate")
                .withSnapshot(branchSnapshotId, "b1", table.schema().schemaId());

        List<ConnectorScanRange> ranges = providerOver(table).planScan(
                emptySession(), ConnectorScanRequest.builder(branchHandle, Collections.emptyList())
                        .filter(Optional.of(eqInt("grade", 1)))
                        .build());

        Assertions.assertEquals(1, ranges.size());
        Assertions.assertTrue(ranges.get(0).getPath().get().endsWith("f1.parquet"));
    }

    @Test
    public void countPushdownFollowsTheSnapshotPin() {
        // f1=1000/100=10 records (S1); + f2=2000/100=20 -> latest total-records 30. Pinned to S1 the count is
        // read from S1's summary (10), via scan.snapshot(). MUTATION: counting the latest snapshot -> 30 -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        long schemaIdS1 = table.currentSnapshot().schemaId();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2000, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> pinned = provider.planScan(null,
                ConnectorScanRequest.builder(
                        new IcebergTableHandle("db1", "t1").withSnapshot(s1, null, schemaIdS1),
                        Collections.emptyList())
                .requiredPartitions(Collections.emptyList()).countPushdown(true).build());
        Assertions.assertEquals(1, pinned.size());
        Assertions.assertEquals(10L, pinned.get(0).getPushDownRowCount());
    }

    @Test
    public void metadataOnlyCountCapabilityUsesManifestAggregates() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(
                table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null)).commit();
        // The typed wrapper preserves catalog-property validation after the provider constructor migration.
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap());

        Assertions.assertTrue(provider.canServeMetadataOnlyCount(
                session, new IcebergTableHandle("db1", "t1"), Optional.empty()));
        Assertions.assertFalse(provider.canServeMetadataOnlyCount(
                session, IcebergTableHandle.forSystemTable(
                        "db1", "t1", "snapshots", -1L, null, -1L), Optional.empty()));
    }

    @Test
    public void metadataOnlyCountCapabilityFollowsTheDeleteGate() {
        // The capability must follow the same delete gate as count planning: live deletes leave the row count
        // unprovable from manifests alone. MUTATION: reporting the capability from data manifests only -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(
                table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null)).commit();
        table.newRowDelta().addDeletes(
                positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap());

        Assertions.assertFalse(provider.canServeMetadataOnlyCount(
                session, new IcebergTableHandle("db1", "t1"), Optional.empty()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void countCapabilityCannotReuseSdkManifestBytesAfterAccessIsRevoked(boolean encryptedDelete) {
        Table table = createTable("count_cache_authorization", SCHEMA, PartitionSpec.unpartitioned());
        DataFiles.Builder data = DataFiles.builder(table.spec()).withPath("s3://bucket/data.parquet")
                .withFormat("parquet").withFileSizeInBytes(512).withRecordCount(8);
        if (!encryptedDelete) {
            data.withEncryptionKeyMetadata(ByteBuffer.wrap(new byte[] {1}));
        }
        table.newAppend().appendFile(data.build()).commit();
        if (encryptedDelete) {
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("s3://bucket/delete.parquet").withFormat("parquet")
                    .withFileSizeInBytes(100).withRecordCount(1)
                    .withEncryptionKeyMetadata(ByteBuffer.wrap(new byte[] {1})).build()).commit();
        }
        Set<String> manifestPaths = new HashSet<>();
        table.currentSnapshot().allManifests(table.io()).forEach(manifest -> manifestPaths.add(manifest.path()));
        AtomicBoolean denied = new AtomicBoolean();
        FileIO observed = manifestStreamObserver(table.io(), manifestPaths, path -> {
            if (denied.get()) {
                throw new SecurityException("fixture manifest access revoked");
            }
        });
        FileIO caching = (FileIO) Proxy.newProxyInstance(FileIO.class.getClassLoader(), new Class<?>[] {FileIO.class},
                (proxy, method, args) -> method.getName().equals("properties")
                        ? Map.of(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "true") : invoke(method, observed, args));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(tableWithIo(table, caching)));
        ConnectorSession session = new FakeScanSession("UTC", Map.of("ignore_iceberg_dangling_delete", "true"));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "count_cache_authorization");
        Assertions.assertFalse(provider.canServeMetadataOnlyCount(session, handle, Optional.empty()));
        denied.set(true);
        Assertions.assertThrows(RuntimeException.class,
                () -> provider.canServeMetadataOnlyCount(session, handle, Optional.empty()),
                "A warmed byte cache must not retain or authorize a manifest containing file keys");
    }

    @ParameterizedTest
    @CsvSource({"0,false", "0,true", "1,false", "1,true", "2,false", "2,true", "3,false", "3,true"})
    public void metadataOnlyCountCapabilityChecksIndependentFileEncryption(int encryptedFiles, boolean equality) {
        Table table = createTable("count_capability", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "count_capability");
        Assertions.assertTrue(provider.canServeMetadataOnlyCount(null, handle, Optional.empty()));

        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 7);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        DataFiles.Builder data = DataFiles.builder(table.spec()).withPath("s3://bucket/data.parquet")
                .withFileSizeInBytes(512).withRecordCount(8).withFormat("parquet");
        if ((encryptedFiles & 1) != 0) {
            data.withEncryptionKeyMetadata(ByteBuffer.wrap(metadata));
        }
        table.newAppend().appendFile(dataFile(table.spec(), "s3://bucket/plain.parquet", 512, null, null))
                .appendFile(data.build()).commit();
        Assertions.assertEquals((encryptedFiles & 1) == 0,
                Assertions.assertDoesNotThrow(() -> provider.canServeMetadataOnlyCount(null, handle, Optional.empty())),
                "manifest row counters do not establish that every live data file is plaintext");

        FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(table.spec())
                .withPath("s3://bucket/delete.parquet").withFormat("parquet")
                .withFileSizeInBytes(100).withRecordCount(1);
        if (equality) {
            delete.ofEqualityDeletes(1);
        } else {
            delete.ofPositionDeletes();
        }
        if ((encryptedFiles & 2) != 0) {
            delete.withEncryptionKeyMetadata(ByteBuffer.wrap(metadata));
        }
        table.newRowDelta().addDeletes(delete.build()).commit();
        for (boolean netPositionDeletes : new boolean[] {false, true}) {
            ConnectorSession session = new FakeScanSession("UTC",
                    Collections.singletonMap("ignore_iceberg_dangling_delete",
                            Boolean.toString(netPositionDeletes)));
            Assertions.assertEquals(encryptedFiles == 0 && !equality && netPositionDeletes,
                    Assertions.assertDoesNotThrow(
                            () -> provider.canServeMetadataOnlyCount(session, handle, Optional.empty())),
                    "unsupported encrypted data/delete combinations must return false, not throw");
        }
    }

    @Test
    public void metadataOnlyCountCapabilityChecksOnlyLiveFilesInThePinnedSnapshot() {
        Table table = createTable("count_capability_snapshots", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://bucket/plain.parquet", 512, null, null)).commit();
        long plaintextSnapshot = table.currentSnapshot().snapshotId();
        // The probe only needs the presence of key metadata; it must not parse keys or open data files.
        DataFile encrypted = DataFiles.builder(table.spec()).withPath("s3://bucket/encrypted.parquet")
                .withFormat("parquet").withFileSizeInBytes(512).withRecordCount(4)
                .withEncryptionKeyMetadata(ByteBuffer.wrap(new byte[] {1})).build();
        table.newAppend().appendFile(encrypted).commit();
        long encryptedSnapshot = table.currentSnapshot().snapshotId();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "count_capability_snapshots");
        Assertions.assertTrue(provider.canServeMetadataOnlyCount(null,
                handle.withSnapshot(plaintextSnapshot, null, 0L), Optional.empty()));
        Assertions.assertFalse(provider.canServeMetadataOnlyCount(null, handle, Optional.empty()));

        table.newDelete().deleteFile(encrypted).commit();
        Assertions.assertTrue(provider.canServeMetadataOnlyCount(null, handle, Optional.empty()),
                "deleted entries and historical encrypted snapshots must not block a plaintext count");
        Assertions.assertFalse(provider.canServeMetadataOnlyCount(null,
                handle.withSnapshot(encryptedSnapshot, null, 0L), Optional.empty()));
    }

    @Test
    public void getScanNodePropertiesUnderPinEmitsFullPinnedSchemaDict() throws Exception {
        // T07 Option A: under a time-travel pin the field-id dict is built from the FULL pinned schema (covering
        // every BE slot), NOT the pruned `columns`. The pinned schema (S1) has id+name; after a rename the latest
        // has id+fullname. Even with a PRUNED columns=[id], the dict must carry the renamed slot "name" (the
        // pinned name) so BE's StructNode never misses it. MUTATION: keying off `columns` under a pin -> "name"
        // dropped -> dict has only "id" -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        long schemaIdS1 = table.currentSnapshot().schemaId();
        table.updateSchema().renameColumn("name", "fullname").commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1").withSnapshot(s1, null, schemaIdS1),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());

        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        Assertions.assertEquals(-1L, params.getCurrentSchemaId());
        Assertions.assertEquals(2, params.getHistorySchemaInfo().get(0).getRootField().getFieldsSize());
        Assertions.assertEquals("id", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(0).getFieldPtr().getName());
        Assertions.assertEquals("name", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(1).getFieldPtr().getName());
    }

    @Test
    public void getScanNodePropertiesUnderPinConvertsPredicatesWithPinnedSchema() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        long schemaIdS1 = table.currentSnapshot().schemaId();
        table.updateSchema().renameColumn("name", "fullname").commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorExpression oldNamePredicate = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("name", ConnectorType.of("VARCHAR")),
                new ConnectorLiteral(ConnectorType.of("VARCHAR"), "alice"));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1").withSnapshot(s1, null, schemaIdS1),
                Collections.singletonList(new IcebergColumnHandle("name", 2)), Optional.of(oldNamePredicate));

        // A historical predicate must bind to the historical field name/id; converting against the current
        // renamed schema silently drops manifest pruning and can bind a later same-named field instead.
        Assertions.assertTrue(props.containsKey("iceberg.pushdown_predicates"),
                "the historical predicate must be converted against the pinned schema");
    }

    @Test
    public void getScanNodePropertiesUnderTopnLazyMatEmitsFullLatestSchemaDict() throws Exception {
        // M-4: under Top-N lazy materialization BE reads the sort key first, then re-fetches the OTHER
        // (non-projected) columns of the surviving rows by the synthesized row-id. So the field-id dict must
        // span the FULL latest schema, NOT the pruned `columns` — else a lazily re-fetched, schema-evolved
        // column has no field-id entry and the native read drops/mis-reads it (legacy
        // initSchemaInfoForAllColumn parity). SCHEMA = id+name; even with a PRUNED columns=[id], the topn dict
        // must carry "name". MUTATION: dropping the isTopnLazyMaterialize() branch -> keyed off `columns` ->
        // dict has only "id" -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1").withTopnLazyMaterialize(true),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());

        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        Assertions.assertEquals(2, params.getHistorySchemaInfo().get(0).getRootField().getFieldsSize());
        Assertions.assertEquals("id", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(0).getFieldPtr().getName());
        Assertions.assertEquals("name", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(1).getFieldPtr().getName());
    }

    @Test
    public void getScanNodePropertiesUnderTopnPreservesMixedCaseFullSchemaNames() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.required(1, "ID", Types.IntegerType.get()),
                Types.NestedField.optional(2, "Name", Types.StringType.get()));
        Table table = createTable("mixed_topn", schema, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "mixed_topn").withTopnLazyMaterialize(true),
                Collections.singletonList(new IcebergColumnHandle("ID", 1)), Optional.empty());
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);

        List<TFieldPtr> fields = params.getHistorySchemaInfo().get(0).getRootField().getFields();
        Assertions.assertEquals("ID", fields.get(0).getFieldPtr().getName());
        Assertions.assertEquals("Name", fields.get(1).getFieldPtr().getName());
    }

    @Test
    public void partitionKeyListPreservesCommasInSourceNames() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.required(1, "left,right", Types.IntegerType.get()),
                Types.NestedField.required(2, "left", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("left,right").build();
        Table table = createTable("comma_key", schema, spec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        IcebergTableHandle handle = new IcebergTableHandle("db1", "comma_key");
        Assertions.assertFalse(provider.getPathPartitionKeys(null, handle).isPresent());
        Map<String, String> props = provider.getScanNodeProperties(null, handle,
                Collections.singletonList(new IcebergColumnHandle("left,right", 1)), Optional.empty());
        Assertions.assertEquals("left,right", props.get(ScanNodePropertyKeys.PATH_PARTITION_KEYS));
        Assertions.assertEquals("[\"left,right\"]", props.get(ScanNodePropertyKeys.PATH_PARTITION_KEYS + ".json"));
    }

    @Test
    public void pinnedMixedCasePartitionUsesOneNameAcrossAllCarriers() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "City", Types.StringType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("City").build();
        Table table = createTable("mixed_pin", schema, spec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend()
                .appendFile(partitionedFile(spec, "s3://b/db/mixed_pin/City=Beijing/a.parquet",
                        "Beijing"))
                .commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        long schemaId = table.currentSnapshot().schemaId();
        table.updateSchema().renameColumn("City", "city").commit();

        IcebergTableHandle handle = new IcebergTableHandle("db1", "mixed_pin")
                .withSnapshot(snapshotId, null, schemaId);
        List<ConnectorColumnHandle> columns =
                Collections.singletonList(new IcebergColumnHandle("City", 2));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, handle, columns, Optional.empty());
        Assertions.assertEquals("City", props.get(ScanNodePropertyKeys.PATH_PARTITION_KEYS));
        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        Assertions.assertEquals("City", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(1).getFieldPtr().getName());

        List<ConnectorScanRange> ranges = provider.planScan(
                new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(handle, columns).build());
        Assertions.assertEquals(1, ranges.size());
        TFileRangeDesc desc = populate(ranges.get(0));
        Assertions.assertEquals(Collections.singletonList("City"), desc.getColumnsFromPathKeys());
        Assertions.assertEquals(Collections.singletonList("Beijing"), desc.getColumnsFromPath());

        ConnectorSplitSource splits = provider.streamSplits(
                new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(handle, columns).build());
        Assertions.assertTrue(splits.hasNext());
        TFileRangeDesc streamingDesc = populate(splits.next());
        splits.close();
        Assertions.assertEquals(Collections.singletonList("City"),
                streamingDesc.getColumnsFromPathKeys());
        Assertions.assertEquals(Collections.singletonList("Beijing"),
                streamingDesc.getColumnsFromPath());
    }

    @Test
    public void getScanNodePropertiesPinTakesPrecedenceOverTopnLazyMat() throws Exception {
        // A time-travel pin + Top-N lazy mat must take the PIN branch (pinned schema, full columns), not the
        // latest-schema topn branch: BE reads at the pinned snapshot, so lazily re-fetched columns resolve
        // against the PINNED schema's field-ids. Pinned S1 = id+name; latest (after rename) = id+fullname.
        // With pin+topn the dict must carry the PINNED "name", never the latest "fullname". MUTATION:
        // ordering the topn branch before the pin branch -> "fullname" leaks -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        long schemaIdS1 = table.currentSnapshot().schemaId();
        table.updateSchema().renameColumn("name", "fullname").commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1").withSnapshot(s1, null, schemaIdS1)
                        .withTopnLazyMaterialize(true),
                Collections.singletonList(new IcebergColumnHandle("id", 1)), Optional.empty());

        TFileScanRangeParams params = new TFileScanRangeParams();
        provider.populateScanLevelParams(params, props);
        Assertions.assertEquals(2, params.getHistorySchemaInfo().get(0).getRootField().getFieldsSize());
        Assertions.assertEquals("name", params.getHistorySchemaInfo().get(0).getRootField()
                .getFields().get(1).getFieldPtr().getName());
    }

    @Test
    public void planScanReadsRealFormatVersionAndEmitsV3RowLineage() {
        Map<String, String> v3 = new HashMap<>();
        v3.put("format-version", "3");
        Table table = createTable("v3t", SCHEMA, PartitionSpec.unpartitioned(), v3);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/v3t/f.parquet", 512, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "v3t"), Collections.emptyList())
                .build());
        Assertions.assertEquals(1, ranges.size());
        TIcebergFileDesc fd = populate(ranges.get(0)).getTableFormatParams().getIcebergParams();

        // format_version read from real table metadata (NOT hard-coded). v3 always emits row lineage (>= -1 for
        // files carried over from a v2->v3 upgrade). MUTATION: hard-coding v2 / never emitting lineage -> red.
        Assertions.assertEquals(3, fd.getFormatVersion());
        Assertions.assertTrue(fd.isSetFirstRowId());
        Assertions.assertTrue(fd.isSetLastUpdatedSequenceNumber());
    }

    // ── commit-bridge supply (S4 part 2): a v3 scan stashes each data file's non-equality deletes by raw path ──

    @Test
    public void planScanAccumulatesRewritableDeletesKeyedByRawDataFilePathForV3() {
        // A v3 scan over a data file that already has a deletion vector must accumulate that DV into the
        // per-statement scope keyed on the data file's RAW path, so a same-statement DELETE/MERGE write can hand
        // it to the BE. MUTATION: not accumulating (or keying on the normalized path) -> the write supplies
        // nothing -> the BE resurrects the deleted rows.
        Map<String, String> v3 = new HashMap<>();
        v3.put("format-version", "3");
        Table table = createTable("v3dv", SCHEMA, PartitionSpec.unpartitioned(), v3);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 512, null, null))
                .commit();
        table.newRowDelta()
                .addDeletes(deletionVectorFile("s3://b/db/t1/dv.puffin", 16L, 64L))
                .commit();

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap())
                .withScope(new TestStatementScope());
        provider.planScan(session,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "v3dv"), Collections.emptyList())
                .build());

        Map<String, List<TIcebergDeleteFileDesc>> sets = IcebergStatementScope.rewritableDeleteSupply(session);
        Assertions.assertFalse(sets.isEmpty(), "a v3 scan with a live DV must accumulate a supply into the scope");
        // Keyed on the RAW data-file path (== originalPath), the string the BE matches a rewritable set against.
        Assertions.assertTrue(sets.containsKey("s3://b/db/t1/f1.parquet"),
                "supply must key on the raw data-file path, got keys: " + sets.keySet());
        List<TIcebergDeleteFileDesc> descs = sets.get("s3://b/db/t1/f1.parquet");
        Assertions.assertEquals(1, descs.size());
        Assertions.assertEquals(3, descs.get(0).getContent(), "the DV is content 3");
    }

    @Test
    public void planScanDoesNotAccumulateForVersionTwo() {
        // v2 deletes are plain position-delete files (no DV union); the rewritable supply is a v3-only concept.
        // A real position delete is committed so the assertion proves the formatVersion>=3 GATE, not an absence
        // of deletes. MUTATION: dropping the v3 gate -> this v2 position delete would be accumulated -> red.
        Table table = createTable("v2pd", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 512, null, null))
                .commit();
        table.newRowDelta()
                .addDeletes(positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null))
                .commit();

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC", Collections.emptyMap())
                .withScope(new TestStatementScope());
        provider.planScan(session,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "v2pd"), Collections.emptyList())
                .build());

        Assertions.assertTrue(IcebergStatementScope.rewritableDeleteSupply(session).isEmpty(),
                "a v2 scan must not accumulate any rewritable supply");
    }

    @Test
    public void planScanUnderNoneScopeIsInert() {
        // Under a NONE scope (offline / no live statement) a v3 scan must not NPE — it simply accumulates into a
        // throwaway map that does not bridge to any write. MUTATION: dereferencing a missing scope -> NPE -> red.
        Map<String, String> v3 = new HashMap<>();
        v3.put("format-version", "3");
        Table table = createTable("v3ns", SCHEMA, PartitionSpec.unpartitioned(), v3);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 512, null, null))
                .commit();
        table.newRowDelta()
                .addDeletes(deletionVectorFile("s3://b/db/t1/dv.puffin", 16L, 64L))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "v3ns"), Collections.emptyList())
                .build());
        Assertions.assertEquals(1, ranges.size());
    }

    @Test
    public void planScanPreservesAvroAndMixedDataFileFormats() {
        Table table = createTable("avro_data", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/avro_data/f.avro", 512, null, null, FileFormat.AVRO))
                .appendFile(dataFile(table.spec(), "s3://b/db/avro_data/f.parquet", 512, null, null, FileFormat.PARQUET))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "avro_data"), Collections.emptyList())
                        .backendCapabilities(Collections.singleton("native-avro-reader")).build());
        Assertions.assertEquals(2, ranges.size());
        Assertions.assertEquals("avro", byPath(ranges, ".avro").getFileFormat());
        Assertions.assertEquals("parquet", byPath(ranges, ".parquet").getFileFormat());
        for (ConnectorScanRange range : ranges) {
            TFileRangeDesc descriptor = new TFileRangeDesc();
            descriptor.setFormatType(TFileFormatType.FORMAT_PARQUET);
            range.populateRangeParams(new TTableFormatFileDesc(), descriptor);
            Assertions.assertEquals("avro".equals(range.getFileFormat())
                    ? TFileFormatType.FORMAT_AVRO : TFileFormatType.FORMAT_PARQUET,
                    descriptor.getFormatType());
        }
    }

    @Test
    public void avroAdmissionChecksEveryPublishedResourceInEagerAndStreamingPlans() throws Exception {
        for (FileFormat format : Arrays.asList(FileFormat.AVRO, FileFormat.PARQUET, FileFormat.ORC)) {
            for (boolean equality : Arrays.asList(false, true)) {
                Table table = createTable("avro_admission", SCHEMA, PartitionSpec.unpartitioned(),
                        Map.of("format-version", "2"));
                table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/data." + format.name(),
                        512, null, null, format)).commit();
                if (format != FileFormat.AVRO) {
                    org.apache.iceberg.FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(table.spec());
                    if (equality) {
                        delete.ofEqualityDeletes(1);
                    } else {
                        delete.ofPositionDeletes();
                    }
                    table.newRowDelta().addDeletes(delete.withPath("s3://b/db/t1/delete.avro")
                            .withFormat(FileFormat.AVRO).withFileSizeInBytes(100).withRecordCount(1).build()).commit();
                }
                IcebergScanPlanProvider provider = providerOver(table);
                for (boolean supported : Arrays.asList(false, true)) {
                    ConnectorScanRequest request = ConnectorScanRequest.builder(
                            new IcebergTableHandle("db1", "avro_admission"), Collections.emptyList())
                            .backendCapabilities(supported ? Collections.singleton("native-avro-reader")
                                    : Collections.emptySet()).build();
                    if (supported) {
                        Assertions.assertEquals(1, provider.planScan(emptySession(), request).size());
                        try (ConnectorSplitSource source = provider.streamSplits(emptySession(), request)) {
                            Assertions.assertTrue(source.hasNext());
                            source.next();
                            Assertions.assertFalse(source.hasNext());
                        }
                    } else {
                        Assertions.assertThrows(DorisConnectorException.class,
                                () -> provider.planScan(emptySession(), request));
                        try (ConnectorSplitSource source = provider.streamSplits(emptySession(), request)) {
                            Assertions.assertThrows(DorisConnectorException.class, source::hasNext);
                        }
                    }
                }
            }
        }
    }

    @Test
    public void cachedAvroRangesAreRevalidatedForTheCurrentEligibleBackends() {
        Table table = createTable("cached_avro", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/data.avro", 512, null, null,
                FileFormat.AVRO)).commit();
        IcebergScanPlanProvider provider = providerOver(table);
        ConnectorSession session = new FakeScanSession("UTC", Map.of("enable_external_scan_task_reuse", "true"))
                .withScope(new TestStatementScope());
        IcebergTableHandle handle = new IcebergTableHandle("db1", "cached_avro");
        ConnectorScanRequest supported = ConnectorScanRequest.builder(handle, Collections.emptyList())
                .backendCapabilities(Collections.singleton("native-avro-reader")).build();
        Assertions.assertEquals(1, provider.planScan(session, supported).size());
        Assertions.assertThrows(DorisConnectorException.class, () -> provider.planScan(session,
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build()));
        Assertions.assertEquals(1, provider.planScan(session, supported).size());
    }

    @Test
    public void avroPositionDeleteSystemTableRequiresBackendSupport() {
        DeleteFile delete = FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned()).ofPositionDeletes()
                .withPath("s3://b/db/t1/positions.avro").withFormat(FileFormat.AVRO)
                .withFileSizeInBytes(100).withRecordCount(1).build();
        IcebergScanPlanProvider provider = providerOver(tableWithPositionDelete(delete,
                Map.of("format-version", "2")));
        IcebergTableHandle handle = IcebergTableHandle.forSystemTable("db1", "t1", "position_deletes", -1, null, -1);
        Assertions.assertThrows(DorisConnectorException.class, () -> provider.planScan(emptySession(),
                ConnectorScanRequest.builder(handle, Collections.emptyList()).build()));
        Assertions.assertEquals(1, provider.planScan(emptySession(), ConnectorScanRequest.builder(handle,
                Collections.emptyList()).backendCapabilities(Collections.singleton("native-avro-reader"))
                .build()).size());
    }

    // --- FIX-M3 streaming (file-count) split generation ---------------------------------------------------

    /** A session that sets the file-count batch gate vars (num_files_in_batch_mode / enable). */
    private static ConnectorSession batchSession(long numFilesInBatchMode, boolean enableBatchMode) {
        Map<String, String> props = new HashMap<>();
        props.put("num_files_in_batch_mode", String.valueOf(numFilesInBatchMode));
        props.put("enable_external_table_batch_mode", String.valueOf(enableBatchMode));
        return new FakeScanSession("UTC", props);
    }

    private static Table threeFileTable(Map<String, String> tableProps) {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(), tableProps);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f3.parquet", 4096, null, null))
                .commit();
        return table;
    }

    private static Table threeFileTable() {
        return threeFileTable(Collections.emptyMap());
    }

    private static IcebergScanPlanProvider providerOver(Table table) {
        return new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
    }

    private static ConnectorSession emptySession() {
        return new FakeScanSession("UTC", Collections.emptyMap());
    }

    private static List<ConnectorScanRange> drain(ConnectorSplitSource source) throws IOException {
        List<ConnectorScanRange> out = new ArrayList<>();
        try (ConnectorSplitSource s = source) {
            while (s.hasNext()) {
                out.add(s.next());
            }
        }
        return out;
    }

    @Test
    public void streamingSplitEstimateBelowThresholdStaysSynchronous() {
        // 3 matched files < threshold(5) -> stay on the synchronous planScan path (small scans need no streaming).
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        long estimate = provider.streamingSplitEstimate(batchSession(5, true),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), false);
        Assertions.assertEquals(-1, estimate, "below threshold must not stream");
    }

    @Test
    public void streamingSplitEstimateAtThresholdStreamsAndReturnsFileCount() {
        // 3 matched files == threshold(3): the gate is INCLUSIVE (legacy >=), and the estimate is the file count
        // (the BE concurrency hint). MUTATION: `>=` -> `>` drops the boundary -> -1 -> red.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        long estimate = provider.streamingSplitEstimate(batchSession(3, true),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), false);
        Assertions.assertEquals(3, estimate, "at threshold must stream and report the matched file count");
    }

    @Test
    public void streamingSplitEstimateDisabledBySessionVarStaysSynchronous() {
        // enable_external_table_batch_mode=false short-circuits even though 3 >= threshold(2). MUTATION: dropping
        // the enable guard -> 3 -> red. This is the session var that was silently dead pre-fix.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        long estimate = provider.streamingSplitEstimate(batchSession(2, false),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), false);
        Assertions.assertEquals(-1, estimate, "batch mode disabled must not stream");
    }

    @Test
    public void streamingSplitEstimateEmptyTableStaysSynchronous() {
        // No snapshot (no append) -> nothing to stream. MUTATION: dropping the snapshot==null guard -> NPE/red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        long estimate = provider.streamingSplitEstimate(batchSession(0, true),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), false);
        Assertions.assertEquals(-1, estimate, "empty table must not stream");
    }

    @Test
    public void streamingSplitEstimateSystemTableStaysSynchronous() {
        // System tables take the JNI serialized-split path, never streaming. MUTATION: dropping the isSystemTable
        // guard -> attempts to count a metadata table -> wrong/red.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        long estimate = provider.streamingSplitEstimate(batchSession(2, true),
                IcebergTableHandle.forSystemTable("db1", "t1", "snapshots", -1, null, -1), Optional.empty(), false);
        Assertions.assertEquals(-1, estimate, "system table must not stream");
    }

    @Test
    public void streamingSplitEstimateV3StaysSynchronous() {
        // Format-version >= 3 carries the commit-bridge rewritable-delete stash that the write side reads at
        // write-plan time; streaming would fill it too late (BE-pull time) and resurrect deleted rows. So v3 is
        // gated onto the eager path. MUTATION: `>= 3` -> `> 3` (or dropping the guard) -> 3 -> red (correctness).
        Table table = threeFileTable(Collections.singletonMap("format-version", "3"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        long estimate = provider.streamingSplitEstimate(batchSession(2, true),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), false);
        Assertions.assertEquals(-1, estimate, "v3 (deletion-vector) tables must not stream");
    }

    @Test
    public void v3CountBatchEstimateSkipsEncryptedPositionDeleteProbe() {
        byte[] metadata = new byte[22];
        metadata[0] = 1;
        metadata[1] = 32;
        Arrays.fill(metadata, 2, 18, (byte) 13);
        metadata[18] = 2;
        metadata[19] = 2;
        metadata[20] = 9;
        DeleteFile delete = FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned()).ofPositionDeletes()
                .withPath("s3://bucket/delete.parquet").withFormat("parquet")
                .withFileSizeInBytes(100).withRecordCount(1)
                .withEncryptionKeyMetadata(ByteBuffer.wrap(metadata)).build();
        Table table = tableWithPositionDelete(delete);
        ConnectorSession session = new FakeScanSession("UTC", Map.of(
                "enable_external_table_batch_mode", "true", "num_files_in_batch_mode", "1",
                "ignore_iceberg_dangling_delete", "true"));
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    opsReturning(fixture.importedTable(table)), EncryptedManifestFixture.verifiedContext());
            // Encrypted COUNT reads physical rows and may stream without probing delete payloads.
            Assertions.assertEquals(1, provider.streamingSplitEstimate(session,
                    new IcebergTableHandle("db1", "t1"), Optional.empty(), true));
            List<ConnectorScanRange> ranges = planCount(provider, session, true);
            Assertions.assertFalse(ranges.isEmpty());
            for (ConnectorScanRange range : ranges) {
                TFileRangeDesc fileRange = new TFileRangeDesc();
                TTableFormatFileDesc format = new TTableFormatFileDesc();
                range.populateRangeParams(format, fileRange);
                Assertions.assertTrue(format.getIcebergParams().getDeleteFiles().get(0).isSetEncryptionInfo());
                Assertions.assertEquals(-1L, format.getTableLevelRowCount());
            }
        }
    }

    @Test
    public void streamingSplitEstimateServableCountPushdownStaysSynchronous() {
        // COUNT(*) needs a complete live-file enumeration to prove an exact metadata count, so it never streams.
        // MUTATION: dropping the countPushdown short-circuit -> 3 -> red.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        long estimate = provider.streamingSplitEstimate(batchSession(2, true),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), true);
        Assertions.assertEquals(-1, estimate, "servable count pushdown must not stream");
    }

    @Test
    public void streamingSplitEstimateCountWithLiveDeleteUsesNormalStreamingScan() {
        Table table = threeFileTable(Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newRowDelta()
                .addDeletes(positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null))
                .commit();
        IcebergScanPlanProvider provider = providerOver(table);

        long estimate = provider.streamingSplitEstimate(batchSession(2, true),
                new IcebergTableHandle("db1", "t1"), Optional.empty(), true);

        Assertions.assertEquals(3L, estimate,
                "a live delete prevents metadata collapse but must retain the backpressured normal scan");
    }

    @Test
    public void streamingSplitEstimateFilteredCountUsesNormalScan() {
        // File record counts cannot answer a filtered COUNT exactly, so retain normal streaming scan planning.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        long estimate = provider.streamingSplitEstimate(batchSession(2, true),
                new IcebergTableHandle("db1", "t1"), Optional.of(eqInt("id", 1)), true);
        Assertions.assertEquals(3L, estimate);
    }

    @Test
    public void streamSplitsProducesOneLazyRangePerFile() throws IOException {
        // The lazy source yields exactly one range per data file (3), with the raw paths preserved. This is the
        // streamed counterpart of planScan's eager enumeration.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        List<ConnectorScanRange> ranges = drain(provider.streamSplits(emptySession(),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                        .filter(Optional.empty()).limit(-1L).build()));
        Set<String> paths = ranges.stream()
                .map(r -> ((IcebergScanRange) r).getOriginalPath()).collect(ImmutableSet.toImmutableSet());
        Assertions.assertEquals(
                ImmutableSet.of("s3://b/db/t1/f1.parquet", "s3://b/db/t1/f2.parquet", "s3://b/db/t1/f3.parquet"), paths,
                "streaming must yield one range per file");
    }

    @Test
    public void streamSplitsRewriteScopeSkipsUnscopedFilesViaLookahead() throws IOException {
        // A rewrite scope keeps only f1 + f3; the source's look-ahead must skip f2 in hasNext(). MUTATION:
        // dropping the rewrite-scope skip -> f2 leaks (3 ranges) -> red; a broken look-ahead (no skip) would
        // surface a null -> red.
        Table table = threeFileTable(Collections.emptyMap());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        IcebergTableHandle scoped = new IcebergTableHandle("db1", "t1").withRewriteFileScope(
                ImmutableSet.of("s3://b/db/t1/f1.parquet", "s3://b/db/t1/f3.parquet"));
        List<ConnectorScanRange> ranges = drain(provider.streamSplits(emptySession(),
                ConnectorScanRequest.builder(scoped, Collections.emptyList())
                        .filter(Optional.empty()).limit(-1L).build()));
        Set<String> paths = ranges.stream()
                .map(r -> ((IcebergScanRange) r).getOriginalPath()).collect(ImmutableSet.toImmutableSet());
        Assertions.assertEquals(
                ImmutableSet.of("s3://b/db/t1/f1.parquet", "s3://b/db/t1/f3.parquet"), paths,
                "rewrite scope must skip f2 in the streamed source");
    }

    @Test
    public void streamSplitsNextThrowsWhenExhausted() throws IOException {
        // next() past the end must throw (the engine pulls only while hasNext()). MUTATION: dropping the hasNext
        // guard in next() -> NPE/wrong instead of NoSuchElementException -> red.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        ConnectorSplitSource source = provider.streamSplits(new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                        .filter(Optional.empty()).limit(-1L).build());
        while (source.hasNext()) {
            source.next();
        }
        Assertions.assertThrows(NoSuchElementException.class, source::next);
        source.close();
    }

    @Test
    public void streamSplitsCloseBeforeIterationDoesNotThrow() throws IOException {
        // The engine may close the source without ever pulling (e.g. needMoreSplit() false from the start). With
        // the lazy iterator the iterator is still null; close() must null-guard it and still release the
        // underlying planFiles() iterable. MUTATION: dropping the `iterator != null` guard in close() -> NPE -> red.
        IcebergScanPlanProvider provider = providerOver(threeFileTable());
        ConnectorSplitSource source = provider.streamSplits(emptySession(),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                        .filter(Optional.empty()).limit(-1L).build());
        Assertions.assertDoesNotThrow(source::close);
    }

    /** A minimal {@link ConnectorSession} exposing a time zone + session split-size properties (no Mockito). */
    private static final class FakeScanSession implements ConnectorSession {
        private final String timeZone;
        private final Map<String, String> sessionProperties;
        private ConnectorStatementScope statementScope = ConnectorStatementScope.NONE;
        private long catalogId;

        FakeScanSession(String timeZone, Map<String, String> sessionProperties) {
            this.timeZone = timeZone;
            this.sessionProperties = sessionProperties;
        }

        /** Installs a memoizing per-statement scope; share one instance across sessions to mimic one statement. */
        FakeScanSession withScope(ConnectorStatementScope scope) {
            this.statementScope = scope;
            return this;
        }

        /** Plans as another catalog; two catalogs can share one statement's scope. */
        FakeScanSession withCatalogId(long catalogId) {
            this.catalogId = catalogId;
            return this;
        }

        @Override
        public ConnectorStatementScope getStatementScope() {
            return statementScope;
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
            return timeZone;
        }

        @Override
        public String getLocale() {
            return "en_US";
        }

        @Override
        public long getCatalogId() {
            return catalogId;
        }

        @Override
        public String getCatalogName() {
            return "c";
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
            return sessionProperties;
        }
    }

    // --- T04: merge-on-read delete files (convertDelete classification + path normalize + EXPLAIN read-back) ---

    private static DeleteFile positionDeleteFile(String path, FileFormat format, Long lower, Long upper) {
        FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofPositionDeletes()
                .withPath(path)
                .withFormat(format)
                .withFileSizeInBytes(128L)
                .withRecordCount(4L);
        if (lower != null || upper != null) {
            int posField = MetadataColumns.DELETE_FILE_POS.fieldId();
            Map<Integer, ByteBuffer> lowerMap = lower == null ? null : Collections.singletonMap(posField,
                    Conversions.toByteBuffer(MetadataColumns.DELETE_FILE_POS.type(), lower));
            Map<Integer, ByteBuffer> upperMap = upper == null ? null : Collections.singletonMap(posField,
                    Conversions.toByteBuffer(MetadataColumns.DELETE_FILE_POS.type(), upper));
            builder.withMetrics(new Metrics(4L, null, null, null, null, lowerMap, upperMap));
        }
        return builder.build();
    }

    private static DeleteFile deletionVectorFile(String path, long offset, long size) {
        return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofPositionDeletes()
                .withPath(path)
                .withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(256L)
                .withRecordCount(4L)
                .withReferencedDataFile("s3://b/db/t1/f1.parquet")
                .withContentOffset(offset)
                .withContentSizeInBytes(size)
                .build();
    }

    private static DeleteFile equalityDeleteFile(String path, FileFormat format, int... fieldIds) {
        return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofEqualityDeletes(fieldIds)
                .withPath(path)
                .withFormat(format)
                .withFileSizeInBytes(128L)
                .withRecordCount(4L)
                .build();
    }

    private static IcebergScanPlanProvider provider() {
        return new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingIcebergCatalogOps());
    }

    private static TIcebergDeleteFileDesc deleteDesc(String path, int content) {
        TIcebergDeleteFileDesc d = new TIcebergDeleteFileDesc();
        d.setPath(path);
        d.setContent(content);
        return d;
    }

    @Test
    public void convertDeletePositionDeleteCarriesBoundsAndFormat() {
        // POSITION_DELETES (non-PUFFIN) -> content 1, parquet/orc format, [lower,upper] bounds decoded from the
        // delete file's DELETE_FILE_POS bounds. MUTATION: wrong content id / dropped bounds / wrong format -> red.
        DeleteFile delete = positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, 3L, 17L);
        TIcebergDeleteFileDesc d = provider().convertDelete(delete, UnaryOperator.identity()).toThrift();

        Assertions.assertEquals(1, d.getContent());
        Assertions.assertEquals("s3://b/db/t1/pos.parquet", d.getPath());
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, d.getFileFormat());
        Assertions.assertEquals(3L, d.getPositionLowerBound());
        Assertions.assertEquals(17L, d.getPositionUpperBound());
        Assertions.assertFalse(d.isSetFieldIds());
        Assertions.assertFalse(d.isSetContentOffset());
    }

    @Test
    public void convertDeletePositionDeleteWithoutBoundsLeavesThemUnset() {
        // No DELETE_FILE_POS bounds present -> position_lower/upper_bound stay unset (legacy emits them only
        // when present; it stores a -1 sentinel and skips emission). MUTATION: emitting 0/-1 -> red.
        DeleteFile delete = positionDeleteFile("s3://b/db/t1/pos.orc", FileFormat.ORC, null, null);
        TIcebergDeleteFileDesc d = provider().convertDelete(delete, UnaryOperator.identity()).toThrift();

        Assertions.assertEquals(TFileFormatType.FORMAT_ORC, d.getFileFormat());
        Assertions.assertFalse(d.isSetPositionLowerBound());
        Assertions.assertFalse(d.isSetPositionUpperBound());
    }

    @Test
    public void convertDeleteDeletionVectorCarriesBlobRefAndUnsetsFormat() {
        // A PUFFIN position delete is a DELETION VECTOR -> content 3, content_offset/size set, file_format UNSET
        // (legacy setDeleteFileFormat skips PUFFIN). MUTATION: classifying it as content 1 / emitting a format
        // for the puffin blob -> red (BE would mis-read the DV blob).
        DeleteFile delete = deletionVectorFile("s3://b/db/t1/dv.puffin", 16L, 64L);
        TIcebergDeleteFileDesc d = provider().convertDelete(delete, UnaryOperator.identity()).toThrift();

        Assertions.assertEquals(3, d.getContent());
        Assertions.assertFalse(d.isSetFileFormat());
        Assertions.assertEquals(16L, d.getContentOffset());
        Assertions.assertEquals(64L, d.getContentSizeInBytes());
    }

    // --- DV metadata validation (port of upstream #65676 IcebergDeleteFileFilter.validateDeletionVectorMetadata) ---

    @Test
    public void validateDeletionVectorMetadataAcceptsInBoundsBlob() {
        // A well-formed DV blob (offset+length within the puffin file) passes untouched. Guards the four
        // rejection branches below against firing on valid metadata. MUTATION: tightening any bound -> red.
        IcebergScanPlanProvider.validateDeletionVectorMetadata("s3://b/dv.puffin", 256L, 16L, 64L);
    }

    @Test
    public void validateDeletionVectorMetadataRejectsMissingOffsetOrLength() {
        // A puffin DV with no content_offset/size cannot be addressed inside the puffin file; rejecting on the FE
        // (fail loud) beats handing BE a null offset that NPEs deep in range building. MUTATION: dropping the null
        // guard -> the null reaches convertDelete/buildPositionDeleteRange and BE range params.
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergScanPlanProvider.validateDeletionVectorMetadata("s3://b/dv.puffin", 256L, null, 64L));
        Assertions.assertTrue(e.getMessage().contains("misses content offset or length"));
        Assertions.assertTrue(e.getMessage().contains("s3://b/dv.puffin"));
    }

    @Test
    public void validateDeletionVectorMetadataRejectsNegativeValues() {
        // A negative offset/length/file-size is malformed; it would become a bogus (or huge, when reinterpreted)
        // read range on BE. MUTATION: dropping the sign guard -> a negative offset flows to BE.
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergScanPlanProvider.validateDeletionVectorMetadata("s3://b/dv.puffin", 256L, -1L, 64L));
        Assertions.assertTrue(e.getMessage().contains("must be non-negative"));
    }

    @Test
    public void validateDeletionVectorMetadataRejectsRangeOverflow() {
        // offset+length must be checked for long overflow BEFORE the (offset+length > fileSize) test, or the sum
        // wraps negative and silently passes the fileSize check. MUTATION: removing the overflow guard -> a
        // wrapped-negative sum sneaks past the next check.
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergScanPlanProvider.validateDeletionVectorMetadata(
                        "s3://b/dv.puffin", Long.MAX_VALUE, Long.MAX_VALUE, 1L));
        Assertions.assertTrue(e.getMessage().contains("range overflows"));
    }

    @Test
    public void validateDeletionVectorMetadataRejectsRangeBeyondFileSize() {
        // The blob [offset, offset+length) must lie inside the puffin file. 80+40 > 100 addresses bytes past the
        // file end. MUTATION: dropping the fileSize bound -> BE reads/allocates past the file.
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () ->
                IcebergScanPlanProvider.validateDeletionVectorMetadata("s3://b/dv.puffin", 100L, 80L, 40L));
        Assertions.assertTrue(e.getMessage().contains("exceeds file size"));
    }

    @Test
    public void convertDeleteRejectsMalformedDeletionVector() {
        // Wiring proof: the normal merge-on-read path (convertDelete) runs the validation before emitting the DV
        // carrier. A puffin whose blob range (200+100) exceeds its file size (256) is rejected here, never passed
        // to BE. MUTATION: removing the convertDelete call site -> this returns a carrier instead of throwing.
        DeleteFile delete = deletionVectorFile("s3://b/db/t1/dv.puffin", 200L, 100L);
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class, () ->
                provider().convertDelete(delete, UnaryOperator.identity()));
        Assertions.assertTrue(e.getMessage().contains("exceeds file size"));
        Assertions.assertTrue(e.getMessage().contains("dv.puffin"));
    }

    @Test
    public void convertDeleteEqualityDeleteCarriesFieldIds() {
        // EQUALITY_DELETES -> content 2 + the equality field-ids from delete metadata (correct independent of
        // the T06 data-schema dictionary). MUTATION: wrong content id / dropped field-ids -> red (BE projects
        // the wrong columns for the equality match).
        DeleteFile delete = equalityDeleteFile("s3://b/db/t1/eq.parquet", FileFormat.PARQUET, 1, 2);
        TIcebergDeleteFileDesc d = provider().convertDelete(delete, UnaryOperator.identity()).toThrift();

        Assertions.assertEquals(2, d.getContent());
        Assertions.assertEquals(Arrays.asList(1, 2), d.getFieldIds());
        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, d.getFileFormat());
        Assertions.assertFalse(d.isSetPositionLowerBound());
        Assertions.assertFalse(d.isSetContentOffset());
    }

    @Test
    public void convertDeleteNormalizesDeletePathViaContext() {
        // Delete paths live inside iceberg_params (the parent does not normalize them), so the connector must
        // route them through the engine seam (legacy LocationPath.toStorageLocation). BE's S3 factory only
        // opens s3://, so an un-normalized oss:// deletion path silently drops merge-on-read deletes -> wrong
        // rows. MUTATION: handing BE the raw oss:// path -> red.
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingIcebergCatalogOps(), context);
        DeleteFile delete = positionDeleteFile("oss://bucket/db/t1/pos.parquet", FileFormat.PARQUET, null, null);

        TIcebergDeleteFileDesc d =
                provider.convertDelete(delete, provider.newUriNormalizer(Collections.emptyMap())).toThrift();

        Assertions.assertEquals("s3://bucket/db/t1/pos.parquet", d.getPath());
        Assertions.assertTrue(context.normalizedUris.contains("oss://bucket/db/t1/pos.parquet"));
    }

    @Test
    public void getDeleteFilesReadsBackAllPathsIncludingEquality() {
        // The VERBOSE EXPLAIN read-back returns EVERY delete path (incl equality) — the equality/non-equality
        // split legacy keeps in deleteFilesByReferencedDataFile is only for the write/rewrite path, not this
        // deleteFileNum count. MUTATION: filtering out equality deletes here -> red.
        TIcebergFileDesc fd = new TIcebergFileDesc();
        fd.setDeleteFiles(Arrays.asList(
                deleteDesc("s3://b/pos.parquet", 1),
                deleteDesc("s3://b/eq.parquet", 2),
                deleteDesc("s3://b/dv.puffin", 3)));
        TTableFormatFileDesc tf = new TTableFormatFileDesc();
        tf.setIcebergParams(fd);

        Assertions.assertEquals(Arrays.asList("s3://b/pos.parquet", "s3://b/eq.parquet", "s3://b/dv.puffin"),
                provider().getDeleteFiles(tf));
    }

    @Test
    public void getDeleteFilesEmptyWhenNoIcebergParamsOrNoDeletes() {
        IcebergScanPlanProvider provider = provider();
        // null params / no iceberg params / iceberg params without delete_files all -> empty (legacy guards).
        Assertions.assertTrue(provider.getDeleteFiles(null).isEmpty());
        Assertions.assertTrue(provider.getDeleteFiles(new TTableFormatFileDesc()).isEmpty());
        TTableFormatFileDesc tf = new TTableFormatFileDesc();
        tf.setIcebergParams(new TIcebergFileDesc());
        Assertions.assertTrue(provider.getDeleteFiles(tf).isEmpty());
    }

    @Test
    public void planScanAttachesRealPositionDeleteEndToEnd() {
        // End-to-end on a real v2 table: a position delete committed via RowDelta must reach delete_files,
        // proving task.deletes() flows through planScan -> buildRange -> populateRangeParams. MUTATION:
        // never reading task.deletes() (T03 behavior) -> delete_files empty -> red.
        Map<String, String> v2 = Collections.singletonMap(TableProperties.FORMAT_VERSION, "2");
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(), v2);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .commit();
        DeleteFile posDelete = FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath("s3://b/db/t1/pos-delete.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L)
                .withRecordCount(2L)
                .withReferencedDataFile("s3://b/db/t1/f1.parquet")
                .build();
        table.newRowDelta().addDeletes(posDelete).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());
        Assertions.assertEquals(1, ranges.size());

        TFileRangeDesc rangeDesc = populate(ranges.get(0));
        TIcebergFileDesc fd = rangeDesc.getTableFormatParams().getIcebergParams();
        Assertions.assertEquals(1, fd.getDeleteFilesSize());
        TIcebergDeleteFileDesc d = fd.getDeleteFiles().get(0);
        Assertions.assertEquals("s3://b/db/t1/pos-delete.parquet", d.getPath());
        Assertions.assertEquals(1, d.getContent());
        // The EXPLAIN read-back sees the same delete path.
        Assertions.assertEquals(Collections.singletonList("s3://b/db/t1/pos-delete.parquet"),
                provider.getDeleteFiles(rangeDesc.getTableFormatParams()));
    }

    // --- data-path normalization (the gap the T04 parity review surfaced; legacy createIcebergSplit:852) ---

    @Test
    public void planScanNormalizesDataFilePathButKeepsOriginalFilePathRaw() {
        // The range path BE opens MUST be scheme-normalized (oss/cos/obs/s3a -> s3), mirroring legacy
        // createIcebergSplit:852 (2-arg LocationPath.of) + paimon FIX-URI-NORMALIZE — otherwise BE's s3-only
        // factory cannot open an object-store data file at the P6.6 cutover. But original_file_path stays RAW:
        // BE matches position-delete entries against the raw iceberg path (legacy setOriginalFilePath:304).
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "oss://bucket/db/t1/f.parquet", 1024, null, null))
                .commit();
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());
        Assertions.assertEquals(1, ranges.size());

        // MUTATION: emitting the raw oss:// range path (the pre-fix behavior) -> red.
        Assertions.assertEquals("s3://bucket/db/t1/f.parquet", ranges.get(0).getPath().get());
        Assertions.assertTrue(context.normalizedUris.contains("oss://bucket/db/t1/f.parquet"));
        // MUTATION: normalizing original_file_path too -> BE position-delete matching breaks -> red.
        TIcebergFileDesc fd = populate(ranges.get(0)).getTableFormatParams().getIcebergParams();
        Assertions.assertEquals("oss://bucket/db/t1/f.parquet", fd.getOriginalFilePath());
    }

    // --- T05: COUNT(*) pushdown (live manifest count + collapse-to-one count range) ---

    private static List<ConnectorScanRange> planCount(IcebergScanPlanProvider provider, ConnectorSession session,
            boolean countPushdown) {
        // The COUNT-pushdown-aware 7-arg overload the generic PluginDrivenScanNode invokes (limit/
        // requiredPartitions are unused by the iceberg read path). A FRESH handle per call mirrors a real
        // planning pass: PluginDrivenScanNode.currentHandle is a per-query, per-scan-node handle, so the
        // query-scoped fat-handle memo (PERF-01) must never bleed from one test's table to another's (a shared
        // static handle would serve the first scenario's cached table to every later one).
        return provider.planScan(session,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .requiredPartitions(Collections.emptyList()).countPushdown(countPushdown).build());
    }

    @Test
    public void countPushdownCollapsesToSingleRangeWithTotalRecords() {
        // No-delete table; record counts 1024/100 + 2048/100 + 3072/100 = 10+20+30 = total-records 60.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f3.parquet", 3072, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = planCount(provider, null, true);

        // Collapse to ONE range carrying the full snapshot count (paimon parity; the legacy >10000 parallel
        // multi-split trim is dropped). MUTATION: ignoring countPushdown (T04 behavior) -> 3 ranges, each
        // count -1 -> red.
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(60L, ranges.get(0).getPushDownRowCount());
        // Kept whole (NOT byte-tiled): the representative is a whole-file FileScanTask (start 0). MUTATION:
        // running splitFiles in the count path -> a sub-range could start != 0 / more than one range -> red.
        Assertions.assertEquals(0L, ranges.get(0).getStart());
        // table_level_row_count carries the total to BE's count reader.
        Assertions.assertEquals(60L, populate(ranges.get(0)).getTableFormatParams().getTableLevelRowCount());
    }

    @Test
    public void countPushdownUsesLiveDataFileRecordsWhenSnapshotSummaryIsWrong() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2000, null, null))
                .commit();
        Table tableWithWrongSummary = tableWithSnapshotSummary(
                table, Collections.singletonMap("total-records", "999"));
        Assertions.assertEquals("999", tableWithWrongSummary.currentSnapshot().summary().get("total-records"),
                "precondition: the snapshot summary must contain a valid but incorrect positive count");
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(tableWithWrongSummary));

        List<ConnectorScanRange> ranges = planCount(provider, null, true);

        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(30L, ranges.get(0).getPushDownRowCount());
        Assertions.assertEquals(30L, populate(ranges.get(0)).getTableFormatParams().getTableLevelRowCount());
    }

    @Test
    public void countPushdownNotAppliedWithEqualityDeletesScansAll() {
        Map<String, String> v2 = Collections.singletonMap(TableProperties.FORMAT_VERSION, "2");
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(), v2);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 1024, null, null))
                .commit();
        // An equality delete makes total-equality-deletes != "0" -> count NOT pushable.
        table.newRowDelta()
                .addDeletes(equalityDeleteFile("s3://b/db/t1/eq.parquet", FileFormat.PARQUET, 1))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("ignore_iceberg_dangling_delete", "true"));
        List<ConnectorScanRange> ranges = planCount(provider, session, true);

        // The dangling-delete compatibility flag applies only to position deletes. Equality deletes still force
        // the normal scan (every data file, each count -1 so BE reads and counts).
        Assertions.assertEquals(2, ranges.size());
        for (ConnectorScanRange range : ranges) {
            Assertions.assertEquals(-1L, range.getPushDownRowCount());
        }
    }

    @Test
    public void countPushdownWithPositionDeletesNetsDeleteRowsWhenIgnoringDangling() {
        Map<String, String> v2 = Collections.singletonMap(TableProperties.FORMAT_VERSION, "2");
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(), v2);
        // 1000/100 = 10 data records.
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null))
                .commit();
        DeleteFile posDelete = FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath("s3://b/db/t1/pos.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L)
                .withRecordCount(3L)   // total-position-deletes 3
                .withReferencedDataFile("s3://b/db/t1/f1.parquet")
                .build();
        table.newRowDelta().addDeletes(posDelete).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        ConnectorSession session = new FakeScanSession("UTC",
                Collections.singletonMap("ignore_iceberg_dangling_delete", "true"));

        List<ConnectorScanRange> ranges = planCount(provider, session, true);

        // Preserve the compatibility contract without trusting the optional summary: current data-manifest rows
        // minus current position-delete file rows. The flag may still be inaccurate for dangling delete entries.
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(7L, ranges.get(0).getPushDownRowCount());
    }

    @Test
    public void countPushdownWithPositionDeletesScansAllWhenNotIgnoringDangling() {
        Map<String, String> v2 = Collections.singletonMap(TableProperties.FORMAT_VERSION, "2");
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(), v2);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null))
                .commit();
        DeleteFile posDelete = FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath("s3://b/db/t1/pos.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L)
                .withRecordCount(3L)
                .withReferencedDataFile("s3://b/db/t1/f1.parquet")
                .build();
        table.newRowDelta().addDeletes(posDelete).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // No ignore flag (null session -> default false): position deletes present -> not pushable.
        List<ConnectorScanRange> ranges = planCount(provider, null, true);

        // MUTATION: pushing the count without the ignore flag -> a count >= 0 / single collapsed range -> red.
        Assertions.assertFalse(ranges.isEmpty());
        for (ConnectorScanRange range : ranges) {
            Assertions.assertEquals(-1L, range.getPushDownRowCount());
        }
    }

    @Test
    public void countPushdownEmptyTableProducesNoRanges() {
        // Empty table has no representative file, so BE gets 0 ranges and COUNT returns 0.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = planCount(provider, null, true);

        Assertions.assertTrue(ranges.isEmpty());
    }

    @Test
    public void countPushdownFalseDoesNormalMultiRangeScan() {
        // The 7-arg overload with countPushdown=false must behave exactly like the normal scan (no collapse).
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 1024, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = planCount(provider, null, false);

        // MUTATION: collapsing on countPushdown=false -> 1 range -> red.
        Assertions.assertEquals(2, ranges.size());
        for (ConnectorScanRange range : ranges) {
            Assertions.assertEquals(-1L, range.getPushDownRowCount());
        }
    }

    @Test
    public void countPushdownWithRowFilterFallsBackToNormalScan() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 1000, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                        .filter(Optional.of(eqInt("id", 1)))
                        .countPushdown(true)
                        .build());

        Assertions.assertEquals(2, ranges.size());
        for (ConnectorScanRange range : ranges) {
            Assertions.assertEquals(-1L, range.getPushDownRowCount());
        }
    }

    // --- T08: manifest-level scan planning (gated by meta.cache.iceberg.manifest.enable) ---

    private static Map<String, String> manifestCacheProps() {
        Map<String, String> m = new HashMap<>();
        m.put("meta.cache.iceberg.manifest.enable", "true");
        return m;
    }

    /** A provider whose manifest-level path (and IcebergManifestCache) is enabled. */
    private static IcebergScanPlanProvider manifestProvider(Map<String, String> props, Table table,
            IcebergManifestCache cache) {
        return new IcebergScanPlanProvider(IcebergCatalogProperties.of(props), opsReturning(table), null, cache);
    }

    private static List<String> sortedPaths(List<ConnectorScanRange> ranges) {
        List<String> paths = new ArrayList<>();
        for (ConnectorScanRange r : ranges) {
            paths.add(r.getPath().get());
        }
        Collections.sort(paths);
        return paths;
    }

    @Test
    public void scanPropertiesDoNotReadManifestsAndSplitsRetainOrc() throws IOException {
        Table table = createTable("format_cache", SCHEMA, PartitionSpec.unpartitioned());
        for (int i = 0; i < 8; i++) {
            table.newFastAppend().appendFile(dataFile(table.spec(),
                    "s3://b/db/format_cache/" + i + ".orc", 1024, null, null, FileFormat.ORC)).commit();
        }
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(manifestCacheProps()), opsReturning(table), context, cache);
        Map<String, String> props = provider.getScanNodeProperties(emptySession(),
                new IcebergTableHandle("db1", "format_cache"), Collections.emptyList(), Optional.empty());
        Assertions.assertEquals("parquet", props.get("file_format_type"));
        Assertions.assertEquals(0, cache.size(), "scan properties must not load data manifests");
        Assertions.assertEquals(0, context.metadataSubmissions.get(), "scan properties must not prefetch");
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                scanOf(new IcebergTableHandle("db1", "format_cache")).build())) {
            Assertions.assertTrue(source.hasNext());
            Assertions.assertEquals(TFileFormatType.FORMAT_ORC, populate(source.next()).getFormatType());
            Assertions.assertEquals(1, cache.size());
            source.onMoreSplitsRequested();
            Assertions.assertEquals(7, drain(source).size());
        }
        Assertions.assertTrue(context.metadataSubmissions.get() > 0,
                "full scans must retain bounded manifest prefetch after backend demand");
        Assertions.assertEquals(8, cache.size());
    }

    @Test
    public void scanPropertiesLeaveManifestReadErrorsForSplitGeneration() {
        Table table = createTable("format_failure", SCHEMA, PartitionSpec.unpartitioned());
        table.newFastAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/format_failure/one.orc", 1024, null, null, FileFormat.ORC)).commit();
        ManifestFile first = table.currentSnapshot().dataManifests(table.io()).get(0);
        FailOnceFileIO io = new FailOnceFileIO(table.io(), first.path());
        Table wrapped = tableWithIo(table, io);
        IcebergScanPlanProvider provider = manifestProvider(manifestCacheProps(), wrapped,
                new IcebergManifestCache());
        Map<String, String> props = provider.getScanNodeProperties(emptySession(),
                new IcebergTableHandle("db1", "format_failure"), Collections.emptyList(), Optional.empty());
        Assertions.assertEquals("parquet", props.get("file_format_type"));
        Assertions.assertFalse(io.failed.get(), "format initialization must not open the data manifest");
        Assertions.assertThrows(RuntimeException.class, () -> {
            try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                    scanOf(new IcebergTableHandle("db1", "format_failure")).build())) {
                source.hasNext();
            }
        });
        Assertions.assertTrue(io.failed.get(), "the actual split scan must surface the manifest failure");
    }

    @Test
    public void nativeDefaultDoesNotOverrideMixedFileFormats() {
        Table table = createTable("mixed_formats", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.DEFAULT_FILE_FORMAT, "orc"));
        table.newFastAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/mixed/a.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/mixed/b.orc", 1024, null, null, FileFormat.ORC))
                .commit();
        for (Map<String, String> properties : Arrays.asList(manifestCacheProps(), Collections.<String, String>emptyMap())) {
            IcebergScanPlanProvider provider = manifestProvider(properties, table, new IcebergManifestCache());
            Map<String, String> props = provider.getScanNodeProperties(emptySession(),
                    new IcebergTableHandle("db1", "mixed_formats"), Collections.emptyList(), Optional.empty());
            Assertions.assertEquals("parquet", props.get("file_format_type"));
            List<ConnectorScanRange> ranges = provider.planScan(emptySession(), ConnectorScanRequest.builder(
                    new IcebergTableHandle("db1", "mixed_formats"), Collections.emptyList()).build());
            Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET,
                    populate(byPath(ranges, "a.parquet")).getFormatType());
            Assertions.assertEquals(TFileFormatType.FORMAT_ORC,
                    populate(byPath(ranges, "b.orc")).getFormatType());
        }
    }

    @Test
    public void streamingManifestPrefetchWaitsForFurtherBackendDemand() throws IOException {
        Table table = createTable("demand", SCHEMA, PartitionSpec.unpartitioned());
        for (int i = 0; i < 8; i++) {
            table.newFastAppend().appendFile(dataFile(table.spec(),
                    "s3://b/db/demand/" + i + ".parquet", 1024, null, null)).commit();
        }
        Assertions.assertEquals(8, table.currentSnapshot().dataManifests(table.io()).size());
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(manifestCacheProps()), opsReturning(table), context,
                new IcebergManifestCache());
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                scanOf(new IcebergTableHandle("db1", "demand")).build())) {
            List<String> paths = new ArrayList<>();
            paths.add(source.next().getPath().get());
            paths.add(source.next().getPath().get());
            Assertions.assertEquals(0, context.metadataSubmissions.get());
            source.onMoreSplitsRequested();
            while (source.hasNext()) {
                paths.add(source.next().getPath().get());
            }
            Assertions.assertEquals(8, new java.util.HashSet<>(paths).size());
            Assertions.assertTrue(context.metadataSubmissions.get() > 0);
        }
    }

    @Test
    public void rewriteScopeFilteringKeepsPrefetchUntilAnOutputSplitExists() throws IOException {
        Table table = createTable("rewrite_demand", SCHEMA, PartitionSpec.unpartitioned());
        for (int i = 0; i < 8; i++) {
            table.newFastAppend().appendFile(dataFile(table.spec(),
                    "s3://b/db/rewrite/" + i + ".parquet", 1024, null, null)).commit();
        }
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(manifestCacheProps()), opsReturning(table), context,
                new IcebergManifestCache());
        IcebergTableHandle handle = new IcebergTableHandle("db1", "rewrite_demand")
                .withRewriteFileScope(Collections.singleton("s3://b/db/rewrite/not-present.parquet"));
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(), scanOf(handle).build())) {
            Assertions.assertFalse(source.hasNext());
            Assertions.assertTrue(context.metadataSubmissions.get() > 0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void fullyFilteredStreamingScanPrefetchesWithoutBackendDemand(boolean cacheEnabled) throws IOException {
        Table table = createTable("filtered_demand", SCHEMA, PartitionSpec.unpartitioned());
        Map<Integer, ByteBuffer> bounds = Collections.singletonMap(1,
                Conversions.toByteBuffer(Types.IntegerType.get(), 10));
        for (int i = 0; i < 8; i++) {
            DataFile file = DataFiles.builder(table.spec()).withPath("s3://b/db/filtered/" + i + ".parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1024)
                    .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds)).build();
            table.newFastAppend().appendFile(file).commit();
        }
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()), opsReturning(table), context,
                new IcebergManifestCache());
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                scanOf(new IcebergTableHandle("db1", "filtered_demand"))
                        .filter(Optional.of(eqInt("id", -1))).build())) {
            Assertions.assertFalse(source.hasNext());
            Assertions.assertTrue(context.metadataSubmissions.get() > 0);
        }
    }

    @Test
    public void planScanManifestCacheEnabledMatchesSdkPathAndConsumesCache() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/a.parquet", 100, null, null))
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/b.parquet", 200, null, null))
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/c.parquet", 300, null, null))
                .commit();
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");

        // Gate OFF (default): the iceberg SDK splitFiles path (T02).
        List<ConnectorScanRange> sdk = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table))
                .planScan(null, ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        // Gate ON: the manifest-level path that reads manifests through the cache.
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> manifest = manifestProvider(manifestCacheProps(), table, cache)
                .planScan(emptySession(), ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        // WHY: the manifest-level path must enumerate the SAME data files as the SDK path. MUTATION: a mistake
        // in the ported planning (wrong manifest/metrics/residual handling) drops or duplicates files -> red.
        Assertions.assertEquals(sortedPaths(sdk), sortedPaths(manifest));
        Assertions.assertEquals(3, manifest.size());
        // The cache was actually CONSUMED (the data manifest was read + stored). MUTATION: silently using the SDK
        // path despite the enable flag -> cache stays empty -> red.
        Assertions.assertTrue(cache.size() > 0, "the manifest cache must be populated by the gated path");
    }

    @Test
    public void planScanManifestCachePrunesPartitionLikeSdk() {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "/d/p1.parquet", 100, null, "p=1"))
                .appendFile(dataFile(spec, "/d/p2.parquet", 100, null, "p=2"))
                .commit();
        IcebergTableHandle handle = new IcebergTableHandle("db1", "pt");
        Optional<ConnectorExpression> wherePeq1 = Optional.of(eqInt("p", 1));

        List<ConnectorScanRange> sdk = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table))
                .planScan(null, ConnectorScanRequest.builder(handle, Collections.emptyList()).filter(wherePeq1)
                        .build());
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> manifest = manifestProvider(manifestCacheProps(), table, cache)
                .planScan(emptySession(), ConnectorScanRequest.builder(handle, Collections.emptyList())
                        .filter(wherePeq1).build());

        // WHY: partition pruning (ManifestEvaluator + residual) must keep only p=1 in BOTH paths. MUTATION:
        // dropping the residual/metrics prune in the manifest path -> p=2 leaks in -> sizes differ -> red.
        Assertions.assertEquals(sortedPaths(sdk), sortedPaths(manifest));
        Assertions.assertEquals(1, manifest.size());
        Assertions.assertTrue(manifest.get(0).getPath().get().endsWith("p1.parquet"));
    }

    // --- PERF-04: streaming (C17) + COUNT(*) (C18) paths read through the manifest cache, LAZILY ---

    @Test
    public void uncachedManifestProjectionDoesNotDiscardSharedCacheStatistics() {
        Table table = createTable("manifest_projection", SCHEMA, PartitionSpec.unpartitioned());
        Map<Integer, ByteBuffer> bounds = Collections.singletonMap(1,
                Conversions.toByteBuffer(Types.IntegerType.get(), 10));
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath("/d/projection.parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds)).build()).commit();
        ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        ManifestCacheValue full = IcebergManifestLoader.read(manifest, table, manifest.content(), false);
        ManifestCacheValue projected = IcebergManifestLoader.uncachedLoader(table,
                SchemaAwareDataTableScan.manifestColumns(table.newScan()), () -> { }).apply(manifest);
        Assertions.assertEquals(bounds, full.getDataFiles().get(0).lowerBounds());
        Assertions.assertNull(projected.getDataFiles().get(0).lowerBounds());
        Assertions.assertEquals(full.getDataFiles().get(0).path(), projected.getDataFiles().get(0).path());
        Assertions.assertEquals(full.getDataFiles().get(0).recordCount(), projected.getDataFiles().get(0).recordCount());
        Assertions.assertEquals(bounds, full.getDataFiles().get(0).lowerBounds(),
                "the uncached projection must not mutate contents retained for other predicates");
    }

    @Test
    public void uncachedManifestWindowPreservesSdkStreamingForLargeOrUnknownInputs() {
        ManifestFile small = manifestWithFileCounts(10, 100);
        ManifestFile boundary = manifestWithFileCounts(750, 3000);
        ManifestFile oversized = manifestWithFileCounts(751, 3000);
        Assertions.assertFalse(IcebergScanPlanProvider.canBufferManifestFiles(List.of(small), 8),
                "a single SDK manifest already streams without polling");
        Assertions.assertTrue(IcebergScanPlanProvider.canBufferManifestFiles(List.of(small, boundary), 8));
        Assertions.assertFalse(IcebergScanPlanProvider.canBufferManifestFiles(List.of(small, oversized), 8));
        Assertions.assertFalse(IcebergScanPlanProvider.canBufferManifestFiles(
                List.of(small, manifestWithFileCounts(null, 0)), 8));
        Assertions.assertFalse(IcebergScanPlanProvider.canBufferManifestFiles(
                List.of(small, manifestWithFileCounts(Integer.MAX_VALUE, Integer.MAX_VALUE)), 8));
    }

    private static ManifestFile manifestWithFileCounts(Integer added, Integer existing) {
        return manifestWithFileCounts(added, existing, 0);
    }

    private static ManifestFile manifestWithFileCounts(Integer added, Integer existing, Integer deleted) {
        return (ManifestFile) Proxy.newProxyInstance(ManifestFile.class.getClassLoader(),
                new Class<?>[] {ManifestFile.class}, (proxy, method, args) -> {
                    if (method.getName().equals("addedFilesCount")) {
                        return added;
                    }
                    if (method.getName().equals("existingFilesCount")) {
                        return existing;
                    }
                    if (method.getName().equals("deletedFilesCount")) {
                        return deleted;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    @Test
    public void uncachedManifestWindowCountsDeletedEntries() {
        ManifestFile small = manifestWithFileCounts(1, 0, 0);
        Assertions.assertTrue(IcebergScanPlanProvider.canBufferManifestFiles(
                List.of(small, manifestWithFileCounts(1, 0, 3749)), 8));
        Assertions.assertFalse(IcebergScanPlanProvider.canBufferManifestFiles(
                List.of(small, manifestWithFileCounts(1, 0, 3750)), 8),
                "whole-manifest reads also traverse deleted entries before returning the first file");
        Assertions.assertFalse(IcebergScanPlanProvider.canBufferManifestFiles(
                List.of(small, manifestWithFileCounts(1, 0, null)), 8));
        Assertions.assertFalse(IcebergScanPlanProvider.canBufferManifestFiles(
                List.of(small, manifestWithFileCounts(Integer.MAX_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE)), 8));
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void streamingManifestRowPredicatesWithDeletes(boolean cacheEnabled, boolean transformed)
            throws IOException {
        PartitionSpec spec = transformed ? PartitionSpec.builderFor(SCHEMA).bucket("id", 1).build()
                : PartitionSpec.unpartitioned();
        Table table = createTable("row_filter_deletes", SCHEMA, spec, Map.of("format-version", "2"));
        for (int id = 1; id <= 2; id++) {
            Map<Integer, ByteBuffer> bounds = Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), id));
            DataFiles.Builder file = DataFiles.builder(spec).withPath("/d/predicate_" + id + ".parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                    .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds));
            if (transformed) {
                file.withPartitionPath("id_bucket=0");
            }
            table.newFastAppend().appendFile(file.build()).commit();
        }
        FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/d/predicate_delete.parquet").withFormat(FileFormat.PARQUET)
                .withReferencedDataFile("/d/predicate_1.parquet").withFileSizeInBytes(100).withRecordCount(1);
        if (transformed) {
            delete.withPartitionPath("id_bucket=0");
        }
        table.newRowDelta().addDeletes(delete.build()).commit();
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), cache);
        ConnectorScanRequest request = scanOf(new IcebergTableHandle("db1", "row_filter_deletes"))
                .filter(Optional.of(eqInt("id", 1))).build();
        List<ConnectorScanRange> expected = providerOver(table).planScan(null, request);
        List<ConnectorScanRange> actual = drain(provider.streamSplits(emptySession(), request));
        Assertions.assertEquals(1, actual.size());
        Assertions.assertEquals(sortedPaths(expected), sortedPaths(actual));
        Assertions.assertEquals(1, deleteCount(actual.get(0)));
        Assertions.assertEquals(cacheEnabled, cache.size() > 0,
                "cached scans must not silently fall back after failing to bind a row predicate");
    }

    @ParameterizedTest
    @CsvSource({"false,unpartitioned", "true,unpartitioned", "false,bucket", "true,bucket",
            "false,identity", "true,identity"})
    public void streamingDeletePruningMatchesSdkWithoutChangingCachedFiles(boolean cacheEnabled, String layout)
            throws IOException {
        Schema schema = layout.equals("identity") ? PART_SCHEMA : SCHEMA;
        PartitionSpec spec = layout.equals("identity") ? PartitionSpec.builderFor(schema).identity("p").build()
                : layout.equals("bucket") ? PartitionSpec.builderFor(schema).bucket("id", 1).build()
                        : PartitionSpec.unpartitioned();
        Table table = createTable("delete_pruning", schema, spec, Map.of("format-version", "2"));
        for (int i = 0; i < 2; i++) {
            AppendFiles append = table.newFastAppend();
            for (int p = 1; p <= (layout.equals("identity") ? 2 : 1); p++) {
                DataFiles.Builder file = DataFiles.builder(spec).withPath("/d/data_" + i + "_" + p + ".parquet")
                        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                        .withMetrics(new Metrics(1000L, null, null, null, null,
                                Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 1)),
                                Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 1000))));
                if (spec.isPartitioned()) {
                    file.withPartitionPath(layout.equals("identity") ? "p=" + p : "id_bucket=0");
                }
                append.appendFile(file.build());
            }
            append.commit();
        }
        RowDelta delta = table.newRowDelta();
        for (int p = 1; p <= (layout.equals("identity") ? 2 : 1); p++) {
            // Both partitions share one manifest: its summaries cannot eliminate either file individually.
            for (int id : new int[] {1, 500}) {
                Map<Integer, ByteBuffer> bounds = Map.of(1,
                        Conversions.toByteBuffer(Types.IntegerType.get(), id));
                FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(spec).ofEqualityDeletes(1)
                        .withPath("/d/delete_" + id + "_" + p + ".parquet").withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(100)
                        .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds));
                if (spec.isPartitioned()) {
                    delete.withPartitionPath(layout.equals("identity") ? "p=" + p : "id_bucket=0");
                }
                delta.addDeletes(delete.build());
            }
            FileMetadata.Builder unknown = FileMetadata.deleteFileBuilder(spec).ofEqualityDeletes(1)
                    .withPath("/d/unknown_" + p + ".parquet").withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(100).withRecordCount(1);
            if (spec.isPartitioned()) {
                unknown.withPartitionPath(layout.equals("identity") ? "p=" + p : "id_bucket=0");
            }
            delta.addDeletes(unknown.build());
        }
        delta.commit();
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), cache);
        for (int id : new int[] {1, 500, 1}) {
            ConnectorExpression filter = eqInt("id", id);
            if (layout.equals("identity")) {
                filter = new ConnectorAnd(Arrays.asList(filter, eqInt("p", id == 1 ? 1 : 2)));
            }
            ConnectorScanRequest request = scanOf(new IcebergTableHandle("db1", "delete_pruning"))
                    .filter(Optional.of(filter)).build();
            List<ConnectorScanRange> sdk = providerOver(table).planScan(null, request);
            List<ConnectorScanRange> actual = drain(provider.streamSplits(emptySession(), request));
            Assertions.assertEquals(sortedPaths(sdk), sortedPaths(actual));
            Assertions.assertEquals(2, actual.size());
            Map<String, Set<String>> expectedDeletes = sdk.stream().collect(Collectors.toMap(
                    range -> range.getPath().get(), IcebergScanPlanProviderTest::deletePaths));
            for (ConnectorScanRange range : actual) {
                Assertions.assertEquals(2, deleteCount(range), "keep matching and unknown-statistics deletes");
                Assertions.assertEquals(expectedDeletes.get(range.getPath().get()), deletePaths(range));
            }
        }
        Assertions.assertEquals(cacheEnabled, cache.size() > 0);
        if (cacheEnabled) {
            ManifestFile manifest = table.currentSnapshot().deleteManifests(table.io()).get(0);
            Assertions.assertEquals(layout.equals("identity") ? 6 : 3,
                    cache.getCachedManifestValue(manifest, null).getDeleteFiles().size(),
                    "query-local pruning must leave the shared cache complete");
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,false,false", "false,false,true,false", "false,true,false,false", "false,true,true,false",
            "true,false,false,false", "true,false,true,false", "true,true,false,false", "true,true,true,false",
            "false,false,false,true", "true,false,false,true"})
    public void streamingDataProjectionUsesDeleteIndexRequirements(boolean cacheEnabled, boolean equality,
            boolean filtered, boolean explicitStats) throws Exception {
        List<Types.NestedField> fields = new ArrayList<>();
        Map<Integer, ByteBuffer> bounds = new HashMap<>();
        for (int id = 1; id <= 64; id++) {
            fields.add(Types.NestedField.required(id, id == 1 ? "id" : "column_" + id, Types.IntegerType.get()));
            bounds.put(id, Conversions.toByteBuffer(Types.IntegerType.get(), 1));
        }
        Table table = createTable("delete_projection", new Schema(fields), PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        for (int i = 0; i < 2; i++) {
            table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("/d/wide_" + i + ".parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                    .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds)).build()).commit();
        }
        table.newRowDelta().addDeletes(equality
                ? equalityDeleteFile("/d/equality.parquet", FileFormat.PARQUET, 1)
                : positionDeleteFile("/d/position.parquet", FileFormat.PARQUET, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), new IcebergManifestCache());
        java.lang.reflect.Method method = IcebergScanPlanProvider.class.getDeclaredMethod("manifestFileScanTasks",
                TableScan.class, ConnectorSession.class, Table.class, Optional.class, String.class,
                IcebergTableHandle.class);
        method.setAccessible(true);
        TableScan scan = explicitStats ? table.newScan().includeColumnStats() : table.newScan();
        @SuppressWarnings("unchecked")
        CloseableIterable<FileScanTask> tasks = (CloseableIterable<FileScanTask>) method.invoke(provider,
                scan, emptySession(), table, filtered ? Optional.of(eqInt("id", 1)) : Optional.empty(),
                null, new IcebergTableHandle("db1", "delete_projection"));
        int count = 0;
        try (CloseableIterable<FileScanTask> closeable = tasks) {
            for (FileScanTask task : closeable) {
                count++;
                Assertions.assertEquals(1, task.deletes().size());
                if (cacheEnabled || explicitStats) {
                    Assertions.assertEquals(bounds, task.file().lowerBounds());
                } else {
                    Assertions.assertNull(task.file().lowerBounds(),
                            "unrequested evaluation statistics must not remain on the task");
                    Assertions.assertNull(task.file().upperBounds());
                }
            }
        }
        Assertions.assertEquals(2, count);
    }

    @ParameterizedTest
    @CsvSource({"false,none", "false,position", "false,equality", "true,none", "true,position", "true,equality"})
    public void survivorStatisticsMatchRequestedProjection(boolean cached, String deletes) throws Exception {
        List<Types.NestedField> fields = new ArrayList<>();
        for (int id = 1; id <= 65; id++) {
            fields.add(Types.NestedField.required(id,
                    id == 1 ? "id" : id == 65 ? "p" : "column_" + id, Types.IntegerType.get()));
        }
        Schema schema = new Schema(fields);
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = createTable("survivor_stats", schema, spec, Map.of("format-version", "2"));
        for (int value : new int[] {1, 100}) {
            Map<Integer, ByteBuffer> bounds = new HashMap<>();
            for (int id = 1; id <= 65; id++) {
                bounds.put(id, Conversions.toByteBuffer(Types.IntegerType.get(), id == 1 ? value : 1));
            }
            table.newFastAppend().appendFile(DataFiles.builder(spec).withPath("/d/survivor_" + value + ".parquet")
                    .withPartitionPath("p=1").withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                    .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds)).build()).commit();
        }
        if (!deletes.equals("none")) {
            FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(spec);
            if (deletes.equals("equality")) {
                delete.ofEqualityDeletes(1);
                Map<Integer, ByteBuffer> bounds = Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 100));
                delete.withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds));
            } else {
                delete.ofPositionDeletes().withRecordCount(1).withReferencedDataFile("/d/survivor_100.parquet");
            }
            table.newRowDelta().addDeletes(delete.withPath("/d/survivor_delete.parquet").withPartitionPath("p=1")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).build()).commit();
        }
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cached ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), cache);
        for (boolean rowFilter : new boolean[] {false, true}) {
            for (String stats : new String[] {"none", "partial", "key", "all", "empty", "none"}) {
                TableScan scan = table.newScan();
                if (stats.equals("partial")) {
                    scan = scan.includeColumnStats(List.of("column_2"));
                } else if (stats.equals("key")) {
                    scan = scan.includeColumnStats(List.of("id"));
                } else if (stats.equals("all")) {
                    scan = scan.includeColumnStats();
                } else if (stats.equals("empty")) {
                    scan = scan.includeColumnStats(Collections.emptyList());
                }
                String filteredColumn = rowFilter ? "column_2" : "p";
                Map<String, FileScanTask> nativeTasks = new HashMap<>();
                try (CloseableIterable<FileScanTask> sdk =
                        scan.filter(Expressions.equal(filteredColumn, 1)).planFiles()) {
                    for (FileScanTask task : sdk) {
                        nativeTasks.put(task.file().path().toString(), task);
                    }
                }
                try (CloseableIterable<FileScanTask> tasks = manifestTasks(provider, table, scan,
                        Optional.of(eqInt(filteredColumn, 1)), "survivor_stats");
                        CloseableIterator<FileScanTask> iterator = tasks.iterator()) {
                    Function<ManifestFile, ManifestCacheValue> loader = manifestLoader(iterator);
                    for (ManifestFile manifest : table.currentSnapshot().dataManifests(table.io())) {
                        List<DataFile> retained = loader.apply(manifest).getDataFiles();
                        Assertions.assertEquals(1, retained.size());
                        Map<Integer, ByteBuffer> bounds = retained.get(0).lowerBounds();
                        if (cached || stats.equals("all")) {
                            Assertions.assertEquals(65, bounds.size());
                        } else {
                            Set<Integer> expected = new HashSet<>();
                            if (stats.equals("partial")) {
                                expected.add(2);
                            } else if (stats.equals("key")) {
                                expected.add(1);
                            }
                            if (deletes.equals("equality")) {
                                expected.add(1);
                            }
                            if (expected.isEmpty()) {
                                if (stats.equals("empty")) {
                                    Assertions.assertEquals(nativeTasks.get(retained.get(0).path().toString())
                                            .file().lowerBounds(), bounds);
                                } else {
                                    Assertions.assertNull(bounds, "filtering statistics must not remain in the window");
                                }
                            } else {
                                Assertions.assertEquals(expected, bounds.keySet());
                            }
                        }
                    }
                    int count = 0;
                    while (iterator.hasNext()) {
                        FileScanTask task = iterator.next();
                        FileScanTask sdk = nativeTasks.get(task.file().path().toString());
                        count++;
                        Assertions.assertNotNull(sdk);
                        Assertions.assertEquals(sdk.deletes().size(), task.deletes().size(),
                                "equality key statistics must survive until delete association");
                        if (!cached) {
                            Assertions.assertEquals(sdk.file().lowerBounds(), task.file().lowerBounds());
                            Assertions.assertEquals(sdk.file().upperBounds(), task.file().upperBounds());
                        }
                    }
                    Assertions.assertEquals(2, count);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Function<ManifestFile, ManifestCacheValue> manifestLoader(CloseableIterator<FileScanTask> iterator)
            throws Exception {
        java.lang.reflect.Field prefetchField = iterator.getClass().getDeclaredField("manifestIt");
        prefetchField.setAccessible(true);
        java.lang.reflect.Field loaderField = IcebergManifestPrefetcher.class.getDeclaredField("loader");
        loaderField.setAccessible(true);
        return (Function<ManifestFile, ManifestCacheValue>) loaderField.get(prefetchField.get(iterator));
    }

    @ParameterizedTest
    @CsvSource({"false,false,1", "false,false,99", "false,true,1", "false,true,99",
            "true,false,1", "true,false,99", "true,true,1", "true,true,99"})
    public void uncachedManifestRetainsOnlyMatchingDataFiles(boolean cached, boolean evolved, int selected)
            throws Exception {
        List<Types.NestedField> fields = new ArrayList<>();
        for (int id = 1; id <= 64; id++) {
            fields.add(Types.NestedField.required(id, id == 1 ? "id" : "column_" + id, Types.IntegerType.get()));
        }
        Schema schema = new Schema(fields);
        PartitionSpec spec = evolved ? PartitionSpec.builderFor(schema).identity("id").build()
                : PartitionSpec.unpartitioned();
        Table table = createTable("filtered_materialization", schema, spec);
        for (int manifest = 0; manifest < 2; manifest++) {
            AppendFiles append = table.newFastAppend();
            for (int value = 0; value < 16; value++) {
                Map<Integer, ByteBuffer> bounds = new HashMap<>();
                for (int id = 1; id <= 64; id++) {
                    bounds.put(id, Conversions.toByteBuffer(Types.IntegerType.get(), value));
                }
                DataFiles.Builder file = DataFiles.builder(spec)
                        .withPath("/d/materialized_" + manifest + "_" + value + ".parquet")
                        .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                        .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds));
                if (evolved) {
                    file.withPartitionPath("id=" + value);
                }
                append.appendFile(file.build());
            }
            append.commit();
        }
        if (evolved) {
            table.updateSchema().updateColumn("id", Types.LongType.get()).commit();
        }
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cached ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), new IcebergManifestCache());
        try (CloseableIterable<FileScanTask> tasks = manifestTasks(provider, table, table.newScan(),
                Optional.of(eqInt("id", selected)), "filtered_materialization");
                CloseableIterator<FileScanTask> iterator = tasks.iterator()) {
            java.lang.reflect.Field prefetchField = iterator.getClass().getDeclaredField("manifestIt");
            prefetchField.setAccessible(true);
            java.lang.reflect.Field loaderField = IcebergManifestPrefetcher.class.getDeclaredField("loader");
            loaderField.setAccessible(true);
            @SuppressWarnings("unchecked")
            Function<ManifestFile, ManifestCacheValue> loader =
                    (Function<ManifestFile, ManifestCacheValue>) loaderField.get(prefetchField.get(iterator));
            for (ManifestFile manifest : table.currentSnapshot().dataManifests(table.io())) {
                ManifestCacheValue value = loader.apply(manifest);
                Assertions.assertEquals(cached ? 16 : selected == 1 ? 1 : 0, value.getDataFiles().size(),
                        "uncached loader must reject files before retaining a manifest result");
                if (!cached && selected == 1) {
                    DataFile file = value.getDataFiles().get(0);
                    Assertions.assertTrue(file.path().toString().endsWith("_1.parquet"),
                            "retained files must own a copy before the SDK reuses its entry");
                    Assertions.assertNull(file.lowerBounds(), "pruning has finished and no statistics were requested");
                    if (evolved) {
                        Assertions.assertEquals(1L, file.partition().get(0, Long.class));
                    }
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void deleteIndexRetainsOnlyRequiredStatistics(boolean cached, boolean equality) throws Exception {
        List<Types.NestedField> fields = new ArrayList<>();
        Map<Integer, ByteBuffer> bounds = new HashMap<>();
        for (int id = 1; id <= 64; id++) {
            fields.add(Types.NestedField.required(id, id == 1 ? "id" : "column_" + id, Types.IntegerType.get()));
            bounds.put(id, Conversions.toByteBuffer(Types.IntegerType.get(), 1));
        }
        Table table = createTable("compact_delete_stats", new Schema(fields), PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        for (int i = 0; i < 2; i++) {
            table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("/d/wide_" + i + ".parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                    .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds)).build()).commit();
        }
        Map<Integer, ByteBuffer> lower = new HashMap<>(bounds);
        Map<Integer, ByteBuffer> upper = new HashMap<>(bounds);
        int pathId = MetadataColumns.DELETE_FILE_PATH.fieldId();
        if (!equality) {
            lower.put(pathId, Conversions.toByteBuffer(Types.StringType.get(), "/d/wide_0.parquet"));
            upper.put(pathId, Conversions.toByteBuffer(Types.StringType.get(), "/d/wide_1.parquet"));
        }
        FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(table.spec());
        if (equality) {
            builder.ofEqualityDeletes(1);
        } else {
            builder.ofPositionDeletes();
        }
        table.newRowDelta().addDeletes(builder.withPath("/d/payload_delete.parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                .withMetrics(new Metrics(1L, null, null, null, null, lower, upper)).build()).commit();
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cached ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), cache);
        int count = 0;
        try (CloseableIterable<FileScanTask> tasks = manifestTasks(provider, table, table.newScan(),
                Optional.empty(), "compact_delete_stats")) {
            for (FileScanTask task : tasks) {
                count++;
                Assertions.assertEquals(1, task.deletes().size());
                DeleteFile delete = task.deletes().get(0);
                Assertions.assertEquals(Set.of(equality ? 1 : pathId), delete.lowerBounds().keySet());
                Assertions.assertEquals(Set.of(equality ? 1 : pathId), delete.upperBounds().keySet());
                Assertions.assertEquals(1, delete.recordCount());
                Assertions.assertEquals("/d/payload_delete.parquet", delete.path().toString());
            }
        }
        Assertions.assertEquals(2, count);
        if (cached) {
            ManifestFile manifest = table.currentSnapshot().deleteManifests(table.io()).get(0);
            Assertions.assertEquals(lower, cache.getCachedManifestValue(manifest, null)
                    .getDeleteFiles().get(0).lowerBounds(), "request-local compaction must preserve cached statistics");
        }
    }

    @SuppressWarnings("unchecked")
    private static CloseableIterable<FileScanTask> manifestTasks(IcebergScanPlanProvider provider, Table table,
            TableScan scan, Optional<ConnectorExpression> filter, String name) throws Exception {
        java.lang.reflect.Method method = IcebergScanPlanProvider.class.getDeclaredMethod("manifestFileScanTasks",
                TableScan.class, ConnectorSession.class, Table.class, Optional.class, String.class,
                IcebergTableHandle.class);
        method.setAccessible(true);
        return (CloseableIterable<FileScanTask>) method.invoke(provider, scan, emptySession(), table, filter,
                null, new IcebergTableHandle("db1", name));
    }

    @ParameterizedTest
    @CsvSource({"false,1", "false,99", "true,1", "true,99"})
    public void deletePayloadPredicateRunsBeforeStatisticsCompaction(boolean cached, int selected) throws Exception {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "payload", Types.IntegerType.get()));
        Table table = createTable("delete_payload_filter", schema, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        Map<Integer, ByteBuffer> lower = Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 1),
                2, Conversions.toByteBuffer(Types.IntegerType.get(), 1));
        Map<Integer, ByteBuffer> upper = Map.of(1, Conversions.toByteBuffer(Types.IntegerType.get(), 1000),
                2, Conversions.toByteBuffer(Types.IntegerType.get(), 1000));
        for (int i = 0; i < 2; i++) {
            table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("/d/payload_" + i + ".parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                    .withMetrics(new Metrics(1000L, null, null, null, null, lower, upper)).build()).commit();
        }
        table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofEqualityDeletes(1)
                .withPath("/d/with_payload.parquet").withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                .withMetrics(new Metrics(1L, null, null, null, null, lower, lower)).build()).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cached ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), new IcebergManifestCache());
        int count = 0;
        try (CloseableIterable<FileScanTask> tasks = manifestTasks(provider, table, table.newScan(),
                Optional.of(eqInt("payload", selected)), "delete_payload_filter")) {
            for (FileScanTask task : tasks) {
                count++;
                Assertions.assertEquals(selected == 1 ? 1 : 0, task.deletes().size(),
                        "query predicates must see payload statistics before they are discarded");
            }
        }
        Assertions.assertEquals(2, count);
    }

    @Test
    public void borrowedManifestEntriesAreCopiedOnlyForRetainedFiles() throws IOException {
        Table table = createTable("borrowed_files", SCHEMA, PartitionSpec.unpartitioned());
        AppendFiles append = table.newFastAppend();
        for (int i = 0; i < 3; i++) {
            append.appendFile(dataFile(table.spec(), "/d/borrowed_" + i + ".parquet", 100, null, null));
        }
        append.commit();
        ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        DataFile firstBorrowed = null;
        DataFile retained = null;
        String originalPath = null;
        int count = 0;
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, table.io(), table.specs())) {
            for (DataFile file : ManifestReaderAccess.liveFiles(reader)) {
                count++;
                if (firstBorrowed == null) {
                    firstBorrowed = file;
                    originalPath = file.path().toString();
                    retained = file.copy();
                } else {
                    Assertions.assertSame(firstBorrowed, file, "the bridge must not copy rejected entries");
                }
            }
        }
        Assertions.assertEquals(3, count);
        Assertions.assertEquals(originalPath, retained.path().toString());
        Assertions.assertNotEquals(originalPath, firstBorrowed.path().toString());
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    public void uncachedStreamingReportsNativeScanMetrics(boolean historical, boolean earlyStop) throws IOException {
        Table table = createTable("streaming_metrics", SCHEMA, PartitionSpec.unpartitioned());
        for (int i = 0; i < 2; i++) {
            table.newFastAppend().appendFile(dataFile(table.spec(), "/d/report_" + i + ".parquet",
                    100, null, null)).commit();
        }
        long snapshot = table.currentSnapshot().snapshotId();
        int schemaId = table.schema().schemaId();
        table.updateSchema().renameColumn("id", "new_id").commit();
        List<ScanReport> reports = new ArrayList<>();
        ((BaseTable) table).combineMetricsReporter(report -> {
            if (report instanceof ScanReport) {
                reports.add((ScanReport) report);
            }
        });
        IcebergTableHandle handle = new IcebergTableHandle("db1", "streaming_metrics");
        if (historical) {
            handle = handle.withSnapshot(snapshot, null, schemaId);
        }
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table),
                new RecordingConnectorContext(), new IcebergManifestCache());
        ConnectorSplitSource source = provider.streamSplits(emptySession(), scanOf(handle).build());
        Assertions.assertTrue(reports.isEmpty(), "a lazy scan reports only after its source closes");
        try {
            if (earlyStop) {
                Assertions.assertTrue(source.hasNext());
                source.next();
            } else {
                Assertions.assertEquals(2, drain(source).size());
            }
        } finally {
            source.close();
        }
        source.close();
        Assertions.assertEquals(1, reports.size(), "close and iterator close must publish exactly one report");
        ScanReport report = reports.get(0);
        Assertions.assertEquals(snapshot, report.snapshotId());
        Assertions.assertEquals(historical ? schemaId : table.schema().schemaId(), report.schemaId());
        Assertions.assertEquals(2, report.scanMetrics().totalDataManifests().value());
        Assertions.assertEquals(earlyStop ? 1 : 2, report.scanMetrics().resultDataFiles().value());
        Assertions.assertEquals(earlyStop ? 100 : 200, report.scanMetrics().totalFileSizeInBytes().value());
    }

    @ParameterizedTest
    @CsvSource({"false,2", "true,2", "false,6", "true,6"})
    public void uncachedDeleteManifestsReadInParallel(boolean cacheEnabled, int deleteCount) throws Exception {
        Table table = createTable("parallel_delete_manifests", SCHEMA, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        for (int i = 0; i < 2; i++) {
            table.newFastAppend().appendFile(dataFile(table.spec(), "/d/parallel_" + i + ".parquet",
                    1000, null, null)).commit();
        }
        for (int i = 0; i < deleteCount; i++) {
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("/d/delete_" + i + ".parquet").withFormat(FileFormat.PARQUET)
                    .withReferencedDataFile("/d/parallel_0.parquet")
                    .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
        }
        Set<String> deletes = table.currentSnapshot().deleteManifests(table.io()).stream()
                .map(ManifestFile::path).collect(Collectors.toSet());
        Assertions.assertEquals(deleteCount, deletes.size());
        AtomicInteger reads = new AtomicInteger();
        CountDownLatch concurrent = new CountDownLatch(2);
        Table observed = tableWithScanIo(table, manifestStreamObserver(table.io(), deletes, path -> {
            reads.incrementAndGet();
            concurrent.countDown();
            try {
                Assertions.assertTrue(concurrent.await(5, TimeUnit.SECONDS),
                        "the first delete-manifest read must overlap another read");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }));
        ExecutorService workers = Executors.newFixedThreadPool(4);
        ConnectorTaskScheduler scheduler = new ConnectorTaskScheduler() {
            @Override
            public void removeSpaceListener(Runnable onSpace) {
            }

            @Override
            public boolean tryExecute(Runnable task, Consumer<Throwable> onFailure, Runnable onSpace) {
                workers.execute(task);
                return true;
            }

            @Override
            public void execute(Runnable task) {
                workers.execute(task);
            }
        };
        ConnectorSession delegate = new FakeScanSession("UTC", Map.of("iceberg_manifest_load_concurrency", "2"));
        ConnectorSession session = (ConnectorSession) Proxy.newProxyInstance(ConnectorSession.class.getClassLoader(),
                new Class<?>[] {ConnectorSession.class}, (proxy, method, args) ->
                        method.getName().equals("getTaskScheduler") ? scheduler : invoke(method, delegate, args));
        try {
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                    opsReturning(observed), null, new IcebergManifestCache());
            List<ConnectorScanRange> actual = drain(provider.streamSplits(session,
                    scanOf(new IcebergTableHandle("db1", "parallel_delete_manifests")).build()));
            Assertions.assertEquals(2, actual.size());
            Assertions.assertEquals(deletes.size(), reads.get());
            Assertions.assertEquals(deleteCount, actual.stream().mapToInt(IcebergScanPlanProviderTest::deleteCount).sum());
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    public void deleteManifestCancellationStopsQueuedReads() throws Exception {
        Table table = createTable("cancel_delete_manifests", SCHEMA, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2"));
        for (int i = 0; i < 2; i++) {
            table.newFastAppend().appendFile(dataFile(table.spec(), "/d/cancel_" + i + ".parquet",
                    1000, null, null)).commit();
        }
        for (int i = 0; i < 4; i++) {
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("/d/cancel_delete_" + i + ".parquet").withFormat(FileFormat.PARQUET)
                    .withReferencedDataFile("/d/cancel_0.parquet")
                    .withFileSizeInBytes(100).withRecordCount(1).build()).commit();
        }
        Set<String> deletes = table.currentSnapshot().deleteManifests(table.io()).stream()
                .map(ManifestFile::path).collect(Collectors.toSet());
        AtomicInteger reads = new AtomicInteger();
        Table observed = tableWithScanIo(table, manifestStreamObserver(table.io(), deletes,
                path -> reads.incrementAndGet()));
        Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
        CountDownLatch submitted = new CountDownLatch(1);
        ConnectorTaskScheduler scheduler = new ConnectorTaskScheduler() {
            @Override
            public void removeSpaceListener(Runnable onSpace) {
            }

            @Override
            public boolean tryExecute(Runnable task, Consumer<Throwable> onFailure, Runnable onSpace) {
                tasks.add(task);
                submitted.countDown();
                return true;
            }

            @Override
            public void execute(Runnable task) {
                tasks.add(task);
            }
        };
        ConnectorSession delegate = emptySession();
        ConnectorSession session = (ConnectorSession) Proxy.newProxyInstance(ConnectorSession.class.getClassLoader(),
                new Class<?>[] {ConnectorSession.class}, (proxy, method, args) ->
                        method.getName().equals("getTaskScheduler") ? scheduler : invoke(method, delegate, args));
        ConnectorScanRequest request = scanOf(new IcebergTableHandle("db1", "cancel_delete_manifests")).build();
        ExecutorService producer = Executors.newSingleThreadExecutor();
        try {
            Future<ConnectorSplitSource> result = producer.submit(() -> providerOver(observed).streamSplits(session, request));
            Assertions.assertTrue(submitted.await(5, TimeUnit.SECONDS));
            request.getScanContext().cancel();
            ExecutionException failure = Assertions.assertThrows(ExecutionException.class,
                    () -> result.get(5, TimeUnit.SECONDS));
            Throwable cause = failure;
            while (cause.getCause() != null) {
                cause = cause.getCause();
            }
            Assertions.assertInstanceOf(CancellationException.class, cause);
            Runnable task;
            while ((task = tasks.poll()) != null) {
                task.run();
            }
            Assertions.assertEquals(0, reads.get(), "cancelled queued loads must not open a manifest");
        } finally {
            request.getScanContext().cancel();
            producer.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void streamingManifestSchedulingDoesNotRequireCaching(boolean cacheEnabled) throws IOException {
        Table table = createTable("manifest_policy", SCHEMA, PartitionSpec.unpartitioned());
        for (int i = 0; i < 12; i++) {
            table.newFastAppend().appendFile(dataFile(table.spec(),
                    "/d/policy_" + i + ".parquet", 100, null, null)).commit();
        }
        Set<String> manifests = table.currentSnapshot().dataManifests(table.io()).stream()
                .map(ManifestFile::path).collect(Collectors.toSet());
        AtomicInteger reads = new AtomicInteger();
        Table observed = tableWithScanIo(table, manifestStreamObserver(table.io(), manifests,
                path -> reads.incrementAndGet()));
        IcebergManifestCache cache = new IcebergManifestCache();
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(observed), context, cache);
        ConnectorScanRequest request = scanOf(new IcebergTableHandle("db1", "manifest_policy")).build();
        List<String> expected = sortedPaths(providerOver(table).planScan(null, request));
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(), request)) {
            source.onMoreSplitsRequested();
            Assertions.assertEquals(expected, sortedPaths(drain(source)));
        }
        Assertions.assertTrue(context.metadataSubmissions.get() > 0,
                "cache policy must not select the SDK polling path");
        Assertions.assertEquals(manifests.size(), reads.get());
        Assertions.assertEquals(cacheEnabled ? manifests.size() : 0, cache.size());
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(), request)) {
            source.onMoreSplitsRequested();
            Assertions.assertEquals(expected, sortedPaths(drain(source)));
        }
        Assertions.assertEquals(manifests.size() * (cacheEnabled ? 1 : 2), reads.get(),
                "disabled caches must neither retain nor reuse parsed manifests");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void streamingManifestPolicyPreservesEvolvedPartitionsDeletesAndSnapshot(boolean cacheEnabled)
            throws IOException {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("manifest_versions", PART_SCHEMA, spec,
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        for (int partition = 1; partition <= 2; partition++) {
            Map<Integer, ByteBuffer> bounds = Collections.singletonMap(2,
                    Conversions.toByteBuffer(Types.IntegerType.get(), partition));
            table.newFastAppend().appendFile(DataFiles.builder(spec)
                    .withPath("/d/version_p" + partition + ".parquet").withPartitionPath("p=" + partition)
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100)
                    .withMetrics(new Metrics(10L, null, null, null, null, bounds, bounds)).build()).commit();
        }
        long originalSnapshot = table.currentSnapshot().snapshotId();
        int originalSchema = table.schema().schemaId();
        DeleteFile delete = FileMetadata.deleteFileBuilder(spec).ofPositionDeletes()
                .withPath("/d/version_delete.parquet").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(100).withRecordCount(1).withPartitionPath("p=1")
                .withReferencedDataFile("/d/version_p1.parquet").build();
        table.newRowDelta().addDeletes(delete).commit();
        table.updateSchema().updateColumn("p", Types.LongType.get()).commit();
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), new RecordingConnectorContext(), cache);
        List<IcebergTableHandle> handles = List.of(new IcebergTableHandle("db1", "manifest_versions"),
                new IcebergTableHandle("db1", "manifest_versions")
                        .withSnapshot(originalSnapshot, null, originalSchema));
        for (int pass = 0; pass < 2; pass++) {
            for (IcebergTableHandle handle : handles) {
                ConnectorScanRequest request = scanOf(handle).filter(Optional.of(eqInt("p", 1))).build();
                List<ConnectorScanRange> expected = providerOver(table).planScan(null, request);
                List<ConnectorScanRange> actual = drain(provider.streamSplits(emptySession(), request));
                Assertions.assertEquals(sortedPaths(expected), sortedPaths(actual));
                Assertions.assertEquals(1, actual.size());
                Assertions.assertEquals(deleteCount(expected.get(0)), deleteCount(actual.get(0)));
            }
        }
        Assertions.assertEquals(cacheEnabled, cache.size() > 0);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    public void streamingManifestPolicyReadsRewrittenDroppedPartitionSource(boolean cacheEnabled,
            boolean expireWriterSnapshot) throws IOException {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createPersistedTable("dropped_source_stream", PART_SCHEMA, spec,
                Map.of(TableProperties.FORMAT_VERSION, "2"));
        DataFile surviving = dataFile(spec, "/d/dropped_survivor.parquet", 100, null, "p=7");
        DataFile removed = DataFiles.builder(spec).withPath("/d/dropped_null.parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).withRecordCount(1)
                .withPartition(new PartitionData(spec.partitionType())).build();
        table.newFastAppend().appendFile(surviving).appendFile(removed).commit();
        table.updateSpec().removeField("p").commit();
        table.updateSchema().deleteColumn("p").commit();
        table.newFastAppend().appendFile(dataFile(table.spec(), "/d/dropped_new.parquet", 100, null, null)).commit();
        // A metadata delete rewrites the old manifest under a schema that no longer has its source column.
        table.newDelete().deleteFile(removed).commit();
        if (expireWriterSnapshot) {
            table.newFastAppend().appendFile(dataFile(table.spec(),
                    "/d/dropped_after_rewrite.parquet", 100, null, null)).commit();
            table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1000)
                    .retainLast(1).cleanExpiredMetadata(true).commit();
        }
        table = reloadPersistedTable(table);
        int fileCount = expireWriterSnapshot ? 3 : 2;
        Assertions.assertEquals(fileCount, table.currentSnapshot().dataManifests(table.io()).size());
        Assertions.assertEquals(Type.TypeID.UNKNOWN,
                table.specs().get(0).rawPartitionType().fields().get(0).type().typeId());
        IcebergManifestCache cache = new IcebergManifestCache();
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), context, cache);
        IcebergTableHandle handle = new IcebergTableHandle("db1", "dropped_source_stream")
                .withSnapshot(table.currentSnapshot().snapshotId(), null, table.schema().schemaId());
        ConnectorScanRequest request = scanOf(handle).build();
        ConnectorSession session = new FakeScanSession("UTC", Map.of("num_files_in_batch_mode", "1"));
        Assertions.assertEquals(fileCount, provider.streamingSplitEstimate(session, handle, Optional.empty(), false));
        List<ConnectorScanRange> expected = providerOver(table).planScan(null, request);
        Assertions.assertEquals(fileCount, expected.size());
        try (ConnectorSplitSource source = provider.streamSplits(session, request)) {
            source.onMoreSplitsRequested();
            Assertions.assertEquals(sortedPaths(expected), sortedPaths(drain(source)));
        }
        Assertions.assertTrue(context.metadataSubmissions.get() > 0, "keep bounded manifest scheduling");
        Assertions.assertEquals(cacheEnabled ? fileCount : 0, cache.size());
    }

    @ParameterizedTest
    @CsvSource({"false,false,false", "false,false,true", "false,true,false", "false,true,true",
            "true,false,false", "true,false,true", "true,true,false", "true,true,true"})
    public void manifestRewriteAcrossSourceRemovalPreservesDeleteAssociation(boolean cacheEnabled,
            boolean floatingPartition, boolean equalityDelete) throws IOException {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", floatingPartition ? Types.FloatType.get() : Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = createPersistedTable("rewrite_source_removal", schema, spec,
                Map.of(TableProperties.FORMAT_VERSION, "2"));
        for (int i = 0; i < 2; i++) {
            table.newFastAppend().appendFile(dataFile(spec, "/d/rewrite_source_" + i + ".parquet",
                    100, null, "p=7")).commit();
        }
        FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(spec);
        if (equalityDelete) {
            delete.ofEqualityDeletes(1);
        } else {
            delete.ofPositionDeletes();
        }
        table.newRowDelta().addDeletes(delete.withPath("/d/rewrite_source_delete.parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(100).withRecordCount(1)
                .withPartitionPath("p=7").build()).commit();
        String originalDeleteManifest = table.currentSnapshot().deleteManifests(table.io()).get(0).path();
        // The rewrite captures the old typed specs; its commit snapshot uses the later schema without p.
        RewriteManifests rewrite = table.rewriteManifests().clusterBy(file -> file.path().toString());
        table.updateSpec().removeField("p").commit();
        table.updateSchema().deleteColumn("p").commit();
        rewrite.commit();
        table = reloadPersistedTable(table);
        Assertions.assertEquals(originalDeleteManifest,
                table.currentSnapshot().deleteManifests(table.io()).get(0).path());
        Assertions.assertEquals(2, table.currentSnapshot().dataManifests(table.io()).size());
        Assertions.assertNull(table.schemas().get(table.currentSnapshot().schemaId()).findField(2));
        ConnectorScanRequest request = scanOf(new IcebergTableHandle("db1", "rewrite_source_removal")).build();
        List<ConnectorScanRange> expected = providerOver(table).planScan(null, request);
        Assertions.assertEquals(2, expected.size());
        expected.forEach(range -> Assertions.assertEquals(1, deleteCount(range), "native SDK matches the delete"));
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(cacheEnabled ? manifestCacheProps() : Collections.emptyMap()),
                opsReturning(table), context, cache);
        for (int pass = 0; pass < 2; pass++) {
            List<ConnectorScanRange> actual;
            try (ConnectorSplitSource source = provider.streamSplits(emptySession(), request)) {
                source.onMoreSplitsRequested();
                actual = drain(source);
            }
            Assertions.assertEquals(sortedPaths(expected), sortedPaths(actual));
            for (ConnectorScanRange range : actual) {
                Assertions.assertEquals(1, deleteCount(range), "keep every SDK-associated delete");
                Assertions.assertEquals(Set.of("/d/rewrite_source_delete.parquet"), deletePaths(range),
                        "rewritten data and retained deletes must use compatible partition keys");
            }
        }
        Assertions.assertTrue(context.metadataSubmissions.get() > 0, "exercise bounded manifest scheduling");
        Assertions.assertEquals(cacheEnabled ? 3 : 0, cache.size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"equality_fields", "count_capability", "position_count", "streaming_estimate",
            "data_key_probe"})
    public void v4DirectManifestProbesHandleExpiredPartitionSources(String operation) throws IOException {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();
        Table table = createPersistedTable("v4_direct_probes", schema, spec,
                Map.of(TableProperties.FORMAT_VERSION, "4"));
        DataFile original = dataFile(spec, "s3://example-bucket/data/first.parquet", 1000, null, "p=7");
        table.newFastAppend().appendFile(original).commit();
        boolean equality = operation.equals("equality_fields");
        if (!operation.equals("data_key_probe")) {
            FileMetadata.Builder delete = FileMetadata.deleteFileBuilder(spec);
            if (equality) {
                delete.ofEqualityDeletes(1).withPath("s3://example-bucket/data/equality.parquet")
                        .withFormat(FileFormat.PARQUET);
            } else {
                delete.ofPositionDeletes().withPath("s3://example-bucket/data/vector.puffin")
                        .withFormat(FileFormat.PUFFIN).withReferencedDataFile(original.location())
                        .withContentOffset(16).withContentSizeInBytes(64);
            }
            table.newRowDelta().addDeletes(delete.withFileSizeInBytes(128).withRecordCount(1)
                    .withPartitionPath("p=7").build()).commit();
        }
        table.updateSpec().removeField("p").commit();
        table.updateSchema().deleteColumn("p").commit();
        table.newFastAppend().appendFile(dataFile(table.spec(), "s3://example-bucket/data/new.parquet",
                1000, null, null)).commit();
        table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1000).retainLast(1)
                .cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
        table = reloadPersistedTable(table);
        Assertions.assertEquals(Type.TypeID.UNKNOWN, table.specs().get(0).rawPartitionType().fields().get(0)
                .type().typeId());
        Assertions.assertTrue(table.currentSnapshot().allManifests(table.io()).stream()
                .allMatch(manifest -> FileFormat.fromFileName(manifest.path()) == FileFormat.PARQUET));
        IcebergScanPlanProvider provider = manifestProvider(manifestCacheProps(), table, new IcebergManifestCache());
        IcebergTableHandle handle = new IcebergTableHandle("db1", "v4_direct_probes");
        ConnectorSession session = new FakeScanSession("UTC", Map.of("ignore_iceberg_dangling_delete", "true"));
        if (equality) {
            Table view = provider.wrapTableForScan(table);
            Assertions.assertEquals(Set.of(1), IcebergScanPlanProvider.applicableEqualityDeleteFieldIds(
                    view, view.newScan()));
            Assertions.assertFalse(provider.getScanNodeProperties(session, handle, Collections.emptyList(),
                    Optional.empty()).isEmpty());
        } else if (operation.equals("streaming_estimate")) {
            Assertions.assertEquals(-1, provider.streamingSplitEstimate(session, handle, Optional.empty(), true));
        } else if (operation.equals("position_count")) {
            List<ConnectorScanRange> ranges = provider.planScan(session, scanOf(handle).countPushdown(true).build());
            Assertions.assertEquals(1, ranges.size());
            Assertions.assertEquals(19, ranges.get(0).getPushDownRowCount());
        } else {
            Assertions.assertTrue(provider.canServeMetadataOnlyCount(session, handle, Optional.empty()));
        }
    }

    @Test
    public void uncachedStreamingManifestFailurePropagatesWithoutRetryingSdk() throws IOException {
        Table table = createTable("uncached_failure", SCHEMA, PartitionSpec.unpartitioned());
        table.newFastAppend().appendFile(dataFile(table.spec(), "/d/failure.parquet", 100, null, null)).commit();
        table.newFastAppend().appendFile(dataFile(table.spec(), "/d/failure_later.parquet", 100, null, null)).commit();
        Set<String> manifests = table.currentSnapshot().dataManifests(table.io()).stream()
                .map(ManifestFile::path).collect(Collectors.toSet());
        AtomicInteger reads = new AtomicInteger();
        Table observed = tableWithScanIo(table, manifestStreamObserver(table.io(), manifests, path -> {
            reads.incrementAndGet();
            throw new IllegalStateException("injected uncached read failure");
        }));
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(observed),
                new RecordingConnectorContext(), cache);
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                scanOf(new IcebergTableHandle("db1", "uncached_failure")).build())) {
            Assertions.assertThrows(IllegalStateException.class, source::hasNext);
        }
        Assertions.assertEquals(1, reads.get(), "a failed uncached read must not restart SDK planning");
        Assertions.assertEquals(0, cache.size());
    }

    @Test
    public void streamSplitsManifestCacheEnabledMatchesSdkPathAndConsumesCache() throws IOException {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/a.parquet", 100, null, null))
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/b.parquet", 200, null, null))
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/c.parquet", 300, null, null))
                .commit();
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");

        // Cache OFF: the streaming SDK planFiles() path (the pre-PERF-04 behavior).
        List<ConnectorScanRange> sdk = drain(new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table))
                .streamSplits(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList())
                                .filter(Optional.empty()).limit(-1L).build()));
        // Cache ON: streaming must now read manifests THROUGH the cache and yield the SAME files (PERF-04 C17).
        // MUTATION: streaming still bypasses the cache (scan.planFiles()) -> cache stays empty -> red.
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> cached = drain(manifestProvider(manifestCacheProps(), table, cache)
                .streamSplits(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList())
                                .filter(Optional.empty()).limit(-1L).build()));

        Assertions.assertEquals(sortedPaths(sdk), sortedPaths(cached));
        Assertions.assertEquals(3, cached.size());
        Assertions.assertTrue(cache.size() > 0, "the streaming path must populate the manifest cache");
    }

    @Test
    public void streamSplitsManifestCachePrunesPartitionLikeSdk() throws IOException {
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Table table = createTable("pt", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "/d/p1.parquet", 100, null, "p=1"))
                .appendFile(dataFile(spec, "/d/p2.parquet", 100, null, "p=2"))
                .commit();
        IcebergTableHandle handle = new IcebergTableHandle("db1", "pt");
        Optional<ConnectorExpression> wherePeq1 = Optional.of(eqInt("p", 1));

        List<ConnectorScanRange> sdk = drain(new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table))
                .streamSplits(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList())
                                .filter(wherePeq1).limit(-1L).build()));
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> cached = drain(manifestProvider(manifestCacheProps(), table, cache)
                .streamSplits(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList())
                                .filter(wherePeq1).limit(-1L).build()));

        // Partition prune (ManifestEvaluator + residual) keeps only p=1 in BOTH paths. MUTATION: the lazy iterator
        // dropping the residual/metrics prune -> p=2 leaks in -> sizes differ -> red.
        Assertions.assertEquals(sortedPaths(sdk), sortedPaths(cached));
        Assertions.assertEquals(1, cached.size());
        Assertions.assertTrue(cached.get(0).getPath().get().endsWith("p1.parquet"));
    }

    @Test
    public void streamSplitsManifestCacheFlatMapsAcrossDataManifests() throws IOException {
        // Three separate appends -> three data manifests. The lazy flat-map iterator must walk ALL of them (not
        // just the first) and yield every file. MUTATION: advance() not advancing past the first manifest -> < 3.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/a.parquet", 100, null, null))
                .commit();
        table.newAppend().appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/b.parquet", 200, null, null))
                .commit();
        table.newAppend().appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/c.parquet", 300, null, null))
                .commit();
        Assertions.assertTrue(table.currentSnapshot().dataManifests(table.io()).size() >= 2,
                "precondition: multiple data manifests");
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");

        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> cached = drain(manifestProvider(manifestCacheProps(), table, cache)
                .streamSplits(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList())
                                .filter(Optional.empty()).limit(-1L).build()));
        Assertions.assertEquals(3, cached.size(), "the lazy iterator must flat-map across all data manifests");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void cancelledManifestScanStopsWhenEveryFileIsFiltered(boolean rewriteFilter) throws Exception {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(),
                ImmutableMap.of("format-version", "2", "write.format.default", "parquet"));
        Map<Integer, ByteBuffer> bounds = Collections.singletonMap(1,
                Conversions.toByteBuffer(Types.IntegerType.get(), 1));
        for (int i = 0; i < 3; i++) {
            table.newAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath("/d/f" + i + ".parquet").withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(100).withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds))
                    .build()).commit();
        }
        List<ManifestFile> manifests = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(3, manifests.size());
        Set<String> manifestPaths = manifests.stream().map(ManifestFile::path).collect(Collectors.toSet());
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<String> reads = Collections.synchronizedList(new ArrayList<>());
        FileIO fileIO = manifestReadObserver(table.io(), manifestPaths, path -> {
            reads.add(path);
            if (path.equals(manifests.get(0).path())) {
                reading.countDown();
                try {
                    Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        });
        Table wrapped = tableWithIo(table, fileIO);
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = manifestProvider(manifestCacheProps(), wrapped, cache);
        ConnectorScanContext scanContext = new ConnectorScanContext();
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");
        IcebergTableHandle filteredHandle = rewriteFilter
                ? handle.withRewriteFileScope(Collections.singleton("/d/not-in-snapshot.parquet")) : handle;
        ConnectorScanRequest request = ConnectorScanRequest.builder(filteredHandle, Collections.emptyList())
                .filter(rewriteFilter ? Optional.empty() : Optional.of(eqInt("id", 2)))
                .scanContext(scanContext).build();
        ExecutorService workers = Executors.newSingleThreadExecutor();
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(), request)) {
            Future<Boolean> pending = workers.submit(source::hasNext);
            try {
                Assertions.assertTrue(reading.await(10, TimeUnit.SECONDS));
                scanContext.cancel();
                Assertions.assertFalse(pending.isDone(), "the already-entered manifest read is allowed to finish");
                release.countDown();
                ExecutionException stopped = Assertions.assertThrows(ExecutionException.class,
                        () -> pending.get(10, TimeUnit.SECONDS));
                Assertions.assertInstanceOf(CancellationException.class, stopped.getCause());
                Assertions.assertEquals(Collections.singletonList(manifests.get(0).path()), reads,
                        "a filtered scan must stop before opening another manifest");
                Assertions.assertEquals(1, cache.size(), "the completed shared load remains reusable");

                // A different query must consume the cancelled query's completed cache entry normally.
                List<ConnectorScanRange> healthy = drain(provider.streamSplits(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList()).build()));
                Assertions.assertEquals(3, healthy.size());
                Assertions.assertEquals(3, reads.size(), "the first manifest is reused without another read");
            } finally {
                release.countDown();
                workers.shutdownNow();
                Assertions.assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    public void cancellingManifestOwnerDoesNotCancelConcurrentCacheConsumer() throws Exception {
        Table table = threeFileTable(ImmutableMap.of("format-version", "2", "write.format.default", "parquet"));
        ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch bothReading = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        FileIO fileIO = manifestReadObserver(table.io(), Collections.singleton(manifest.path()), path -> {
            reads.incrementAndGet();
            reading.countDown();
            bothReading.countDown();
            try {
                Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        });
        Table wrapped = tableWithIo(table, fileIO);
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = manifestProvider(manifestCacheProps(), wrapped, cache);
        ConnectorScanContext scanContext = new ConnectorScanContext();
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                ConnectorScanRequest.builder(handle, Collections.emptyList()).scanContext(scanContext).build())) {
            Future<Boolean> cancelled = workers.submit(source::hasNext);
            try {
                Assertions.assertTrue(reading.await(10, TimeUnit.SECONDS));
                CountDownLatch consumerStarted = new CountDownLatch(1);
                Future<List<ConnectorScanRange>> healthy = workers.submit(() -> {
                    consumerStarted.countDown();
                    return drain(provider.streamSplits(emptySession(),
                            ConnectorScanRequest.builder(handle, Collections.emptyList()).build()));
                });
                Assertions.assertTrue(consumerStarted.await(10, TimeUnit.SECONDS));
                Assertions.assertTrue(bothReading.await(10, TimeUnit.SECONDS),
                        "unclassified manifest loads must not share possible file-key metadata");
                scanContext.cancel();
                release.countDown();
                ExecutionException stopped = Assertions.assertThrows(ExecutionException.class,
                        () -> cancelled.get(10, TimeUnit.SECONDS));
                Assertions.assertInstanceOf(CancellationException.class, stopped.getCause());
                Assertions.assertEquals(3, healthy.get(10, TimeUnit.SECONDS).size());
                Assertions.assertEquals(2, reads.get(), "each unclassified read owns its IO");
                Assertions.assertNotNull(cache.getCachedManifestValue(manifest, "completed"));
                Assertions.assertEquals(3, drain(provider.streamSplits(emptySession(),
                        ConnectorScanRequest.builder(handle, Collections.emptyList()).build())).size());
                Assertions.assertEquals(2, reads.get(), "completed plaintext entries remain reusable");
            } finally {
                release.countDown();
                workers.shutdownNow();
                Assertions.assertTrue(workers.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void cancelledDeleteManifestReadNeverAdvancesOrFallsBack(boolean failRead) {
        Table table = threeFileTable(ImmutableMap.of("format-version", "2", "write.format.default", "parquet"));
        for (int i = 0; i < 2; i++) {
            table.newRowDelta().addDeletes(positionDeleteFile("/d/delete" + i + ".parquet",
                    FileFormat.PARQUET, null, null)).commit();
        }
        List<ManifestFile> manifests = table.currentSnapshot().deleteManifests(table.io());
        Assertions.assertEquals(2, manifests.size());
        Set<String> manifestPaths = manifests.stream().map(ManifestFile::path).collect(Collectors.toSet());
        ConnectorScanContext scanContext = new ConnectorScanContext();
        List<String> reads = new ArrayList<>();
        FileIO fileIO = manifestReadObserver(table.io(), manifestPaths, path -> {
            reads.add(path);
            scanContext.cancel();
            if (failRead) {
                throw new RuntimeException("injected delete manifest read failure during cancellation");
            }
        });
        AtomicBoolean sdkFallback = new AtomicBoolean();
        Table wrapped = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("io")) {
                        return fileIO;
                    }
                    Object value = invoke(method, table, args);
                    if (!(value instanceof TableScan)) {
                        return value;
                    }
                    return Proxy.newProxyInstance(TableScan.class.getClassLoader(), new Class<?>[] {TableScan.class},
                            (scanProxy, scanMethod, scanArgs) -> {
                                if (scanMethod.getName().equals("planFiles")) {
                                    sdkFallback.set(true);
                                }
                                return invoke(scanMethod, value, scanArgs);
                            });
                });
        IcebergScanPlanProvider provider = manifestProvider(manifestCacheProps(), wrapped, new IcebergManifestCache());
        Assertions.assertThrows(CancellationException.class, () -> {
            try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                    ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                            .scanContext(scanContext).build())) {
                source.hasNext();
            }
        });
        Assertions.assertEquals(Collections.singletonList(manifests.get(0).path()), reads);
        Assertions.assertFalse(sdkFallback.get(), "cancellation must not start a new SDK scan");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void sdkCancellationStopsDataManifestsAndJoinsReaders(boolean fallback) throws Exception {
        int workersInSdk = ThreadPools.WORKER_THREAD_POOL_SIZE;
        int manifestCount = 2 * workersInSdk + 3;
        Table table = createTable("sdk_cancel", SCHEMA, PartitionSpec.unpartitioned(),
                ImmutableMap.of("format-version", "2", "write.format.default", "parquet"));
        // On large hosts the worker count exceeds automatic manifest merging's threshold. Keep one
        // manifest per append so this fixture can saturate every SDK worker before cancellation.
        table.updateProperties().set(TableProperties.MANIFEST_MERGE_ENABLED, "false").commit();
        Map<Integer, ByteBuffer> bounds = Collections.singletonMap(1,
                Conversions.toByteBuffer(Types.IntegerType.get(), 1));
        for (int i = 0; i < manifestCount; i++) {
            table.newAppend().appendFile(DataFiles.builder(table.spec())
                    .withPath("/d/sdk" + i + ".parquet").withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(100).withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds))
                    .build()).commit();
        }
        table.newRowDelta().addDeletes(positionDeleteFile("/d/sdk-delete.parquet",
                FileFormat.PARQUET, null, null)).commit();
        List<ManifestFile> manifests = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(manifestCount, manifests.size());
        Set<String> paths = manifests.stream().map(ManifestFile::path).collect(Collectors.toSet());
        CountDownLatch entered = new CountDownLatch(workersInSdk);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        FileIO observed = manifestReadObserver(table.io(), paths, path -> {
            reads.incrementAndGet();
            entered.countDown();
            awaitManifestReadRelease(release);
        });
        AtomicBoolean cacheFailure = new AtomicBoolean();
        Table wrapped = tableWithScanIo(table, observed);
        if (fallback) {
            Table nativeTable = wrapped;
            // Only the cache caller acquires this IO. The native scan keeps the actual observed SDK FileIO.
            wrapped = (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("io") && cacheFailure.compareAndSet(false, true)) {
                            throw new RuntimeException("injected eager cache IO failure");
                        }
                        return invoke(method, nativeTable, args);
                    });
        }
        IcebergManifestCache cache = new IcebergManifestCache();
        IcebergScanPlanProvider provider = manifestProvider(fallback ? manifestCacheProps()
                : Collections.emptyMap(), wrapped, cache);
        ConnectorScanContext scanContext = new ConnectorScanContext();
        ExecutorService owner = Executors.newSingleThreadExecutor();
        try {
            Future<?> pending = owner.submit(() -> {
                try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                        ConnectorScanRequest.builder(new IcebergTableHandle("db1", "sdk_cancel"),
                                Collections.emptyList()).filter(Optional.of(eqInt("id", 2)))
                                .scanContext(scanContext).build())) {
                    while (source.hasNext()) {
                        source.next();
                    }
                }
                return null;
            });
            awaitSdkReaders(entered, pending, reads, workersInSdk);
            scanContext.cancel();
            Assertions.assertFalse(pending.isDone(), "source close must join the readers still inside FileIO");
            release.countDown();
            ExecutionException stopped = Assertions.assertThrows(ExecutionException.class,
                    () -> pending.get(10, TimeUnit.SECONDS));
            Assertions.assertInstanceOf(CancellationException.class, stopped.getCause());
            Assertions.assertEquals(workersInSdk, reads.get(), "queued and later manifests must not open");
            Assertions.assertEquals(fallback, cacheFailure.get());
            Assertions.assertEquals(fallback ? 1L : 0L, cache.takeStats("q")[2]);
            Assertions.assertFalse(ThreadPools.getWorkerPool().isShutdown());

            List<ConnectorScanRange> healthy = drain(provider.streamSplits(emptySession(),
                    ConnectorScanRequest.builder(new IcebergTableHandle("db1", "sdk_cancel"),
                            Collections.emptyList()).build()));
            Assertions.assertEquals(manifestCount, healthy.size(), "a different scan must remain healthy");
        } finally {
            release.countDown();
            owner.shutdownNow();
            Assertions.assertTrue(owner.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void sdkCancellationStopsDeleteManifestsAndJoinsReaders() throws Exception {
        int workersInSdk = ThreadPools.WORKER_THREAD_POOL_SIZE;
        int manifestCount = 2 * workersInSdk + 3;
        Table table = threeFileTable(ImmutableMap.of("format-version", "2", "write.format.default", "parquet"));
        // Automatic merging would collapse the queued reads when the SDK discovers many host CPUs.
        table.updateProperties().set(TableProperties.MANIFEST_MERGE_ENABLED, "false").commit();
        for (int i = 0; i < manifestCount; i++) {
            table.newRowDelta().addDeletes(positionDeleteFile("/d/sdk-delete" + i + ".parquet",
                    FileFormat.PARQUET, null, null)).commit();
        }
        List<ManifestFile> manifests = table.currentSnapshot().deleteManifests(table.io());
        Assertions.assertEquals(manifestCount, manifests.size());
        Set<String> paths = manifests.stream().map(ManifestFile::path).collect(Collectors.toSet());
        CountDownLatch entered = new CountDownLatch(workersInSdk);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        FileIO observed = manifestStreamObserver(table.io(), paths, path -> {
            reads.incrementAndGet();
            entered.countDown();
            awaitManifestReadRelease(release);
        });
        IcebergScanPlanProvider provider = providerOver(tableWithScanIo(table, observed));
        ConnectorScanContext scanContext = new ConnectorScanContext();
        ExecutorService owner = Executors.newSingleThreadExecutor();
        try {
            Future<?> pending = owner.submit(() -> {
                try (ConnectorSplitSource source = provider.streamSplits(emptySession(),
                        ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"),
                                Collections.emptyList()).scanContext(scanContext).build())) {
                    while (source.hasNext()) {
                        source.next();
                    }
                }
                return null;
            });
            awaitSdkReaders(entered, pending, reads, workersInSdk);
            scanContext.cancel();
            Assertions.assertFalse(pending.isDone(), "eager planning must join readers that have actually started");
            release.countDown();
            ExecutionException stopped = Assertions.assertThrows(ExecutionException.class,
                    () -> pending.get(10, TimeUnit.SECONDS));
            Assertions.assertInstanceOf(CancellationException.class, stopped.getCause());
            Assertions.assertEquals(workersInSdk, reads.get(), "queued delete readers must stop before FileIO");
            Assertions.assertFalse(ThreadPools.getWorkerPool().isShutdown());
        } finally {
            release.countDown();
            owner.shutdownNow();
            Assertions.assertTrue(owner.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private static void awaitSdkReaders(CountDownLatch entered, Future<?> pending,
            AtomicInteger reads, int expected) throws Exception {
        if (!entered.await(10, TimeUnit.SECONDS)) {
            pending.get(1, TimeUnit.SECONDS);
            Assertions.fail("SDK scan finished before readers entered: " + reads.get() + "/" + expected);
        }
    }

    private static void awaitManifestReadRelease(CountDownLatch release) {
        try {
            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /** Bind the observer to the real SDK scan too, instead of overriding only the cache caller's Table.io. */
    private static Table tableWithScanIo(Table table, FileIO fileIO) {
        TableOperations original = ((HasTableOperations) table).operations();
        TableOperations operations = (TableOperations) Proxy.newProxyInstance(TableOperations.class.getClassLoader(),
                new Class<?>[] {TableOperations.class},
                (proxy, method, args) -> method.getName().equals("io") ? fileIO : invoke(method, original, args));
        return new BaseTable(operations, table.name());
    }

    private static FileIO manifestStreamObserver(FileIO delegate, Set<String> paths, Consumer<String> onRead) {
        return new FileIO() {
            @Override
            public InputFile newInputFile(String path) {
                InputFile input = delegate.newInputFile(path);
                return new InputFile() {
                    @Override
                    public long getLength() {
                        return input.getLength();
                    }

                    @Override
                    public String location() {
                        return input.location();
                    }

                    @Override
                    public boolean exists() {
                        return input.exists();
                    }

                    @Override
                    public org.apache.iceberg.io.SeekableInputStream newStream() {
                        if (paths.contains(path)) {
                            onRead.accept(path);
                        }
                        return input.newStream();
                    }
                };
            }

            @Override
            public OutputFile newOutputFile(String path) {
                return delegate.newOutputFile(path);
            }

            @Override
            public void deleteFile(String path) {
                delegate.deleteFile(path);
            }
        };
    }

    private static FileIO manifestReadObserver(FileIO delegate, Set<String> manifestPaths, Consumer<String> onRead) {
        // Implement the primitive method so FileIO's ManifestFile/length overloads also pass this observer.
        return new FileIO() {
            @Override
            public Map<String, String> properties() {
                return delegate.properties();
            }

            @Override
            public InputFile newInputFile(String path) {
                if (manifestPaths.contains(path)) {
                    onRead.accept(path);
                }
                return delegate.newInputFile(path);
            }

            @Override
            public OutputFile newOutputFile(String path) {
                return delegate.newOutputFile(path);
            }

            @Override
            public void deleteFile(String path) {
                delegate.deleteFile(path);
            }
        };
    }

    @Test
    public void countPushdownManifestCacheValidatesEveryFileBeforeCollapse() {
        // Three appends -> three data manifests; manifest-list live-row aggregates sum to 10+20+30 = 60.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null)).commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f3.parquet", 3072, null, null)).commit();
        int totalManifests = table.currentSnapshot().dataManifests(table.io()).size();
        Assertions.assertTrue(totalManifests >= 2, "precondition: multiple data manifests");

        List<ConnectorScanRange> sdk = planCount(
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table)), null, true);
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> cached = planCount(manifestProvider(manifestCacheProps(), table, cache),
                emptySession(), true);

        // Same collapsed single range + same manifest-list-derived count. The placeholder file path may
        // differ (SDK planFiles' ParallelIterable order is non-deterministic), so assert count + shape, not path.
        Assertions.assertEquals(1, sdk.size());
        Assertions.assertEquals(1, cached.size());
        Assertions.assertEquals(60L, cached.get(0).getPushDownRowCount());
        Assertions.assertEquals(sdk.get(0).getPushDownRowCount(), cached.get(0).getPushDownRowCount());
        // Manifest aggregates contain no per-file encryption marker. Validate all entries before choosing
        // a representative, including manifests after the first plaintext file.
        Assertions.assertEquals(totalManifests, cache.size());
    }

    @Test
    public void countPushdownManifestAggregateCacheFailureRetriesSdk() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f3.parquet", 3072, null, null))
                .commit();
        List<ManifestFile> manifests = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertEquals(1, manifests.size());

        FailOnceFileIO fileIO = new FailOnceFileIO(table.io(), manifests.get(0).path());
        Table wrapped = tableWithSnapshotSummary(tableWithIo(table, fileIO),
                Collections.singletonMap("total-records", "not-a-number"));
        IcebergManifestCache cache = new IcebergManifestCache();

        // Usable manifest aggregates must not make the optional cache a query-availability dependency.
        List<ConnectorScanRange> ranges = planCount(
                manifestProvider(manifestCacheProps(), wrapped, cache), emptySession(), true);

        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(60L, ranges.get(0).getPushDownRowCount());
        Assertions.assertTrue(fileIO.failed.get());
        Assertions.assertEquals(1L, cache.takeStats("q")[2]);
    }

    @Test
    public void countPushdownLateManifestCacheFailureRetriesSdk() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 2048, null, null)).commit();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f3.parquet", 3072, null, null)).commit();
        List<ManifestFile> manifests = table.currentSnapshot().dataManifests(table.io());
        Assertions.assertTrue(manifests.size() >= 2, "precondition: failure must occur after iteration starts");

        FailOnceFileIO fileIO = new FailOnceFileIO(table.io(), manifests.get(1).path());
        Table wrapped = tableWithMissingManifestRowsAndIo(table, fileIO);
        IcebergManifestCache cache = new IcebergManifestCache();

        // A lazy phase-two failure must discard the partial accumulator before retrying the SDK path.
        List<ConnectorScanRange> ranges = planCount(
                manifestProvider(manifestCacheProps(), wrapped, cache), emptySession(), true);

        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(60L, ranges.get(0).getPushDownRowCount());
        Assertions.assertTrue(fileIO.failed.get());
        Assertions.assertEquals(1L, cache.takeStats("q")[2]);
    }

    @Test
    public void countPushdownManifestCacheEmptyNullSnapshotReturnsNoRanges() {
        // A never-appended table has no current snapshot. manifestFileScanTasks must keep the null-snapshot
        // guard (empty iterable), not NPE. MUTATION: dropping the guard -> NPE on scan.snapshot() -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> cached = planCount(manifestProvider(manifestCacheProps(), table, cache),
                emptySession(), true);
        Assertions.assertTrue(cached.isEmpty(), "empty (null-snapshot) count with cache enabled yields no ranges");
    }

    @Test
    public void planScanManifestCacheEmptyTableReturnsNoRanges() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> ranges = manifestProvider(manifestCacheProps(), table, cache)
                .planScan(null,
                        ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                        .build());
        // An empty table has no snapshot; the manifest path returns no ranges (legacy parity). MUTATION:
        // NPE-ing on a null snapshot -> red.
        Assertions.assertTrue(ranges.isEmpty());
        Assertions.assertEquals(0, cache.size());
    }

    @Test
    public void planScanManifestGateDisabledByTtlZeroUsesSdkPath() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/a.parquet", 100, null, null))
                .commit();
        Map<String, String> props = manifestCacheProps();
        props.put("meta.cache.iceberg.manifest.ttl-second", "0"); // CacheSpec.isCacheEnabled: ttl==0 disables
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> ranges = manifestProvider(props, table, cache)
                .planScan(null,
                        ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                        .build());
        // enable=true but ttl-second=0 -> gate off -> SDK path -> the cache stays empty. MUTATION: ignoring the
        // ttl!=0 sub-condition -> the manifest path runs -> cache populated -> red.
        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(0, cache.size());
    }

    private static int deleteCount(ConnectorScanRange range) {
        TFileRangeDesc d = populate(range);
        if (!d.getTableFormatParams().isSetIcebergParams()
                || !d.getTableFormatParams().getIcebergParams().isSetDeleteFiles()) {
            return 0;
        }
        return d.getTableFormatParams().getIcebergParams().getDeleteFiles().size();
    }

    private static Set<String> deletePaths(ConnectorScanRange range) {
        return populate(range).getTableFormatParams().getIcebergParams().getDeleteFiles().stream()
                .map(TIcebergDeleteFileDesc::getPath).collect(Collectors.toSet());
    }

    @Test
    public void planScanManifestCacheAssociatesDeletesLikeSdk() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(PartitionSpec.unpartitioned(), "/d/a.parquet", 100, null, null))
                .commit();
        // The position delete is committed in a LATER snapshot (higher sequence number) so it applies to the
        // earlier data file — exactly the case DeleteFileIndex.forDataFile(seq, file) resolves.
        table.newRowDelta()
                .addDeletes(positionDeleteFile("/d/a-pos-del.parquet", FileFormat.PARQUET, null, null))
                .commit();
        IcebergTableHandle handle = new IcebergTableHandle("db1", "t1");

        List<ConnectorScanRange> sdk = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table))
                .planScan(null, ConnectorScanRequest.builder(handle, Collections.emptyList()).build());
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> manifest = manifestProvider(manifestCacheProps(), table, cache)
                .planScan(emptySession(), ConnectorScanRequest.builder(handle, Collections.emptyList()).build());

        Assertions.assertEquals(1, sdk.size());
        Assertions.assertEquals(1, manifest.size());
        // WHY: the manifest-level path must associate the position delete with the data file via the VENDORED
        // DeleteFileIndex (the whole reason it is vendored), matching the SDK path. MUTATION: the vendored
        // DeleteFileIndex failing to attach the delete -> 0 -> red.
        Assertions.assertEquals(1, deleteCount(sdk.get(0)), "the SDK path associates the position delete");
        Assertions.assertEquals(deleteCount(sdk.get(0)), deleteCount(manifest.get(0)));
        // Both the data manifest and the delete manifest were read through the cache.
        Assertions.assertTrue(cache.size() >= 2, "the data + delete manifests must both be cached");
    }

    @Test
    public void streamSplitsManifestCacheResolvesDroppedEqualityDeleteFieldAfterReload() throws IOException {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "old_key", Types.IntegerType.get()),
                Types.NestedField.optional(2, "value", Types.StringType.get()));
        Table table = createPersistedTable("dropped_cache_key", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"));
        table.newAppend().appendFile(dataFile(table.spec(),
                "s3://b/db/dropped_cache_key/f1.parquet", 1024, null, null)).commit();
        table.newRowDelta().addDeletes(equalityDeleteFile(
                "s3://b/db/dropped_cache_key/eq.parquet", FileFormat.PARQUET, 1)).commit();
        table.updateSchema().deleteColumn("old_key").commit();
        Table reloaded = reloadPersistedTable(table);
        IcebergManifestCache cache = new IcebergManifestCache();

        List<ConnectorScanRange> ranges = drain(manifestProvider(manifestCacheProps(), reloaded, cache)
                .streamSplits(emptySession(),
                        ConnectorScanRequest.builder(new IcebergTableHandle("db1", "dropped_cache_key"), Collections.emptyList())
                                .filter(Optional.empty()).limit(-1L).build()));

        Assertions.assertEquals(1, ranges.size());
        Assertions.assertEquals(1, deleteCount(ranges.get(0)));
        Assertions.assertEquals(0L, cache.takeStats("q")[2],
                "historical equality-delete keys must not force the cache path to fail");
    }

    @Test
    public void manifestCacheUsesLatestSchemaForSchemaOnlyMvccPin() throws IOException {
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "k", Types.IntegerType.get()));
        Table table = createPersistedTable("latest_schema_cache", schema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        Map<Integer, ByteBuffer> oldBounds = Collections.singletonMap(
                2, Conversions.toByteBuffer(Types.IntegerType.get(), 1));
        DataFile oldFile = DataFiles.builder(table.spec())
                .withPath(table.location() + "/old.parquet")
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .withMetrics(new Metrics(1L, null, null, null, null, oldBounds, oldBounds))
                .withFormat(FileFormat.PARQUET)
                .build();
        table.newAppend().appendFile(oldFile).commit();
        long pinnedSnapshotId = table.currentSnapshot().snapshotId();
        table.updateSchema().allowIncompatibleChanges().deleteColumn("k").commit();
        table.updateSchema().addRequiredColumn(
                "k", Types.IntegerType.get(), Literal.of(7)).commit();
        Table reloaded = reloadPersistedTable(table);
        IcebergTableHandle latestPin = new IcebergTableHandle("db1", "latest_schema_cache")
                .withSnapshot(pinnedSnapshotId, null, reloaded.schema().schemaId());

        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> ranges = manifestProvider(
                manifestCacheProps(), reloaded, cache).planScan(
                        emptySession(), ConnectorScanRequest.builder(latestPin, Collections.emptyList())
                                .filter(Optional.of(eqInt("k", 7))).build());

        Assertions.assertEquals(1, ranges.size(),
                "the new field's initial default matches old files and must not be pruned by retired-field stats");
        Assertions.assertEquals(1, cache.size(), "the assertion must exercise the manifest-cache path");
        Assertions.assertEquals(0L, cache.takeStats("q")[2], "the cache path must not fall back to the SDK");
    }

    @Test
    public void promotedDateBoundsDoNotPruneNanosecondMatches() {
        Schema oldSchema = new Schema(Types.NestedField.optional(1, "ts", Types.DateType.get()),
                Types.NestedField.optional(2, "id", Types.IntegerType.get()));
        Table table = createTable("promoted_date", oldSchema, PartitionSpec.unpartitioned(),
                Collections.singletonMap(TableProperties.FORMAT_VERSION, "3"));
        Map<Integer, ByteBuffer> bounds = new HashMap<>();
        bounds.put(1, Conversions.toByteBuffer(Types.DateType.get(), 19724));
        bounds.put(2, Conversions.toByteBuffer(Types.IntegerType.get(), 1));
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("/data/retained-date.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withMetrics(new Metrics(1L, null, null, null, null, bounds, bounds))
                .withFormat(FileFormat.PARQUET).build()).commit();
        org.apache.iceberg.TableOperations operations = ((org.apache.iceberg.HasTableOperations) table).operations();
        org.apache.iceberg.TableMetadata base = operations.current();
        // Publish the v3 promotion directly: retained manifests still encode DATE bounds in days.
        operations.commit(base, org.apache.iceberg.TableMetadata.buildFrom(base)
                .setCurrentSchema(new Schema(
                        Types.NestedField.optional(1, "ts", Types.TimestampNanoType.withoutZone()),
                        Types.NestedField.optional(2, "id", Types.IntegerType.get()),
                        Types.NestedField.optional(3, "fresh", Types.TimestampNanoType.withoutZone())), 3).build());
        table.refresh();
        ConnectorExpression filter = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("ts", ConnectorType.of("TIMESTAMP_NS")),
                new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-02 00:00:00"));
        for (IcebergPredicateConverter.Mode mode : IcebergPredicateConverter.Mode.values()) {
            IcebergPredicateConverter converter = IcebergPredicateConverter.forTable(
                    table, table.schema(), java.time.ZoneOffset.UTC, mode);
            Assertions.assertTrue(converter.convert(filter).isEmpty());
            Assertions.assertEquals(1, converter.convert(new ConnectorComparison(ConnectorComparison.Operator.EQ,
                    new ConnectorColumnRef("fresh", ConnectorType.of("TIMESTAMP_NS")),
                    new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-02 00:00:00"))).size(),
                    "fields without historical DATE bounds must retain pushdown");
        }
        // Metadata cleanup may drop the writing schema while the retained snapshot still uses its file.
        table.newAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("/data/new-nanos.parquet").withFileSizeInBytes(100).withRecordCount(1)
                .withFormat(FileFormat.PARQUET).build()).commit();
        table.expireSnapshots().expireOlderThan(System.currentTimeMillis() + 1000)
                .retainLast(1).cleanExpiredMetadata(true).commit();
        table.refresh();
        Assertions.assertTrue(table.schemas().values().stream()
                .noneMatch(retained -> Types.DateType.get().equals(retained.findType(1))));
        for (IcebergPredicateConverter.Mode mode : IcebergPredicateConverter.Mode.values()) {
            Assertions.assertTrue(IcebergPredicateConverter.forTable(
                    table, table.schema(), java.time.ZoneOffset.UTC, mode).convert(filter).isEmpty(),
                    "schema cleanup must not re-enable unsafe DATE bound pruning in " + mode);
        }
        ConnectorScanRequest request = ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "promoted_date"), Collections.emptyList())
                .filter(Optional.of(filter)).build();
        List<ConnectorScanRange> sdk = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table))
                .planScan(emptySession(), request);
        Assertions.assertEquals(2, sdk.size(), "SDK planning must preserve the matching DATE file after cleanup");
        IcebergManifestCache cache = new IcebergManifestCache();
        List<ConnectorScanRange> cached = manifestProvider(manifestCacheProps(), table, cache)
                .planScan(emptySession(), request);
        Assertions.assertEquals(sortedPaths(sdk), sortedPaths(cached));
        Assertions.assertTrue(cache.size() > 0);
        Assertions.assertEquals(0L, cache.takeStats("q")[2], "must exercise cached planning without fallback");
        ConnectorExpression negated = new ConnectorNot(new ConnectorAnd(Arrays.asList(
                new ConnectorComparison(ConnectorComparison.Operator.EQ,
                        new ConnectorColumnRef("ts", ConnectorType.of("TIMESTAMP_NS")),
                        new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-03")),
                new ConnectorComparison(ConnectorComparison.Operator.GT,
                        new ConnectorColumnRef("id", ConnectorType.of("INT")),
                        new ConnectorLiteral(ConnectorType.of("INT"), 0)))));
        ConnectorScanRequest notRequest = ConnectorScanRequest.builder(
                new IcebergTableHandle("db1", "promoted_date"), Collections.emptyList())
                .filter(Optional.of(negated)).build();
        // The retained Jan 2 / id=1 file matches NOT(ts=Jan 3 AND id>0).
        Assertions.assertEquals(2, new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table))
                .planScan(emptySession(), notRequest).size());
        Assertions.assertEquals(2, manifestProvider(manifestCacheProps(), table, cache)
                .planScan(emptySession(), notRequest).size());
    }

    // --- T09: vended credentials (extractVendedToken + static/vended location.* + URI threading) ---

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    public void extractVendedTokenMergesIoPropsAndStorageCredentials(boolean encryptedRest, boolean v4) {
        FakeIcebergTable table = fakeTable("t1");
        Map<String, String> ioProps = new HashMap<>();
        ioProps.put("s3.endpoint", "ep");
        StorageCredential cred =
                StorageCredential.create("s3://b", Collections.singletonMap("s3.access-key-id", "ak"));
        FileIO io = new VendedFileIO(ioProps, Collections.singletonList(cred));
        if (encryptedRest) {
            io = new IcebergRestEncryptionFileIO(io, new java.util.concurrent.atomic.AtomicReference<>(), false);
        }
        table.setIo(new IcebergScanFileIO(v4 ? new IcebergV4FileIO(io, "s3://example-bucket/table") : io,
                () -> { }));

        Map<String, String> token = IcebergScanPlanProvider.extractVendedToken(table, true);

        // WHY: legacy IcebergVendedCredentialsProvider.extractRawVendedCredentials = io.properties() UNION every
        // SupportsStorageCredentials.credentials().config(). MUTATION: dropping the credentials merge ->
        // s3.access-key-id absent -> red.
        Assertions.assertEquals("ep", token.get("s3.endpoint"));
        Assertions.assertEquals("ak", token.get("s3.access-key-id"));
    }

    @Test
    public void extractVendedTokenReturnsIoPropsWhenFileIoHasNoStorageCredentials() {
        FakeIcebergTable table = fakeTable("t1");
        table.setIo(new PropsOnlyFileIO(Collections.singletonMap("s3.endpoint", "ep")));

        // WHY: a non-SupportsStorageCredentials FileIO still contributes its own properties (legacy reads
        // io.properties() unconditionally) and must not crash on the absent credentials() call. MUTATION:
        // unconditional cast to SupportsStorageCredentials -> ClassCastException -> red.
        Assertions.assertEquals(Collections.singletonMap("s3.endpoint", "ep"),
                IcebergScanPlanProvider.extractVendedToken(table, true));
    }

    @Test
    public void extractVendedTokenEmptyWhenFlagDisabled() {
        FakeIcebergTable table = fakeTable("t1");
        StorageCredential cred =
                StorageCredential.create("s3://b", Collections.singletonMap("s3.access-key-id", "ak"));
        table.setIo(new VendedFileIO(Collections.emptyMap(), Collections.singletonList(cred)));

        // WHY: the catalog flag gates extraction (legacy isVendedCredentialsEnabled) BEFORE touching io() — a
        // non-REST / flag-off catalog must extract NOTHING even if the FileIO happens to vend creds. MUTATION:
        // ignoring vendedEnabled -> ak extracted -> red.
        Assertions.assertTrue(IcebergScanPlanProvider.extractVendedToken(table, false).isEmpty());
    }

    @Test
    public void extractVendedTokenEmptyForNullTable() {
        Assertions.assertTrue(IcebergScanPlanProvider.extractVendedToken(null, true).isEmpty());
    }

    @Test
    public void getScanNodePropertiesEmitsStaticStorageCredsAsLocation() {
        FakeIcebergTable table = fakeTable("t1");
        RecordingConnectorContext context = new RecordingConnectorContext();
        Map<String, String> beStatic = new HashMap<>();
        beStatic.put("AWS_ACCESS_KEY", "ak");
        beStatic.put("AWS_SECRET_KEY", "sk");
        beStatic.put("AWS_ENDPOINT", "ep");
        context.storageProperties = Collections.singletonList(fakeBackendStorage(beStatic));
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        // WHY (B-9): BE's native (FILE_S3) reader understands ONLY AWS_* canonical keys; the connector must ship
        // the engine-normalized creds under location.*, never the raw aliases (403 on a private bucket).
        // MUTATION: dropping the static-creds block (the gap this task fixes) -> location.AWS_ACCESS_KEY absent
        // -> red.
        Assertions.assertEquals("ak", props.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("sk", props.get("location.AWS_SECRET_KEY"));
        Assertions.assertEquals("ep", props.get("location.AWS_ENDPOINT"));
    }

    @Test
    public void getScanNodePropertiesPrefersOssOverGenericS3Fallback() {
        FakeIcebergTable table = fakeTable("t1");
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.storageProperties = Arrays.asList(
                new FakeS3CompatibleStorageProperties("OSS").backendProperties(ImmutableMap.of(
                        "AWS_ENDPOINT", "https://oss-cn-beijing.aliyuncs.com",
                        "AWS_REGION", "cn-beijing",
                        "use_path_style", "false")),
                new FakeS3CompatibleStorageProperties("S3").backendProperties(ImmutableMap.of(
                        "AWS_ENDPOINT", "https://s3.cn-beijing.amazonaws.com",
                        "AWS_REGION", "cn-beijing",
                        "use_path_style", "true",
                        "AWS_CREDENTIALS_PROVIDER_TYPE", "DEFAULT")));
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        Assertions.assertEquals("https://oss-cn-beijing.aliyuncs.com",
                props.get("location.AWS_ENDPOINT"));
        Assertions.assertEquals("false", props.get("location.use_path_style"));
        Assertions.assertNull(props.get("location.AWS_CREDENTIALS_PROVIDER_TYPE"),
                "generic S3-only properties must not leak into an explicitly matched OSS scan");
    }

    @Test
    public void getScanNodePropertiesOverlaysVendedCredsOverStatic() {
        FakeIcebergTable table = fakeTable("t1");
        // A non-empty FileIO props map -> a non-empty vended token when the flag is on.
        table.setIo(new PropsOnlyFileIO(Collections.singletonMap("s3.endpoint", "x")));
        RecordingConnectorContext context = new RecordingConnectorContext();
        Map<String, String> beStatic = new HashMap<>();
        beStatic.put("AWS_ACCESS_KEY", "static-ak");
        beStatic.put("AWS_ENDPOINT", "static-ep");
        context.storageProperties = Collections.singletonList(fakeBackendStorage(beStatic));
        Map<String, String> vended = new HashMap<>();
        vended.put("AWS_ACCESS_KEY", "vended-ak");
        vended.put("AWS_SECRET_KEY", "vended-sk");
        vended.put("AWS_ENDPOINT", "vended-ep");
        context.vendedBeProps = vended;
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(restVendedFlagOn()), opsReturning(table), context);

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        // WHY: vended creds must overlay (win over) the static location key on collision (legacy precedence).
        // MUTATION: overlaying static AFTER vended (or no vended overlay) -> location.AWS_ACCESS_KEY != vended-ak
        // -> red.
        Assertions.assertEquals("vended-ak", props.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("vended-sk", props.get("location.AWS_SECRET_KEY"));
        Assertions.assertEquals("vended-ep", props.get("location.AWS_ENDPOINT"));
    }

    @Test
    public void getScanNodePropertiesOmitsVendedWhenFlagDisabled() {
        FakeIcebergTable table = fakeTable("t1");
        // Even a credential-bearing FileIO must yield no vended overlay when the catalog flag is off.
        table.setIo(new PropsOnlyFileIO(Collections.singletonMap("s3.endpoint", "x")));
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.vendedBeProps = Collections.singletonMap("AWS_ACCESS_KEY", "vended-ak");
        // No vended flag -> default false.
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        // WHY: the catalog flag gates the vended overlay (legacy isVendedCredentialsEnabled). Flag off -> empty
        // token -> vendStorageCredentials returns empty -> no vended location.*. MUTATION: ignoring the flag ->
        // location.AWS_ACCESS_KEY=vended-ak present -> red.
        Assertions.assertFalse(props.containsKey("location.AWS_ACCESS_KEY"), "flag off -> no vended overlay");
    }

    @Test
    public void getScanNodePropertiesOmitsVendedWhenFlagSetButNonRestFlavor() {
        FakeIcebergTable table = fakeTable("t1");
        table.setIo(new PropsOnlyFileIO(Collections.singletonMap("s3.endpoint", "x")));
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.vendedBeProps = Collections.singletonMap("AWS_ACCESS_KEY", "vended-ak");
        // The vended flag is set, but the catalog flavor is HMS (not REST). Legacy isVendedCredentialsEnabled is
        // `instanceof IcebergRestProperties && flag`, so a non-REST catalog NEVER vends even with the flag set.
        Map<String, String> hmsWithRestFlag = new HashMap<>();
        hmsWithRestFlag.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_HMS);
        hmsWithRestFlag.put("iceberg.rest.vended-credentials-enabled", "true");
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(hmsWithRestFlag), opsReturning(table), context);

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        // WHY: legacy gates vended on the REST metastore type (instanceof IcebergRestProperties), not just the
        // flag; a misconfigured non-REST catalog carrying the flag must NOT vend (parity). MUTATION: gating on
        // the flag alone -> location.AWS_ACCESS_KEY=vended-ak present -> red.
        Assertions.assertFalse(props.containsKey("location.AWS_ACCESS_KEY"),
                "non-REST flavor -> no vended overlay even with the flag set");
    }

    @Test
    public void getScanNodePropertiesNoContextEmitsNoLocation() {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        // 2-arg ctor -> context == null (offline harness path).
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        // WHY: with no context the connector cannot normalize creds, so it emits NO location.* (never raw
        // aliases). MUTATION: NPE on null context, or emitting location.* -> red.
        Assertions.assertTrue(props.keySet().stream().noneMatch(k -> k.startsWith("location.")),
                "no context -> no location.* keys");
    }

    @Test
    public void getScanNodePropertiesSkipsStorageWithoutBackendModelAndMergesRest() {
        FakeIcebergTable table = fakeTable("t1");
        RecordingConnectorContext context = new RecordingConnectorContext();
        Map<String, String> beMap = new HashMap<>();
        beMap.put("AWS_ACCESS_KEY", "ak");
        beMap.put("AWS_ENDPOINT", "ep");
        // A typed list mixing a backend WITHOUT a BE model (toBackendProperties() empty — the HDFS case) and a
        // real object-store backend: exercises the .ifPresent skip and the multi-entry putAll merge.
        context.storageProperties = Arrays.asList(fakeStorageWithoutBackend(), fakeBackendStorage(beMap));
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        Map<String, String> props = provider.getScanNodeProperties(
                null, new IcebergTableHandle("db1", "t1"), Collections.emptyList(), Optional.empty());

        // WHY: a StorageProperties with no BE model (Optional.empty) must be SKIPPED, never crash, while a real
        // object-store entry alongside it still ships its AWS_* under location.* (the merge loop). MUTATION:
        // .ifPresent -> .get()/.orElseThrow() -> NoSuchElementException on the empty entry -> red.
        Assertions.assertEquals("ak", props.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("ep", props.get("location.AWS_ENDPOINT"));
    }

    @Test
    public void planScanThreadsVendedTokenIntoDataAndDeletePathNormalize() {
        Map<String, String> v2 = Collections.singletonMap(TableProperties.FORMAT_VERSION, "2");
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned(), v2);
        table.newAppend()
                .appendFile(dataFile(table.spec(), "oss://b/db/t1/f1.parquet", 1024, null, null))
                .commit();
        table.newRowDelta()
                .addDeletes(positionDeleteFile("oss://b/db/t1/pos.parquet", FileFormat.PARQUET, null, null))
                .commit();
        RecordingConnectorContext context = new RecordingConnectorContext();
        // No vended flag -> the extracted token is empty; the in-memory FileIO's properties() throws (a test
        // artifact, unlike a real REST FileIO), so flag-on extraction is exercised separately by the
        // extractVendedToken / getScanNodeProperties overlay tests with an injected FileIO. Here we prove the
        // PLUMBING: planScan routes BOTH the data and delete paths through the 2-arg normalizeStorageUri,
        // passing the per-table vended token (empty here, but the MAP, not null).
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());
        Assertions.assertEquals(1, ranges.size());

        // WHY: both the data-file path and the delete-file path must route through the 2-arg
        // normalizeStorageUri carrying the per-table vended token (T09), so REST object-store paths normalize
        // via the vended map. MUTATION: dropping the normalization -> the data/delete paths stay oss://
        // (un-normalized) -> red; reverting to the 1-arg normalize -> the recording fake's 1-arg form folds to
        // a NULL token -> lastVendedToken == null != the extracted (empty) map -> red.
        Assertions.assertEquals("s3://b/db/t1/f1.parquet", ranges.get(0).getPath().get());
        TIcebergFileDesc fd = populate(ranges.get(0)).getTableFormatParams().getIcebergParams();
        Assertions.assertEquals("s3://b/db/t1/pos.parquet", fd.getDeleteFiles().get(0).getPath());
        Assertions.assertEquals(IcebergScanPlanProvider.extractVendedToken(table, false), context.lastVendedToken);
    }

    @Test
    public void planScanDerivesUriNormalizerOncePerScanNotPerFile() {
        // C3 PERF GUARD: the vended token is scan-invariant, so the expensive token->storage-config
        // derivation must be built ONCE per scan and reused for every file path — not rebuilt per data file.
        // Drive a scan over three data files and assert the connector entered newStorageUriNormalizer exactly
        // once while still normalizing all three paths. MUTATION: reverting to a per-file
        // context.normalizeStorageUri (re-deriving the config per file) leaves newNormalizerCount == 0 (the
        // once-per-scan seam is never used) -> red; dropping a path's normalize -> normalizeCount != 3 -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "oss://b/db/t1/f1.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "oss://b/db/t1/f2.parquet", 1024, null, null))
                .appendFile(dataFile(table.spec(), "oss://b/db/t1/f3.parquet", 1024, null, null))
                .commit();
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());

        Assertions.assertEquals(3, ranges.size());
        Assertions.assertEquals(1, context.newNormalizerCount);
        Assertions.assertEquals(3, context.normalizeCount);
    }

    @Test
    public void convertDeleteNormalizesDeletePathViaVendedToken() {
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingIcebergCatalogOps(), context);
        DeleteFile delete = positionDeleteFile("oss://bucket/db/t1/pos.parquet", FileFormat.PARQUET, null, null);
        Map<String, String> token = Collections.singletonMap("s3.access-key-id", "ak");

        TIcebergDeleteFileDesc d = provider.convertDelete(delete, provider.newUriNormalizer(token)).toThrift();

        // WHY: the scan-scoped normalizer must bake in the vended token so the delete path normalizes via the
        // 2-arg seam (T09). MUTATION: dropping the token / the 1-arg normalize -> lastVendedToken != token -> red.
        Assertions.assertEquals("s3://bucket/db/t1/pos.parquet", d.getPath());
        Assertions.assertEquals(token, context.lastVendedToken);
    }

    // --- T10 parity gap-fills (audit wf_9d88fe61-5c7) ---

    @Test
    public void planScanDefaultSplitHeuristicTilesAndMaxFileSplitNumCapCollapses() {
        // PP-1: the DEFAULT split heuristic (determineTargetFileSplitSize, splitFiles:738) + the
        // max_file_split_num cap escalation were never exercised by a range count — the existing split test
        // forces the file_split_size override branch (:727), and the small-file tests never sub-split. Drive
        // BOTH branches on one 96MB file WITHOUT split offsets, so the iceberg fixed-size splitter tiles it by
        // the heuristic's target size directly (an offset-aware file would cut at every row group and ignore a
        // larger target, making the cap's effect invisible to a count assertion).
        long mb = 1024L * 1024L;
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/big.parquet", 96 * mb, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // (1) DEFAULT heuristic (NO file_split_size override): total 96MB << maxSplitSize*maxInitialSplitNum
        // (12.8GB) so no escalation -> 32MB initial target; the 100000-file cap is far below 32MB -> the file
        // tiles into >1 contiguous ranges. MUTATION: bypassing determineTargetFileSplitSize (whole file) -> 1
        // range -> red. (This is the default branch, distinct from the override branch the existing test drives.)
        List<ConnectorScanRange> def = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());
        Assertions.assertTrue(def.size() > 1, "default heuristic must tile the 96MB file, got " + def.size());
        def.sort((a, b) -> Long.compare(a.getStart(), b.getStart()));
        long expectedStart = 0;
        long total = 0;
        for (ConnectorScanRange r : def) {
            Assertions.assertEquals(expectedStart, r.getStart(), "default-heuristic ranges must tile contiguously");
            expectedStart += r.getLength();
            total += r.getLength();
        }
        Assertions.assertEquals(96 * mb, total, "the default-heuristic ranges must cover the whole file");

        // (2) max_file_split_num=1 forces minSplitSizeForMaxNum = ceil(96MB/1) = 96MB, so the cap raises the
        // target to the whole file -> exactly ONE range. This is the ONLY test driving the cap escalation
        // (Math.max(result, minSplitSizeForMaxNum)). MUTATION: dropping the cap -> target stays 32MB -> >1 -> red.
        ConnectorSession capOne = new FakeScanSession("UTC", Collections.singletonMap("max_file_split_num", "1"));
        List<ConnectorScanRange> capped = provider.planScan(capOne,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t1"), Collections.emptyList())
                .build());
        Assertions.assertEquals(1, capped.size(), "max_file_split_num=1 must collapse to one whole-file range");
        Assertions.assertEquals(0L, capped.get(0).getStart());
        Assertions.assertEquals(96 * mb, capped.get(0).getLength());
    }

    @Test
    public void planScanPartitionBearingFileWithNoIdentityValuesEmitsNoColumnsFromPath() {
        // NF-1: a table partitioned by a NON-identity transform (bucket) is partition-bearing (spec id set) but
        // has ZERO identity columns-from-path — the T03 Bug2 shape (partition evolution / bucket-only spec). The
        // range must report isPartitionBearing()==true (so the engine does NOT fall back to Hive path-parsing,
        // which throws on iceberg's non-key=value layout) yet emit an EMPTY partition-values list and NO
        // columns-from-path. The carrier unit test pins isPartitionBearing in isolation; this drives the empty
        // path end-to-end through buildRange. MUTATION: deriving isPartitionBearing from a non-empty values list
        // -> false here -> the engine path-parses -> red.
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).bucket("id", 4).build();
        Table table = createTable("ev", PART_SCHEMA, spec);
        table.newAppend()
                .appendFile(dataFile(spec, "s3://b/db/ev/f.parquet", 512, null, "id_bucket=0", FileFormat.PARQUET))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "ev"), Collections.emptyList())
                .build());
        Assertions.assertEquals(1, ranges.size());
        ConnectorScanRange range = ranges.get(0);
        Assertions.assertTrue(range.isPartitionBearing(), "a bucket-partitioned file is partition-bearing");
        Assertions.assertTrue(range.getPartitionValues().isEmpty(), "no identity columns -> empty partition values");

        TFileRangeDesc rd = populate(range);
        Assertions.assertTrue(rd.getTableFormatParams().getIcebergParams().isSetPartitionSpecId(),
                "partition-bearing -> spec id is emitted");
        Assertions.assertFalse(rd.isSetColumnsFromPathKeys(), "no identity values -> no columns-from-path keys");
        Assertions.assertFalse(rd.isSetColumnsFromPath());
        Assertions.assertFalse(rd.isSetColumnsFromPathIsNull());
    }

    @Test
    public void convertDeletePositionDeleteTreatsStoredMinusOneBoundAsUnset() {
        // G1: a genuinely-STORED -1L DELETE_FILE_POS bound (distinct from an ABSENT bounds map) must collapse to
        // UNSET (readPositionBound:483 `value == -1L -> null`), mirroring legacy IcebergDeleteFileFilter's -1
        // sentinel. The existing no-bounds test passes a null map (early return), never reaching the value==-1L
        // arm. MUTATION: dropping the `|| value == -1L` arm (emitting -1 as a real bound) -> red.
        DeleteFile bothMinusOne = positionDeleteFile("s3://b/db/t1/pos.parquet", FileFormat.PARQUET, -1L, -1L);
        TIcebergDeleteFileDesc d = provider().convertDelete(bothMinusOne, UnaryOperator.identity()).toThrift();
        Assertions.assertEquals(1, d.getContent());
        Assertions.assertFalse(d.isSetPositionLowerBound());
        Assertions.assertFalse(d.isSetPositionUpperBound());

        // Mixed: only the -1L bound is dropped; a real lower bound still emits.
        DeleteFile mixed = positionDeleteFile("s3://b/db/t1/pos2.parquet", FileFormat.PARQUET, 3L, -1L);
        TIcebergDeleteFileDesc m = provider().convertDelete(mixed, UnaryOperator.identity()).toThrift();
        Assertions.assertEquals(3L, m.getPositionLowerBound());
        Assertions.assertFalse(m.isSetPositionUpperBound());
    }

    @Test
    public void extractVendedTokenCredentialWinsOnKeyCollision() {
        // VC-2: extractVendedToken seeds io.properties() then putAll(credential.config()), so on a DUPLICATE key
        // the server-vended StorageCredential WINS (legacy IcebergVendedCredentialsProvider ordering). The
        // existing merge test uses disjoint keys and cannot pin this precedence. MUTATION: seeding credentials
        // first then overlaying io.properties() -> s3.access-key-id == "io-ak" -> red.
        FakeIcebergTable table = fakeTable("t1");
        Map<String, String> ioProps = new HashMap<>();
        ioProps.put("s3.access-key-id", "io-ak");   // colliding key, io value
        ioProps.put("s3.endpoint", "io-ep");        // disjoint key, must survive
        StorageCredential cred =
                StorageCredential.create("s3://b", Collections.singletonMap("s3.access-key-id", "cred-ak"));
        table.setIo(new VendedFileIO(ioProps, Collections.singletonList(cred)));

        Map<String, String> token = IcebergScanPlanProvider.extractVendedToken(table, true);
        Assertions.assertEquals("cred-ak", token.get("s3.access-key-id"));
        Assertions.assertEquals("io-ep", token.get("s3.endpoint"));
    }

    @Test
    public void planScanCombinesPartitionPruneDeleteAndPathNormalizeOnOneRange() {
        // G2 + E2E-1 + E2E-2: a real-query shape legacy builds in a single createIcebergSplit pass — a partitioned
        // v2 object-store table with a position delete, scanned under WHERE p=1. The existing delete e2e tests all
        // use UNPARTITIONED tables, so the co-existence of partition + delete + normalization carriers on the ONE
        // range a predicate leaves was never pinned. The surviving p=1 range must carry TOGETHER: (a) a
        // scheme-normalized data path with a RAW original_file_path, (b) partition columns-from-path, (c) its
        // position delete (also scheme-normalized). MUTATION: a predicate path skipping delete attachment, or the
        // partition block clobbering the delete block (or vice-versa), drops one of these -> red.
        PartitionSpec spec = PartitionSpec.builderFor(PART_SCHEMA).identity("p").build();
        Map<String, String> v2 = Collections.singletonMap(TableProperties.FORMAT_VERSION, "2");
        Table table = createTable("pt", PART_SCHEMA, spec, v2);
        table.newAppend()
                .appendFile(dataFile(spec, "oss://b/db/pt/p=1/a.parquet", 512, null, "p=1"))
                .appendFile(dataFile(spec, "oss://b/db/pt/p=2/b.parquet", 512, null, "p=2"))
                .commit();
        // Position delete on the p=1 data file, committed in a LATER snapshot (higher seq) and tagged to the p=1
        // partition so DeleteFileIndex.forDataFile resolves it to a.parquet only.
        DeleteFile posDelete = FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath("oss://b/db/pt/p=1/a-pos-del.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L)
                .withRecordCount(2L)
                .withPartitionPath("p=1")
                .withReferencedDataFile("oss://b/db/pt/p=1/a.parquet")
                .build();
        table.newRowDelta().addDeletes(posDelete).commit();
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider =
                new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table), context);

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "pt"), Collections.emptyList())
                .filter(Optional.of(eqInt("p", 1))).build());

        // (a) predicate pruned p=2 -> exactly the p=1 data file survives, scheme-normalized; original raw.
        Assertions.assertEquals(1, ranges.size());
        ConnectorScanRange range = ranges.get(0);
        Assertions.assertEquals("s3://b/db/pt/p=1/a.parquet", range.getPath().get());
        TFileRangeDesc rd = populate(range);
        TIcebergFileDesc fd = rd.getTableFormatParams().getIcebergParams();
        Assertions.assertEquals("oss://b/db/pt/p=1/a.parquet", fd.getOriginalFilePath());
        // (b) partition columns-from-path on the surviving range.
        Assertions.assertEquals(Collections.singletonList("p"), rd.getColumnsFromPathKeys());
        Assertions.assertEquals(Collections.singletonList("1"), rd.getColumnsFromPath());
        Assertions.assertEquals(Collections.singletonList(false), rd.getColumnsFromPathIsNull());
        Assertions.assertEquals("[\"1\"]", fd.getPartitionDataJson());
        // (c) the position delete attached to THIS range, path scheme-normalized.
        Assertions.assertEquals(1, fd.getDeleteFilesSize());
        Assertions.assertEquals("s3://b/db/pt/p=1/a-pos-del.parquet", fd.getDeleteFiles().get(0).getPath());
        Assertions.assertEquals(1, fd.getDeleteFiles().get(0).getContent());
    }

    // --- T09 helpers ---

    private static FakeIcebergTable fakeTable(String name) {
        // Keep a normal write default on this credential fixture. Read-side scan properties use a native
        // default and must not call FakeIcebergTable.newScan() to infer the physical file format.
        Map<String, String> properties =
                Collections.singletonMap(TableProperties.DEFAULT_FILE_FORMAT, "parquet");
        FakeIcebergTable table = new FakeIcebergTable(
                name, SCHEMA, PartitionSpec.unpartitioned(), "s3://b/" + name, properties);
        table.setScanTable(createTable(name, SCHEMA, PartitionSpec.unpartitioned(), properties));
        return table;
    }

    /** Catalog props with BOTH the REST flavor and the vended flag on — the two-part legacy gate. */
    private static Map<String, String> restVendedFlagOn() {
        Map<String, String> props = new HashMap<>();
        props.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        props.put("iceberg.rest.vended-credentials-enabled", "true");
        return props;
    }

    /** A fe-filesystem {@link StorageProperties} whose toBackendProperties().toMap() returns the given
     * BE-canonical map — mirrors how a real object-store binding hands BE creds to the connector (P1-T04). */
    private static StorageProperties fakeBackendStorage(Map<String, String> beMap) {
        BackendStorageProperties backend = new BackendStorageProperties() {
            @Override
            public BackendStorageKind backendKind() {
                return BackendStorageKind.S3_COMPATIBLE;
            }

            @Override
            public Map<String, String> toMap() {
                return beMap;
            }
        };
        return new StorageProperties() {
            @Override
            public String providerName() {
                return "fake";
            }

            @Override
            public StorageKind kind() {
                return StorageKind.OBJECT_STORAGE;
            }

            @Override
            public FileSystemType type() {
                return FileSystemType.S3;
            }

            @Override
            public Map<String, String> rawProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> matchedProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Optional<BackendStorageProperties> toBackendProperties() {
                return Optional.of(backend);
            }
        };
    }

    /** A fe-filesystem {@link StorageProperties} with NO backend model — toBackendProperties() defaults to
     * Optional.empty() (the HDFS case: no typed BE binding in fe-filesystem). */
    private static StorageProperties fakeStorageWithoutBackend() {
        return new StorageProperties() {
            @Override
            public String providerName() {
                return "no-be";
            }

            @Override
            public StorageKind kind() {
                return StorageKind.HDFS_COMPATIBLE;
            }

            @Override
            public FileSystemType type() {
                return FileSystemType.HDFS;
            }

            @Override
            public Map<String, String> rawProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> matchedProperties() {
                return Collections.emptyMap();
            }
        };
    }

    // --- T05: system-table (JNI) serialized-split scan path (planScan on an iceberg $sys handle) ---

    @Test
    public void planScanForSystemTableSerializesEachFileScanTaskAsJniSplit() {
        // A $snapshots handle plans through the metadata table (MetadataTableUtils.createMetadataTableInstance):
        // each metadata FileScanTask is serialized with the Iceberg 1.10.1 Schema UID and emitted as a JNI
        // split carrying ONLY serialized_split + FORMAT_JNI + table_level_row_count=-1, mirroring legacy
        // IcebergScanNode.doGetSystemTableSplits + setIcebergParams. MUTATION: routing the sys handle through
        // the normal data-file path (resolveTable + buildRange) -> the range carries the f1.parquet path and no
        // serialized_split -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "snapshots", -1L, null, -1L),
                        Collections.emptyList())
                .build());

        Assertions.assertFalse(ranges.isEmpty(), "the $snapshots metadata table must plan at least one split");
        for (ConnectorScanRange range : ranges) {
            String serialized = ((IcebergScanRange) range).getSerializedSplit();
            Assertions.assertNotNull(serialized, "every sys split must carry a serialized FileScanTask");
            Assertions.assertFalse(serialized.isEmpty());
            Assertions.assertEquals(IcebergSystemTableSerialization.ICEBERG_1_10_1_SCHEMA_UID,
                    IcebergSystemTableSerialization.schemaUid(serialized));
            TFileRangeDesc rangeDesc = populate(range);
            Assertions.assertEquals(TFileFormatType.FORMAT_JNI, rangeDesc.getFormatType());
            Assertions.assertEquals(serialized,
                    rangeDesc.getTableFormatParams().getIcebergParams().getSerializedSplit());
            Assertions.assertEquals(-1L, rangeDesc.getTableFormatParams().getTableLevelRowCount());
        }
    }

    @Test
    public void planScanForSystemTableSplitDeserializesThroughTheBeJniReaderPath() throws Exception {
        // The strongest FE-reachable byte-shape parity check: the serialized_split must be consumable EXACTLY
        // as BE's IcebergSysTableJniScanner consumes it —
        // IcebergSystemTableSerialization.deserializeFromBase64(...).asDataTask().rows() — and must carry the
        // METADATA-table
        // schema ($snapshots), not the base table's. (Cross-version / classloader interop is P6.8 docker e2e.)
        // MUTATION: serializing anything other than the FileScanTask (e.g. the DataFile) -> deserialize /
        // asDataTask() fails or yields the wrong schema -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "snapshots", -1L, null, -1L),
                        Collections.emptyList())
                .build());

        long snapshotRows = 0;
        for (ConnectorScanRange range : ranges) {
            FileScanTask task =
                    IcebergSystemTableSerialization.deserializeFromBase64(
                            ((IcebergScanRange) range).getSerializedSplit());
            // the deserialized task exposes the $snapshots metadata schema, not the base table's columns.
            Assertions.assertNotNull(task.schema().findField("snapshot_id"),
                    "the serialized split must carry the metadata-table ($snapshots) schema");
            Assertions.assertNull(task.schema().findField("name"),
                    "the serialized split must NOT carry the base table's columns");
            try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
                Iterator<StructLike> it = rows.iterator();
                while (it.hasNext()) {
                    it.next();
                    snapshotRows++;
                }
            }
        }
        Assertions.assertEquals(1L, snapshotRows, "one commit -> the $snapshots table has one row");
    }

    @Test
    public void planScanForSystemTableHonorsTheSnapshotPin() throws Exception {
        // Iceberg system tables are legal time-travel targets (deviation (1)): the connector must apply the
        // snapshot pin to the metadata-table scan (legacy createTableScan -> scan.useSnapshot). $files is the
        // time-travel-observable table: it lists the data files LIVE in the pinned snapshot. S1 has one file;
        // after S2 the latest $files lists two. Pinned to S1 the connector must read only S1's view (one file
        // row), proving the pin flows into buildScan. MUTATION: bypassing buildScan / dropping the pin (reading
        // latest) -> two rows -> red. (NB: $snapshots ignores useSnapshot — it always lists all snapshots from
        // current metadata — so it is NOT observable here; legacy has the identical no-op, both apply the pin.)
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        long s1 = table.currentSnapshot().snapshotId();
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        long latestRows = countSerializedSplitRows(provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "files", -1L, null, -1L),
                        Collections.emptyList())
                .build()));
        long pinnedRows = countSerializedSplitRows(provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "files", s1, null, -1L),
                        Collections.emptyList())
                .build()));

        Assertions.assertEquals(2L, latestRows, "latest $files should list both data files");
        Assertions.assertEquals(1L, pinnedRows, "pinned-to-S1 $files should list only S1's file");
    }

    @Test
    public void planScanForStaticSystemTableDoesNotSelectSnapshot() throws Exception {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable(
                                "db1", "t1", "snapshots", Long.MAX_VALUE, null, -1L),
                        Collections.emptyList())
                .build());

        // Static metadata scans enumerate metadata history and ignore snapshot selection. Calling useSnapshot
        // first only rejects expired pins even though it cannot fence the rows returned by this table type.
        Assertions.assertEquals(1L, countSerializedSplitRows(ranges));
    }

    @Test
    public void planScanForAllMetadataTablesDoesNotSelectSnapshotOrRef() throws Exception {
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(
                dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        for (String systemTable : Arrays.asList(
                "all_data_files", "all_delete_files", "all_files", "all_manifests", "all_entries")) {
            Assertions.assertDoesNotThrow(() -> provider.planScan(null,
                    ConnectorScanRequest.builder(
                            IcebergTableHandle.forSystemTable(
                                    "db1", "t1", systemTable, Long.MAX_VALUE, null, -1L),
                            Collections.emptyList())
                    .build()), systemTable + " must ignore an unsupported snapshot pin");
            Assertions.assertDoesNotThrow(() -> provider.planScan(null,
                    ConnectorScanRequest.builder(
                            IcebergTableHandle.forSystemTable(
                                    "db1", "t1", systemTable, table.currentSnapshot().snapshotId(), "main", -1L),
                            Collections.emptyList())
                    .build()), systemTable + " must ignore an unsupported ref pin");
        }
    }

    @Test
    public void planScanForSystemTableLoadsMetadataInsideTheAuthScope() {
        // The base-table load + metadata-table build run inside ONE context.executeAuthenticated, so the
        // FE-injected Kerberos UGI covers the remote base load (mirrors IcebergConnectorMetadata.loadSysTable /
        // legacy IcebergSysExternalTable.getSysIcebergTable). The base table is loaded by its BARE name, never a
        // "$snapshots" suffix. MUTATION: resolving the metadata table OUTSIDE the auth wrap -> authCount 0 -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        RecordingIcebergCatalogOps ops = opsReturning(table);
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), ops, context);

        provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "snapshots", -1L, null, -1L),
                        Collections.emptyList())
                .build());

        Assertions.assertEquals(1, context.authCount);
        Assertions.assertEquals("db1", ops.lastLoadDb);
        Assertions.assertEquals("t1", ops.lastLoadTable);
    }

    @Test
    public void planScanForSystemTableCarriesPredicateAsResidualForBe() throws Exception {
        // Predicate pushdown for a SYS table is FE-reachable as the RESIDUAL carried on the serialized
        // FileScanTask: planSystemTableScan -> buildScan -> scan.filter(record_count==10) records the
        // converted predicate as the metadata scan's residual, which BE's IcebergSysTableJniScanner applies
        // when reading $files rows. NB: a metadata-COLUMN predicate is a residual, NOT a manifest prune, so
        // the FE-visible row count is unchanged (verified: 2 vs 2) — the row-level prune happens at BE read
        // time; the FE plan-time prune is the SNAPSHOT pin (see planScanForSystemTableHonorsTheSnapshotPin).
        // MUTATION: dropping the `filter` arg on the sys path (planSystemTableScan ignores it) -> the
        // residual stays alwaysTrue even with a predicate -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1000, null, null))
                .appendFile(dataFile(table.spec(), "s3://b/db/t1/f2.parquet", 100, null, null))
                .commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        // record_count is an iceberg LONG field of the $files metadata schema; the converter resolves it by
        // name and pushes a BIGINT equality.
        ConnectorExpression recordCountEq10 = new ConnectorComparison(ConnectorComparison.Operator.EQ,
                new ConnectorColumnRef("record_count", ConnectorType.of("BIGINT")),
                new ConnectorLiteral(ConnectorType.of("BIGINT"), 10L));

        String unfilteredResidual = firstSysSplitResidual(provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "files", -1L, null, -1L),
                        Collections.emptyList())
                .build()));
        String filteredResidual = firstSysSplitResidual(provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "files", -1L, null, -1L),
                        Collections.emptyList())
                .filter(Optional.of(recordCountEq10)).build()));

        // No predicate -> the metadata scan carries no residual (alwaysTrue); a pushable predicate -> the
        // residual references record_count, proving the converted filter reached scan.filter.
        Assertions.assertTrue(unfilteredResidual.equalsIgnoreCase("true"),
                "with no predicate the sys metadata scan must carry no residual; got: " + unfilteredResidual);
        Assertions.assertTrue(filteredResidual.contains("record_count"),
                "a pushable $files predicate must be carried as the scan residual for BE; got: " + filteredResidual);
    }

    private static String firstSysSplitResidual(List<ConnectorScanRange> ranges) throws Exception {
        Assertions.assertFalse(ranges.isEmpty(), "the metadata table must plan at least one split");
        FileScanTask task =
                IcebergSystemTableSerialization.deserializeFromBase64(
                        ((IcebergScanRange) ranges.get(0)).getSerializedSplit());
        return task.residual().toString();
    }

    @Test
    public void planScanForSystemTableSetsDummyPathOnEverySplit() {
        // Every sys split's path is the sentinel "/dummyPath" (IcebergScanPlanProvider.SYS_TABLE_DUMMY_PATH):
        // a metadata-table split carries its payload in serialized_split and BE never opens a real file path
        // for it (mirrors legacy doGetSystemTableSplits, which sets a dummy path). The earlier T05 tests only
        // assert path on data ranges they supply themselves; this pins the provider-built sys-range path.
        // MUTATION: building the sys range with the real data-file path instead of SYS_TABLE_DUMMY_PATH ->
        // path != "/dummyPath" -> red.
        Table table = createTable("t1", SCHEMA, PartitionSpec.unpartitioned());
        table.newAppend().appendFile(dataFile(table.spec(), "s3://b/db/t1/f1.parquet", 1024, null, null)).commit();
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));

        List<ConnectorScanRange> ranges = provider.planScan(null,
                ConnectorScanRequest.builder(
                        IcebergTableHandle.forSystemTable("db1", "t1", "snapshots", -1L, null, -1L),
                        Collections.emptyList())
                .build());

        Assertions.assertFalse(ranges.isEmpty(), "the $snapshots metadata table must plan at least one split");
        for (ConnectorScanRange range : ranges) {
            Assertions.assertEquals("/dummyPath", range.getPath().get(),
                    "every iceberg sys split must carry the sentinel dummy path");
        }
    }

    @Test
    public void projectedFieldIdsHandlesPrimitiveProjection() {
        Set<Integer> projected = IcebergScanPlanProvider.projectedFieldIds(
                SCHEMA, Collections.singletonList(new IcebergColumnHandle("id", 1)));

        Assertions.assertEquals(Collections.singleton(1), projected);
    }

    @Test
    public void projectedFieldIdsIncludesNestedDescendants() {
        Schema nestedSchema = new Schema(Types.NestedField.optional(10, "payload",
                Types.StructType.of(
                        Types.NestedField.optional(11, "name", Types.StringType.get()),
                        Types.NestedField.optional(12, "score", Types.IntegerType.get()))));

        Set<Integer> projected = IcebergScanPlanProvider.projectedFieldIds(
                nestedSchema, Collections.singletonList(new IcebergColumnHandle("payload", 10)));

        Assertions.assertEquals(ImmutableSet.of(10, 11, 12), projected);
    }

    @Test
    public void projectedFieldIdsExcludeUnselectedNestedSiblings() {
        Schema nestedSchema = new Schema(Types.NestedField.optional(10, "payload",
                Types.StructType.of(
                        Types.NestedField.optional(11, "name", Types.StringType.get()),
                        Types.NestedField.optional(12, "score", Types.IntegerType.get()))));
        ConnectorColumnHandle handle = new IcebergColumnHandle("payload", 10)
                .withProjectedFieldIds(ImmutableSet.of(10, 11));

        Set<Integer> projected = IcebergScanPlanProvider.projectedFieldIds(
                nestedSchema, Collections.singletonList(handle));

        Assertions.assertEquals(ImmutableSet.of(10, 11), projected);
        Assertions.assertFalse(projected.contains(12));
    }

    @Test
    public void projectedFieldIdsIncludeDescendantsWhenAccessEndsAtNestedField() {
        Schema nestedSchema = new Schema(Types.NestedField.optional(10, "payload",
                Types.StructType.of(
                        Types.NestedField.optional(11, "details", Types.StructType.of(
                                Types.NestedField.optional(12, "name", Types.StringType.get()),
                                Types.NestedField.optional(13, "score", Types.IntegerType.get()))),
                        Types.NestedField.optional(14, "unselected", Types.LongType.get()))));
        ConnectorColumnHandle handle = new IcebergColumnHandle("payload", 10)
                .withProjectedFieldIds(ImmutableSet.of(10, 11));

        Set<Integer> projected = IcebergScanPlanProvider.projectedFieldIds(
                nestedSchema, Collections.singletonList(handle));

        Assertions.assertEquals(ImmutableSet.of(10, 11, 12, 13), projected);
        Assertions.assertFalse(projected.contains(14));
    }

    @Test
    public void projectedFieldIdsAcceptCollectionFieldsInSelectedRoot() {
        Schema nestedSchema = new Schema(Types.NestedField.optional(10, "payload",
                Types.StructType.of(
                        Types.NestedField.optional(11, "items", Types.ListType.ofOptional(12,
                                Types.StructType.of(Types.NestedField.optional(
                                        13, "name", Types.StringType.get())))),
                        Types.NestedField.optional(14, "attributes", Types.MapType.ofOptional(
                                15, 16, Types.StringType.get(),
                                Types.StructType.of(Types.NestedField.optional(
                                        17, "value", Types.IntegerType.get())))),
                        Types.NestedField.optional(18, "unselected", Types.LongType.get()))));
        ConnectorColumnHandle handle = new IcebergColumnHandle("payload", 10)
                .withProjectedFieldIds(ImmutableSet.of(10, 11, 13, 14, 17));

        Set<Integer> projected = IcebergScanPlanProvider.projectedFieldIds(
                nestedSchema, Collections.singletonList(handle));

        Assertions.assertEquals(ImmutableSet.of(10, 11, 13, 14, 17), projected);

        Set<Integer> wholeColumn = IcebergScanPlanProvider.projectedFieldIds(
                nestedSchema, Collections.singletonList(new IcebergColumnHandle("payload", 10)));
        Assertions.assertEquals(ImmutableSet.of(10, 11, 12, 13, 14, 15, 16, 17, 18), wholeColumn);
    }

    @Test
    public void projectedFieldIdsRejectIdsOutsideTheSelectedRoot() {
        Schema nestedSchema = new Schema(
                Types.NestedField.optional(10, "payload", Types.StructType.of(
                        Types.NestedField.optional(11, "name", Types.StringType.get()))),
                Types.NestedField.optional(20, "other", Types.IntegerType.get()));
        ConnectorColumnHandle handle = new IcebergColumnHandle("payload", 10)
                .withProjectedFieldIds(ImmutableSet.of(10, 20));

        Assertions.assertThrows(IllegalStateException.class, () ->
                IcebergScanPlanProvider.projectedFieldIds(
                        nestedSchema, Collections.singletonList(handle)));
    }

    private static long countSerializedSplitRows(List<ConnectorScanRange> ranges) throws Exception {
        long rows = 0;
        for (ConnectorScanRange range : ranges) {
            FileScanTask task =
                    IcebergSystemTableSerialization.deserializeFromBase64(
                            ((IcebergScanRange) range).getSerializedSplit());
            try (CloseableIterable<StructLike> closeable = task.asDataTask().rows()) {
                Iterator<StructLike> it = closeable.iterator();
                while (it.hasNext()) {
                    it.next();
                    rows++;
                }
            }
        }
        return rows;
    }

    /** A fake FileIO carrying only its own properties (no server-vended StorageCredentials). */
    private static final class PropsOnlyFileIO implements FileIO {
        private final Map<String, String> props;

        PropsOnlyFileIO(Map<String, String> props) {
            this.props = props;
        }

        @Override
        public Map<String, String> properties() {
            return props;
        }

        @Override
        public InputFile newInputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException();
        }
    }

    /** Injects one manifest read failure while leaving the SDK scan's own FileIO untouched. */
    private static final class FailOnceFileIO implements FileIO {
        private final FileIO delegate;
        private final String failingPath;
        private final AtomicBoolean failed = new AtomicBoolean();

        FailOnceFileIO(FileIO delegate, String failingPath) {
            this.delegate = delegate;
            this.failingPath = failingPath;
        }

        @Override
        public Map<String, String> properties() {
            return delegate.properties();
        }

        @Override
        public InputFile newInputFile(String path) {
            if (failingPath.equals(path) && failed.compareAndSet(false, true)) {
                throw new RuntimeException("injected late manifest read failure");
            }
            return delegate.newInputFile(path);
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return delegate.newOutputFile(path);
        }

        @Override
        public void deleteFile(String path) {
            delegate.deleteFile(path);
        }
    }

    /** A fake FileIO that ALSO vends StorageCredentials (a REST catalog's delegated creds). */
    private static final class VendedFileIO implements FileIO, SupportsStorageCredentials {
        private final Map<String, String> props;
        private final List<StorageCredential> creds;

        VendedFileIO(Map<String, String> props, List<StorageCredential> creds) {
            this.props = props;
            this.creds = creds;
        }

        @Override
        public Map<String, String> properties() {
            return props;
        }

        @Override
        public List<StorageCredential> credentials() {
            return creds;
        }

        @Override
        public void setCredentials(List<StorageCredential> credentials) {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputFile newInputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException();
        }
    }

    @Test
    public void deleteFileSizePropagatedFromIcebergManifest() {
        Table table = createTable("t_filesize", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t_filesize/f1.parquet", 512, null, null))
                .commit();
        DeleteFile posDelete = FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath("s3://b/db/t_filesize/pos-delete.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L)
                .withRecordCount(1L)
                .build();
        table.newRowDelta().addDeletes(posDelete).commit();

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(
                new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t_filesize"), Collections.emptyList())
                        .build());

        Assertions.assertEquals(1, ranges.size());
        IcebergScanRange range = (IcebergScanRange) ranges.get(0);

        List<TIcebergDeleteFileDesc> descs = range.rewritableDeleteDescs();
        Assertions.assertFalse(descs.isEmpty());
        TIcebergDeleteFileDesc desc = descs.get(0);
        Assertions.assertTrue(desc.isSetFileSize());
        Assertions.assertEquals(128L, desc.getFileSize());
    }

    @Test
    public void deletionVectorFileSizePropagatedFromIcebergManifest() {
        Table table = createTable("t_dv_filesize", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "3"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t_dv_filesize/f1.parquet", 512, null, null))
                .commit();
        DeleteFile dvDelete = FileMetadata.deleteFileBuilder(table.spec())
                .ofPositionDeletes()
                .withPath("s3://b/db/t_dv_filesize/dv.puffin")
                .withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(256L)
                .withRecordCount(1L)
                .withContentOffset(16L)
                .withContentSizeInBytes(64L)
                .withReferencedDataFile("s3://b/db/t_dv_filesize/f1.parquet")
                .build();
        table.newRowDelta().addDeletes(dvDelete).commit();

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(
                new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t_dv_filesize"), Collections.emptyList())
                        .build());

        Assertions.assertEquals(1, ranges.size());
        IcebergScanRange range = (IcebergScanRange) ranges.get(0);

        List<TIcebergDeleteFileDesc> descs = range.rewritableDeleteDescs();
        Assertions.assertFalse(descs.isEmpty());
        TIcebergDeleteFileDesc desc = descs.get(0);
        Assertions.assertEquals(3, desc.getContent());
        Assertions.assertTrue(desc.isSetFileSize());
        Assertions.assertEquals(256L, desc.getFileSize());
    }

    @Test
    public void equalityDeleteFileSizePropagatedFromIcebergManifest() {
        Table table = createTable("t_eq_filesize", SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "2"));
        table.newAppend()
                .appendFile(dataFile(table.spec(), "s3://b/db/t_eq_filesize/f1.parquet", 512, null, null))
                .commit();
        DeleteFile eqDelete = FileMetadata.deleteFileBuilder(table.spec())
                .ofEqualityDeletes(1)
                .withPath("s3://b/db/t_eq_filesize/eq.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(96L)
                .withRecordCount(1L)
                .build();
        table.newRowDelta().addDeletes(eqDelete).commit();

        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), opsReturning(table));
        List<ConnectorScanRange> ranges = provider.planScan(
                new FakeScanSession("UTC", Collections.emptyMap()),
                ConnectorScanRequest.builder(new IcebergTableHandle("db1", "t_eq_filesize"), Collections.emptyList())
                        .build());

        Assertions.assertEquals(1, ranges.size());
        IcebergScanRange range = (IcebergScanRange) ranges.get(0);

        // equality deletes are excluded from rewritableDeleteDescs; verify via populateRangeParams
        TFileRangeDesc rangeDesc = new TFileRangeDesc();
        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        range.populateRangeParams(formatDesc, rangeDesc);
        List<TIcebergDeleteFileDesc> descs = formatDesc.getIcebergParams().getDeleteFiles();
        Assertions.assertFalse(descs.isEmpty());
        TIcebergDeleteFileDesc desc = descs.get(0);
        Assertions.assertEquals(2, desc.getContent());
        Assertions.assertTrue(desc.isSetFileSize());
        Assertions.assertEquals(96L, desc.getFileSize());
    }
}
